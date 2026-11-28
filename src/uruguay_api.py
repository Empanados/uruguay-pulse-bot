from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone
import html
import json
import logging
import random
import re
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple
from urllib.parse import urlsplit

import aiohttp

from src.events_sources import EventSourceRegistry, RawEvent, SourceFetchResult

logger = logging.getLogger(__name__)

DEFAULT_URUGUAY_API_BASE = "https://uruguayapi.onrender.com"
DEFAULT_URUGUAY_API_TIMEOUT = 60.0
DEFAULT_URUGUAY_API_RETRIES = 2
RETRYABLE_HTTP_STATUSES = {408, 429, 500, 502, 503, 504}

_URL_SCHEME_RE = re.compile(r"https?://", re.IGNORECASE)
_SPANISH_DATE_RE = re.compile(
    r"\b(\d{1,2})\s+de\s+([a-záéíóúñ]+)(?:\s+de\s+(\d{4}))?\b",
    re.IGNORECASE,
)
_TIME_HM_RE = re.compile(r"\b(\d{1,2}):(\d{2})\b")

_SPANISH_MONTHS: Dict[str, int] = {
    "enero": 1,
    "ene": 1,
    "febrero": 2,
    "feb": 2,
    "marzo": 3,
    "mar": 3,
    "abril": 4,
    "abr": 4,
    "mayo": 5,
    "may": 5,
    "junio": 6,
    "jun": 6,
    "julio": 7,
    "jul": 7,
    "agosto": 8,
    "ago": 8,
    "septiembre": 9,
    "setiembre": 9,
    "sep": 9,
    "set": 9,
    "octubre": 10,
    "oct": 10,
    "noviembre": 11,
    "nov": 11,
    "diciembre": 12,
    "dic": 12,
}


class UruguayApiError(RuntimeError):
    """Raised when a UruguayAPI request fails after retries or returns invalid data."""

    def __init__(self, message: str, status_code: Optional[int] = None) -> None:
        super().__init__(message)
        self.status_code = status_code


def sanitize_event_url(raw: Optional[str]) -> str:
    """Clean and validate an event URL, fixing Tickantel's double-URL prefix bug."""
    if not raw or not isinstance(raw, str):
        return ""
    cleaned = raw.strip()
    if not cleaned:
        return ""

    matches = list(_URL_SCHEME_RE.finditer(cleaned))
    if not matches:
        return ""
    candidate = cleaned[matches[-1].start() :].strip()
    if any(ch.isspace() for ch in candidate):
        return ""

    try:
        parts = urlsplit(candidate)
    except ValueError:
        return ""

    if parts.scheme.lower() not in ("http", "https") or not parts.netloc:
        return ""
    return candidate


def parse_spanish_date_text(raw: str, default_year: int) -> Optional[date]:
    """Parse Spanish date strings such as '03 de dic de 2026' or '4 de diciembre'."""
    if not raw:
        return None
    normalized = raw.replace("\xa0", " ").strip().lower()
    match = _SPANISH_DATE_RE.search(normalized)
    if not match:
        return None
    day = int(match.group(1))
    month_token = match.group(2).rstrip(".")
    month = _SPANISH_MONTHS.get(month_token)
    if month is None:
        return None
    year = int(match.group(3)) if match.group(3) else default_year
    try:
        return date(year, month, day)
    except ValueError:
        return None


def _select_uruguay_api_period(lookahead_days: int, now_local: Optional[datetime] = None) -> str:
    """Return 'weekly' only when window_end <= today + 6; otherwise 'monthly'."""
    days = max(1, lookahead_days)
    if now_local is not None:
        if now_local.weekday() == 6 or now_local.hour >= 18:
            window_start = now_local.date() + timedelta(days=1)
        else:
            window_start = now_local.date()
        window_end = window_start + timedelta(days=days - 1)
        max_days_ahead = (window_end - now_local.date()).days + 1
    else:
        max_days_ahead = days
    return "weekly" if max_days_ahead <= 7 else "monthly"


def _opt_str(value: Any) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _parse_iso_date_key(raw_key: Any) -> Optional[date]:
    if not raw_key:
        return None
    text = str(raw_key).strip()[:10]
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def _format_price_info(item: Dict[str, Any]) -> str:
    direct = str(item.get("price") or item.get("price_info") or "").strip()
    if direct:
        return direct

    low = item.get("price_low")
    high = item.get("price_high")
    currency = str(item.get("price_currency") or "").strip()

    def _fmt_num(val: Any) -> str:
        if val is None or val == "":
            return ""
        if isinstance(val, float) and val.is_integer():
            return str(int(val))
        return str(val).strip()

    low_s = _fmt_num(low)
    high_s = _fmt_num(high)
    if low_s and high_s:
        span = low_s if low_s == high_s else f"{low_s}–{high_s}"
        return f"{currency} {span}".strip() if currency else span
    if low_s:
        return f"{currency} {low_s}".strip() if currency else low_s
    if high_s:
        return f"{currency} {high_s}".strip() if currency else high_s
    return ""


def _parse_retry_after(headers: Any) -> Optional[float]:
    if not headers:
        return None
    raw = headers.get("Retry-After")
    if raw is None:
        return None
    try:
        return min(max(0.0, float(raw)), 30.0)
    except (TypeError, ValueError):
        return None


class UruguayApiClient:
    """Async HTTP client for https://uruguayapi.onrender.com with retries and DI support."""

    def __init__(
        self,
        *,
        base_url: str = DEFAULT_URUGUAY_API_BASE,
        timeout_seconds: float = DEFAULT_URUGUAY_API_TIMEOUT,
        max_retries: int = DEFAULT_URUGUAY_API_RETRIES,
        retry_base_delay: Optional[float] = None,
        request_fn: Optional[Callable[[str, Dict[str, str]], Awaitable[Tuple[int, str]]]] = None,
        session: Optional[aiohttp.ClientSession] = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = float(timeout_seconds)
        self.max_retries = max(0, int(max_retries))
        if retry_base_delay is None:
            self.retry_base_delay = 0.0 if request_fn is not None else 3.0
        else:
            self.retry_base_delay = max(0.0, float(retry_base_delay))
        self.request_fn = request_fn
        self._session = session
        self._owns_session = session is None

    async def __aenter__(self) -> "UruguayApiClient":
        if self.request_fn is None:
            await self._ensure_session()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    async def close(self) -> None:
        if self._owns_session and self._session is not None and not self._session.closed:
            await self._session.close()
        if self._owns_session:
            self._session = None

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(
                total=self.timeout_seconds,
                connect=15.0,
                sock_read=self.timeout_seconds,
            )
            self._session = aiohttp.ClientSession(
                timeout=timeout,
                headers={"User-Agent": "tg-sum-bot/1.0"},
            )
            self._owns_session = True
        return self._session

    def _compute_backoff(self, attempt: int, retry_after: Optional[float] = None) -> float:
        if self.retry_base_delay <= 0.0:
            return 0.0
        delay = self.retry_base_delay * (2**attempt) + random.uniform(0.3, 1.2)
        if retry_after is not None:
            delay = max(delay, min(retry_after, 30.0))
        return delay

    async def get_json(self, path: str, params: Optional[Dict[str, str]] = None) -> Any:
        query_params = dict(params or {})
        last_error: Optional[Exception] = None

        for attempt in range(self.max_retries + 1):
            t0 = time.monotonic()
            headers: Any = {}
            try:
                if self.request_fn is not None:
                    status, body = await self.request_fn(path, query_params)
                else:
                    session = await self._ensure_session()
                    url = f"{self.base_url}/{path.lstrip('/')}"
                    async with session.get(url, params=query_params) as resp:
                        status = resp.status
                        headers = resp.headers
                        body = await resp.text()

                latency_ms = int((time.monotonic() - t0) * 1000)
                if 200 <= status < 300:
                    logger.info(
                        "UruguayAPI GET %s attempt=%d status=%d latency_ms=%d",
                        path,
                        attempt + 1,
                        status,
                        latency_ms,
                    )
                    try:
                        return json.loads(body)
                    except json.JSONDecodeError as exc:
                        raise UruguayApiError(
                            f"Invalid JSON from {path}: {exc}",
                            status_code=status,
                        ) from exc

                logger.warning(
                    "UruguayAPI GET %s attempt=%d status=%d latency_ms=%d",
                    path,
                    attempt + 1,
                    status,
                    latency_ms,
                )
                if status in RETRYABLE_HTTP_STATUSES and attempt < self.max_retries:
                    delay = self._compute_backoff(attempt, _parse_retry_after(headers))
                    if delay > 0.0:
                        await asyncio.sleep(delay)
                    continue

                raise UruguayApiError(f"HTTP {status} from {path}", status_code=status)

            except UruguayApiError:
                raise
            except (asyncio.TimeoutError, aiohttp.ClientError, OSError) as exc:
                last_error = exc
                latency_ms = int((time.monotonic() - t0) * 1000)
                logger.warning(
                    "UruguayAPI GET %s attempt=%d failed latency_ms=%d error=%s",
                    path,
                    attempt + 1,
                    latency_ms,
                    exc,
                )
                if attempt < self.max_retries:
                    delay = self._compute_backoff(attempt)
                    if delay > 0.0:
                        await asyncio.sleep(delay)
                    continue
                raise UruguayApiError(f"Request failed for {path}: {exc}") from exc

        raise UruguayApiError(f"Request failed for {path}: {last_error}")

    async def fetch_holidays(self) -> List[str]:
        data = await self.get_json("/api/v1/holidays")
        if not isinstance(data, list):
            raise UruguayApiError("Unexpected /api/v1/holidays payload type")
        return [str(item) for item in data if item is not None]

    async def fetch_montevideo(self) -> List[RawEvent]:
        data = await self.get_json("/api/v1/events/montevideo")
        events: List[RawEvent] = []
        if isinstance(data, dict):
            for category_slug, items in data.items():
                if not isinstance(items, list):
                    continue
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    ev = self._parse_standard_item(
                        item,
                        source="montevideo",
                        category_slug=str(category_slug),
                    )
                    if ev is not None:
                        events.append(ev)
        elif isinstance(data, list):
            for item in data:
                if not isinstance(item, dict):
                    continue
                ev = self._parse_standard_item(
                    item,
                    source="montevideo",
                    category_slug=str(item.get("category") or item.get("category_slug") or ""),
                )
                if ev is not None:
                    events.append(ev)
        return events

    async def fetch_redtickets(
        self,
        lookahead_days: int = 7,
        details: bool = False,
        *,
        now_local: Optional[datetime] = None,
    ) -> Tuple[List[RawEvent], List[str]]:
        period = _select_uruguay_api_period(lookahead_days, now_local=now_local)
        base_params: Dict[str, str] = {"period": period}
        warnings: List[str] = []

        if details:
            try:
                data = await self.get_json("/api/v1/events/redtickets", {**base_params, "details": "true"})
            except UruguayApiError as exc:
                msg = f"redtickets details=true failed ({exc}); retried without details"
                logger.warning(msg)
                warnings.append(msg)
                data = await self.get_json("/api/v1/events/redtickets", base_params)
        else:
            data = await self.get_json("/api/v1/events/redtickets", base_params)

        events = self._parse_dated_dict_or_list(data, source="redtickets")
        return events, warnings

    async def fetch_tickantel(
        self,
        lookahead_days: int = 7,
        *,
        now_local: Optional[datetime] = None,
    ) -> List[RawEvent]:
        period = _select_uruguay_api_period(lookahead_days, now_local=now_local)
        data = await self.get_json("/api/v1/events/tickantel", {"period": period})
        return self._parse_dated_dict_or_list(data, source="tickantel")

    async def fetch_teatro_solis(
        self,
        lookahead_days: int = 7,
        *,
        now_local: Optional[datetime] = None,
    ) -> List[RawEvent]:
        period = _select_uruguay_api_period(lookahead_days, now_local=now_local)
        data = await self.get_json("/api/v1/events/teatro_solis", {"period": period})
        events = self._parse_dated_dict_or_list(data, source="teatro_solis")
        for ev in events:
            venue_lower = ev.venue.lower()
            if "solis" not in venue_lower and "solís" not in venue_lower:
                ev.venue = f"Teatro Solís — {ev.venue}" if ev.venue else "Teatro Solís"
        return events

    async def fetch_antel_arena(self, default_year: Optional[int] = None) -> List[RawEvent]:
        data = await self.get_json("/api/v1/events/antel_arena")
        year = default_year or datetime.now(timezone.utc).year
        items = data if isinstance(data, list) else []
        events: List[RawEvent] = []

        for item in items:
            if not isinstance(item, dict):
                continue
            title = html.unescape(str(item.get("title") or item.get("name") or "")).strip()
            if not title:
                continue

            raw_date = str(item.get("date") or "").strip()
            raw_time = str(item.get("time") or "").strip()
            raw_date_text = f"{raw_date} {raw_time}".strip() if raw_time else raw_date
            parsed_date = parse_spanish_date_text(raw_date, year)

            start_iso = _opt_str(item.get("start_date") or item.get("start"))
            if start_iso is None and parsed_date is not None and raw_time:
                tm = _TIME_HM_RE.search(raw_time)
                if tm:
                    hour, minute = int(tm.group(1)), int(tm.group(2))
                    if 0 <= hour <= 23 and 0 <= minute <= 59:
                        start_iso = f"{parsed_date.isoformat()}T{hour:02d}:{minute:02d}:00"

            events.append(
                RawEvent(
                    source="antel_arena",
                    title=title,
                    event_link=sanitize_event_url(item.get("event_link") or item.get("link") or item.get("url")),
                    buy_tickets=sanitize_event_url(item.get("buy_tickets")),
                    venue="Antel Arena",
                    raw_date_text=raw_date_text,
                    start_iso=start_iso,
                    end_iso=_opt_str(item.get("end_date") or item.get("end")),
                    date_local_hint=parsed_date,
                    category_slug=str(item.get("category") or item.get("category_slug") or ""),
                    description=html.unescape(str(item.get("description") or "")).strip(),
                    price_info=_format_price_info(item),
                )
            )
        return events

    async def fetch_sodre(
        self,
        lookahead_days: int = 7,
        *,
        now_local: Optional[datetime] = None,
    ) -> List[RawEvent]:
        period = _select_uruguay_api_period(lookahead_days, now_local=now_local)
        data = await self.get_json("/api/v1/events/sodre", {"period": period})
        events = self._parse_dated_dict_or_list(data, source="sodre", unescape_text=True)
        for ev in events:
            if not ev.venue:
                ev.venue = "Auditorio Nacional del Sodre"
        return events

    def _parse_standard_item(
        self,
        item: Dict[str, Any],
        *,
        source: str,
        date_local_hint: Optional[date] = None,
        category_slug: str = "",
        unescape_text: bool = False,
    ) -> Optional[RawEvent]:
        raw_title = str(item.get("title") or item.get("name") or "").strip()
        title = html.unescape(raw_title).strip() if unescape_text else raw_title
        if not title:
            return None

        raw_desc = str(item.get("description") or "").strip()
        description = html.unescape(raw_desc).strip() if unescape_text else raw_desc

        return RawEvent(
            source=source,
            title=title,
            event_link=sanitize_event_url(item.get("event_link") or item.get("link") or item.get("url")),
            buy_tickets=sanitize_event_url(item.get("buy_tickets")),
            venue=str(item.get("venue") or item.get("location") or "").strip(),
            raw_date_text=str(item.get("date") or "").strip(),
            start_iso=_opt_str(item.get("start_date") or item.get("start")),
            end_iso=_opt_str(item.get("end_date") or item.get("end")),
            date_local_hint=date_local_hint,
            category_slug=category_slug or str(item.get("category") or item.get("category_slug") or ""),
            description=description,
            price_info=_format_price_info(item),
        )

    def _parse_dated_dict_or_list(
        self,
        data: Any,
        *,
        source: str,
        unescape_text: bool = False,
    ) -> List[RawEvent]:
        events: List[RawEvent] = []
        if isinstance(data, dict):
            for date_key, items in data.items():
                if not isinstance(items, list):
                    continue
                hint = _parse_iso_date_key(date_key)
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    ev = self._parse_standard_item(
                        item,
                        source=source,
                        date_local_hint=hint,
                        unescape_text=unescape_text,
                    )
                    if ev is not None:
                        events.append(ev)
        elif isinstance(data, list):
            for item in data:
                if not isinstance(item, dict):
                    continue
                hint = _parse_iso_date_key(item.get("date_key"))
                ev = self._parse_standard_item(
                    item,
                    source=source,
                    date_local_hint=hint,
                    unescape_text=unescape_text,
                )
                if ev is not None:
                    events.append(ev)
        return events


class _BaseUruguayProvider:
    source_id: str = ""
    display_name: str = ""
    requires_uruguay_api_warmup: bool = True

    def __init__(self, client: UruguayApiClient) -> None:
        self.client = client

    async def _fetch_impl(self, *, lookahead_days: int, now_local: datetime) -> Tuple[List[RawEvent], List[str]]:
        raise NotImplementedError

    async def fetch(self, *, lookahead_days: int, now_local: datetime) -> SourceFetchResult:
        t0 = time.monotonic()
        try:
            events, warnings = await self._fetch_impl(lookahead_days=lookahead_days, now_local=now_local)
            return SourceFetchResult(
                source_id=self.source_id,
                display_name=self.display_name,
                events=events,
                ok=True,
                warnings=warnings,
                latency_ms=int((time.monotonic() - t0) * 1000),
            )
        except Exception as exc:
            return SourceFetchResult(
                source_id=self.source_id,
                display_name=self.display_name,
                events=[],
                ok=False,
                error=str(exc) or type(exc).__name__,
                latency_ms=int((time.monotonic() - t0) * 1000),
            )


class MontevideoEventsProvider(_BaseUruguayProvider):
    source_id = "montevideo"
    display_name = "Montevideo (IMM)"

    async def _fetch_impl(self, *, lookahead_days: int, now_local: datetime) -> Tuple[List[RawEvent], List[str]]:
        return await self.client.fetch_montevideo(), []


class RedticketsEventsProvider(_BaseUruguayProvider):
    source_id = "redtickets"
    display_name = "RedTickets"

    def __init__(self, client: UruguayApiClient, *, details: bool = False) -> None:
        super().__init__(client)
        self.details = details

    async def _fetch_impl(self, *, lookahead_days: int, now_local: datetime) -> Tuple[List[RawEvent], List[str]]:
        return await self.client.fetch_redtickets(
            lookahead_days=lookahead_days,
            details=self.details,
            now_local=now_local,
        )


class TickantelEventsProvider(_BaseUruguayProvider):
    source_id = "tickantel"
    display_name = "Tickantel"

    async def _fetch_impl(self, *, lookahead_days: int, now_local: datetime) -> Tuple[List[RawEvent], List[str]]:
        return await self.client.fetch_tickantel(lookahead_days=lookahead_days, now_local=now_local), []


class TeatroSolisEventsProvider(_BaseUruguayProvider):
    source_id = "teatro_solis"
    display_name = "Teatro Solís"

    async def _fetch_impl(self, *, lookahead_days: int, now_local: datetime) -> Tuple[List[RawEvent], List[str]]:
        return await self.client.fetch_teatro_solis(lookahead_days=lookahead_days, now_local=now_local), []


class AntelArenaEventsProvider(_BaseUruguayProvider):
    source_id = "antel_arena"
    display_name = "Antel Arena"

    async def _fetch_impl(self, *, lookahead_days: int, now_local: datetime) -> Tuple[List[RawEvent], List[str]]:
        return await self.client.fetch_antel_arena(default_year=now_local.year), []


class SodreEventsProvider(_BaseUruguayProvider):
    source_id = "sodre"
    display_name = "SODRE"

    async def _fetch_impl(self, *, lookahead_days: int, now_local: datetime) -> Tuple[List[RawEvent], List[str]]:
        return await self.client.fetch_sodre(lookahead_days=lookahead_days, now_local=now_local), []


def build_uruguay_source_registry(
    client: UruguayApiClient,
    *,
    redtickets_details: bool = False,
) -> EventSourceRegistry:
    """Create an EventSourceRegistry pre-populated with all 6 UruguayAPI providers."""
    registry = EventSourceRegistry()
    registry.register(MontevideoEventsProvider(client))
    registry.register(RedticketsEventsProvider(client, details=redtickets_details))
    registry.register(TickantelEventsProvider(client))
    registry.register(TeatroSolisEventsProvider(client))
    registry.register(AntelArenaEventsProvider(client))
    registry.register(SodreEventsProvider(client))
    return registry
