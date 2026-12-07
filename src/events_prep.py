from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
import html
import re
from typing import Dict, List, Optional, Sequence, Set, Tuple
import unicodedata
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

from src.events_sources import RawEvent

_DELIMITER_ESCAPE_RE = re.compile(
    r"(===\s*ИСТОЧНИК|</?(?:source_data|events_data)[^>]*>)",
    re.IGNORECASE,
)
_WHITESPACE_RE = re.compile(r"\s+")
_GLUED_VENUE_RE = re.compile(r"([a-záéíóúñ])([A-ZÁÉÍÓÚÑ])")
_HOLIDAY_LINE_RE = re.compile(
    r"^(.+?):\s*(\d{1,2})\s+de\s+([a-záéíóúñ]+)\s*$",
    re.IGNORECASE,
)
_UNICODE_ALNUM_TOKEN_RE = re.compile(r"[^\W_]+")
_EXPLICIT_START_TIME_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt ][0-9]{2}:[0-9]{2}")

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

_BUILTIN_FIXED_HOLIDAYS: Tuple[Tuple[int, int, str], ...] = (
    (1, 1, "Año Nuevo"),
    (1, 6, "Día de Reyes"),
    (4, 19, "Desembarco de los 33 Orientales"),
    (5, 1, "Día del Trabajador"),
    (5, 18, "Batalla de Las Piedras"),
    (6, 19, "Natalicio de Artigas"),
    (7, 18, "Jura de la Constitución"),
    (8, 25, "Declaración de la Independencia"),
    (10, 12, "Día de la Raza"),
    (11, 2, "Día de los Difuntos"),
    (12, 25, "Navidad"),
)

# Uruguay Ley 16.805: April 19, May 18, October 12 shift to Monday.
_LEY_16805_MOVABLE_DATES: Set[Tuple[int, int]] = {(4, 19), (5, 18), (10, 12)}

_HOLIDAY_RU_TRANSLATIONS: Dict[str, str] = {
    "ano nuevo": "Новый год",
    "dia de reyes": "День волхвов (Día de Reyes)",
    "carnaval": "Карнавал",
    "semana del turismo": "Неделя туризма (Страстная неделя)",
    "semana del turismo (semana santa)": "Неделя туризма (Страстная неделя)",
    "desembarco de los 33 orientales": "Высадка 33 Ориенталес",
    "dia del trabajador": "День трудящихся",
    "batalla de las piedras": "Битва при Лас-Пьедрас",
    "natalicio de artigas": "День рождения Артигаса",
    "jura de la constitucion": "День присяги Конституции",
    "declaracion de la independencia": "День независимости Уругвая",
    "dia de la raza": "День испаноязычной культуры (Día de la Raza)",
    "dia de los difuntos": "День поминовения усопших",
    "navidad": "Рождество",
}


@dataclass
class NormalizedEvent:
    """Normalized, deduplicated event ready for LLM digest generation and rendering."""

    event_id: str
    source: str
    title: str
    venue: str
    raw_date_text: str
    start_local: datetime
    end_local: datetime
    category_slug: str
    theme_hint: str
    description: str
    price_info: str
    event_link: str
    buy_tickets: str = ""

    @property
    def primary_link(self) -> str:
        return self.event_link or self.buy_tickets


@dataclass
class HolidayNotice:
    """Uruguay public holiday overlapping the target digest window."""

    date_local: date
    end_date_local: Optional[date]
    name_es: str
    name_ru: str
    is_long_weekend: bool
    shifted_from: Optional[date] = None


@dataclass
class PreparedEventsBatch:
    """Filtered, deduplicated, chronologically sorted batch of events and holidays."""

    events: List[NormalizedEvent]
    index_map: Dict[str, NormalizedEvent]
    holidays: List[HolidayNotice]
    window_start_local: date
    window_end_local: date
    timezone_name: str
    formatted_block: str
    total_raw: int
    dropped_undated: int
    dropped_out_of_window: int
    dropped_category: int
    deduped_count: int
    first_day_start_time: Optional[time] = None


def _strip_accents_lower(text: str) -> str:
    decomposed = unicodedata.normalize("NFKD", text or "")
    stripped = "".join(ch for ch in decomposed if unicodedata.category(ch) != "Mn")
    return stripped.lower().strip()


def _norm_tokens(text: str) -> str:
    cleaned = _strip_accents_lower(text.replace("\xa0", " "))
    return " ".join(_UNICODE_ALNUM_TOKEN_RE.findall(cleaned))


def _sanitize_text(text: str, *, fix_glued_venue: bool = False) -> str:
    if not text:
        return ""
    cleaned = html.unescape(text).replace("\xa0", " ")
    if fix_glued_venue:
        cleaned = _GLUED_VENUE_RE.sub(r"\1, \2", cleaned)
    cleaned = _DELIMITER_ESCAPE_RE.sub(
        lambda m: m.group(0).replace("=", "≡").replace("<", "‹").replace(">", "›"),
        cleaned,
    )
    cleaned = _WHITESPACE_RE.sub(" ", cleaned).strip()
    return cleaned


def _normalize_url_key(url: str) -> str:
    cleaned = (url or "").strip()
    if not cleaned:
        return ""
    try:
        parts = urlsplit(cleaned)
    except ValueError:
        return cleaned.rstrip("/").lower()
    if not parts.scheme or not parts.netloc:
        return ""
    filtered_query = [
        (k, v)
        for k, v in parse_qsl(parts.query, keep_blank_values=True)
        if not k.lower().startswith("utm_")
    ]
    path = parts.path.rstrip("/") or "/"
    return urlunsplit(
        (
            parts.scheme.lower(),
            parts.netloc.lower(),
            path,
            urlencode(filtered_query),
            "",
        )
    )


def compute_events_window(now_local: datetime, lookahead_days: int) -> Tuple[date, date]:
    """Compute inclusive [window_start, window_end] starting tomorrow for lookahead_days days."""
    days = max(1, int(lookahead_days))
    window_start = now_local.date() + timedelta(days=1)
    window_end = window_start + timedelta(days=days - 1)
    return window_start, window_end


def _gregorian_easter(year: int) -> date:
    """Compute Western/Gregorian Easter Sunday using the Anonymous Gregorian algorithm."""
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = ((h + l - 7 * m + 114) % 31) + 1
    return date(year, month, day)


def _translate_holiday_ru(name_es: str) -> str:
    key = _strip_accents_lower(name_es)
    return _HOLIDAY_RU_TRANSLATIONS.get(key, name_es)


def _parse_fixed_holidays(raw_holidays: Sequence[str]) -> List[Tuple[int, int, str]]:
    parsed: List[Tuple[int, int, str]] = []
    seen_dates: Set[Tuple[int, int]] = set()
    for line in raw_holidays:
        cleaned = str(line or "").replace("\xa0", " ").strip()
        if not cleaned:
            continue
        match = _HOLIDAY_LINE_RE.match(cleaned)
        if not match:
            continue
        name_es = match.group(1).strip()
        day = int(match.group(2))
        month_token = _strip_accents_lower(match.group(3)).rstrip(".")
        month = _SPANISH_MONTHS.get(month_token)
        if month is None:
            continue
        try:
            date(2024, month, day)  # validate month/day
        except ValueError:
            continue
        key = (month, day)
        if key not in seen_dates:
            seen_dates.add(key)
            parsed.append((month, day, name_es))
    return parsed if parsed else list(_BUILTIN_FIXED_HOLIDAYS)


def resolve_window_holidays(
    raw_holidays: Sequence[str],
    window_start: date,
    window_end: date,
) -> List[HolidayNotice]:
    """Resolve Uruguay fixed + movable holidays (Computus + Ley 16.805) overlapping [window_start, window_end]."""
    fixed_specs = _parse_fixed_holidays(raw_holidays)
    padded_start = window_start - timedelta(days=7)
    padded_end = window_end + timedelta(days=7)
    years = sorted(range(padded_start.year, padded_end.year + 1))

    candidates: List[HolidayNotice] = []
    for year in years:
        for month, day, name_es in fixed_specs:
            try:
                orig_date = date(year, month, day)
            except ValueError:
                continue

            shifted_from: Optional[date] = None
            actual_date = orig_date
            wd = orig_date.weekday()
            if (month, day) in _LEY_16805_MOVABLE_DATES:
                if wd in (1, 2):  # Tue or Wed -> previous Monday
                    actual_date = orig_date - timedelta(days=wd)
                    shifted_from = orig_date
                elif wd in (3, 4):  # Thu or Fri -> next Monday
                    actual_date = orig_date + timedelta(days=7 - wd)
                    shifted_from = orig_date

            is_long_weekend = actual_date.weekday() in (0, 4) or shifted_from is not None
            candidates.append(
                HolidayNotice(
                    date_local=actual_date,
                    end_date_local=None,
                    name_es=name_es,
                    name_ru=_translate_holiday_ru(name_es),
                    is_long_weekend=is_long_weekend,
                    shifted_from=shifted_from,
                )
            )

        easter = _gregorian_easter(year)
        candidates.append(
            HolidayNotice(
                date_local=easter - timedelta(days=48),
                end_date_local=easter - timedelta(days=47),
                name_es="Carnaval",
                name_ru=_translate_holiday_ru("Carnaval"),
                is_long_weekend=True,
                shifted_from=None,
            )
        )
        candidates.append(
            HolidayNotice(
                date_local=easter - timedelta(days=6),
                end_date_local=easter,
                name_es="Semana del Turismo",
                name_ru=_translate_holiday_ru("Semana del Turismo"),
                is_long_weekend=True,
                shifted_from=None,
            )
        )

    overlapping = [
        notice
        for notice in candidates
        if (notice.end_date_local or notice.date_local) >= window_start and notice.date_local <= window_end
    ]
    overlapping.sort(key=lambda h: (h.date_local, h.name_es))
    return overlapping


def _parse_iso_to_local(iso_str: str, tz: ZoneInfo) -> Optional[datetime]:
    cleaned = (iso_str or "").strip()
    if not cleaned:
        return None
    try:
        dt = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=tz)
    return dt.astimezone(tz)


def _is_utc_midnight(iso_str: Optional[str]) -> bool:
    return bool(iso_str and iso_str.strip().upper().endswith("T00:00:00Z"))


def _resolve_event_datetimes(ev: RawEvent, tz: ZoneInfo) -> Optional[Tuple[datetime, datetime, bool]]:
    start_iso = (ev.start_iso or "").strip() or None
    end_iso = (ev.end_iso or "").strip() or None

    if start_iso:
        if (
            _is_utc_midnight(start_iso)
            and (end_iso is None or _is_utc_midnight(end_iso))
            and not (ev.raw_date_text or "").strip()
        ):
            s_utc = _parse_iso_to_local(start_iso, ZoneInfo("UTC"))
            if s_utc is not None:
                start_local = datetime(s_utc.year, s_utc.month, s_utc.day, 0, 0, tzinfo=tz)
                if end_iso:
                    e_utc = _parse_iso_to_local(end_iso, ZoneInfo("UTC"))
                    if e_utc is not None:
                        end_local = datetime(e_utc.year, e_utc.month, e_utc.day, 23, 59, 59, tzinfo=tz)
                        if end_local < start_local:
                            end_local = start_local
                        return start_local, end_local, False
                return start_local, start_local, False

        start_local = _parse_iso_to_local(start_iso, tz)
        if start_local is not None:
            end_local = _parse_iso_to_local(end_iso, tz) if end_iso else None
            if end_local is None or end_local < start_local:
                end_local = start_local
            return start_local, end_local, bool(_EXPLICIT_START_TIME_RE.match(start_iso))

    if ev.date_local_hint is not None:
        d = ev.date_local_hint
        dt = datetime(d.year, d.month, d.day, 0, 0, tzinfo=tz)
        return dt, dt, False

    return None


def _infer_theme_hint(ev: RawEvent, title: str, description: str) -> str:
    if ev.source == "community" or ev.is_community:
        return "community"
    slug = (ev.category_slug or "").strip().lower()
    if slug == "sport" or "deporte" in slug:
        return "sports"
    if slug in ("musica", "música", "conciertos", "concert"):
        return "music_party"
    if slug in ("cine", "audiovisual", "exposiciones", "artes-visuales", "museos", "art"):
        return "cinema_art"
    if slug in ("artes-escenicas", "teatro", "danza", "literatura"):
        return "culture_theater"
    if slug in (
        "ferias", "carnaval", "recreacion", "turismo", "gastronomia", "envejecimiento-activo",
        "festival", "food", "tour",
    ):
        return "city_festivals"

    if ev.source in ("teatro_solis", "sodre"):
        return "culture_theater"

    blob = _strip_accents_lower(f"{title} {description} {ev.venue}")
    if any(kw in blob for kw in ("concierto", "recital", "banda", "rock", "jazz", "tango", "dj", "fiesta", "musica", "show musical")):
        return "music_party"
    if any(kw in blob for kw in ("cine", "pelicula", "documental", "exposicion", "muestra", "museo", "fotografia", "planetario")):
        return "cinema_art"
    if any(kw in blob for kw in ("futbol", "maraton", "carrera", "torneo", "deporte", "basquet", "tenis", "ciclismo")):
        return "sports"
    if any(kw in blob for kw in ("feria", "festival", "caminata", "paseo", "mercado", "barrio", "carnaval")):
        return "city_festivals"
    return "culture_theater"


def _venues_match(v1_norm: str, v2_norm: str) -> bool:
    if not v1_norm or not v2_norm:
        return True
    return v1_norm == v2_norm or v1_norm in v2_norm or v2_norm in v1_norm


def _has_explicit_time(dt: datetime, *, explicit_midnight: bool = False) -> bool:
    return explicit_midnight or (dt.hour, dt.minute, dt.second) != (0, 0, 0)


def _merge_event_into(existing: NormalizedEvent, incoming: NormalizedEvent) -> None:
    if not existing.event_link and incoming.event_link and not (
        existing.source != "community" and incoming.source == "community" and existing.buy_tickets
    ):
        existing.event_link = incoming.event_link
    if not existing.buy_tickets and incoming.buy_tickets:
        existing.buy_tickets = incoming.buy_tickets
    if len(incoming.description) > len(existing.description):
        existing.description = incoming.description
    if not existing.price_info and incoming.price_info:
        existing.price_info = incoming.price_info
    if len(incoming.venue) > len(existing.venue):
        existing.venue = incoming.venue
    if not existing.raw_date_text and incoming.raw_date_text:
        existing.raw_date_text = incoming.raw_date_text

    if existing.start_local.date() == incoming.start_local.date():
        ex_has = _has_explicit_time(existing.start_local)
        in_has = _has_explicit_time(incoming.start_local)
        if (in_has and not ex_has) or (ex_has and in_has and incoming.start_local < existing.start_local):
            existing.start_local = incoming.start_local
    elif incoming.start_local < existing.start_local:
        existing.start_local = incoming.start_local

    if incoming.end_local > existing.end_local:
        existing.end_local = incoming.end_local
    if existing.end_local < existing.start_local:
        existing.end_local = existing.start_local


def _build_formatted_block(
    events: Sequence[NormalizedEvent],
    holidays: Sequence[HolidayNotice],
    window_start: date,
    window_end: date,
) -> str:
    lines: List[str] = [
        f"Окно афиши: {window_start.isoformat()} .. {window_end.isoformat()}",
    ]
    if holidays:
        lines.append("Праздники в окне:")
        for h in holidays:
            date_span = h.date_local.isoformat()
            if h.end_date_local and h.end_date_local != h.date_local:
                date_span = f"{h.date_local.isoformat()}..{h.end_date_local.isoformat()}"
            lw = " [длинные выходные]" if h.is_long_weekend else ""
            lines.append(f"- {date_span}: {h.name_ru} ({h.name_es}){lw}")

    lines.append("События:")
    for ev in events:
        if (
            ev.source != "community" and ev.start_local.hour == 0
            and ev.start_local.minute == 0 and ev.end_local.date() == ev.start_local.date()
        ):
            dt_str = ev.start_local.strftime("%Y-%m-%d")
        elif ev.end_local.date() != ev.start_local.date():
            dt_str = f"{ev.start_local.strftime('%Y-%m-%d %H:%M')}..{ev.end_local.strftime('%Y-%m-%d %H:%M')}"
        else:
            dt_str = ev.start_local.strftime("%Y-%m-%d %H:%M")

        parts = [f"[{ev.event_id}]", dt_str, f"тема={ev.theme_hint}", f"источник={ev.source}", ev.title]
        if ev.venue:
            parts.append(f"площадка={ev.venue}")
        if ev.price_info:
            parts.append(f"цена={ev.price_info}")
        if ev.raw_date_text:
            parts.append(f"дата_текст={ev.raw_date_text}")
        lines.append(" | ".join(parts))
        if ev.description:
            desc = ev.description[:280].rstrip() + ("…" if len(ev.description) > 280 else "")
            lines.append(f"  Описание: {desc}")

    return "\n".join(lines)


def prepare_events_batch(
    raw_events: Sequence[RawEvent],
    raw_holidays: Sequence[str],
    *,
    lookahead_days: int = 7,
    categories_filter: Optional[Sequence[str]] = None,
    timezone_name: str = "America/Montevideo",
    now_utc: Optional[datetime] = None,
    window_start_override: Optional[date] = None,
    first_day_start_time: Optional[time] = None,
) -> PreparedEventsBatch:
    """Filter, normalize, deduplicate, and index raw events for the target window."""
    tz = ZoneInfo(timezone_name)
    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    now_local = now.astimezone(tz)

    if window_start_override is not None:
        window_start = window_start_override
        window_end = window_start + timedelta(days=max(1, int(lookahead_days)) - 1)
    else:
        window_start, window_end = compute_events_window(now_local, lookahead_days)

    holidays = resolve_window_holidays(raw_holidays, window_start, window_end)
    allowed_cats: Optional[Set[str]] = set(categories_filter) if categories_filter is not None else None

    total_raw = len(raw_events)
    dropped_undated = 0
    dropped_out_of_window = 0
    dropped_category = 0
    deduped_count = 0

    deduped: List[NormalizedEvent] = []
    url_index: Dict[Tuple[str, date], List[int]] = {}
    fuzzy_index: Dict[Tuple[str, date], List[int]] = {}
    untimed_sessions: Set[int] = set()

    # Prefer official records when merging imported listings and chat reposts.
    for raw in sorted(raw_events, key=lambda event: (event.source == "community", event.source == "cerca")):
        if raw.source == "montevideo" and allowed_cats is not None:
            if raw.category_slug not in allowed_cats:
                dropped_category += 1
                continue

        resolved = _resolve_event_datetimes(raw, tz)
        if resolved is None:
            dropped_undated += 1
            continue
        start_local, end_local, has_time = resolved
        is_community = raw.source == "community"
        if is_community and (
            not has_time
            or not _has_explicit_time(start_local, explicit_midnight=raw.raw_date_text == "00:00")
        ):
            dropped_undated += 1
            continue

        if not (start_local.date() <= window_end and end_local.date() >= window_start):
            dropped_out_of_window += 1
            continue
        if first_day_start_time is not None and start_local.date() <= window_start:
            starts_after_cutoff = (
                start_local.date() == window_start
                and has_time
                and start_local.time() >= first_day_start_time
                and not (now_local.date() == window_start and end_local > start_local and end_local < now_local)
            )
            continues_past_first_day = end_local.date() > window_start
            if not (starts_after_cutoff or continues_past_first_day):
                dropped_out_of_window += 1
                continue

        title = _sanitize_text(raw.title)
        if not title:
            dropped_undated += 1
            continue
        venue = _sanitize_text(raw.venue, fix_glued_venue=True)
        raw_date_text = _sanitize_text(raw.raw_date_text)
        description = _sanitize_text(raw.description)
        price_info = _sanitize_text(raw.price_info)
        theme_hint = _infer_theme_hint(raw, title, description)

        candidate = NormalizedEvent(
            event_id="",
            source=raw.source,
            title=title,
            venue=venue,
            raw_date_text=raw_date_text,
            start_local=start_local,
            end_local=end_local,
            category_slug=raw.category_slug,
            theme_hint=theme_hint,
            description=description,
            price_info=price_info,
            event_link=(raw.event_link or "").strip(),
            buy_tickets=(raw.buy_tickets or "").strip(),
        )

        date_key = start_local.date()
        norm_title = _norm_tokens(title)
        event_key = (norm_title, date_key)
        url_keys = [
            (url, date_key) for url in dict.fromkeys(
                _normalize_url_key(link) for link in (candidate.event_link, candidate.buy_tickets)
            ) if url
        ]
        matched_idx = next((
            idx for key in url_keys for idx in url_index.get(key, [])
            if (not has_time or idx in untimed_sessions or deduped[idx].start_local == start_local)
            # A single Telegram post can announce several distinct community events.
            and (
                not (is_community and deduped[idx].source == "community")
                or norm_title == _norm_tokens(deduped[idx].title)
            )
        ), None)

        if matched_idx is None:
            norm_venue = _norm_tokens(venue)
            matched_idx = next((
                idx for idx in fuzzy_index.get(event_key, [])
                if (not has_time or idx in untimed_sessions or deduped[idx].start_local == start_local)
                and _venues_match(norm_venue, _norm_tokens(deduped[idx].venue))
            ), None)

        if matched_idx is None:
            matched_idx = len(deduped)
            deduped.append(candidate)
            fuzzy_index.setdefault(event_key, []).append(matched_idx)
            if not has_time:
                untimed_sessions.add(matched_idx)
        else:
            _merge_event_into(deduped[matched_idx], candidate)
            if raw.is_community:
                deduped[matched_idx].theme_hint = "community"
            if has_time:
                untimed_sessions.discard(matched_idx)
            deduped_count += 1

        for key in url_keys:
            bucket = url_index.setdefault(key, [])
            if matched_idx not in bucket:
                bucket.append(matched_idx)

    deduped.sort(key=lambda e: (e.start_local, e.title.lower()))

    index_map: Dict[str, NormalizedEvent] = {}
    for idx, ev in enumerate(deduped, start=1):
        ev.event_id = f"E{idx}"
        index_map[ev.event_id] = ev

    formatted_block = _build_formatted_block(deduped, holidays, window_start, window_end)

    return PreparedEventsBatch(
        events=deduped,
        index_map=index_map,
        holidays=holidays,
        window_start_local=window_start,
        window_end_local=window_end,
        timezone_name=timezone_name,
        formatted_block=formatted_block,
        total_raw=total_raw,
        dropped_undated=dropped_undated,
        dropped_out_of_window=dropped_out_of_window,
        dropped_category=dropped_category,
        deduped_count=deduped_count,
        first_day_start_time=first_day_start_time,
    )
