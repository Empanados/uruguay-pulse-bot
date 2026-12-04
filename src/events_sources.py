from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Awaitable, Callable, Dict, List, Optional, Protocol, Sequence, runtime_checkable


@dataclass
class RawEvent:
    """Raw event record returned by an EventSourceProvider before normalization."""

    source: str
    title: str
    event_link: str = ""
    buy_tickets: str = ""
    venue: str = ""
    raw_date_text: str = ""
    start_iso: Optional[str] = None
    end_iso: Optional[str] = None
    date_local_hint: Optional[date] = None
    category_slug: str = ""
    description: str = ""
    price_info: str = ""
    is_community: bool = False


@dataclass
class SourceFetchResult:
    """Result of fetching events from a single EventSourceProvider."""

    source_id: str
    display_name: str = ""
    events: List[RawEvent] = field(default_factory=list)
    ok: bool = True
    error: Optional[str] = None
    warnings: List[str] = field(default_factory=list)
    latency_ms: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    model_used: str = ""


@dataclass
class AggregatedFetchResult:
    """Combined fetch result across all enabled event source providers."""

    events: List[RawEvent] = field(default_factory=list)
    source_results: List[SourceFetchResult] = field(default_factory=list)
    holidays_raw: List[str] = field(default_factory=list)
    holidays_ok: bool = False
    warnings: List[str] = field(default_factory=list)
    errors: List[str] = field(default_factory=list)
    input_tokens: int = 0
    output_tokens: int = 0

    @property
    def any_source_ok(self) -> bool:
        return any(result.ok for result in self.source_results)

    @property
    def all_sources_failed(self) -> bool:
        return bool(self.source_results) and not self.any_source_ok


@runtime_checkable
class EventSourceProvider(Protocol):
    """Protocol implemented by all modular event source providers."""

    source_id: str
    display_name: str
    requires_uruguay_api_warmup: bool

    async def fetch(self, *, lookahead_days: int, now_local: datetime) -> SourceFetchResult: ...


class EventSourceRegistry:
    """Registry that coordinates parallel fetching across enabled event providers."""

    def __init__(self) -> None:
        self._providers: Dict[str, EventSourceProvider] = {}

    def register(self, provider: EventSourceProvider) -> None:
        self._providers[provider.source_id] = provider

    def list_providers(self) -> List[EventSourceProvider]:
        return list(self._providers.values())

    def get(self, source_id: str) -> Optional[EventSourceProvider]:
        return self._providers.get(source_id)

    async def fetch_enabled(
        self,
        enabled_ids: Sequence[str],
        *,
        lookahead_days: int,
        now_local: datetime,
        warmup_fn: Optional[Callable[[], Awaitable[Sequence[str]]]] = None,
    ) -> AggregatedFetchResult:
        warnings: List[str] = []
        errors: List[str] = []
        active_providers: List[EventSourceProvider] = []
        seen_ids: set[str] = set()

        for source_id in enabled_ids:
            if source_id in seen_ids:
                continue
            seen_ids.add(source_id)
            provider = self._providers.get(source_id)
            if provider is None:
                warnings.append(f"Unknown event source '{source_id}' skipped")
                continue
            active_providers.append(provider)

        holidays_raw: List[str] = []
        holidays_ok = False
        if warmup_fn is not None and any(p.requires_uruguay_api_warmup for p in active_providers):
            try:
                holidays_raw = [str(item) for item in await warmup_fn()]
                holidays_ok = True
            except Exception as exc:
                warnings.append(f"UruguayAPI warmup/holidays failed: {exc}")

        if not active_providers:
            return AggregatedFetchResult(
                events=[],
                source_results=[],
                holidays_raw=holidays_raw,
                holidays_ok=holidays_ok,
                warnings=warnings,
                errors=errors,
            )

        raw_results = await asyncio.gather(
            *(provider.fetch(lookahead_days=lookahead_days, now_local=now_local) for provider in active_providers),
            return_exceptions=True,
        )

        events: List[RawEvent] = []
        source_results: List[SourceFetchResult] = []

        for provider, outcome in zip(active_providers, raw_results):
            if isinstance(outcome, BaseException):
                err_text = str(outcome) or type(outcome).__name__
                result = SourceFetchResult(
                    source_id=provider.source_id,
                    display_name=provider.display_name,
                    events=[],
                    ok=False,
                    error=err_text,
                )
                source_results.append(result)
                msg = f"{provider.source_id}: {err_text}"
                errors.append(msg)
                warnings.append(msg)
                continue

            if not outcome.display_name:
                outcome.display_name = provider.display_name
            source_results.append(outcome)
            warnings.extend(outcome.warnings)
            if outcome.ok:
                events.extend(outcome.events)
            else:
                err_text = outcome.error or "unknown error"
                msg = f"{outcome.source_id}: {err_text}"
                errors.append(msg)
                warnings.append(msg)

        return AggregatedFetchResult(
            events=events,
            source_results=source_results,
            holidays_raw=holidays_raw,
            holidays_ok=holidays_ok,
            warnings=warnings,
            errors=errors,
            input_tokens=sum(result.input_tokens for result in source_results),
            output_tokens=sum(result.output_tokens for result in source_results),
        )
