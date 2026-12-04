"""Read the public event calendar used by Telegram's @diaspora_uy_bot."""

import asyncio
from datetime import date, datetime, time, timedelta, timezone
import re

import aiohttp

from src.events_prep import compute_events_window
from src.events_sources import RawEvent, SourceFetchResult
from src.uruguay_api import sanitize_event_url

_EVENTS_QUERY_URL = (
    "https://firestore.googleapis.com/v1/projects/c8jcoboduqrri57fc7r6ekj0h6r3lg"
    "/databases/(default)/documents:runQuery"
)
_EVENT_FIELDS = (
    "title", "description", "category", "dateTime", "endDateTime", "isCancelled",
    "location.name", "city", "pricing.text", "pricing.isFree", "pricing.price", "ticketLink",
)
_DOCUMENT_ID = re.compile(r"[A-Za-z0-9_-]+")


def _published_events_query(start: datetime, end: datetime, *, community: bool) -> dict:
    filters = [
        ("country", "EQUAL", {"stringValue": "uy"}),
        ("isPublished", "EQUAL", {"booleanValue": True}),
        ("dateTime", "GREATER_THAN_OR_EQUAL", {"timestampValue": start.isoformat()}),
        ("dateTime", "LESS_THAN", {"timestampValue": end.isoformat()}),
    ]
    if community:
        # Cerca's community feed selects user listings, including workshops and sports.
        filters.append(("source", "EQUAL", {"stringValue": "user"}))
    field_paths = ("dateTime",) if community else _EVENT_FIELDS
    query_filters = [
        {"fieldFilter": {"field": {"fieldPath": field}, "op": op, "value": value}}
        for field, op, value in filters
    ]
    return {"structuredQuery": {
        "from": [{"collectionId": "events"}],
        "select": {"fields": [{"fieldPath": field} for field in field_paths]},
        "where": {"compositeFilter": {"op": "AND", "filters": query_filters}},
        "orderBy": [{"field": {"fieldPath": "dateTime"}, "direction": "ASCENDING"}],
    }}


async def _run_query(session: aiohttp.ClientSession, query: dict) -> dict[str, dict]:
    async with session.post(_EVENTS_QUERY_URL, json=query) as response:
        response.raise_for_status()
        rows = await response.json()

    if not isinstance(rows, list) or any(not isinstance(row, dict) or "error" in row for row in rows):
        raise ValueError("Cerca вернула некорректный ответ афиши")
    documents = {}
    for row in rows:
        document = row.get("document")
        if not isinstance(document, dict):
            continue
        document_id = str(document.get("name", "")).rsplit("/", 1)[-1]
        fields = document.get("fields")
        if _DOCUMENT_ID.fullmatch(document_id) and isinstance(fields, dict):
            documents[document_id] = fields
    return documents


def _text(fields: dict, name: str, kind: str = "stringValue") -> str:
    value = fields.get(name, {}).get(kind)
    return value.strip() if isinstance(value, str) else ""


def _map_fields(fields: dict, name: str) -> dict:
    return fields.get(name, {}).get("mapValue", {}).get("fields", {})


def _parse_event(document_id: str, fields: dict, *, is_community: bool) -> RawEvent | None:
    title = _text(fields, "title")
    start = _text(fields, "dateTime", "timestampValue")
    if not title or not start or fields.get("isCancelled", {}).get("booleanValue") is True:
        return None

    pricing = _map_fields(fields, "pricing")
    price_info = _text(pricing, "text")
    if not price_info and pricing.get("isFree", {}).get("booleanValue") is True:
        price_info = "Бесплатно"
    price = pricing.get("price", {})
    amount = price.get("integerValue") or price.get("doubleValue")
    if not price_info and amount:
        price_info = str(amount)

    return RawEvent(
        source=CercaEventsProvider.source_id,
        title=title,
        # The public share page links to the same event in @diaspora_uy_bot.
        event_link=f"https://cerca.media/s/event_{document_id}",
        buy_tickets=sanitize_event_url(_text(fields, "ticketLink")),
        venue=_text(_map_fields(fields, "location"), "name") or _text(fields, "city"),
        # These are Firestore timestamps, including when the UTC clock reads midnight.
        start_iso=start.replace("Z", "+00:00"),
        end_iso=_text(fields, "endDateTime", "timestampValue").replace("Z", "+00:00") or None,
        category_slug=_text(fields, "category"),
        description=_text(fields, "description"),
        price_info=price_info,
        is_community=is_community,
    )


class CercaEventsProvider:
    source_id = "cerca"
    display_name = "Cerca (@diaspora_uy_bot)"
    requires_uruguay_api_warmup = False

    def __init__(self, *, window: tuple[date, date] | None = None) -> None:
        self.window = window

    async def fetch(self, *, lookahead_days: int, now_local: datetime) -> SourceFetchResult:
        first, last = self.window or compute_events_window(now_local, lookahead_days)
        start = datetime.combine(first, time.min, tzinfo=now_local.tzinfo).astimezone(timezone.utc)
        end = datetime.combine(last + timedelta(days=1), time.min, tzinfo=now_local.tzinfo).astimezone(timezone.utc)
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as session:
            documents, community = await asyncio.gather(
                _run_query(session, _published_events_query(start, end, community=False)),
                _run_query(session, _published_events_query(start, end, community=True)),
            )

        result = SourceFetchResult(source_id=self.source_id, display_name=self.display_name)
        for document_id, fields in documents.items():
            event = _parse_event(document_id, fields, is_community=document_id in community)
            if event is not None:
                result.events.append(event)
        return result
