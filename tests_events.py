import asyncio
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent))

import bot
from src.bot_views import (
    _format_events_status_short,
    build_events_categories_view,
    build_events_panel_view,
    build_events_sources_view,
)
from src.config import BotConfig
from src.cerca_events import CercaEventsProvider
from src.chat_downloader import load_chat_archive, save_chat_archive_atomic, serialize_message
from src.chat_store import ChatListStore
from src.community_events import CommunityEventsProvider, _Candidate, _clock_times, _date_anchors, _verify_event
from src.digest_llm import GeminiDigestClient
from src.digest_store import DigestSettings, DigestStore
from src.events_llm import generate_events_digest
from src.events_prep import (
    HolidayNotice,
    NormalizedEvent,
    PreparedEventsBatch,
    compute_events_window,
    prepare_events_batch,
    resolve_window_holidays,
)
from src.events_render import (
    TELEGRAM_MAX_EVENTS_POST_LEN,
    build_google_maps_url,
    render_events_messages,
    verify_events_groups,
    verify_events_items,
)
from src.events_scheduler import (
    build_events_slot_key,
    build_weekend_slot_key,
    compute_next_events_run,
    compute_next_weekend_run,
    get_due_events_slot,
    get_due_weekend_slot,
    run_events_scheduler_tick,
    run_weekend_scheduler_tick,
)
from src.events_sources import AggregatedFetchResult, EventSourceRegistry, RawEvent, SourceFetchResult
from src.events_store import (
    ALL_EVENT_SOURCES,
    ALL_MONTEVIDEO_CATEGORIES,
    DEFAULT_EVENT_CATEGORIES,
    EventsSettings,
    EventsStore,
    parse_lookahead_days,
    parse_run_time,
)
from src.uruguay_api import (
    UruguayApiClient,
    UruguayApiError,
    _select_uruguay_api_period,
    build_uruguay_source_registry,
    parse_spanish_date_text,
    sanitize_event_url,
)


class _FakeBot:
    def __init__(self) -> None:
        self.sent: list[dict] = []

    async def send_message(self, chat_id: int, text: str, **kwargs) -> SimpleNamespace:
        self.sent.append({"chat_id": chat_id, "text": text, **kwargs})
        return SimpleNamespace(message_id=len(self.sent))


class TestCercaEvents(unittest.IsolatedAsyncioTestCase):
    async def test_feed_keeps_community_and_general_cards_separate(self) -> None:
        now = datetime(2026, 12, 4, 12, tzinfo=ZoneInfo("America/Montevideo"))
        friday, sunday = date(2026, 12, 4), date(2026, 12, 6)
        shared_fields = {
            "dateTime": {"timestampValue": "2026-12-05T00:00:00Z"},
            "category": {"stringValue": "concert"},
        }
        documents = {
            "meetup": {**shared_fields, "title": {"stringValue": "Встреча участников"}},
            "concert": {**shared_fields, "title": {"stringValue": "Городской концерт"}},
            "cancelled": {
                **shared_fields, "title": {"stringValue": "Отменённый концерт"},
                "isCancelled": {"booleanValue": True},
            },
        }

        async def query(_session, request):
            filters = {
                entry["fieldFilter"]["field"]["fieldPath"]: entry["fieldFilter"]["value"]
                for entry in request["structuredQuery"]["where"]["compositeFilter"]["filters"]
                if entry["fieldFilter"]["op"] == "EQUAL"
            }
            self.assertEqual(filters["country"], {"stringValue": "uy"})
            self.assertEqual(filters["isPublished"], {"booleanValue": True})
            if "source" in filters:
                self.assertEqual(filters["source"], {"stringValue": "user"})
                return {"meetup": shared_fields}
            return documents

        with patch("src.cerca_events._run_query", side_effect=query):
            result = await CercaEventsProvider(window=(friday, sunday)).fetch(lookahead_days=3, now_local=now)

        self.assertEqual([(ev.title, ev.is_community) for ev in result.events], [
            ("Встреча участников", True), ("Городской концерт", False),
        ])
        batch = prepare_events_batch(
            result.events, [], now_utc=now, lookahead_days=3, window_start_override=friday,
            first_day_start_time=bot.WEEKEND_FRIDAY_START_TIME,
        )
        meetup, concert = batch.events
        sections, dropped = verify_events_items([
            {"event_ids": [meetup.event_id], "title": meetup.title, "topic": "music_party"},
            {"event_ids": [concert.event_id], "title": concert.title, "topic": "community"},
            {"event_ids": [meetup.event_id, concert.event_id], "title": "Смешанная карточка"},
        ], batch)
        self.assertEqual(dropped, 1)
        self.assertEqual(sections["2026-12-04"][0].title, concert.title)
        self.assertEqual(sections["community"][0].date_label, "Пт 4 дек, 21:00")
        self.assertEqual(sections["community"][0].primary_url, "https://cerca.media/s/event_meetup")


class TestEventsStoreAndConfig(unittest.TestCase):
    def test_defaults_and_config_env(self) -> None:
        settings = EventsSettings()
        self.assertFalse(settings.enabled)
        self.assertEqual(settings.weekday, 6)
        self.assertEqual(settings.run_time, "12:00")
        self.assertEqual(settings.lookahead_days, 7)
        self.assertEqual(settings.max_messages, 1)
        self.assertEqual(tuple(settings.categories_filter), DEFAULT_EVENT_CATEGORIES)
        self.assertIn("deportes", settings.categories_filter)
        self.assertNotIn("institucional", settings.categories_filter)
        self.assertEqual(len(settings.categories_filter), 10)
        self.assertEqual(tuple(settings.enabled_sources), ALL_EVENT_SOURCES)
        self.assertEqual(len(settings.enabled_sources), 8)

        with tempfile.TemporaryDirectory() as tmp:
            env = {
                "TELEGRAM_BOT_TOKEN": "123:abc",
                "STORAGE_DIR": tmp,
                "URUGUAY_API_BASE_URL": "https://example.test",
                "URUGUAY_API_TIMEOUT": "999",
                "URUGUAY_API_MAX_RETRIES": "99",
                "URUGUAY_API_REDTICKETS_DETAILS": "true",
                "COMMUNITY_EVENTS_LOOKBACK_DAYS": "99",
            }
            with patch.dict(os.environ, env, clear=False):
                cfg = BotConfig.from_env()
                self.assertEqual(cfg.EVENTS_CONFIG_PATH, Path(tmp) / "events_settings.json")
                self.assertEqual(cfg.URUGUAY_API_BASE_URL, "https://example.test")
                self.assertEqual(cfg.URUGUAY_API_TIMEOUT, 120.0)
                self.assertEqual(cfg.URUGUAY_API_MAX_RETRIES, 5)
                self.assertTrue(cfg.URUGUAY_API_REDTICKETS_DETAILS)
                self.assertEqual(cfg.COMMUNITY_EVENTS_LOOKBACK_DAYS, 7)
                with patch.dict(os.environ, {"COMMUNITY_EVENTS_LOOKBACK_DAYS": "0"}):
                    self.assertEqual(BotConfig.from_env().COMMUNITY_EVENTS_LOOKBACK_DAYS, 1)
                with patch.dict(os.environ, {"COMMUNITY_EVENTS_LOOKBACK_DAYS": ""}):
                    self.assertEqual(BotConfig.from_env().COMMUNITY_EVENTS_LOOKBACK_DAYS, 7)
                cfg.EVENTS_CONFIG_PATH.write_text("{}", encoding="utf-8")
                os.chmod(cfg.EVENTS_CONFIG_PATH, 0o644)
                cfg.ensure_dirs()
                mode = stat.S_IMODE(cfg.EVENTS_CONFIG_PATH.stat().st_mode)
                self.assertEqual(mode, 0o600)

    def test_community_migration_runs_once_and_preserves_admin_choice(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "events_settings.json"
            store = EventsStore(path)
            self.assertTrue(store.load().community_source_migrated)
            self.assertIn("community", store.load().enabled_sources)
            wake = asyncio.Event()
            store.attach_wake_event(wake)

            path.write_text(json.dumps({"enabled_sources": ["sodre", "montevideo"], "total_runs": 4}))
            migrated = store.load()
            self.assertEqual(migrated.enabled_sources, ["montevideo", "sodre", "community", "cerca"])
            self.assertEqual(migrated.total_runs, 4)
            self.assertTrue(json.loads(path.read_text())["community_source_migrated"])
            self.assertTrue(json.loads(path.read_text())["cerca_source_migrated"])
            self.assertFalse(wake.is_set())

            store.update(enabled_sources=["sodre"])
            self.assertEqual(EventsStore(path).load().enabled_sources, ["sodre"])

            path.write_text(json.dumps({"enabled_sources": ["sodre"], "community_source_migrated": True}))
            self.assertEqual(EventsStore(path).load().enabled_sources, ["sodre", "cerca"])

    def test_persistence_permissions_corrupt_backup_and_wake_event(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "events_settings.json"
            store = EventsStore(path)
            wake = asyncio.Event()
            store.attach_wake_event(wake)

            s1 = store.update(
                weekday=4,
                run_time="19:30",
                lookahead_days=10,
                max_messages=2,
                now_utc=datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc),
            )
            self.assertTrue(wake.is_set())
            self.assertEqual(s1.weekday, 6)
            self.assertEqual(s1.run_time, "12:00")
            self.assertEqual(s1.lookahead_days, 7)
            self.assertEqual(s1.weekend_weekday, 4)
            self.assertEqual(s1.weekend_run_time, "12:00")
            self.assertEqual(s1.weekend_lookahead_days, 2)
            self.assertEqual(s1.max_messages, 2)
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)

            store.mark_slot_started("weekly_6_20:00_2026-11-22")
            reloaded = EventsStore(path).load()
            self.assertEqual(reloaded.last_slot_key, "weekly_6_20:00_2026-11-22")

            # Changing timezone_name resets last_slot_key and fires wake_event
            wake.clear()
            updated = store.update(
                timezone_name="UTC",
                now_utc=datetime(2026, 11, 21, 12, 0, tzinfo=timezone.utc),
            )
            self.assertIsNone(updated.last_slot_key)
            self.assertTrue(wake.is_set())

            # Legacy/custom schedule fields on disk are always pinned to hardcoded schedule
            path.write_text(
                json.dumps(
                    {
                        "enabled": True,
                        "weekday": 2,
                        "run_time": "10:00",
                        "lookahead_days": 14,
                        "weekend_enabled": True,
                        "weekend_weekday": 3,
                        "weekend_run_time": "18:00",
                        "weekend_lookahead_days": 5,
                    }
                ),
                encoding="utf-8",
            )
            pinned = EventsStore(path).load()
            self.assertTrue(pinned.enabled)
            self.assertTrue(pinned.weekend_enabled)
            self.assertEqual(pinned.weekday, 6)
            self.assertEqual(pinned.run_time, "12:00")
            self.assertEqual(pinned.lookahead_days, 7)
            self.assertEqual(pinned.weekend_weekday, 4)
            self.assertEqual(pinned.weekend_run_time, "12:00")
            self.assertEqual(pinned.weekend_lookahead_days, 2)

            # Corrupt JSON creates .corrupt.<ts> backup and returns defaults
            path.write_text("{broken json", encoding="utf-8")
            fresh_store = EventsStore(path)
            recovered = fresh_store.load()
            self.assertFalse(recovered.enabled)
            backups = list(Path(tmp).glob("events_settings.json.corrupt.*"))
            self.assertEqual(len(backups), 1)

    def test_parsers_validation(self) -> None:
        self.assertEqual(parse_run_time("20"), "20:00")
        self.assertEqual(parse_run_time("9:30"), "09:30")
        self.assertEqual(parse_run_time("24:00"), "00:00")
        for bad_t in ("", "25:00", "12:60", "abc"):
            with self.assertRaises(ValueError):
                parse_run_time(bad_t)

        self.assertEqual(parse_lookahead_days("7"), 7)
        self.assertEqual(parse_lookahead_days("14 дн"), 14)
        for bad_d in ("0", "31", "-5", "abc"):
            with self.assertRaises(ValueError):
                parse_lookahead_days(bad_d)


class TestEventsScheduler(unittest.IsolatedAsyncioTestCase):
    async def test_due_slot_misfire_grace_and_guards(self) -> None:
        tz = ZoneInfo("America/Montevideo")
        settings = EventsSettings(enabled=True, weekday=6, run_time="12:00", timezone="America/Montevideo")

        # Exact match: Sun 2026-11-29 12:00 -03:00
        sun_noon = datetime(2026, 11, 29, 12, 0, tzinfo=tz).astimezone(timezone.utc)
        self.assertIsNone(get_due_events_slot(settings, now_utc=sun_noon - timedelta(minutes=1)))
        due = get_due_events_slot(settings, now_utc=sun_noon)
        self.assertIsNotNone(due)
        self.assertEqual(due[0], "weekly_6_12:00_2026-11-29")

        # Within 12h misfire grace: Sun 22:00 (10h after Sun 12:00)
        sun_22 = datetime(2026, 11, 29, 22, 0, tzinfo=tz).astimezone(timezone.utc)
        due_catchup = get_due_events_slot(settings, now_utc=sun_22)
        self.assertIsNotNone(due_catchup)
        self.assertEqual(due_catchup[0], "weekly_6_12:00_2026-11-29")

        # Past 12h misfire grace: Mon 01:00 (13h after Sun 12:00)
        mon_01 = datetime(2026, 11, 30, 1, 0, tzinfo=tz).astimezone(timezone.utc)
        self.assertIsNone(get_due_events_slot(settings, now_utc=mon_01))
        nxt = compute_next_events_run(settings, now_utc=mon_01)
        self.assertEqual(nxt, datetime(2026, 12, 6, 12, 0, tzinfo=tz))

        # No firing when updated_at > slot_utc
        reconfigured = EventsSettings(
            enabled=True,
            weekday=6,
            run_time="12:00",
            timezone="America/Montevideo",
            updated_at=(sun_noon + timedelta(minutes=5)).isoformat(),
        )
        self.assertIsNone(get_due_events_slot(reconfigured, now_utc=sun_22))

        # No duplicate fire when last_slot_key matches
        already_ran = EventsSettings(
            enabled=True,
            weekday=6,
            run_time="12:00",
            timezone="America/Montevideo",
            last_slot_key=build_events_slot_key(6, "12:00", date(2026, 11, 29)),
        )
        self.assertIsNone(get_due_events_slot(already_ran, now_utc=sun_22))
        already_ran.last_slot_key = build_events_slot_key(6, "20:00", date(2026, 11, 29))
        self.assertIsNone(get_due_events_slot(already_ran, now_utc=sun_22))

    async def test_scheduler_tick_skips_when_can_run_false(self) -> None:
        tz = ZoneInfo("America/Montevideo")
        sun_noon = datetime(2026, 11, 29, 12, 0, tzinfo=tz).astimezone(timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            store = EventsStore(Path(tmp) / "events.json")
            store.save(EventsSettings(enabled=True, weekday=6, run_time="12:00"))
            called = False

            async def _run_cb(slot_key: str):
                nonlocal called
                called = True
                return "ok", "done"

            ran = await run_events_scheduler_tick(
                store,
                _run_cb,
                can_run=lambda: False,
                now_utc=sun_noon,
            )
            self.assertFalse(ran)
            self.assertFalse(called)
            self.assertIsNone(store.load().last_slot_key)

            ran2 = await run_events_scheduler_tick(
                store,
                _run_cb,
                can_run=lambda: True,
                now_utc=sun_noon,
            )
            self.assertTrue(ran2)
            self.assertTrue(called)
            self.assertEqual(store.load().last_slot_key, "weekly_6_12:00_2026-11-29")

    async def test_default_disabled_does_not_trigger_scheduler(self) -> None:
        tz = ZoneInfo("America/Montevideo")
        sun_noon = datetime(2026, 11, 29, 12, 0, tzinfo=tz).astimezone(timezone.utc)
        default_settings = EventsSettings(weekday=6, run_time="12:00", timezone="America/Montevideo")
        self.assertFalse(default_settings.enabled)
        self.assertIsNone(get_due_events_slot(default_settings, now_utc=sun_noon))

        with tempfile.TemporaryDirectory() as tmp:
            store = EventsStore(Path(tmp) / "events.json")
            self.assertFalse(store.load().enabled)
            called = False

            async def _run_cb(slot_key: str):
                nonlocal called
                called = True
                return "ok", "done"

            ran = await run_events_scheduler_tick(
                store,
                _run_cb,
                can_run=lambda: True,
                now_utc=sun_noon,
            )
            self.assertFalse(ran)
            self.assertFalse(called)
            self.assertIsNone(store.load().last_slot_key)


class TestUruguayApiAndRegistry(unittest.IsolatedAsyncioTestCase):
    async def test_get_json_respects_max_concurrency(self) -> None:
        in_flight = 0
        max_in_flight = 0

        async def slow_req(path: str, params: dict) -> tuple[int, str]:
            nonlocal in_flight, max_in_flight
            in_flight += 1
            max_in_flight = max(max_in_flight, in_flight)
            try:
                await asyncio.sleep(0.01)
                return 200, json.dumps({"path": path})
            finally:
                in_flight -= 1

        client = UruguayApiClient(request_fn=slow_req, max_concurrency=2)
        results = await asyncio.gather(
            *[client.get_json(f"/api/v1/events/ep{i}") for i in range(6)]
        )
        self.assertEqual(len(results), 6)
        self.assertEqual(max_in_flight, 2)

    async def test_retries_and_warmup_and_degradation(self) -> None:
        attempts = {"holidays": 0}

        async def retry_req(path: str, params: dict) -> tuple[int, str]:
            attempts["holidays"] += 1
            if attempts["holidays"] == 1:
                return 503, "busy"
            if attempts["holidays"] == 2:
                raise asyncio.TimeoutError("cold start")
            return 200, json.dumps(["Año Nuevo:\u00a01 de enero"])

        client = UruguayApiClient(request_fn=retry_req, max_retries=2)
        holidays = await client.fetch_holidays()
        self.assertEqual(attempts["holidays"], 3)
        self.assertEqual(holidays, ["Año Nuevo:\u00a01 de enero"])

        # Registry: warmup called once, partial failure degrades gracefully
        warmup_calls = 0

        async def warmup() -> list[str]:
            nonlocal warmup_calls
            warmup_calls += 1
            return ["Año Nuevo:\u00a01 de enero"]

        class _OkProvider:
            source_id = "ok_src"
            display_name = "OK"
            requires_uruguay_api_warmup = True

            async def fetch(self, *, lookahead_days: int, now_local: datetime) -> SourceFetchResult:
                return SourceFetchResult(
                    source_id=self.source_id,
                    events=[RawEvent(source=self.source_id, title="Concert", date_local_hint=date(2026, 12, 1))],
                    ok=True,
                )

        class _FailProvider:
            source_id = "bad_src"
            display_name = "BAD"
            requires_uruguay_api_warmup = True

            async def fetch(self, *, lookahead_days: int, now_local: datetime) -> SourceFetchResult:
                raise RuntimeError("boom")

        reg = EventSourceRegistry()
        reg.register(_OkProvider())
        reg.register(_FailProvider())
        now_local = datetime(2026, 11, 29, 20, 0, tzinfo=ZoneInfo("America/Montevideo"))
        agg = await reg.fetch_enabled(["ok_src", "bad_src"], lookahead_days=7, now_local=now_local, warmup_fn=warmup)
        self.assertEqual(warmup_calls, 1)
        self.assertTrue(agg.any_source_ok)
        self.assertFalse(agg.all_sources_failed)
        self.assertEqual(len(agg.events), 1)
        self.assertEqual(len(agg.errors), 1)

        reg_all_fail = EventSourceRegistry()
        reg_all_fail.register(_FailProvider())
        agg_fail = await reg_all_fail.fetch_enabled(["bad_src"], lookahead_days=7, now_local=now_local)
        self.assertTrue(agg_fail.all_sources_failed)
        self.assertFalse(agg_fail.any_source_ok)

    async def test_all_6_uruguay_adapters_and_redtickets_fallback(self) -> None:
        tz = ZoneInfo("America/Montevideo")
        sun_evening = datetime(2026, 11, 29, 20, 0, tzinfo=tz)
        calls: list[tuple[str, dict]] = []

        async def mock_req(path: str, params: dict) -> tuple[int, str]:
            calls.append((path, dict(params)))
            if path == "/api/v1/events/montevideo":
                return 200, json.dumps({
                    "musica": [{"title": "Jazz Night", "start_date": "2026-12-01T21:00:00-03:00", "event_link": "https://montevideo.gub.uy/jazz"}],
                    "deportes": [{"title": "Karate", "start_date": None, "end_date": None}],
                })
            if path == "/api/v1/events/redtickets":
                if params.get("details") == "true":
                    return 500, "upstream bug"
                return 200, json.dumps({
                    "2026-12-06": [{"title": "Sunday Show", "event_link": "https://redtickets.uy/sun", "venue": "Sala"}]
                })
            if path == "/api/v1/events/tickantel":
                return 200, json.dumps([
                    {
                        "title": "Buitres",
                        "start_date": "2026-12-02T20:00:00-03:00",
                        "event_link": "https://tickantel.com.uy/inicio/https://tickantel.com.uy/ng/espectaculo/4002",
                        "price_low": 600,
                        "price_high": 1200,
                        "price_currency": "$",
                    }
                ])
            if path == "/api/v1/events/teatro_solis":
                return 200, json.dumps([
                    {"title": "Cascanueces", "start_date": "2026-12-03T20:00:00-03:00", "venue": "Sala Principal", "event_link": "https://teatrosolis.org.uy/1"}
                ])
            if path == "/api/v1/events/antel_arena":
                return 200, json.dumps([
                    {"title": "Diego Torres", "date": "03 de dic de 2026", "time": "21:00", "event_link": "https://antelarena.com.uy/dt"}
                ])
            if path == "/api/v1/events/sodre":
                return 200, json.dumps([
                    {"title": "Gala &amp; Ballet", "start": "2026-12-04T20:00:00", "end": "2026-12-04T22:00:00", "description": "Con &quot;orquesta&quot;", "event_link": "https://sodre.gub.uy/gala"}
                ])
            return 404, "not found"

        client = UruguayApiClient(request_fn=mock_req)
        reg = build_uruguay_source_registry(client, redtickets_details=True)
        agg = await reg.fetch_enabled(
            ["montevideo", "redtickets", "tickantel", "teatro_solis", "antel_arena", "sodre"],
            lookahead_days=7,
            now_local=sun_evening,
        )
        self.assertTrue(agg.any_source_ok)
        self.assertFalse(agg.all_sources_failed)
        self.assertTrue(any("details=true failed" in w for w in agg.warnings))

        for path, params in calls:
            if path in ("/api/v1/events/redtickets", "/api/v1/events/tickantel", "/api/v1/events/teatro_solis", "/api/v1/events/sodre"):
                self.assertEqual(params.get("period"), "monthly")
                self.assertNotIn("date", params)

        by_src = {e.source: e for e in agg.events if e.title != "Karate"}
        self.assertEqual(by_src["redtickets"].date_local_hint, date(2026, 12, 6))
        self.assertEqual(by_src["tickantel"].event_link, "https://tickantel.com.uy/ng/espectaculo/4002")
        self.assertEqual(by_src["tickantel"].price_info, "$ 600–1200")
        self.assertEqual(by_src["teatro_solis"].venue, "Teatro Solís — Sala Principal")
        self.assertEqual(by_src["antel_arena"].venue, "Antel Arena")
        self.assertEqual(by_src["antel_arena"].start_iso, "2026-12-03T21:00:00")
        self.assertEqual(by_src["sodre"].title, "Gala & Ballet")
        self.assertEqual(by_src["sodre"].description, 'Con "orquesta"')
        self.assertEqual(by_src["sodre"].venue, "Auditorio Nacional del Sodre")

        # Also test RedTickets list response shape and sanitize_event_url
        list_events, _ = await client.fetch_redtickets(lookahead_days=7, details=False)
        self.assertEqual(len(list_events), 1)
        self.assertEqual(
            sanitize_event_url("https://tickantel.com.uy/inicio/https://tickantel.com.uy/ng/x"),
            "https://tickantel.com.uy/ng/x",
        )
        self.assertEqual(parse_spanish_date_text("03 de dic de 2026", 2025), date(2026, 12, 3))


class TestEventsPrepAndHolidays(unittest.TestCase):
    def test_window_calculation(self) -> None:
        tz = ZoneInfo("America/Montevideo")
        # Saturday 14:28 -> Sun 29.11 .. Sat 05.12
        sat_daytime = datetime(2026, 11, 28, 14, 28, tzinfo=tz)
        self.assertEqual(
            compute_events_window(sat_daytime, 7),
            (date(2026, 11, 29), date(2026, 12, 5)),
        )
        # Sunday 12:00 -> Mon 30.11 .. Sun 06.12
        self.assertEqual(
            compute_events_window(datetime(2026, 11, 29, 12, 0, tzinfo=tz), 7),
            (date(2026, 11, 30), date(2026, 12, 6)),
        )
        # Monday 10:00 -> Tue 01.12 .. Mon 07.12
        self.assertEqual(
            compute_events_window(datetime(2026, 11, 30, 10, 0, tzinfo=tz), 7),
            (date(2026, 12, 1), date(2026, 12, 7)),
        )

        # Verify event on today (2026-11-28) is dropped while event on today+7 (2026-12-05) is kept
        sat_batch = prepare_events_batch(
            [
                RawEvent(
                    source="montevideo",
                    title="Hoy",
                    category_slug="musica",
                    start_iso="2026-11-28T20:00:00-03:00",
                    event_link="https://montevideo.gub.uy/hoy",
                ),
                RawEvent(
                    source="montevideo",
                    title="Próximo sábado",
                    category_slug="musica",
                    start_iso="2026-12-05T20:00:00-03:00",
                    event_link="https://montevideo.gub.uy/proximo-sabado",
                ),
            ],
            [],
            lookahead_days=7,
            now_utc=sat_daytime.astimezone(timezone.utc),
        )
        self.assertEqual(sat_batch.window_start_local, date(2026, 11, 29))
        self.assertEqual(sat_batch.window_end_local, date(2026, 12, 5))
        self.assertEqual(sat_batch.dropped_out_of_window, 1)
        self.assertEqual([e.title for e in sat_batch.events], ["Próximo sábado"])

        # UruguayAPI period selection
        self.assertEqual(_select_uruguay_api_period(7, now_local=sat_daytime), "monthly")
        self.assertEqual(_select_uruguay_api_period(6, now_local=sat_daytime), "weekly")
        self.assertEqual(_select_uruguay_api_period(7), "monthly")
        self.assertEqual(_select_uruguay_api_period(6), "weekly")

    def test_strict_dates_overlap_cleanup_and_dedup(self) -> None:
        tz = ZoneInfo("America/Montevideo")
        sun_evening_utc = datetime(2026, 11, 29, 20, 0, tzinfo=tz).astimezone(timezone.utc)
        raw_events = [
            # Undated workshop -> dropped
            RawEvent(source="montevideo", title="Gimnasia", category_slug="deportes"),
            # Past-only workshop -> dropped
            RawEvent(source="montevideo", title="Karate", category_slug="deportes", start_iso="2026-03-17T10:00:00-03:00"),
            # Dated deportes in window -> kept
            RawEvent(source="montevideo", title="Maratón Montevideo", category_slug="deportes", start_iso="2026-12-06T08:00:00-03:00", event_link="https://montevideo.gub.uy/maraton"),
            # Excluded category -> dropped
            RawEvent(source="montevideo", title="Acto Oficial", category_slug="institucional", start_iso="2026-12-01T10:00:00-03:00"),
            # Multi-day overlap + T00:00:00Z date-only heuristic + glued venue
            RawEvent(
                source="montevideo",
                title="Ciclo Cine",
                category_slug="audiovisual",
                start_iso="2026-11-25T00:00:00Z",
                end_iso="2026-11-30T00:00:00Z",
                venue="Espacio ModeloCádiz 3294",
                event_link="https://montevideo.gub.uy/cine/?utm_source=ig",
            ),
            # Exact URL dedup (trailing slash + utm_*)
            RawEvent(
                source="montevideo",
                title="Ciclo Cine",
                category_slug="paseos",
                start_iso="2026-11-25T00:00:00Z",
                end_iso="2026-11-30T00:00:00Z",
                event_link="https://montevideo.gub.uy/cine",
            ),
            # Cross-source (title, date, venue) dedup preferring event_link + richer description
            RawEvent(
                source="redtickets",
                title="Bandoneonas",
                date_local_hint=date(2026, 12, 2),
                venue="Teatro Solís",
                buy_tickets="https://redtickets.uy/bandoneonas",
                description="Concierto especial de tango y milonga en Montevideo.",
            ),
            RawEvent(
                source="teatro_solis",
                title="Bandoneonas",
                start_iso="2026-12-02T20:00:00-03:00",
                venue="Teatro Solís — Sala Zavala Muniz",
                event_link="https://teatrosolis.org.uy/bandoneonas",
            ),
        ]

        batch = prepare_events_batch(
            raw_events,
            [],
            lookahead_days=7,
            categories_filter=list(DEFAULT_EVENT_CATEGORIES),
            now_utc=sun_evening_utc,
        )
        self.assertEqual(batch.window_start_local, date(2026, 11, 30))
        self.assertEqual(batch.window_end_local, date(2026, 12, 6))
        self.assertEqual(batch.dropped_undated, 1)
        self.assertEqual(batch.dropped_out_of_window, 1)
        self.assertEqual(batch.dropped_category, 1)
        self.assertEqual(batch.deduped_count, 2)
        self.assertEqual(len(batch.events), 3)

        titles = [e.title for e in batch.events]
        self.assertEqual(titles, ["Ciclo Cine", "Bandoneonas", "Maratón Montevideo"])
        self.assertEqual(batch.events[0].venue, "Espacio Modelo, Cádiz 3294")
        self.assertEqual(batch.events[1].event_link, "https://teatrosolis.org.uy/bandoneonas")
        self.assertEqual(batch.events[1].buy_tickets, "https://redtickets.uy/bandoneonas")
        self.assertIn("tango", batch.events[1].description)
        self.assertEqual(batch.events[1].start_local.hour, 20)
        self.assertGreaterEqual(batch.events[1].end_local, batch.events[1].start_local)
        self.assertEqual(batch.events[2].theme_hint, "sports")

        # Reverse order (20:00 before 00:00) also preserves 20:00 and end_local >= start_local
        rev_batch = prepare_events_batch(
            [raw_events[7], raw_events[6]],
            [],
            lookahead_days=7,
            now_utc=sun_evening_utc,
        )
        self.assertEqual(len(rev_batch.events), 1)
        self.assertEqual(rev_batch.events[0].start_local.hour, 20)
        self.assertGreaterEqual(rev_batch.events[0].end_local, rev_batch.events[0].start_local)

    def test_holidays_computus_ley_16805_and_dec_jan(self) -> None:
        # Parses \xa0 Spanish strings + Ley 16.805 (2027-05-18 Tue -> Mon 2027-05-17)
        h_ley = resolve_window_holidays(
            ["Batalla de Las Piedras:\u00a018 de mayo"],
            date(2027, 5, 17),
            date(2027, 5, 23),
        )
        self.assertEqual(len(h_ley), 1)
        self.assertEqual(h_ley[0].date_local, date(2027, 5, 17))
        self.assertEqual(h_ley[0].shifted_from, date(2027, 5, 18))
        self.assertTrue(h_ley[0].is_long_weekend)

        # Computus 2026: Easter 2026-04-05 -> Carnaval 2026-02-16..17, Turismo 2026-03-30..04-05
        h_carn = resolve_window_holidays([], date(2026, 2, 16), date(2026, 2, 22))
        self.assertTrue(any(h.name_es == "Carnaval" and h.date_local == date(2026, 2, 16) and h.is_long_weekend for h in h_carn))

        h_tur = resolve_window_holidays([], date(2026, 3, 30), date(2026, 4, 5))
        self.assertTrue(any(h.name_es == "Semana del Turismo" and h.end_date_local == date(2026, 4, 5) for h in h_tur))

        # Dec->Jan boundary fallback when /holidays empty
        h_ny = resolve_window_holidays([], date(2026, 12, 28), date(2027, 1, 3))
        self.assertTrue(any(h.date_local == date(2027, 1, 1) for h in h_ny))


class TestEventsLlmAndRender(unittest.IsolatedAsyncioTestCase):
    async def test_generate_structured_json_fallback_and_events_llm(self) -> None:
        calls: list[str] = []

        async def mock_req(model: str, payload: dict) -> tuple[int, str]:
            calls.append(model)
            if len(calls) == 1:
                return 503, json.dumps({"error": {"message": "overloaded"}})
            body = {
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": json.dumps(
                                        {
                                            "items": [
                                                {
                                                    "event_ids": ["E1"],
                                                    "topic": "music_party",
                                                    "is_multiday": False,
                                                    "title": "Diego Torres",
                                                    "time_label": "21:00",
                                                    "venue": "Antel Arena",
                                                    "price_label": "$ 1500",
                                                    "summary": "Большой сольный концерт.",
                                                }
                                            ]
                                        }
                                    )
                                }
                            ]
                        }
                    }
                ],
                "usageMetadata": {"promptTokenCount": 120, "candidatesTokenCount": 45},
            }
            return 200, json.dumps(body)

        client = GeminiDigestClient(
            api_key="key1",
            primary_model="gemini-4-hydrogen",
            fallback_models=["gemini-3.5-flash-lite"],
            request_fn=mock_req,
        )
        tz = ZoneInfo("America/Montevideo")
        ev = NormalizedEvent(
            event_id="E1",
            source="antel_arena",
            title="Diego Torres",
            venue="Antel Arena",
            raw_date_text="03 de dic de 2026 21:00",
            start_local=datetime(2026, 12, 3, 21, 0, tzinfo=tz),
            end_local=datetime(2026, 12, 3, 21, 0, tzinfo=tz),
            category_slug="",
            theme_hint="music_party",
            description="Tour",
            price_info="$ 1500",
            event_link="https://antelarena.com.uy/dt",
        )
        batch = PreparedEventsBatch(
            events=[ev],
            index_map={"E1": ev},
            holidays=[],
            window_start_local=date(2026, 11, 30),
            window_end_local=date(2026, 12, 6),
            timezone_name="America/Montevideo",
            formatted_block="[E1] 2026-12-03 21:00 | Diego Torres",
            total_raw=1,
            dropped_undated=0,
            dropped_out_of_window=0,
            dropped_category=0,
            deduped_count=0,
        )
        res = await generate_events_digest(client, batch)
        self.assertEqual(len(calls), 2)
        self.assertEqual(res.model_used, "gemini-3.5-flash-lite")
        self.assertEqual(res.input_tokens, 120)
        self.assertEqual(res.output_tokens, 45)
        self.assertEqual(len(res.raw_items), 1)
        self.assertEqual(len(res.raw_groups), 1)

    def test_verify_and_render_cards_holidays_and_splitting(self) -> None:
        tz = ZoneInfo("America/Montevideo")
        e1 = NormalizedEvent(
            event_id="E1",
            source="teatro_solis",
            title="Later Show",
            venue="Teatro Solís",
            raw_date_text="",
            start_local=datetime(2026, 12, 5, 20, 0, tzinfo=tz),
            end_local=datetime(2026, 12, 5, 20, 0, tzinfo=tz),
            category_slug="",
            theme_hint="music_party",
            description="",
            price_info="",
            event_link="https://teatrosolis.org.uy/later",
            buy_tickets="https://tickantel.com.uy/later",
        )
        e2 = NormalizedEvent(
            event_id="E2",
            source="montevideo",
            title="Earlier Show 1",
            venue="Parque Mauá",
            raw_date_text="",
            start_local=datetime(2026, 12, 1, 20, 0, tzinfo=tz),
            end_local=datetime(2026, 12, 1, 20, 0, tzinfo=tz),
            category_slug="audiovisual",
            theme_hint="cinema_art",
            description="",
            price_info="",
            event_link="https://montevideo.gub.uy/cine1",
        )
        e3 = NormalizedEvent(
            event_id="E3",
            source="montevideo",
            title="Earlier Show 2",
            venue="Parque Mauá",
            raw_date_text="",
            start_local=datetime(2026, 12, 2, 20, 0, tzinfo=tz),
            end_local=datetime(2026, 12, 2, 20, 0, tzinfo=tz),
            category_slug="audiovisual",
            theme_hint="cinema_art",
            description="",
            price_info="",
            event_link="https://montevideo.gub.uy/cine2",
        )
        batch = PreparedEventsBatch(
            events=[e1, e2, e3],
            index_map={"E1": e1, "E2": e2, "E3": e3},
            holidays=[
                HolidayNotice(
                    date_local=date(2026, 12, 4),
                    end_date_local=None,
                    name_es="Feriado",
                    name_ru="День X",
                    is_long_weekend=True,
                )
            ],
            window_start_local=date(2026, 11, 30),
            window_end_local=date(2026, 12, 6),
            timezone_name="America/Montevideo",
            formatted_block="",
            total_raw=3,
            dropped_undated=0,
            dropped_out_of_window=0,
            dropped_category=0,
            deduped_count=0,
        )
        raw_items = [
            {
                "event_ids": ["E999"],
                "topic": "music_party",
                "is_multiday": False,
                "title": "Fake",
                "time_label": "20:00",
                "venue": "y",
                "price_label": "",
                "summary": "z",
            },
            {
                "event_ids": ["E1"],
                "topic": "music_party",
                "is_multiday": False,
                "title": "Концерт [E1] **хит**",
                "time_label": "20:00",
                "venue": "Teatro Solís",
                "price_label": "$500",
                "summary": "Описание **без** тегов [E1].",
            },
            {
                "event_ids": ["E2", "E3"],
                "topic": "cinema_art",
                "is_multiday": True,
                "title": "Цикл кино",
                "time_label": "Вт–Ср 1–2 дек",
                "venue": "Parque Mauá",
                "price_label": "Бесплатно",
                "summary": "Показы под открытым небом.",
            },
        ]
        verified, dropped = verify_events_items(raw_items, batch)
        self.assertEqual(dropped, 1)
        self.assertEqual(list(verified.keys()), ["2026-12-05", "multi"])
        self.assertEqual(len(verified["2026-12-05"]), 1)
        self.assertNotIn("[E1]", verified["2026-12-05"][0].title)
        self.assertNotIn("**", verified["2026-12-05"][0].summary)
        self.assertEqual(verified["2026-12-05"][0].primary_url, "https://teatrosolis.org.uy/later")
        self.assertEqual(len(verified["multi"][0].sub_links), 2)

        msgs = render_events_messages(
            verified,
            window_start_local=batch.window_start_local,
            window_end_local=batch.window_end_local,
            holidays=batch.holidays,
            dry_run=True,
            max_messages=1,
        )
        self.assertEqual(len(msgs), 1)
        text = msgs[0]
        self.assertNotIn("📅", text)
        self.assertNotIn("📆", text)
        self.assertIn("🧪 <b>ТЕСТОВЫЙ АНОНС МЕРОПРИЯТИЙ</b>", text)
        self.assertIn("🎭 <b>Предстоящие культурные события (30.11 – 06.12)</b>", text)
        self.assertIn("🇺🇾 <i>На этой неделе: <b>День X</b> (4 декабря) — длинные выходные.</i>", text)
        self.assertIn("🗓 <b>Суббота, 5 декабря</b>", text)
        self.assertIn("📌 <b>Идёт несколько дней</b>", text)
        self.assertIn('🎵 <b><a href="https://teatrosolis.org.uy/later">Концерт хит</a></b>', text)
        self.assertIn("💰 $500", text)
        self.assertIn("💰 Бесплатно", text)
        self.assertIn("https://www.google.com/maps/search/?api=1&amp;query=Teatro+Sol%C3%ADs%2C+Montevideo%2C+Uruguay", text)
        self.assertLessEqual(len(text), TELEGRAM_MAX_EVENTS_POST_LEN)

    def test_render_day_grouping_maps_price_and_no_calendar17_emoji(self) -> None:
        tz = ZoneInfo("America/Montevideo")
        e_sun = NormalizedEvent(
            event_id="E1",
            source="sodre",
            title="Sinfónica",
            venue="Auditorio Adela Reta",
            raw_date_text="",
            start_local=datetime(2026, 11, 29, 20, 0, tzinfo=tz),
            end_local=datetime(2026, 11, 29, 22, 0, tzinfo=tz),
            category_slug="musica",
            theme_hint="music_party",
            description="",
            price_info="от $450",
            event_link="https://sodre.gub.uy/sinfonia",
        )
        e_colonia = NormalizedEvent(
            event_id="E2",
            source="redtickets",
            title="Paseo Colonia",
            venue="Colonia del Sacramento",
            raw_date_text="",
            start_local=datetime(2026, 11, 29, 15, 0, tzinfo=tz),
            end_local=datetime(2026, 11, 29, 17, 0, tzinfo=tz),
            category_slug="paseos",
            theme_hint="city_festivals",
            description="",
            price_info="",
            event_link="https://redtickets.uy/colonia",
        )
        e_generic = NormalizedEvent(
            event_id="E3",
            source="montevideo",
            title="Feria",
            venue="Монтевидео",
            raw_date_text="",
            start_local=datetime(2026, 11, 30, 12, 0, tzinfo=tz),
            end_local=datetime(2026, 11, 30, 18, 0, tzinfo=tz),
            category_slug="recreacion",
            theme_hint="city_festivals",
            description="",
            price_info="",
            event_link="https://montevideo.gub.uy/feria",
        )
        batch = PreparedEventsBatch(
            events=[e_sun, e_colonia, e_generic],
            index_map={"E1": e_sun, "E2": e_colonia, "E3": e_generic},
            holidays=[],
            window_start_local=date(2026, 11, 29),
            window_end_local=date(2026, 12, 5),
            timezone_name="America/Montevideo",
            formatted_block="",
            total_raw=3,
            dropped_undated=0,
            dropped_out_of_window=0,
            dropped_category=0,
            deduped_count=0,
        )
        raw_items = [
            {
                "event_ids": ["E1"],
                "topic": "music_party",
                "is_multiday": False,
                "title": "Sinfónica",
                "time_label": "20:00",
                "venue": "Auditorio Adela Reta",
                "price_label": "",
                "summary": "Классический концерт.",
            },
            {
                "event_ids": ["E2"],
                "topic": "city_festivals",
                "is_multiday": False,
                "title": "Paseo Colonia",
                "time_label": "15:00",
                "venue": "Colonia del Sacramento",
                "price_label": "",
                "summary": "Экскурсия по старому городу.",
            },
            {
                "event_ids": ["E3"],
                "topic": "city_festivals",
                "is_multiday": False,
                "title": "Feria",
                "time_label": "12:00",
                "venue": "Монтевидео",
                "price_label": "Бесплатно",
                "summary": "Городская ярмарка.",
            },
        ]
        verified, _ = verify_events_items(raw_items, batch)
        self.assertEqual(list(verified.keys()), ["2026-11-29", "2026-11-30"])
        # Chronological within 2026-11-29: 15:00 before 20:00
        self.assertEqual([c.title for c in verified["2026-11-29"]], ["Paseo Colonia", "Sinfónica"])
        # Fallback price from ev.price_info
        self.assertEqual(verified["2026-11-29"][1].price_label, "от $450")

        # Google Maps URL rules
        self.assertEqual(build_google_maps_url("Монтевидео"), "")
        self.assertEqual(build_google_maps_url("Montevideo"), "")
        colonia_url = build_google_maps_url("Colonia del Sacramento")
        self.assertIn("Uruguay", colonia_url)
        self.assertNotIn("Montevideo", colonia_url)

        msgs = render_events_messages(
            verified,
            window_start_local=batch.window_start_local,
            window_end_local=batch.window_end_local,
        )
        out = msgs[0]
        self.assertNotIn("📅", out)
        self.assertNotIn("📆", out)
        self.assertIn("🗓 <b>Воскресенье, 29 ноября</b>", out)
        self.assertIn("🗓 <b>Понедельник, 30 ноября</b>", out)
        self.assertNotIn("📌 <b>Идёт несколько дней</b>", out)
        self.assertIn("💰 от $450", out)
        self.assertIn("📍 <i>Монтевидео</i>", out)
        self.assertNotIn("query=%D0%9C%D0%BE%D0%BD%D1%82%D0%B5%D0%B2%D0%B8%D0%B4%D0%B5%D0%BE", out)


class TestBotEventsIntegrationAndViews(unittest.IsolatedAsyncioTestCase):
    async def test_weekly_digest_applies_sunday_cutoff_only_on_sunday(self) -> None:
        tz = ZoneInfo("America/Montevideo")
        events = [
            RawEvent("cerca", "Дневной концерт", start_iso="2026-11-29T16:59:00Z"),
            RawEvent("cerca", "Начало в 14:00", start_iso="2026-11-29T17:00:00Z"),
            RawEvent("cerca", "Вечерний спектакль", start_iso="2026-11-29T22:00:00Z"),
            RawEvent("cerca", "Выставка без времени", date_local_hint=date(2026, 11, 29)),
            RawEvent("cerca", "Субботняя ярмарка", start_iso="2026-12-05T20:00:00Z"),
            RawEvent("cerca", "Концерт следующего воскресенья", start_iso="2026-12-07T02:59:00Z"),
            RawEvent("cerca", "Концерт в понедельник", start_iso="2026-12-07T03:00:00Z"),
            RawEvent(
                "cerca", "Двухдневный фестиваль",
                start_iso="2026-11-29T11:00:00-03:00", end_iso="2026-11-30T18:00:00-03:00",
            ),
            RawEvent(
                "cerca", "Дневная экскурсия",
                start_iso="2026-11-29T15:00:00-03:00", end_iso="2026-11-29T16:00:00-03:00",
            ),
            RawEvent("cerca", "Поздний сеанс", start_iso="2026-11-29T21:00:00-03:00"),
            RawEvent(
                "cerca", "Вечерняя выставка",
                start_iso="2026-11-29T15:00:00-03:00", end_iso="2026-11-29T22:00:00-03:00",
            ),
            RawEvent("cerca", "Утренний рынок следующего воскресенья", start_iso="2026-12-06T10:00:00-03:00"),
            RawEvent("cerca", "Джаз без времени конца", start_iso="2026-11-29T18:00:00-03:00"),
        ]
        cases = (
            (datetime(2026, 11, 29, 12, tzinfo=tz), 8, "06.12", {1, 2, 4, 5, 7, 8, 9, 10, 11, 12}),
            (datetime(2026, 11, 29, 20, tzinfo=tz), 8, "06.12", {1, 2, 4, 5, 7, 9, 10, 11, 12}),
            (datetime(2026, 11, 28, 14, tzinfo=tz), 7, "05.12", {0, 1, 2, 3, 4, 7, 8, 9, 10, 12}),
        )
        with tempfile.TemporaryDirectory() as tmp:
            es = EventsStore(Path(tmp) / "events.json")
            es.update(enabled_sources=["cerca"])
            ds = DigestStore(Path(tmp) / "digest.json")
            ds.save(DigestSettings(target_channel_id=-100999))
            for now_local, lookahead, end, included in cases:
                with self.subTest(now_local=now_local):
                    fetch = AsyncMock(return_value=AggregatedFetchResult(
                        events=events,
                        source_results=[SourceFetchResult(source_id="cerca", ok=True, events=events)],
                    ))
                    period = f"29.11 – {end}"

                    async def generate(**kwargs):
                        prompt = kwargs["user_text"]
                        self.assertIn(f"Окно афиши: 29.11.2026 – {end}.2026", prompt)
                        self.assertIn("лучшие события указанного периода", prompt)
                        system_instruction = kwargs["system_instruction"]
                        if now_local.weekday() == 6:
                            self.assertIn("вечера открывающего воскресенья с 14:00", system_instruction)
                        else:
                            self.assertIn("события предстоящей недели — ориентир", system_instruction)
                            self.assertNotIn("вечера открывающего воскресенья", system_instruction)
                        items = []
                        for index, event in enumerate(events):
                            match = re.search(rf"\[(E\d+)\].*{re.escape(event.title)}", prompt)
                            if index in included:
                                self.assertIsNotNone(match, event.title)
                                items.append({"event_ids": [match[1]], "title": event.title})
                            else:
                                self.assertIsNone(match, event.title)
                        return {"items": items}, "curator", 50, 20

                    fake_bot = _FakeBot()
                    api_client = SimpleNamespace(fetch_holidays=AsyncMock())
                    outcome = await bot.perform_events_digest_run(
                        fake_bot, mode="weekly", record_stats=False,
                        active_events_store=es, active_digest_store=ds, active_cfg=BotConfig(),
                        active_registry=SimpleNamespace(fetch_enabled=fetch),
                        active_llm_client=SimpleNamespace(generate_structured_json=generate),
                        active_api_client=api_client, now_utc=now_local.astimezone(timezone.utc),
                    )

                    self.assertEqual(outcome.status, "ok", outcome.error)
                    fetch.assert_awaited_once_with(
                        ["cerca"], lookahead_days=lookahead, now_local=now_local,
                        warmup_fn=api_client.fetch_holidays,
                    )
                    html = fake_bot.sent[0]["text"]
                    self.assertIn(f"({period})", html)
                    self.assertIn("🗓 <b>Воскресенье, 29 ноября</b>", html)
                    for index, event in enumerate(events):
                        self.assertEqual(event.title in html, index in included, event.title)

    async def test_perform_events_digest_run_live_dry_run_skip_and_error(self) -> None:
        tz = ZoneInfo("America/Montevideo")
        sun_evening_utc = datetime(2026, 11, 29, 20, 0, tzinfo=tz).astimezone(timezone.utc)

        with tempfile.TemporaryDirectory() as tmp:
            es = EventsStore(Path(tmp) / "events.json")
            ds = DigestStore(Path(tmp) / "digest.json")
            ds.save(DigestSettings(target_channel_id=-100999, target_channel_title="Test Channel"))
            es.save(EventsSettings(enabled=True, enabled_sources=["montevideo", "redtickets"]))
            with patch.dict(
                os.environ,
                {
                    "TELEGRAM_BOT_TOKEN": "123:abc",
                    "GEMINI_API_KEY": "test-key",
                    "STORAGE_DIR": tmp,
                },
                clear=False,
            ):
                cfg = BotConfig.from_env()

            async def ok_llm_req(model: str, payload: dict) -> tuple[int, str]:
                return 200, json.dumps({
                    "candidates": [{
                        "content": {
                            "parts": [{
                                "text": json.dumps({
                                    "items": [{
                                        "event_ids": ["E1"],
                                        "topic": "music_party",
                                        "is_multiday": False,
                                        "title": "Jazz Night",
                                        "time_label": "21:00",
                                        "venue": "Sala",
                                        "price_label": "",
                                        "summary": "Концерт джаза.",
                                    }]
                                })
                            }]
                        }
                    }],
                    "usageMetadata": {"promptTokenCount": 50, "candidatesTokenCount": 20},
                })

            class _PartialRegistry:
                def __init__(self, *, all_fail: bool = False, empty: bool = False) -> None:
                    self.all_fail = all_fail
                    self.empty = empty

                async def fetch_enabled(self, enabled_ids, *, lookahead_days, now_local, warmup_fn=None):
                    from src.events_sources import AggregatedFetchResult

                    if self.all_fail:
                        return AggregatedFetchResult(
                            events=[],
                            source_results=[SourceFetchResult(source_id="montevideo", ok=False, error="503")],
                            warnings=["montevideo: 503"],
                            errors=["montevideo: 503"],
                        )
                    if self.empty:
                        return AggregatedFetchResult(
                            events=[],
                            source_results=[SourceFetchResult(source_id="montevideo", ok=True, events=[])],
                        )
                    ev = RawEvent(
                        source="montevideo",
                        title="Jazz Night",
                        start_iso="2026-12-01T21:00:00-03:00",
                        event_link="https://montevideo.gub.uy/jazz",
                        category_slug="musica",
                    )
                    return AggregatedFetchResult(
                        events=[ev],
                        source_results=[
                            SourceFetchResult(source_id="montevideo", ok=True, events=[ev]),
                            SourceFetchResult(source_id="redtickets", ok=False, error="timeout"),
                        ],
                        warnings=["redtickets: timeout"],
                        errors=["redtickets: timeout"],
                    )

            # 1) Live partial publish + single stats count
            fake_bot = _FakeBot()
            llm = GeminiDigestClient(
                api_key="k",
                primary_model="gemini-4-hydrogen",
                request_fn=ok_llm_req,
            )
            api_client = UruguayApiClient(request_fn=lambda p, q: asyncio.sleep(0, result=(200, "[]")))
            outcome = await bot.perform_events_digest_run(
                fake_bot,
                dry_run=False,
                notify_chat_ids=[111],
                record_stats=True,
                active_events_store=es,
                active_digest_store=ds,
                active_cfg=cfg,
                active_llm_client=llm,
                active_api_client=api_client,
                active_registry=_PartialRegistry(),
                now_utc=sun_evening_utc,
            )
            self.assertEqual(outcome.status, "partial")
            self.assertEqual(outcome.published_messages, 1)
            self.assertEqual(es.load().total_runs, 1)
            self.assertEqual(es.load().total_input_tokens, 50)
            self.assertEqual(fake_bot.sent[0]["chat_id"], -100999)
            self.assertEqual(fake_bot.sent[1]["chat_id"], 111)
            self.assertIn("redtickets: timeout", fake_bot.sent[1]["text"])

            # 2) Dry-run does not mutate store or post to channel
            dry_bot = _FakeBot()
            dry_out = await bot.perform_events_digest_run(
                dry_bot,
                dry_run=True,
                preview_chat_id=222,
                active_events_store=es,
                active_digest_store=ds,
                active_cfg=cfg,
                active_llm_client=llm,
                active_api_client=api_client,
                active_registry=_PartialRegistry(),
                now_utc=sun_evening_utc,
            )
            self.assertEqual(dry_out.status, "partial")
            self.assertEqual(es.load().total_runs, 1)
            self.assertTrue(all(m["chat_id"] == 222 for m in dry_bot.sent))

            # 3) All sources failed -> admin alert with ev:publish_now
            err_bot = _FakeBot()
            err_out = await bot.perform_events_digest_run(
                err_bot,
                dry_run=False,
                notify_chat_ids=[111],
                active_events_store=es,
                active_digest_store=ds,
                active_cfg=cfg,
                active_llm_client=llm,
                active_api_client=api_client,
                active_registry=_PartialRegistry(all_fail=True),
                now_utc=sun_evening_utc,
            )
            self.assertEqual(err_out.status, "error")
            self.assertEqual(len(err_bot.sent), 1)
            self.assertEqual(err_bot.sent[0]["chat_id"], 111)
            kb = err_bot.sent[0]["reply_markup"]
            self.assertEqual(kb.inline_keyboard[0][0].callback_data, "ev:publish_now")

            # 4) 0 events -> skipped, no channel post
            skip_bot = _FakeBot()
            skip_out = await bot.perform_events_digest_run(
                skip_bot,
                dry_run=False,
                notify_chat_ids=[111],
                active_events_store=es,
                active_digest_store=ds,
                active_cfg=cfg,
                active_llm_client=llm,
                active_api_client=api_client,
                active_registry=_PartialRegistry(empty=True),
                now_utc=sun_evening_utc,
            )
            self.assertEqual(skip_out.status, "skipped")
            self.assertEqual(skip_bot.sent[0]["chat_id"], 111)

            # 5) All view builders render cleanly
            ecfg = es.load()
            dcfg = ds.load()
            panel_txt, panel_markup = build_events_panel_view(ecfg, dcfg, bot_cfg=cfg)
            self.assertIn("Вс с 14:00 – след. Вс", panel_txt)
            panel_callbacks = {
                btn.callback_data
                for row in panel_markup.inline_keyboard
                for btn in row
                if btn.callback_data
            }
            for removed_cb in (
                "ev:weekday_menu",
                "ev:time_menu",
                "ev:lookahead_menu",
                "ev:weekend_time_menu",
            ):
                self.assertNotIn(removed_cb, panel_callbacks)

            for txt, markup in (
                (panel_txt, panel_markup),
                build_events_categories_view(ecfg),
                build_events_sources_view(ecfg),
            ):
                self.assertTrue(txt)
                self.assertTrue(markup.inline_keyboard)
                self.assertNotIn("📅", txt)
                self.assertNotIn("📆", txt)

    async def test_weekend_schedule_store_scheduler_and_run(self) -> None:
        tz = ZoneInfo("America/Montevideo")
        # Friday 2026-11-27 12:00 Montevideo
        fri_noon_utc = datetime(2026, 11, 27, 12, 0, tzinfo=tz).astimezone(timezone.utc)
        # Saturday 2026-11-28 00:00 Montevideo (at the 12h grace limit)
        sat_midnight_utc = datetime(2026, 11, 28, 0, 0, tzinfo=tz).astimezone(timezone.utc)
        # Saturday 2026-11-28 01:00 Montevideo (past 12h grace)
        sat_late_utc = datetime(2026, 11, 28, 1, 0, tzinfo=tz).astimezone(timezone.utc)

        with tempfile.TemporaryDirectory() as tmp:
            es = EventsStore(Path(tmp) / "events.json")
            ds = DigestStore(Path(tmp) / "digest.json")
            ds.save(DigestSettings(target_channel_id=-100888, target_channel_title="Weekend Channel"))

            defaults = es.load()
            self.assertFalse(defaults.weekend_enabled)
            self.assertEqual(defaults.weekend_weekday, 4)
            self.assertEqual(defaults.weekend_run_time, "12:00")
            self.assertEqual(defaults.weekend_lookahead_days, 2)

            with patch.dict(
                os.environ,
                {
                    "TELEGRAM_BOT_TOKEN": "123:abc",
                    "GEMINI_API_KEY": "test-key",
                    "STORAGE_DIR": tmp,
                },
                clear=False,
            ):
                cfg = BotConfig.from_env()

            # Status short helper checks
            self.assertEqual(_format_events_status_short(defaults, ds.load(), cfg), "⏸ выключена")
            wknd_only = es.update(
                weekend_enabled=True,
                now_utc=datetime(2026, 11, 27, 11, 0, tzinfo=tz).astimezone(timezone.utc),
            )
            self.assertEqual(_format_events_status_short(wknd_only, ds.load(), cfg), "🟢 вых. Пт 12:00")

            # Due slot checks
            self.assertIsNone(get_due_weekend_slot(wknd_only, now_utc=fri_noon_utc - timedelta(minutes=1)))
            due = get_due_weekend_slot(wknd_only, now_utc=fri_noon_utc)
            self.assertIsNotNone(due)
            self.assertEqual(due[0], build_weekend_slot_key(4, "12:00", date(2026, 11, 27)))
            self.assertIsNotNone(get_due_weekend_slot(wknd_only, now_utc=sat_midnight_utc))
            self.assertIsNone(get_due_weekend_slot(wknd_only, now_utc=sat_late_utc))

            next_run = compute_next_weekend_run(wknd_only, now_utc=fri_noon_utc)
            self.assertEqual(next_run, datetime(2026, 11, 27, 12, 0, tzinfo=tz))

            # run_weekend_scheduler_tick executes once per slot
            ran = await run_weekend_scheduler_tick(
                es,
                lambda k: asyncio.sleep(0, result=("ok", f"published {k}")),
                now_utc=fri_noon_utc,
            )
            self.assertTrue(ran)
            self.assertEqual(es.load().weekend_last_run_status, "ok")
            ran_again = await run_weekend_scheduler_tick(
                es,
                lambda k: asyncio.sleep(0, result=("ok", "dup")),
                now_utc=sat_midnight_utc,
            )
            self.assertFalse(ran_again)

            # The Friday edition includes starts from 14:00 local, including the cutoff.
            class _WeekendRegistry:
                async def fetch_enabled(self, enabled_ids, *, lookahead_days, now_local, warmup_fn=None):
                    from src.events_sources import AggregatedFetchResult

                    assert lookahead_days == (3 if now_local.weekday() == 4 else 2)
                    fri_events = [
                        RawEvent("cerca", "Friday morning", start_iso="2026-11-27T16:59:00Z"),
                        RawEvent("cerca", "Friday at cutoff", start_iso="2026-11-27T17:00:00Z"),
                        RawEvent("cerca", "Friday without a time", date_local_hint=date(2026, 11, 27)),
                    ]
                    ev_sat = RawEvent(
                        source="montevideo",
                        title="Sat Show",
                        start_iso="2026-11-28T20:00:00-03:00",
                        event_link="https://montevideo.gub.uy/sat",
                        category_slug="musica",
                    )
                    return AggregatedFetchResult(
                        events=[*fri_events, ev_sat],
                        source_results=[SourceFetchResult(source_id="montevideo", ok=True, events=[ev_sat])],
                    )

            async def wknd_llm_req(model: str, payload: dict) -> tuple[int, str]:
                prompt = payload["contents"][0]["parts"][0]["text"]
                self.assertNotIn("Friday morning", prompt)
                self.assertNotIn("Friday without a time", prompt)
                sat_id = re.search(r"\[(E\d+)\].*Sat Show", prompt)[1]
                friday = re.search(r"\[(E\d+)\].*Friday at cutoff", prompt)
                items = [{
                    "event_ids": [sat_id],
                    "topic": "music_party",
                    "title": "Субботний концерт",
                    "time_label": "20:00",
                }]
                if friday:
                    items.append({"event_ids": [friday[1]], "title": "Пятничный концерт", "time_label": "14:00"})
                return 200, json.dumps({
                    "candidates": [{
                        "content": {
                            "parts": [{
                                "text": json.dumps({"items": items})
                            }]
                        }
                    }],
                    "usageMetadata": {"promptTokenCount": 40, "candidatesTokenCount": 15},
                })

            fake_bot = _FakeBot()
            llm = GeminiDigestClient(
                api_key="k",
                primary_model="gemini-4-hydrogen",
                request_fn=wknd_llm_req,
            )
            api_client = UruguayApiClient(request_fn=lambda p, q: asyncio.sleep(0, result=(200, "[]")))
            outcome = await bot.perform_events_digest_run(
                fake_bot,
                mode="weekend",
                dry_run=False,
                notify_chat_ids=[111],
                record_stats=False,
                active_events_store=es,
                active_digest_store=ds,
                active_cfg=cfg,
                active_llm_client=llm,
                active_api_client=api_client,
                active_registry=_WeekendRegistry(),
                now_utc=fri_noon_utc,
            )
            self.assertEqual(outcome.status, "ok")
            self.assertEqual(outcome.published_messages, 1)
            msg_html = fake_bot.sent[0]["text"]
            self.assertIn("🎭 <b>#Афиша на выходные (27.11 – 29.11)</b>", msg_html)
            self.assertIn("🗓 <b>Пятница, 27 ноября</b>", msg_html)
            self.assertIn("Пятничный концерт", msg_html)
            self.assertIn("🗓 <b>Суббота, 28 ноября</b>", msg_html)
            # Saturday midnight misfire catch-up MUST still cover Sat-Sun (28.11 - 29.11)
            # and manual weekend run (record_stats=True) must update weekend_last_run_* without overwriting weekly last_run_*
            es.mark_slot_finished(
                build_events_slot_key(6, "12:00", date(2026, 11, 22)),
                "ok",
                "weekly ok",
                now_utc=fri_noon_utc,
            )
            sat_bot = _FakeBot()
            sat_outcome = await bot.perform_events_digest_run(
                sat_bot,
                mode="weekend",
                dry_run=False,
                notify_chat_ids=[111],
                record_stats=True,
                active_events_store=es,
                active_digest_store=ds,
                active_cfg=cfg,
                active_llm_client=llm,
                active_api_client=api_client,
                active_registry=_WeekendRegistry(),
                now_utc=sat_midnight_utc,
            )
            self.assertEqual(sat_outcome.status, "ok")
            sat_html = sat_bot.sent[0]["text"]
            self.assertIn("🎭 <b>#Афиша на выходные (28.11 – 29.11)</b>", sat_html)
            self.assertIn("🗓 <b>Суббота, 28 ноября</b>", sat_html)
            reloaded = es.load()
            self.assertEqual(reloaded.last_run_summary, "weekly ok")
            self.assertEqual(reloaded.weekend_last_run_status, "ok")
            self.assertIn("карточек: 1", reloaded.weekend_last_run_summary or "")


def _community_event(**changes) -> dict:
    return {
        "source_msg_tag": "M1", "title": "Клуб настольных игр", "start_date": "2026-12-05",
        "start_time": "19:00", "end_time": "", "venue": "Montevideo", "price_info": "",
        "description": "Игры для всех.", "organizer_name": "", "event_url": "",
        "organizer_link_or_handle": "", **changes,
    }


class TestCommunityEvents(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.archive_dir = self.root / "archives"
        self.archive_dir.mkdir()
        self.tz = ZoneInfo("America/Montevideo")
        self.now = datetime(2026, 11, 29, 20, 0, tzinfo=self.tz)
        self.chats = ChatListStore(self.root / "chats.json", self.archive_dir)
        self.digest = DigestStore(self.root / "digest.json")

    def message(self, msg_id: int, text: str, *, age: timedelta = timedelta(), **extra) -> dict:
        return {
            "id": msg_id, "text": text, "from": "Ana",
            "date_unixtime": str(int((self.now - age).timestamp())), **extra,
        }

    def archive(
        self, username: str, messages: list[dict], *, chat_id: int = 10, chat_type: str = "public_group"
    ) -> Path:
        path = self.archive_dir / f"{username}.json"
        save_chat_archive_atomic(
            path, chat_id, username, chat_type, username, messages[-1]["id"], messages,
        )
        self.chats.add_chats([username])
        return path

    def provider(self, llm: AsyncMock, **kwargs) -> CommunityEventsProvider:
        return CommunityEventsProvider(
            self.chats, self.archive_dir, self.digest,
            SimpleNamespace(generate_structured_json=llm), **kwargs,
        )

    async def test_local_window_privacy_ads_noise_replies_and_cursor_isolation(self) -> None:
        self.digest.save(DigestSettings(
            target_channel_id=-1000000000789, filter_ads=True, cursors={"public_chat": 900},
        ))
        announcement = (
            "В субботу в 19 приглашаем в клуб настольных игр и знакомимся с новичками. "
            "Можно прийти со своей игрой!"
        )
        self.archive("public_chat", [
            self.message(1, "Старый анонс: клуб в субботу в 19:00", age=timedelta(days=7, seconds=1)),
            self.message(2, "Пограничный митап в субботу в 19:00", age=timedelta(days=7)),
            self.message(3, "Привет!"),
            self.message(4, "Субботняя встреча 5 декабря. Ссылка https://events.example/meet"),
            self.message(5, "Начинаем в 19:00", reply_to_message_id=4, from_username="ana_uy"),
            self.message(6, "#реклама Лекция в субботу в 19:00"),
            self.message(7, announcement),
            self.message(8, "Будущий лог: субботняя лекция в 19:00", age=timedelta(seconds=-1)),
        ])
        self.archive("private_chat", [self.message(1, "Приватная лекция в 19:00")], chat_type="private_group")
        self.archive("digest_channel", [self.message(1, "Целевой канал: ярмарка в 19:00")], chat_id=789)
        self.archive("crosspost_chat", [self.message(1, announcement)])
        self.archive("inactive_chat", [
            self.message(1, "Неактивный чат: лекция в 19:00", age=timedelta(days=10))
        ])
        previous_digest = self.digest.path.read_bytes()

        async def extract(**kwargs):
            prompt = kwargs["user_text"]
            self.assertIn("Окно афиши: 2026-11-30 .. 2026-12-06 (America/Montevideo)", prompt)
            self.assertIn("2026-11-22 20:00", prompt)
            self.assertIn("Пограничный митап", prompt)
            self.assertIn("Ana (@ana_uy)", prompt)
            self.assertIn("Контекст ответа:", prompt)
            self.assertEqual(prompt.count(announcement), 1)
            for text in ("Старый анонс", "Привет", "#реклама", "Будущий лог", "Приватная лекция",
                         "Целевой канал", "Неактивный чат"):
                self.assertNotIn(text, prompt)
            self.assertRegex(prompt, r"(?s)<(community_data_[a-f0-9]+)>.*</\1>")
            tag = re.search(r"\[(M\d+)\][^\n]*ana_uy", prompt).group(1)
            return {"events": [_community_event(
                source_msg_tag=tag, event_url="https://events.example/meet"
            )]}, "extractor", 31, 13

        llm = AsyncMock(side_effect=extract)
        result = await self.provider(llm, lookback_days=30).fetch(lookahead_days=7, now_local=self.now)
        self.assertTrue(result.ok, result.warnings)
        self.assertEqual([event.event_link for event in result.events], ["https://events.example/meet"])
        self.assertEqual((result.input_tokens, result.output_tokens, result.model_used), (31, 13, "extractor"))
        self.assertEqual(self.digest.path.read_bytes(), previous_digest)
        llm.assert_awaited_once()

    async def test_no_candidates_make_no_llm_request(self) -> None:
        self.archive("public_chat", [
            self.message(1, "Лекция 05.12, начало уточним"),
            self.message(2, "Турнир завтра, окончание в 21:00"),
            self.message(3, "Встреча завтра примерно в 19:00"),
            self.message(4, "Йога в 19 декабря"),
            self.message(5, "Митап в 20:00", age=timedelta(days=2)),
            self.message(6, "18.30"),
        ])
        llm = AsyncMock()
        result = await self.provider(llm, lookback_days=1).fetch(lookahead_days=7, now_local=self.now)
        self.assertTrue(result.ok)
        self.assertEqual(result.events, [])
        llm.assert_not_awaited()

    async def test_relative_crossposts_keep_announcements_published_on_different_days(self) -> None:
        announcement = (
            "Завтра в 19:00 приглашаем в клуб настольных игр. "
            "Познакомимся с новичками и сыграем несколько партий. Можно прийти со своей игрой!"
        )
        self.archive("public_chat", [
            self.message(1, announcement, age=timedelta(days=1)),
            self.message(2, announcement),
            self.message(3, announcement),
        ])
        llm = AsyncMock(return_value=({"events": [
            _community_event(source_msg_tag="M1", start_date="2026-11-29"),
            _community_event(source_msg_tag="M2", start_date="2026-11-30"),
        ]}, "extractor", 3, 2))
        result = await self.provider(llm).fetch(lookahead_days=7, now_local=self.now)
        llm.assert_awaited_once()
        self.assertEqual(llm.call_args.kwargs["user_text"].count(announcement), 2)
        self.assertEqual([ev.event_link for ev in result.events], ["https://t.me/public_chat/2"])
        self.assertEqual(result.events[0].start_iso, "2026-11-30T19:00:00-03:00")

    def test_clock_ranges_with_shared_meridiem(self) -> None:
        for text, start in [
            ("Workshop Saturday, 7–9 pm", "19:00"),
            ("Workshop Saturday, 7:30-9:00 pm", "19:30"),
        ]:
            with self.subTest(text=text):
                self.assertEqual(_clock_times(text, start_only=True), {start})
                self.assertEqual(_clock_times(text), {start, "21:00"})

    def test_clock_ranges_with_shared_hour_suffix(self) -> None:
        for text, start in [
            ("Taller sábado de 19 a 21 hs", "19:00"),
            ("Taller 19–21 hs el sábado", "19:00"),
            ("Taller 19:30-21 h", "19:30"),
            ("Клуб 19–21 часов", "19:00"),
        ]:
            with self.subTest(text=text):
                self.assertEqual(_clock_times(text, start_only=True), {start})
                self.assertEqual(_clock_times(text), {start, "21:00"})

    def test_dotted_dates_and_clocks_follow_context(self) -> None:
        for text, clocks, month_days in [
            ("Клуб в 05.12", set(), {(12, 5)}),
            ("Клуб на 05.12 в 19.30", {"19:30"}, {(12, 5)}),
            ("Workshop December 5 at 7.05", {"07:05"}, {(12, 5)}),
            ("Workshop December 5, 7.05–9.05 pm", {"19:05"}, {(12, 5)}),
            ("Taller a las 7.05", {"07:05"}, set()),
            ("Taller 7.05 hs", {"07:05"}, set()),
            ("Клуб с 7.05", {"07:05"}, set()),
            ("Workshop from 7.05", {"07:05"}, set()),
        ]:
            with self.subTest(text=text):
                self.assertEqual(_clock_times(text, start_only=True), clocks)
                self.assertEqual(_date_anchors(text, self.now.date())[1], month_days)

    async def test_weekday_confirms_explicit_date_and_can_anchor_a_different_day(self) -> None:
        for announcement in (
            "Клуб в субботу 28 ноября в 19:00, ещё встречаемся в воскресенье",
            "Клуб в субботу 28.11.2026 в 19:00, ещё встречаемся в воскресенье",
        ):
            with self.subTest(announcement=announcement):
                self.archive("public_chat", [self.message(1, announcement)])
                llm = AsyncMock(return_value=({"events": [
                    _community_event(start_date=day)
                    for day in ("2026-11-28", "2026-12-05", "2026-12-06")
                ]}, "extractor", 3, 2))
                result = await self.provider(llm, window_start_override=date(2026, 11, 28)).fetch(
                    lookahead_days=9, now_local=self.now,
                )
                self.assertEqual([ev.start_iso for ev in result.events], [
                    "2026-11-28T19:00:00-03:00", "2026-12-06T19:00:00-03:00",
                ])

    async def test_extracted_dates_must_match_message_or_parent_anchors(self) -> None:
        for announcement, expected in [
            ("Клуб в субботу", "2026-12-05"),
            ("Workshop Saturday", "2026-12-05"),
            ("Taller el sábado", "2026-12-05"),
            ("Клуб в сб", "2026-12-05"),
            ("Клуб 5 декабря", "2026-12-05"),
            ("Taller 5 de diciembre de 2026", "2026-12-05"),
            ("Клуб 05.12", "2026-12-05"),
            ("Клуб 05/12", "2026-12-05"),
            ("Клуб 2026-12-05", "2026-12-05"),
            ("Клуб послезавтра", "2026-11-30"),
            ("Workshop tomorrow", "2026-11-29"),
            ("Taller mañana", "2026-11-29"),
            ("Клуб", None),
        ]:
            with self.subTest(announcement=announcement):
                self.archive("public_chat", [
                    self.message(1, announcement, age=timedelta(days=1)),
                    self.message(2, "Начинаем в 19:00", reply_to_message_id=1),
                ])
                other_day = "2026-12-06"
                llm = AsyncMock(return_value=({"events": [
                    _community_event(start_date=other_day),
                    *([_community_event(start_date=expected)] if expected else []),
                ]}, "extractor", 3, 2))
                result = await self.provider(llm, window_start_override=date(2026, 11, 29)).fetch(
                    lookahead_days=8, now_local=self.now,
                )
                self.assertEqual([ev.start_iso for ev in result.events], [
                    f"{expected or other_day}T19:00:00-03:00",
                ])

    async def test_dotted_clock_with_meridiem_is_not_a_date_anchor(self) -> None:
        self.archive("public_chat", [self.message(1, "Workshop at 7.05 pm")])
        llm = AsyncMock(return_value=({"events": [_community_event(start_time="19:05")]}, "extractor", 3, 2))
        result = await self.provider(llm).fetch(lookahead_days=7, now_local=self.now)
        self.assertEqual([ev.start_iso for ev in result.events], ["2026-12-05T19:05:00-03:00"])

    async def test_strict_start_date_time_and_link_priority(self) -> None:
        self.archive("public_chat", [self.message(
            1, "Клуб 5 декабря с 19h до 21:00. Регистрация @our_club. Билеты",
            from_username="ana_uy",
            text_entities=[
                {"type": "plain", "text": "Клуб 5 декабря с 19h до 21:00. Регистрация "},
                {"type": "mention", "text": "@our_club"},
                {"type": "plain", "text": ". "},
                {"type": "text_link", "text": "Билеты", "href": "https://events.example/tickets"},
            ],
        )])
        events = [
            _community_event(title="Билеты", end_time="21:00", event_url="https://events.example/tickets",
                             organizer_link_or_handle="@our_club"),
            _community_event(title="Пост", event_url="https://fake.example/tickets",
                             organizer_link_or_handle="https://t.me/our_club"),
            _community_event(title="Профиль", event_url="https://t.me/ana_uy", organizer_link_or_handle="@ana_uy"),
            _community_event(start_time=""),
            _community_event(start_time="19"),
            _community_event(start_time="20:00"),
            _community_event(start_time="21:00"),
            _community_event(start_date="2026-12-5"),
            _community_event(start_date="2026-11-31"),
            _community_event(start_date="2026-12-07"),
            _community_event(source_msg_tag="M999"),
        ]
        llm = AsyncMock(return_value=({"events": events}, "extractor", 3, 2))
        result = await self.provider(llm).fetch(lookahead_days=7, now_local=self.now)
        self.assertEqual([ev.title for ev in result.events], ["Билеты", "Пост", "Профиль"])
        self.assertEqual(result.events[0].end_iso, "2026-12-05T21:00:00-03:00")
        self.assertEqual(
            [event.event_link for event in result.events],
            ["https://events.example/tickets", "https://t.me/public_chat/1", "https://t.me/public_chat/1"],
        )

        # The provider normally has the public post URL. Exercise its defensive fallback separately.
        source = _Candidate("", "", {"https://club.example"}, {"our_club", "ana_uy"}, "ana_uy",
                            {"19:00"}, {"19:00"})
        for organizer, expected in [
            ("@Our_Club", "https://t.me/our_club"),
            ("https://club.example", "https://club.example"),
            ("https://evil.example", "https://t.me/ana_uy"),
        ]:
            with self.subTest(organizer=organizer):
                raw = _verify_event(
                    _community_event(organizer_link_or_handle=organizer),
                    {"M1": source}, date(2026, 12, 5), date(2026, 12, 6), self.tz,
                )
                self.assertEqual(raw.event_link, expected)

    async def test_batches_continue_after_failure_and_release_large_archive(self) -> None:
        self.archive("public_chat", [
            self.message(i, "Спасибо", age=timedelta(days=2)) for i in range(1, 2999)
        ] + [
            self.message(2999, "Субботняя встреча в 19:00. " + "Первая программа. " * 20),
            self.message(3000, "Субботний воркшоп в 19:00. " + "Вторая программа. " * 20),
        ])
        llm = AsyncMock(side_effect=[
            RuntimeError("batch failed"),
            ({"events": [_community_event(source_msg_tag="M2")]}, "extractor", 11, 7),
        ])
        with (
            patch("src.community_events._MAX_BATCH_TOKENS", 190),
            patch("src.community_events.release_unused_memory") as release,
            self.assertLogs("src.community_events", level="WARNING"),
        ):
            result = await self.provider(llm).fetch(lookahead_days=7, now_local=self.now)
        self.assertTrue(result.ok)
        self.assertIsNone(result.error)
        self.assertEqual(len(result.warnings), 1)
        self.assertEqual((result.input_tokens, result.output_tokens), (11, 7))
        self.assertEqual([ev.event_link for ev in result.events], ["https://t.me/public_chat/3000"])
        self.assertEqual(llm.await_count, 2)
        release.assert_called_once()

    async def test_all_failed_batches_return_last_error(self) -> None:
        self.archive("public_chat", [
            self.message(1, "Клуб в субботу в 19:00"),
            self.message(2, "Лекция в воскресенье в 20:00"),
        ])
        llm = AsyncMock(side_effect=[RuntimeError("first batch failed"), RuntimeError("last batch failed")])
        with patch("src.community_events._MAX_BATCH_TOKENS", 1), self.assertLogs(
            "src.community_events", level="WARNING",
        ):
            result = await self.provider(llm).fetch(lookahead_days=7, now_local=self.now)
        self.assertEqual(llm.await_count, 2)
        self.assertFalse(result.ok)
        self.assertEqual(result.error, "last batch failed")
        self.assertEqual(result.events, [])

    def test_archive_pruning_retains_community_window_then_digest_window(self) -> None:
        config = BotConfig()
        es = EventsStore(self.root / "events.json")
        es.update(enabled=False, weekend_enabled=False, enabled_sources=["community"])
        messages = [
            self.message(i, "Текст", age=timedelta(hours=age))
            for i, age in enumerate((169, 168, 72, 48, 24), 1)
        ]
        archive = self.archive("public_chat", messages)
        prune_args = dict(
            active_cfg=config, active_events_store=es, active_digest_store=self.digest,
            now_ts=int(self.now.timestamp()),
        )
        self.assertTrue(bot._prune_archive_safely(archive, "public_chat", 5, **prune_args))
        self.assertEqual([msg["id"] for msg in load_chat_archive(archive)[1]], [2, 3, 4, 5])
        self.digest.save(DigestSettings(target_channel_id=-100789, cursors={"public_chat": 5}))
        es.update(enabled_sources=[])
        self.assertTrue(bot._prune_archive_safely(archive, "public_chat", 5, **prune_args))
        self.assertEqual([msg["id"] for msg in load_chat_archive(archive)[1]], [4, 5])

    def test_serialize_message_stores_optional_cached_username(self) -> None:
        message = SimpleNamespace(
            id=42, message="В субботу в 19:00", date=self.now,
            sender=SimpleNamespace(first_name="Ana", username="ana_uy", id=100),
        )
        self.assertEqual(serialize_message(message, "public_chat", "Chat", 10)["from_username"], "ana_uy")
        message.sender = None
        self.assertNotIn("from_username", serialize_message(message, "public_chat", "Chat", 10))

    def test_prepare_deduplicates_official_events_and_reposts_by_url_or_title_and_venue(self) -> None:
        link = "https://redtickets.uy/event/taller"
        batch = prepare_events_batch([
            RawEvent("community", "Taller recomendado", event_link=link + "?utm_source=chat",
                     start_iso="2026-12-05T19:00:00"),
            RawEvent("community", "Cine en el parque", venue="Parque Rodó",
                     event_link="https://t.me/public_chat/2", start_iso="2026-12-05T21:00:00"),
            RawEvent("montevideo", "Cine en el parque", venue="Parque Rodó",
                     event_link="https://montevideo.gub.uy/cine", date_local_hint=date(2026, 12, 5)),
            *[
                RawEvent("redtickets", "Taller de cerámica", buy_tickets=link, start_iso=start)
                for start in (
                    "2026-12-05T00:00:00-03:00", "2026-12-05T19:00:00",
                    "2026-12-05T20:00:00", "2026-12-06T19:00:00",
                )
            ],
        ], [], lookahead_days=7, now_utc=self.now)

        self.assertEqual(batch.deduped_count, 2)
        self.assertEqual(
            [(ev.source, ev.title, ev.start_local.strftime("%d %H:%M")) for ev in batch.events],
            [
                ("redtickets", "Taller de cerámica", "05 00:00"),
                ("redtickets", "Taller de cerámica", "05 19:00"),
                ("redtickets", "Taller de cerámica", "05 20:00"),
                ("montevideo", "Cine en el parque", "05 21:00"),
                ("redtickets", "Taller de cerámica", "06 19:00"),
            ],
        )
        self.assertEqual(batch.events[1].primary_link, link)
        self.assertEqual(batch.events[3].primary_link, "https://montevideo.gub.uy/cine")
        self.assertTrue(all(ev.theme_hint != "community" for ev in batch.events))

    def test_prepare_and_render_community_dates_and_shared_links(self) -> None:
        common = "https://t.me/public_chat/1"
        batch = prepare_events_batch([
            RawEvent("community", "Без времени", date_local_hint=date(2026, 12, 5)),
            RawEvent("community", "Неявная полночь", start_iso="2026-12-05T00:00:00Z"),
            RawEvent("community", "Неполное время", start_iso="2026-12-05T19"),
            RawEvent("community", "Клуб", event_link=common, start_iso="2026-12-05T19:00:00"),
            RawEvent("community", "Клуб", event_link=common, start_iso="2026-12-06T19:00:00"),
            RawEvent("community", "Митап", event_link=common, start_iso="2026-12-05T19:00:00"),
            RawEvent("community", "Ночной показ", start_iso="2026-12-05T00:00:00-03:00",
                     raw_date_text="00:00"),
            RawEvent("sodre", "Опера", start_iso="2026-12-05T17:00:00"),
            RawEvent("sodre", "Выставка", start_iso="2026-12-04T17:00:00", end_iso="2026-12-06T17:00:00"),
        ], [], lookahead_days=7, now_utc=self.now)
        self.assertEqual(batch.dropped_undated, 3)
        self.assertEqual([ev.theme_hint for ev in batch.events].count("community"), 4)
        items = [{
            "event_ids": [ev.event_id],
            "topic": "community" if ev.title == "Опера" else "sports",
            "title": ev.title,
            "is_multiday": ev.title == "Выставка",
            "time_label": "11:00",
        } for ev in batch.events]
        sections, dropped = verify_events_items(items, batch)
        self.assertEqual(dropped, 0)
        self.assertEqual(list(sections), ["2026-12-05", "multi", "community"])
        self.assertEqual([card.date_label for card in sections["community"]],
                         ["Сб 5 дек, 00:00", "Сб 5 дек, 19:00", "Сб 5 дек, 19:00", "Вс 6 дек, 19:00"])

        rendered = render_events_messages(
            sections, window_start_local=batch.window_start_local, window_end_local=batch.window_end_local,
        )
        html = rendered[0]
        self.assertLess(html.index("Идёт несколько дней"), html.index("Мероприятия комьюнити"))
        self.assertIn("🤝 <b>Мероприятия комьюнити</b>", html)
        self.assertIn("🗓 Сб 5 дек, 19:00", html)

        clubs = [ev.event_id for ev in batch.events if ev.title == "Клуб"]
        opera = next(ev.event_id for ev in batch.events if ev.title == "Опера")
        mixed_sections, mixed_dropped = verify_events_items([{
            "event_ids": [opera, clubs[0]], "title": "Клуб и опера", "topic": "community",
        }], batch)
        self.assertEqual(mixed_sections, {})
        self.assertEqual(mixed_dropped, 1)

        trimmed = render_events_messages(
            sections, window_start_local=batch.window_start_local,
            window_end_local=batch.window_end_local, max_len=350, max_messages=1,
        )
        self.assertEqual(len(trimmed), 1)
        self.assertLessEqual(len(trimmed[0]), 350)
        self.assertIn("Мероприятия комьюнити", trimmed[0])

        sections, _ = verify_events_items([{
            "event_ids": clubs, "title": "Клуб по выходным", "topic": "community",
            "is_multiday": True, "time_label": "Вт–Ср 1–2 дек, 11:00",
        }], batch)
        self.assertEqual(sections["community"][0].date_label, "Сб 5 дек – Вс 6 дек, 19:00")
        rendered = render_events_messages(
            sections, window_start_local=batch.window_start_local, window_end_local=batch.window_end_local,
        )
        self.assertIn("Сб 5 дек – Вс 6 дек, 19:00", rendered[0])
        self.assertNotIn("11:00", rendered[0])

    async def test_weekly_and_weekend_pipeline_account_for_both_model_calls(self) -> None:
        self.archive("public_chat", [self.message(
            1, "В субботу 5 декабря в 19:00 собираемся на настольные игры!"
        )])
        self.digest.save(DigestSettings(target_channel_id=-100789, cursors={"public_chat": 200}))
        es = EventsStore(self.root / "events.json")
        es.update(enabled_sources=["community"])
        config = BotConfig(CHATS_ARCHIVE_DIR=self.archive_dir)
        no_holidays = AsyncMock(side_effect=AssertionError("community should not warm up UruguayAPI"))
        for mode, expected_start in (("weekly", "2026-11-29"), ("weekend", "2026-12-04")):
            with self.subTest(mode=mode):
                async def generate(**kwargs):
                    if "events" in kwargs["schema"]["properties"]:
                        self.assertIn(f"{expected_start} .. 2026-12-06", kwargs["user_text"])
                        return {"events": [_community_event()]}, "extractor", 31, 13
                    self.assertIn("источник=community", kwargs["user_text"])
                    return {"items": [{
                        "event_ids": ["E1"], "topic": "community", "title": "Клуб настольных игр",
                        "time_label": "", "venue": "", "price_label": "", "summary": "Открытая встреча.",
                        "is_multiday": False,
                    }]}, "curator", 51, 17

                fake_bot = _FakeBot()
                llm = AsyncMock(side_effect=generate)
                outcome = await bot.perform_events_digest_run(
                    fake_bot, mode=mode, notify_chat_ids=[123], active_events_store=es,
                    active_digest_store=self.digest, active_chat_store=self.chats, active_cfg=config,
                    active_llm_client=SimpleNamespace(generate_structured_json=llm),
                    active_api_client=SimpleNamespace(fetch_holidays=no_holidays), now_utc=self.now,
                )
                self.assertEqual(outcome.status, "ok", outcome.error)
                self.assertEqual((outcome.input_tokens, outcome.output_tokens), (82, 30))
                self.assertIn("🤝 <b>Мероприятия комьюнити</b>", fake_bot.sent[0]["text"])
                self.assertIn("🗓 Сб 5 дек, 19:00", fake_bot.sent[0]["text"])
                self.assertIn("https://t.me/public_chat/1", fake_bot.sent[0]["text"])
                self.assertIn("in 82 / out 30", fake_bot.sent[1]["text"])
                self.assertEqual(llm.await_count, 2)
        no_holidays.assert_not_awaited()
        self.assertEqual((es.load().total_input_tokens, es.load().total_output_tokens), (164, 60))
        self.assertEqual(self.digest.load().cursors, {"public_chat": 200})


if __name__ == "__main__":
    unittest.main()
