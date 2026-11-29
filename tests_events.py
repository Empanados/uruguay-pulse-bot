import asyncio
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
import stat
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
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
from src.events_sources import EventSourceRegistry, RawEvent, SourceFetchResult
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


class TestEventsStoreAndConfig(unittest.TestCase):
    def test_defaults_and_config_env(self) -> None:
        settings = EventsSettings()
        self.assertFalse(settings.enabled)
        self.assertEqual(settings.weekday, 6)
        self.assertEqual(settings.run_time, "20:00")
        self.assertEqual(settings.lookahead_days, 7)
        self.assertEqual(settings.max_messages, 1)
        self.assertEqual(tuple(settings.categories_filter), DEFAULT_EVENT_CATEGORIES)
        self.assertIn("deportes", settings.categories_filter)
        self.assertNotIn("institucional", settings.categories_filter)
        self.assertEqual(len(settings.categories_filter), 10)
        self.assertEqual(tuple(settings.enabled_sources), ALL_EVENT_SOURCES)
        self.assertEqual(len(settings.enabled_sources), 6)

        with tempfile.TemporaryDirectory() as tmp:
            env = {
                "TELEGRAM_BOT_TOKEN": "123:abc",
                "STORAGE_DIR": tmp,
                "URUGUAY_API_BASE_URL": "https://example.test",
                "URUGUAY_API_TIMEOUT": "999",
                "URUGUAY_API_MAX_RETRIES": "99",
                "URUGUAY_API_REDTICKETS_DETAILS": "true",
            }
            with patch.dict(os.environ, env, clear=False):
                cfg = BotConfig.from_env()
                self.assertEqual(cfg.EVENTS_CONFIG_PATH, Path(tmp) / "events_settings.json")
                self.assertEqual(cfg.URUGUAY_API_BASE_URL, "https://example.test")
                self.assertEqual(cfg.URUGUAY_API_TIMEOUT, 120.0)
                self.assertEqual(cfg.URUGUAY_API_MAX_RETRIES, 5)
                self.assertTrue(cfg.URUGUAY_API_REDTICKETS_DETAILS)
                cfg.EVENTS_CONFIG_PATH.write_text("{}", encoding="utf-8")
                os.chmod(cfg.EVENTS_CONFIG_PATH, 0o644)
                cfg.ensure_dirs()
                mode = stat.S_IMODE(cfg.EVENTS_CONFIG_PATH.stat().st_mode)
                self.assertEqual(mode, 0o600)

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
            self.assertEqual(s1.run_time, "20:00")
            self.assertEqual(s1.lookahead_days, 7)
            self.assertEqual(s1.weekend_weekday, 4)
            self.assertEqual(s1.weekend_run_time, "20:00")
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
            self.assertEqual(pinned.run_time, "20:00")
            self.assertEqual(pinned.lookahead_days, 7)
            self.assertEqual(pinned.weekend_weekday, 4)
            self.assertEqual(pinned.weekend_run_time, "20:00")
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
        settings = EventsSettings(enabled=True, weekday=6, run_time="20:00", timezone="America/Montevideo")

        # Exact match: Sun 2026-11-29 20:00 -03:00
        sun_20 = datetime(2026, 11, 29, 20, 0, tzinfo=tz).astimezone(timezone.utc)
        due = get_due_events_slot(settings, now_utc=sun_20)
        self.assertIsNotNone(due)
        self.assertEqual(due[0], "weekly_6_20:00_2026-11-29")

        # Within 12h misfire grace: Mon 06:00 (10h after Sun 20:00)
        mon_06 = datetime(2026, 11, 30, 6, 0, tzinfo=tz).astimezone(timezone.utc)
        due_catchup = get_due_events_slot(settings, now_utc=mon_06)
        self.assertIsNotNone(due_catchup)
        self.assertEqual(due_catchup[0], "weekly_6_20:00_2026-11-29")

        # Past 12h misfire grace: Mon 09:00 (13h after Sun 20:00)
        mon_09 = datetime(2026, 11, 30, 9, 0, tzinfo=tz).astimezone(timezone.utc)
        self.assertIsNone(get_due_events_slot(settings, now_utc=mon_09))
        nxt = compute_next_events_run(settings, now_utc=mon_09)
        self.assertEqual(nxt.date(), date(2026, 12, 6))

        # No firing when updated_at > slot_utc
        reconfigured = EventsSettings(
            enabled=True,
            weekday=6,
            run_time="20:00",
            timezone="America/Montevideo",
            updated_at=(sun_20 + timedelta(minutes=5)).isoformat(),
        )
        self.assertIsNone(get_due_events_slot(reconfigured, now_utc=mon_06))

        # No duplicate fire when last_slot_key matches
        already_ran = EventsSettings(
            enabled=True,
            weekday=6,
            run_time="20:00",
            timezone="America/Montevideo",
            last_slot_key=build_events_slot_key(6, "20:00", date(2026, 11, 29)),
        )
        self.assertIsNone(get_due_events_slot(already_ran, now_utc=mon_06))

    async def test_scheduler_tick_skips_when_can_run_false(self) -> None:
        tz = ZoneInfo("America/Montevideo")
        sun_20 = datetime(2026, 11, 29, 20, 0, tzinfo=tz).astimezone(timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            store = EventsStore(Path(tmp) / "events.json")
            store.save(EventsSettings(enabled=True, weekday=6, run_time="20:00"))
            called = False

            async def _run_cb(slot_key: str):
                nonlocal called
                called = True
                return "ok", "done"

            ran = await run_events_scheduler_tick(
                store,
                _run_cb,
                can_run=lambda: False,
                now_utc=sun_20,
            )
            self.assertFalse(ran)
            self.assertFalse(called)
            self.assertIsNone(store.load().last_slot_key)

            ran2 = await run_events_scheduler_tick(
                store,
                _run_cb,
                can_run=lambda: True,
                now_utc=sun_20,
            )
            self.assertTrue(ran2)
            self.assertTrue(called)
            self.assertEqual(store.load().last_slot_key, "weekly_6_20:00_2026-11-29")

    async def test_default_disabled_does_not_trigger_scheduler(self) -> None:
        tz = ZoneInfo("America/Montevideo")
        sun_20 = datetime(2026, 11, 29, 20, 0, tzinfo=tz).astimezone(timezone.utc)
        default_settings = EventsSettings(weekday=6, run_time="20:00", timezone="America/Montevideo")
        self.assertFalse(default_settings.enabled)
        self.assertIsNone(get_due_events_slot(default_settings, now_utc=sun_20))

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
                now_utc=sun_20,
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
        # Sunday 20:00 -> Mon 30.11 .. Sun 06.12
        self.assertEqual(
            compute_events_window(datetime(2026, 11, 29, 20, 0, tzinfo=tz), 7),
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
        # Friday 2026-11-27 20:00 Montevideo
        fri_evening_utc = datetime(2026, 11, 27, 20, 0, tzinfo=tz).astimezone(timezone.utc)
        # Saturday 2026-11-28 06:00 Montevideo (10h after Friday 20:00 -> within 12h grace)
        sat_morning_ok_utc = datetime(2026, 11, 28, 6, 0, tzinfo=tz).astimezone(timezone.utc)
        # Saturday 2026-11-28 09:00 Montevideo (13h after Friday 20:00 -> past 12h grace)
        sat_morning_late_utc = datetime(2026, 11, 28, 9, 0, tzinfo=tz).astimezone(timezone.utc)

        with tempfile.TemporaryDirectory() as tmp:
            es = EventsStore(Path(tmp) / "events.json")
            ds = DigestStore(Path(tmp) / "digest.json")
            ds.save(DigestSettings(target_channel_id=-100888, target_channel_title="Weekend Channel"))

            defaults = es.load()
            self.assertFalse(defaults.weekend_enabled)
            self.assertEqual(defaults.weekend_weekday, 4)
            self.assertEqual(defaults.weekend_run_time, "20:00")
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
                now_utc=datetime(2026, 11, 27, 19, 0, tzinfo=tz).astimezone(timezone.utc),
            )
            self.assertEqual(_format_events_status_short(wknd_only, ds.load(), cfg), "🟢 вых. Пт 20:00")

            # Due slot checks
            due = get_due_weekend_slot(wknd_only, now_utc=fri_evening_utc)
            self.assertIsNotNone(due)
            self.assertEqual(due[0], build_weekend_slot_key(4, "20:00", date(2026, 11, 27)))
            self.assertIsNotNone(get_due_weekend_slot(wknd_only, now_utc=sat_morning_ok_utc))
            self.assertIsNone(get_due_weekend_slot(wknd_only, now_utc=sat_morning_late_utc))

            next_run = compute_next_weekend_run(wknd_only, now_utc=fri_evening_utc)
            self.assertEqual(next_run.date(), date(2026, 11, 27))

            # run_weekend_scheduler_tick executes once per slot
            ran = await run_weekend_scheduler_tick(
                es,
                lambda k: asyncio.sleep(0, result=("ok", f"published {k}")),
                now_utc=fri_evening_utc,
            )
            self.assertTrue(ran)
            self.assertEqual(es.load().weekend_last_run_status, "ok")
            ran_again = await run_weekend_scheduler_tick(
                es,
                lambda k: asyncio.sleep(0, result=("ok", "dup")),
                now_utc=sat_morning_ok_utc,
            )
            self.assertFalse(ran_again)

            # perform_events_digest_run(mode="weekend") on Friday 20:00 covers Sat-Sun (28.11 - 29.11)
            class _WeekendRegistry:
                async def fetch_enabled(self, enabled_ids, *, lookahead_days, now_local, warmup_fn=None):
                    from src.events_sources import AggregatedFetchResult

                    assert lookahead_days == 2
                    ev_sat = RawEvent(
                        source="montevideo",
                        title="Sat Show",
                        start_iso="2026-11-28T20:00:00-03:00",
                        event_link="https://montevideo.gub.uy/sat",
                        category_slug="musica",
                    )
                    return AggregatedFetchResult(
                        events=[ev_sat],
                        source_results=[SourceFetchResult(source_id="montevideo", ok=True, events=[ev_sat])],
                    )

            async def wknd_llm_req(model: str, payload: dict) -> tuple[int, str]:
                return 200, json.dumps({
                    "candidates": [{
                        "content": {
                            "parts": [{
                                "text": json.dumps({
                                    "items": [{
                                        "event_ids": ["E1"],
                                        "topic": "music_party",
                                        "is_multiday": False,
                                        "title": "Субботний концерт",
                                        "time_label": "20:00",
                                        "venue": "Teatro Solís",
                                        "price_label": "Бесплатно",
                                        "summary": "Отличный вечер.",
                                    }]
                                })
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
                now_utc=fri_evening_utc,
            )
            self.assertEqual(outcome.status, "ok")
            self.assertEqual(outcome.published_messages, 1)
            msg_html = fake_bot.sent[0]["text"]
            self.assertIn("🎭 <b>Культурные события на выходные (28.11 – 29.11)</b>", msg_html)
            self.assertIn("🗓 <b>Суббота, 28 ноября</b>", msg_html)
            # Saturday morning misfire catch-up (sat_morning_ok_utc) MUST still cover Sat-Sun (28.11 - 29.11)
            # and manual weekend run (record_stats=True) must update weekend_last_run_* without overwriting weekly last_run_*
            es.mark_slot_finished(
                build_events_slot_key(6, "20:00", date(2026, 11, 22)),
                "ok",
                "weekly ok",
                now_utc=fri_evening_utc,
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
                now_utc=sat_morning_ok_utc,
            )
            self.assertEqual(sat_outcome.status, "ok")
            sat_html = sat_bot.sent[0]["text"]
            self.assertIn("🎭 <b>Культурные события на выходные (28.11 – 29.11)</b>", sat_html)
            self.assertIn("🗓 <b>Суббота, 28 ноября</b>", sat_html)
            reloaded = es.load()
            self.assertEqual(reloaded.last_run_summary, "weekly ok")
            self.assertEqual(reloaded.weekend_last_run_status, "ok")
            self.assertIn("карточек: 1", reloaded.weekend_last_run_summary or "")


if __name__ == "__main__":
    unittest.main()
