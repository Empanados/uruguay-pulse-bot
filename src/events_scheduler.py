import asyncio
from datetime import date, datetime, timedelta, timezone
import logging
from typing import Awaitable, Callable, List, Optional, Tuple
from zoneinfo import ZoneInfo

from src.events_store import (
    EventsSettings,
    EventsStore,
    WEEKDAY_SHORT_RU,
)

logger = logging.getLogger(__name__)

DEFAULT_MISFIRE_GRACE_HOURS = 12


def _parse_iso_utc(raw: Optional[str]) -> Optional[datetime]:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def _parse_hh_mm(run_time: str) -> Tuple[int, int]:
    hh_str, mm_str = run_time.split(":", 1)
    return int(hh_str), int(mm_str)


def build_events_slot_key(weekday: int, run_time: str, local_date: date) -> str:
    return f"weekly_{int(weekday)}_{run_time}_{local_date.isoformat()}"


def build_weekend_slot_key(weekday: int, run_time: str, local_date: date) -> str:
    return f"weekend_{int(weekday)}_{run_time}_{local_date.isoformat()}"


def _get_due_slot_for(
    *,
    enabled: bool,
    weekday: int,
    run_time: str,
    timezone_name: str,
    updated_at: Optional[str],
    last_slot_key: Optional[str],
    key_builder: Callable[[int, str, date], str],
    now_utc: Optional[datetime] = None,
    misfire_grace_hours: int = DEFAULT_MISFIRE_GRACE_HOURS,
) -> Optional[Tuple[str, datetime]]:
    if not enabled:
        return None

    ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    tz = ZoneInfo(timezone_name)
    ref_local = ref_utc.astimezone(tz)
    base_date = ref_local.date()
    hh, mm = _parse_hh_mm(run_time)

    grace_hours = max(0, int(misfire_grace_hours))
    grace_delta = timedelta(hours=grace_hours)
    lookback_days = max(2, (grace_hours // 24) + 2)

    best_candidate: Optional[Tuple[datetime, date, datetime]] = None
    for day_offset in range(-lookback_days, 2):
        d = base_date + timedelta(days=day_offset)
        if d.weekday() != weekday:
            continue
        local_dt = datetime(d.year, d.month, d.day, hh, mm, tzinfo=tz)
        slot_utc = local_dt.astimezone(timezone.utc)
        if slot_utc > ref_utc:
            continue
        if (ref_utc - slot_utc) > grace_delta:
            continue
        slot_local_dt = slot_utc.astimezone(tz)
        if best_candidate is None or slot_utc > best_candidate[0]:
            best_candidate = (slot_utc, d, slot_local_dt)

    if best_candidate is None:
        return None

    slot_utc, slot_date, slot_local_dt = best_candidate

    updated_utc = _parse_iso_utc(updated_at)
    if updated_utc is not None and slot_utc < updated_utc:
        return None

    # Each edition has one slot per local date, even if its scheduled time changes.
    if last_slot_key and last_slot_key.endswith(f"_{slot_date.isoformat()}"):
        return None

    return key_builder(weekday, run_time, slot_date), slot_local_dt


def _compute_next_run_for(
    *,
    due_slot: Optional[Tuple[str, datetime]],
    weekday: int,
    run_time: str,
    timezone_name: str,
    ref_utc: datetime,
) -> datetime:
    if due_slot is not None:
        return due_slot[1]

    tz = ZoneInfo(timezone_name)
    base_date = ref_utc.astimezone(tz).date()
    hh, mm = _parse_hh_mm(run_time)

    candidates: List[datetime] = []
    for day_offset in range(-1, 9):
        d = base_date + timedelta(days=day_offset)
        if d.weekday() != weekday:
            continue
        local_dt = datetime(d.year, d.month, d.day, hh, mm, tzinfo=tz)
        slot_utc = local_dt.astimezone(timezone.utc)
        if slot_utc > ref_utc:
            candidates.append(slot_utc)

    next_utc = min(candidates)
    return next_utc.astimezone(tz)


def get_due_events_slot(
    settings: EventsSettings,
    now_utc: Optional[datetime] = None,
    *,
    misfire_grace_hours: int = DEFAULT_MISFIRE_GRACE_HOURS,
) -> Optional[Tuple[str, datetime]]:
    """
    Возвращает (slot_key, slot_dt_local), если наступил еженедельный слот афиши
    в пределах misfire_grace_hours и он ещё не выполнялся.
    """
    cfg = settings.normalized()
    return _get_due_slot_for(
        enabled=cfg.enabled,
        weekday=cfg.weekday,
        run_time=cfg.run_time,
        timezone_name=cfg.timezone,
        updated_at=cfg.updated_at,
        last_slot_key=cfg.last_slot_key,
        key_builder=build_events_slot_key,
        now_utc=now_utc,
        misfire_grace_hours=misfire_grace_hours,
    )


def get_due_weekend_slot(
    settings: EventsSettings,
    now_utc: Optional[datetime] = None,
    *,
    misfire_grace_hours: int = DEFAULT_MISFIRE_GRACE_HOURS,
) -> Optional[Tuple[str, datetime]]:
    """
    Возвращает (slot_key, slot_dt_local), если наступил слот афиши выходного дня
    в пределах misfire_grace_hours и он ещё не выполнялся.
    """
    cfg = settings.normalized()
    return _get_due_slot_for(
        enabled=cfg.weekend_enabled,
        weekday=cfg.weekend_weekday,
        run_time=cfg.weekend_run_time,
        timezone_name=cfg.timezone,
        updated_at=cfg.weekend_updated_at,
        last_slot_key=cfg.weekend_last_slot_key,
        key_builder=build_weekend_slot_key,
        now_utc=now_utc,
        misfire_grace_hours=misfire_grace_hours,
    )


def compute_next_events_run(
    settings: EventsSettings,
    now_utc: Optional[datetime] = None,
    *,
    misfire_grace_hours: int = DEFAULT_MISFIRE_GRACE_HOURS,
) -> datetime:
    """Возвращает локальное время ближайшего запуска еженедельной афиши по расписанию."""
    cfg = settings.normalized()
    ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    due = get_due_events_slot(
        cfg,
        now_utc=ref_utc,
        misfire_grace_hours=misfire_grace_hours,
    )
    return _compute_next_run_for(
        due_slot=due,
        weekday=cfg.weekday,
        run_time=cfg.run_time,
        timezone_name=cfg.timezone,
        ref_utc=ref_utc,
    )


def compute_next_weekend_run(
    settings: EventsSettings,
    now_utc: Optional[datetime] = None,
    *,
    misfire_grace_hours: int = DEFAULT_MISFIRE_GRACE_HOURS,
) -> datetime:
    """Возвращает локальное время ближайшего запуска афиши на выходные по расписанию."""
    cfg = settings.normalized()
    ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    due = get_due_weekend_slot(
        cfg,
        now_utc=ref_utc,
        misfire_grace_hours=misfire_grace_hours,
    )
    return _compute_next_run_for(
        due_slot=due,
        weekday=cfg.weekend_weekday,
        run_time=cfg.weekend_run_time,
        timezone_name=cfg.timezone,
        ref_utc=ref_utc,
    )


def format_events_schedule_line(
    settings: EventsSettings,
    now_utc: Optional[datetime] = None,
) -> str:
    cfg = settings.normalized()
    wd_short = WEEKDAY_SHORT_RU[cfg.weekday]
    if not cfg.enabled:
        return f"⏸ выключено ({wd_short} {cfg.run_time})"
    nxt = compute_next_events_run(cfg, now_utc=now_utc)
    return f"🟢 {wd_short} в {cfg.run_time} · след.: {nxt.strftime('%d.%m %H:%M')}"


def format_weekend_schedule_line(
    settings: EventsSettings,
    now_utc: Optional[datetime] = None,
) -> str:
    cfg = settings.normalized()
    wd_short = WEEKDAY_SHORT_RU[cfg.weekend_weekday]
    if not cfg.weekend_enabled:
        return f"⏸ выключено ({wd_short} {cfg.weekend_run_time})"
    nxt = compute_next_weekend_run(cfg, now_utc=now_utc)
    return f"🟢 {wd_short} в {cfg.weekend_run_time} · след.: {nxt.strftime('%d.%m %H:%M')}"


async def _run_scheduler_tick_impl(
    *,
    due: Optional[Tuple[str, datetime]],
    label: str,
    mark_started: Callable[[str], EventsSettings],
    mark_finished: Callable[[str, str, str], EventsSettings],
    run_callback: Callable[[str], Awaitable[Tuple[str, str]]],
    can_run: Optional[Callable[[], bool]] = None,
) -> bool:
    if due is None:
        return False

    if can_run is not None and not can_run():
        logger.debug("🎭 Пропуск тика %s: целевой канал пока не готов (can_run=False).", label)
        return False

    slot_key, slot_dt = due
    logger.info("🎭 Сработало расписание %s: slot=%s (%s)", label, slot_key, slot_dt.isoformat())
    mark_started(slot_key)
    try:
        status, summary = await run_callback(slot_key)
    except asyncio.CancelledError:
        try:
            mark_finished(slot_key, "interrupted", "Прервано перезапуском сервиса")
        except Exception:
            pass
        raise
    except Exception as e:
        logger.exception("Ошибка плановой публикации %s (%s): %s", label, slot_key, e)
        mark_finished(slot_key, "error", str(e))
        return True

    mark_finished(slot_key, status, summary)
    return True


async def run_events_scheduler_tick(
    events_store: EventsStore,
    run_callback: Callable[[str], Awaitable[Tuple[str, str]]],
    *,
    can_run: Optional[Callable[[], bool]] = None,
    now_utc: Optional[datetime] = None,
) -> bool:
    """Проверяет один тик еженедельного расписания афиши; возвращает True, если был выполнен запуск."""
    settings = events_store.load()
    due = get_due_events_slot(settings, now_utc=now_utc)
    return await _run_scheduler_tick_impl(
        due=due,
        label="афиши",
        mark_started=lambda k: events_store.mark_slot_started(k, now_utc=now_utc),
        mark_finished=lambda k, st, sm: events_store.mark_slot_finished(k, st, sm, now_utc=now_utc),
        run_callback=run_callback,
        can_run=can_run,
    )


async def run_weekend_scheduler_tick(
    events_store: EventsStore,
    run_callback: Callable[[str], Awaitable[Tuple[str, str]]],
    *,
    can_run: Optional[Callable[[], bool]] = None,
    now_utc: Optional[datetime] = None,
) -> bool:
    """Проверяет один тик расписания афиши выходного дня; возвращает True, если был выполнен запуск."""
    settings = events_store.load()
    due = get_due_weekend_slot(settings, now_utc=now_utc)
    return await _run_scheduler_tick_impl(
        due=due,
        label="афиши выходного дня",
        mark_started=lambda k: events_store.mark_weekend_slot_started(k, now_utc=now_utc),
        mark_finished=lambda k, st, sm: events_store.mark_weekend_slot_finished(
            k, st, sm, now_utc=now_utc
        ),
        run_callback=run_callback,
        can_run=can_run,
    )


def _compute_idle_sleep_seconds(
    settings: EventsSettings,
    *,
    min_interval: float = 20.0,
    max_interval: float = 1800.0,
    now_utc: Optional[datetime] = None,
) -> float:
    """Вычисляет оптимальную паузу до следующей проверки расписания афиши (weekly и weekend)."""
    cfg = settings.normalized()
    if not cfg.enabled and not cfg.weekend_enabled:
        return max_interval

    ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    deltas: List[float] = []
    if cfg.enabled:
        nxt_weekly = compute_next_events_run(cfg, now_utc=ref_utc).astimezone(timezone.utc)
        deltas.append((nxt_weekly - ref_utc).total_seconds())
    if cfg.weekend_enabled:
        nxt_weekend = compute_next_weekend_run(cfg, now_utc=ref_utc).astimezone(timezone.utc)
        deltas.append((nxt_weekend - ref_utc).total_seconds())

    delta = min(deltas)
    if delta <= 0:
        return 1.0
    if delta <= min_interval:
        return max(1.0, delta + 0.5)
    return min(max_interval, max(min_interval, delta - 5.0))


async def events_scheduler_loop(
    events_store: EventsStore,
    run_callback: Callable[[str], Awaitable[Tuple[str, str]]],
    *,
    weekend_run_callback: Optional[Callable[[str], Awaitable[Tuple[str, str]]]] = None,
    can_run: Optional[Callable[[], bool]] = None,
    poll_interval_seconds: float = 20.0,
    max_idle_interval_seconds: float = 1800.0,
) -> None:
    """Фоновый цикл расписания афиши с адаптивным сном и мгновенным пробуждением."""
    wake_event = asyncio.Event()
    events_store.attach_wake_event(wake_event)
    logger.info(
        "🎭 Планировщик афиши запущен (интервал %.0f–%.0fs).",
        poll_interval_seconds,
        max_idle_interval_seconds,
    )
    while True:
        wake_event.clear()
        try:
            await run_events_scheduler_tick(
                events_store,
                run_callback,
                can_run=can_run,
            )
            if weekend_run_callback is not None:
                await run_weekend_scheduler_tick(
                    events_store,
                    weekend_run_callback,
                    can_run=can_run,
                )
            sleep_for = _compute_idle_sleep_seconds(
                events_store.load(),
                min_interval=poll_interval_seconds,
                max_interval=max_idle_interval_seconds,
            )
        except asyncio.CancelledError:
            logger.info("🎭 Планировщик афиши остановлен.")
            raise
        except Exception as e:
            logger.exception("Ошибка в цикле планировщика афиши: %s", e)
            sleep_for = poll_interval_seconds

        try:
            await asyncio.wait_for(wake_event.wait(), timeout=sleep_for)
        except asyncio.TimeoutError:
            pass
