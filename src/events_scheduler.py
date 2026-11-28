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
    if not cfg.enabled:
        return None

    ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    tz = ZoneInfo(cfg.timezone)
    ref_local = ref_utc.astimezone(tz)
    base_date = ref_local.date()
    hh, mm = _parse_hh_mm(cfg.run_time)

    grace_hours = max(0, int(misfire_grace_hours))
    grace_delta = timedelta(hours=grace_hours)
    lookback_days = max(2, (grace_hours // 24) + 2)

    best_candidate: Optional[Tuple[datetime, date, datetime]] = None
    for day_offset in range(-lookback_days, 2):
        d = base_date + timedelta(days=day_offset)
        if d.weekday() != cfg.weekday:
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

    updated_utc = _parse_iso_utc(cfg.updated_at)
    if updated_utc is not None and slot_utc < updated_utc:
        return None

    slot_key = build_events_slot_key(cfg.weekday, cfg.run_time, slot_date)
    if cfg.last_slot_key == slot_key:
        return None

    return slot_key, slot_local_dt


def compute_next_events_run(
    settings: EventsSettings,
    now_utc: Optional[datetime] = None,
    *,
    misfire_grace_hours: int = DEFAULT_MISFIRE_GRACE_HOURS,
) -> datetime:
    """Возвращает локальное время ближайшего запуска афиши по расписанию."""
    cfg = settings.normalized()
    ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)

    due = get_due_events_slot(
        cfg,
        now_utc=ref_utc,
        misfire_grace_hours=misfire_grace_hours,
    )
    if due is not None:
        return due[1]

    tz = ZoneInfo(cfg.timezone)
    base_date = ref_utc.astimezone(tz).date()
    hh, mm = _parse_hh_mm(cfg.run_time)

    candidates: List[datetime] = []
    for day_offset in range(-1, 9):
        d = base_date + timedelta(days=day_offset)
        if d.weekday() != cfg.weekday:
            continue
        local_dt = datetime(d.year, d.month, d.day, hh, mm, tzinfo=tz)
        slot_utc = local_dt.astimezone(timezone.utc)
        if slot_utc > ref_utc:
            candidates.append(slot_utc)

    next_utc = min(candidates)
    return next_utc.astimezone(tz)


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


async def run_events_scheduler_tick(
    events_store: EventsStore,
    run_callback: Callable[[str], Awaitable[Tuple[str, str]]],
    *,
    can_run: Optional[Callable[[], bool]] = None,
    now_utc: Optional[datetime] = None,
) -> bool:
    """Проверяет один тик расписания афиши; возвращает True, если был выполнен запуск."""
    settings = events_store.load()
    due = get_due_events_slot(settings, now_utc=now_utc)
    if due is None:
        return False

    if can_run is not None and not can_run():
        logger.debug("🎭 Пропуск тика афиши: целевой канал пока не готов (can_run=False).")
        return False

    slot_key, slot_dt = due
    logger.info("🎭 Сработало расписание афиши: slot=%s (%s)", slot_key, slot_dt.isoformat())
    events_store.mark_slot_started(slot_key, now_utc=now_utc)
    try:
        status, summary = await run_callback(slot_key)
    except asyncio.CancelledError:
        try:
            events_store.mark_slot_finished(
                slot_key,
                "interrupted",
                "Прервано перезапуском сервиса",
                now_utc=now_utc,
            )
        except Exception:
            pass
        raise
    except Exception as e:
        logger.exception("Ошибка плановой публикации афиши (%s): %s", slot_key, e)
        events_store.mark_slot_finished(slot_key, "error", str(e), now_utc=now_utc)
        return True

    events_store.mark_slot_finished(slot_key, status, summary, now_utc=now_utc)
    return True


def _compute_idle_sleep_seconds(
    settings: EventsSettings,
    *,
    min_interval: float = 20.0,
    max_interval: float = 1800.0,
    now_utc: Optional[datetime] = None,
) -> float:
    """Вычисляет оптимальную паузу до следующей проверки расписания афиши."""
    if not settings.enabled:
        return max_interval
    ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    nxt = compute_next_events_run(settings, now_utc=ref_utc).astimezone(timezone.utc)
    delta = (nxt - ref_utc).total_seconds()
    if delta <= 0:
        return 1.0
    if delta <= min_interval:
        return max(1.0, delta + 0.5)
    return min(max_interval, max(min_interval, delta - 5.0))


async def events_scheduler_loop(
    events_store: EventsStore,
    run_callback: Callable[[str], Awaitable[Tuple[str, str]]],
    *,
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
