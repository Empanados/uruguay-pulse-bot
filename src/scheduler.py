import asyncio
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
import json
import logging
import re
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from src.atomic_io import atomic_write_json
from src.config import DEFAULT_BOT_TIMEZONE, normalize_timezone_name

logger = logging.getLogger(__name__)

WEEKDAY_SHORT_RU = ("Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс")
WEEKDAY_FULL_RU = (
    "Понедельник",
    "Вторник",
    "Среда",
    "Четверг",
    "Пятница",
    "Суббота",
    "Воскресенье",
)
WEEKDAY_ACCUSATIVE_RU = (
    "понедельник",
    "вторник",
    "среду",
    "четверг",
    "пятницу",
    "субботу",
    "воскресенье",
)
TIME_PRESETS: Tuple[Tuple[int, int], ...] = (
    (8, 0),
    (9, 0),
    (12, 0),
    (18, 0),
    (21, 0),
    (23, 0),
)
DEFAULT_GRACE_MINUTES = 30
_TIME_RE = re.compile(r"^\s*(\d{1,2})\s*[:.\s]\s*(\d{2})\s*$")


def parse_time_hhmm(raw: str) -> Tuple[int, int]:
    """Разбирает строку времени формата ЧЧ:ММ (например '09:00' или '21:30')."""
    match = _TIME_RE.match(raw or "")
    if not match:
        raise ValueError("Неверный формат времени. Укажите ЧЧ:ММ, например 09:00 или 21:30.")
    hour = int(match.group(1))
    minute = int(match.group(2))
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ValueError("Часы должны быть от 0 до 23, а минуты от 00 до 59.")
    return hour, minute


def validate_timezone_name(raw: str) -> str:
    """Строгая проверка IANA-названия часового пояса для пользовательского ввода."""
    candidate = (raw or "").strip()
    if not candidate:
        raise ValueError("Укажите часовой пояс, например America/Montevideo.")
    try:
        ZoneInfo(candidate)
    except ZoneInfoNotFoundError as exc:
        raise ValueError(
            f"Неизвестный часовой пояс '{candidate}'. Пример корректного имени: America/Montevideo или Europe/Moscow."
        ) from exc
    return candidate


@dataclass
class ScheduleSettings:
    """Единое расписание автоматической выгрузки всех отслеживаемых чатов."""

    enabled: bool = False
    weekday: int = 0  # 0=Пн .. 6=Вс
    hour: int = 9
    minute: int = 0
    timezone: str = DEFAULT_BOT_TIMEZONE
    updated_at: Optional[str] = None
    last_slot_key: Optional[str] = None
    last_run_at: Optional[str] = None
    last_run_status: Optional[str] = None
    last_run_summary: Optional[str] = None

    def normalized(self, fallback_tz: str = DEFAULT_BOT_TIMEZONE) -> "ScheduleSettings":
        wd = int(self.weekday)
        if not 0 <= wd <= 6:
            wd = 0
        hr = max(0, min(23, int(self.hour)))
        mn = max(0, min(59, int(self.minute)))
        tz = normalize_timezone_name(self.timezone, default=fallback_tz)
        return ScheduleSettings(
            enabled=bool(self.enabled),
            weekday=wd,
            hour=hr,
            minute=mn,
            timezone=tz,
            updated_at=self.updated_at,
            last_slot_key=self.last_slot_key,
            last_run_at=self.last_run_at,
            last_run_status=self.last_run_status,
            last_run_summary=self.last_run_summary,
        )


def build_slot_key(target_date: date, hour: int, minute: int, tz_name: str) -> str:
    return f"{target_date.isoformat()}_{hour:02d}:{minute:02d}_{tz_name}"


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


def get_due_slot(
    settings: ScheduleSettings,
    now_utc: Optional[datetime] = None,
    grace_minutes: int = DEFAULT_GRACE_MINUTES,
) -> Optional[Tuple[str, datetime]]:
    """
    Возвращает (slot_key, slot_dt_local), если пора запускать плановую выгрузку.
    Учитывает границу полуночи недели и защиту от повторного запуска.
    """
    cfg = settings.normalized()
    if not cfg.enabled:
        return None

    ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    tz = ZoneInfo(cfg.timezone)
    now_local = ref_utc.astimezone(tz)
    updated_utc = _parse_iso_utc(cfg.updated_at)

    days_diff = cfg.weekday - now_local.weekday()
    base_date = now_local.date() + timedelta(days=days_diff)
    grace_delta = timedelta(minutes=max(1, grace_minutes))

    for candidate_date in (base_date - timedelta(days=7), base_date):
        slot_local = datetime(
            candidate_date.year,
            candidate_date.month,
            candidate_date.day,
            cfg.hour,
            cfg.minute,
            tzinfo=tz,
        )
        elapsed = now_local - slot_local
        if timedelta(0) <= elapsed <= grace_delta:
            slot_key = build_slot_key(candidate_date, cfg.hour, cfg.minute, cfg.timezone)
            if cfg.last_slot_key == slot_key:
                continue
            if updated_utc is not None and (updated_utc - slot_local.astimezone(timezone.utc)) >= timedelta(minutes=1):
                continue
            return slot_key, slot_local
    return None


def compute_next_run(
    settings: ScheduleSettings,
    now_utc: Optional[datetime] = None,
    grace_minutes: int = DEFAULT_GRACE_MINUTES,
) -> datetime:
    """Возвращает локальное время ближайшего запуска по расписанию."""
    cfg = settings.normalized()
    ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    tz = ZoneInfo(cfg.timezone)
    now_local = ref_utc.astimezone(tz)

    due = get_due_slot(cfg, now_utc=ref_utc, grace_minutes=grace_minutes)
    if due is not None:
        return due[1]

    days_diff = cfg.weekday - now_local.weekday()
    base_date = now_local.date() + timedelta(days=days_diff)
    for delta_days in (0, 7, 14):
        d = base_date + timedelta(days=delta_days)
        candidate = datetime(d.year, d.month, d.day, cfg.hour, cfg.minute, tzinfo=tz)
        slot_key = build_slot_key(d, cfg.hour, cfg.minute, cfg.timezone)
        if candidate > now_local and cfg.last_slot_key != slot_key:
            return candidate
    fallback_d = base_date + timedelta(days=7)
    return datetime(fallback_d.year, fallback_d.month, fallback_d.day, cfg.hour, cfg.minute, tzinfo=tz)


def format_every_week_phrase(weekday: int, hour: int, minute: int) -> str:
    acc = WEEKDAY_ACCUSATIVE_RU[weekday] if 0 <= weekday <= 6 else WEEKDAY_ACCUSATIVE_RU[0]
    prefix = "Каждую" if weekday in (2, 4, 5) else "Каждое" if weekday == 6 else "Каждый"
    return f"{prefix} {acc} в {hour:02d}:{minute:02d}"


def format_schedule_line(settings: ScheduleSettings, now_utc: Optional[datetime] = None) -> str:
    cfg = settings.normalized()
    short_day = WEEKDAY_SHORT_RU[cfg.weekday]
    hhmm = f"{cfg.hour:02d}:{cfg.minute:02d}"
    if not cfg.enabled:
        return f"⏸ выключено ({short_day} {hhmm}, {cfg.timezone})"
    nxt = compute_next_run(cfg, now_utc=now_utc)
    return f"🟢 {short_day} в {hhmm} ({cfg.timezone}) · след.: {nxt.strftime('%d.%m %H:%M')}"


class ScheduleStore:
    """Персистентное хранилище настроек еженедельной автовыгрузки с in-memory кэшем."""

    def __init__(self, path, default_timezone: str = DEFAULT_BOT_TIMEZONE) -> None:
        self.path = path
        self.default_timezone = normalize_timezone_name(default_timezone)
        self._cached_mtime_ns: Optional[int] = None
        self._cached_settings: Optional[ScheduleSettings] = None
        self._wake_event: Optional[asyncio.Event] = None

    def _notify_changed(self) -> None:
        if self._wake_event is not None:
            self._wake_event.set()

    def attach_wake_event(self, event: asyncio.Event) -> None:
        self._wake_event = event

    def load(self) -> ScheduleSettings:
        if not self.path.exists():
            self._cached_mtime_ns = None
            self._cached_settings = None
            return ScheduleSettings(timezone=self.default_timezone).normalized(self.default_timezone)
        try:
            mtime_ns = self.path.stat().st_mtime_ns
        except OSError:
            mtime_ns = None
        if mtime_ns is not None and mtime_ns == self._cached_mtime_ns and self._cached_settings is not None:
            return ScheduleSettings(**asdict(self._cached_settings))
        try:
            raw: Dict[str, Any] = json.loads(self.path.read_text(encoding="utf-8"))
        except Exception as e:
            logger.warning("Не удалось прочитать %s: %s", self.path, e)
            return ScheduleSettings(timezone=self.default_timezone).normalized(self.default_timezone)
        if not isinstance(raw, dict):
            return ScheduleSettings(timezone=self.default_timezone).normalized(self.default_timezone)
        loaded = ScheduleSettings(
            enabled=bool(raw.get("enabled", False)),
            weekday=int(raw.get("weekday", 0)),
            hour=int(raw.get("hour", 9)),
            minute=int(raw.get("minute", 0)),
            timezone=str(raw.get("timezone") or self.default_timezone),
            updated_at=raw.get("updated_at"),
            last_slot_key=raw.get("last_slot_key"),
            last_run_at=raw.get("last_run_at"),
            last_run_status=raw.get("last_run_status"),
            last_run_summary=raw.get("last_run_summary"),
        ).normalized(self.default_timezone)
        self._cached_mtime_ns = mtime_ns
        self._cached_settings = ScheduleSettings(**asdict(loaded))
        return loaded

    def save(self, settings: ScheduleSettings) -> ScheduleSettings:
        normalized = settings.normalized(self.default_timezone)
        atomic_write_json(self.path, asdict(normalized), mode=0o600)
        try:
            self._cached_mtime_ns = self.path.stat().st_mtime_ns
        except OSError:
            self._cached_mtime_ns = None
        self._cached_settings = ScheduleSettings(**asdict(normalized))
        self._notify_changed()
        return normalized

    def update(
        self,
        *,
        enabled: Optional[bool] = None,
        weekday: Optional[int] = None,
        hour: Optional[int] = None,
        minute: Optional[int] = None,
        timezone_name: Optional[str] = None,
        now_utc: Optional[datetime] = None,
    ) -> ScheduleSettings:
        current = self.load()
        if enabled is not None:
            current.enabled = bool(enabled)
        if weekday is not None:
            if not (0 <= int(weekday) <= 6):
                raise ValueError("День недели должен быть от 0 (Пн) до 6 (Вс).")
            current.weekday = int(weekday)
        if hour is not None:
            if not (0 <= int(hour) <= 23):
                raise ValueError("Час должен быть от 0 до 23.")
            current.hour = int(hour)
        if minute is not None:
            if not (0 <= int(minute) <= 59):
                raise ValueError("Минуты должны быть от 0 до 59.")
            current.minute = int(minute)
        if timezone_name is not None:
            current.timezone = validate_timezone_name(timezone_name)

        ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
        current.updated_at = ref_utc.isoformat(timespec="seconds")

        # Если владелец сохранил время, которое сегодня уже прошло >= 1 мин назад,
        # не запускаем слот задним числом — переносим на следующую неделю.
        tz = ZoneInfo(current.timezone)
        now_local = ref_utc.astimezone(tz)
        days_diff = current.weekday - now_local.weekday()
        base_date = now_local.date() + timedelta(days=days_diff)
        slot_local = datetime(
            base_date.year,
            base_date.month,
            base_date.day,
            current.hour,
            current.minute,
            tzinfo=tz,
        )
        if timedelta(minutes=1) <= (now_local - slot_local) <= timedelta(minutes=DEFAULT_GRACE_MINUTES):
            current.last_slot_key = build_slot_key(base_date, current.hour, current.minute, current.timezone)
        elif current.last_slot_key:
            # При перенастройке на будущее время сбрасываем блокировку другого времени
            current_slot_key = build_slot_key(base_date, current.hour, current.minute, current.timezone)
            if current.last_slot_key != current_slot_key and slot_local > now_local:
                current.last_slot_key = None

        return self.save(current)

    def mark_slot_started(self, slot_key: str, now_utc: Optional[datetime] = None) -> ScheduleSettings:
        current = self.load()
        ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
        current.last_slot_key = slot_key
        current.last_run_at = ref_utc.isoformat(timespec="seconds")
        current.last_run_status = "running"
        return self.save(current)

    def mark_slot_finished(
        self,
        slot_key: str,
        status: str,
        summary: str,
        now_utc: Optional[datetime] = None,
    ) -> ScheduleSettings:
        current = self.load()
        ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
        current.last_slot_key = slot_key
        current.last_run_at = ref_utc.isoformat(timespec="seconds")
        current.last_run_status = status
        current.last_run_summary = summary
        return self.save(current)


async def run_scheduler_tick(
    schedule_store: ScheduleStore,
    run_callback: Callable[[str], Awaitable[Tuple[str, str]]],
    *,
    now_utc: Optional[datetime] = None,
    grace_minutes: int = DEFAULT_GRACE_MINUTES,
) -> bool:
    """Проверяет один тик расписания; возвращает True, если был выполнен запуск."""
    settings = schedule_store.load()
    due = get_due_slot(settings, now_utc=now_utc, grace_minutes=grace_minutes)
    if due is None:
        return False

    slot_key, slot_dt = due
    logger.info("⏰ Сработало расписание автовыгрузки: slot=%s (%s)", slot_key, slot_dt.isoformat())
    schedule_store.mark_slot_started(slot_key, now_utc=now_utc)
    try:
        status, summary = await run_callback(slot_key)
    except asyncio.CancelledError:
        raise
    except Exception as e:
        logger.exception("Ошибка плановой выгрузки (%s): %s", slot_key, e)
        schedule_store.mark_slot_finished(slot_key, "error", str(e), now_utc=now_utc)
        return True

    schedule_store.mark_slot_finished(slot_key, status, summary, now_utc=now_utc)
    return True


def _compute_idle_sleep_seconds(
    settings: ScheduleSettings,
    *,
    min_interval: float = 20.0,
    max_interval: float = 300.0,
    now_utc: Optional[datetime] = None,
) -> float:
    """Вычисляет оптимальную паузу до следующей проверки расписания (минимум пробуждений в простое)."""
    if not settings.enabled:
        return max_interval
    ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    nxt = compute_next_run(settings, now_utc=ref_utc).astimezone(timezone.utc)
    delta = (nxt - ref_utc).total_seconds()
    if delta <= min_interval:
        return min_interval
    return min(max_interval, max(min_interval, delta - 5.0))


async def scheduler_loop(
    schedule_store: ScheduleStore,
    run_callback: Callable[[str], Awaitable[Tuple[str, str]]],
    *,
    poll_interval_seconds: float = 20.0,
    max_idle_interval_seconds: float = 300.0,
    grace_minutes: int = DEFAULT_GRACE_MINUTES,
) -> None:
    """Фоновый цикл проверки еженедельного расписания с адаптивным сном и мгновенным пробуждением."""
    wake_event = asyncio.Event()
    schedule_store.attach_wake_event(wake_event)
    logger.info(
        "⏰ Фоновый планировщик запущен (интервал %.0f–%.0fs).",
        poll_interval_seconds,
        max_idle_interval_seconds,
    )
    while True:
        wake_event.clear()
        try:
            await run_scheduler_tick(
                schedule_store,
                run_callback,
                grace_minutes=grace_minutes,
            )
            sleep_for = _compute_idle_sleep_seconds(
                schedule_store.load(),
                min_interval=poll_interval_seconds,
                max_interval=max_idle_interval_seconds,
            )
        except asyncio.CancelledError:
            logger.info("⏰ Фоновый планировщик остановлен.")
            raise
        except Exception as e:
            logger.exception("Ошибка в цикле планировщика: %s", e)
            sleep_for = poll_interval_seconds

        try:
            await asyncio.wait_for(wake_event.wait(), timeout=sleep_for)
        except asyncio.TimeoutError:
            pass
