import asyncio
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import re
import shutil
import threading
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from src.atomic_io import atomic_write_json
from src.config import DEFAULT_BOT_TIMEZONE, normalize_timezone_name

logger = logging.getLogger(__name__)

MIN_INTERVAL_HOURS = 1
MAX_INTERVAL_HOURS = 720  # 30 дней
INTERVAL_PRESETS_HOURS: Tuple[int, ...] = (1, 2, 4, 6, 8, 12, 24, 48, 168)
DEFAULT_INTERVAL_HOURS = 24
FIXED_TIME_PRESETS: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("00:00, 06:00, 12:00, 18:00 (каждые 6ч)", ("00:00", "06:00", "12:00", "18:00")),
    ("00:00, 08:00, 16:00 (каждые 8ч)", ("00:00", "08:00", "16:00")),
    ("09:00, 21:00 (2 раза в день)", ("09:00", "21:00")),
    ("09:00 (раз в день)", ("09:00",)),
)
_INT_HOURS_RE = re.compile(r"^\s*(\d{1,4})\s*(?:ч(?:ас(?:а|ов)?)?|h(?:ours?)?)?\s*$", re.IGNORECASE)
_TIME_TOKEN_RE = re.compile(r"^\s*(\d{1,2})(?::(\d{2}))?\s*$")


def parse_interval_hours(raw: str) -> int:
    """Разбирает строку с интервалом в часах (например '6', '12 ч', '24h')."""
    match = _INT_HOURS_RE.match(raw or "")
    if not match:
        raise ValueError(
            f"Неверный формат. Укажите целое число часов от {MIN_INTERVAL_HOURS} до {MAX_INTERVAL_HOURS} (например 6 или 24)."
        )
    hours = int(match.group(1))
    if not (MIN_INTERVAL_HOURS <= hours <= MAX_INTERVAL_HOURS):
        raise ValueError(
            f"Интервал должен быть от {MIN_INTERVAL_HOURS} до {MAX_INTERVAL_HOURS} часов."
        )
    return hours


def format_hours_unit(hours: int) -> str:
    """Возвращает корректную форму слова 'час' для числа hours."""
    n = abs(int(hours))
    mod100 = n % 100
    mod10 = n % 10
    if 11 <= mod100 <= 14:
        return "часов"
    if mod10 == 1:
        return "час"
    if 2 <= mod10 <= 4:
        return "часа"
    return "часов"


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


def parse_fixed_times(raw: str) -> List[str]:
    """
    Разбирает список времени старта в течение дня (например: '06:00, 12:00, 18:00, 00:00' или '6 12 18 0').
    Поддерживает '24:00' / '24' как '00:00' (полночь). Возвращает отсортированный список 'HH:MM'.
    """
    cleaned = (raw or "").strip()
    if not cleaned:
        raise ValueError(
            "Укажите хотя бы одно время в формате ЧЧ:ММ или Ч (например: 06:00, 12:00, 18:00, 00:00)."
        )
    parts = [p for p in re.split(r"[\s,;]+", cleaned) if p]
    normalized_set = set()
    for part in parts:
        m = _TIME_TOKEN_RE.match(part)
        if not m:
            raise ValueError(
                f"Неверный формат времени '{part}'. Используйте ЧЧ:ММ или час (например: 06:00, 12:00, 18:00, 00:00)."
            )
        hour = int(m.group(1))
        minute = int(m.group(2)) if m.group(2) is not None else 0
        if hour == 24 and minute == 0:
            hour = 0
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            raise ValueError(
                f"Некорректное время '{part}'. Часы должны быть 0–23, минуты 00–59."
            )
        normalized_set.add(f"{hour:02d}:{minute:02d}")

    if not normalized_set:
        raise ValueError("Укажите хотя бы одно время запуска.")
    if len(normalized_set) > 24:
        raise ValueError("Можно задать не более 24 фиксированных времён запуска в сутки.")
    return sorted(normalized_set)


def _normalize_fixed_times_list(raw_list: Any) -> List[str]:
    if not isinstance(raw_list, (list, tuple)):
        return []
    result = set()
    for item in raw_list:
        m = _TIME_TOKEN_RE.match(str(item or ""))
        if not m:
            continue
        hour = int(m.group(1))
        minute = int(m.group(2)) if m.group(2) is not None else 0
        if hour == 24 and minute == 0:
            hour = 0
        if 0 <= hour <= 23 and 0 <= minute <= 59:
            result.add(f"{hour:02d}:{minute:02d}")
    return sorted(result)[:24]


@dataclass
class ScheduleSettings:
    """Единое расписание автоматической выгрузки: интервал (раз в N ч) или точное время (ЧЧ:ММ)."""

    enabled: bool = False
    interval_hours: int = DEFAULT_INTERVAL_HOURS
    fixed_times: List[str] = field(default_factory=list)
    timezone: str = DEFAULT_BOT_TIMEZONE
    updated_at: Optional[str] = None
    last_slot_key: Optional[str] = None
    last_run_at: Optional[str] = None
    last_run_status: Optional[str] = None
    last_run_summary: Optional[str] = None

    def normalized(self, fallback_tz: str = DEFAULT_BOT_TIMEZONE) -> "ScheduleSettings":
        try:
            hours = int(self.interval_hours)
        except (TypeError, ValueError):
            hours = DEFAULT_INTERVAL_HOURS
        hours = max(MIN_INTERVAL_HOURS, min(MAX_INTERVAL_HOURS, hours))
        tz = normalize_timezone_name(self.timezone, default=fallback_tz)
        return ScheduleSettings(
            enabled=bool(self.enabled),
            interval_hours=hours,
            fixed_times=_normalize_fixed_times_list(self.fixed_times),
            timezone=tz,
            updated_at=self.updated_at,
            last_slot_key=self.last_slot_key,
            last_run_at=self.last_run_at,
            last_run_status=self.last_run_status,
            last_run_summary=self.last_run_summary,
        )


def build_slot_key(target_utc: datetime, interval_hours: int) -> str:
    utc_dt = target_utc.astimezone(timezone.utc)
    return f"every_{int(interval_hours)}h_{utc_dt.strftime('%Y-%m-%dT%H:%M:%SZ')}"


def build_fixed_slot_key(target_utc: datetime) -> str:
    utc_dt = target_utc.astimezone(timezone.utc)
    return f"fixed_{utc_dt.strftime('%Y-%m-%dT%H:%MZ')}"


def _find_next_fixed_slot_utc(
    fixed_times: Sequence[str],
    tz_name: str,
    after_utc: datetime,
) -> Optional[datetime]:
    """Возвращает ближайший слот в UTC строго позже after_utc для заданных локальных времен HH:MM."""
    if not fixed_times:
        return None
    tz = ZoneInfo(tz_name)
    after_local = after_utc.astimezone(tz)
    base_date = after_local.date()
    candidates: List[datetime] = []
    for day_offset in (-1, 0, 1, 2):
        d = base_date + timedelta(days=day_offset)
        for t_str in fixed_times:
            hh_str, mm_str = t_str.split(":", 1)
            hh, mm = int(hh_str), int(mm_str)
            local_dt = datetime(d.year, d.month, d.day, hh, mm, tzinfo=tz)
            slot_utc = local_dt.astimezone(timezone.utc)
            # Защита от коллизии в день весеннего перевода DST (несуществующее локальное время):
            # убеждаемся, что после roundtrip оно не сдвинулось на другой уже заданный слот.
            roundtrip = slot_utc.astimezone(tz)
            if (roundtrip.hour, roundtrip.minute) != (hh, mm):
                rt_str = f"{roundtrip.hour:02d}:{roundtrip.minute:02d}"
                if rt_str in fixed_times:
                    continue
            if slot_utc > after_utc:
                candidates.append(slot_utc)
    return min(candidates) if candidates else None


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


def _resolve_anchor_utc(cfg: ScheduleSettings, ref_utc: datetime) -> datetime:
    """
    Определяет опорную точку времени (UTC), от которой отсчитывается следующий интервал.
    Берётся более позднее из last_run_at и updated_at (при перенастройке отсчёт начинается заново).
    """
    last_run_utc = _parse_iso_utc(cfg.last_run_at)
    updated_utc = _parse_iso_utc(cfg.updated_at)
    if last_run_utc is not None and updated_utc is not None:
        return max(last_run_utc, updated_utc)
    if last_run_utc is not None:
        return last_run_utc
    if updated_utc is not None:
        return updated_utc
    return ref_utc


def get_due_slot(
    settings: ScheduleSettings,
    now_utc: Optional[datetime] = None,
    **_unused: Any,
) -> Optional[Tuple[str, datetime]]:
    """
    Возвращает (slot_key, slot_dt_local), если наступило время запуска
    (по фиксированным часам или по прошествии >= interval_hours).
    """
    cfg = settings.normalized()
    if not cfg.enabled:
        return None

    ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    anchor_utc = _resolve_anchor_utc(cfg, ref_utc)

    if cfg.fixed_times:
        due_utc = _find_next_fixed_slot_utc(cfg.fixed_times, cfg.timezone, anchor_utc)
        if due_utc is None or ref_utc < due_utc:
            return None
        slot_key = build_fixed_slot_key(due_utc)
        if cfg.last_slot_key == slot_key:
            return None
        return slot_key, due_utc.astimezone(ZoneInfo(cfg.timezone))

    due_utc = anchor_utc + timedelta(hours=cfg.interval_hours)
    if ref_utc < due_utc:
        return None

    slot_key = build_slot_key(due_utc, cfg.interval_hours)
    if cfg.last_slot_key == slot_key:
        return None

    return slot_key, due_utc.astimezone(ZoneInfo(cfg.timezone))


def compute_next_run(
    settings: ScheduleSettings,
    now_utc: Optional[datetime] = None,
    **_unused: Any,
) -> datetime:
    """Возвращает локальное время ближайшего запуска по расписанию."""
    cfg = settings.normalized()
    ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    tz = ZoneInfo(cfg.timezone)

    due = get_due_slot(cfg, now_utc=ref_utc)
    if due is not None:
        return due[1]

    anchor_utc = _resolve_anchor_utc(cfg, ref_utc)
    if cfg.fixed_times:
        next_utc = _find_next_fixed_slot_utc(cfg.fixed_times, cfg.timezone, max(anchor_utc, ref_utc))
        if next_utc is not None:
            return next_utc.astimezone(tz)

    next_utc = anchor_utc + timedelta(hours=cfg.interval_hours)
    if next_utc <= ref_utc:
        next_utc = ref_utc + timedelta(hours=cfg.interval_hours)
    return next_utc.astimezone(tz)


def format_every_hours_phrase(interval_hours: int) -> str:
    hours = max(MIN_INTERVAL_HOURS, int(interval_hours))
    if hours == 1:
        return "Каждый час"
    return f"Раз в {hours} {format_hours_unit(hours)}"


def format_schedule_line(settings: ScheduleSettings, now_utc: Optional[datetime] = None) -> str:
    cfg = settings.normalized()
    if cfg.fixed_times:
        times_str = ", ".join(cfg.fixed_times)
        if not cfg.enabled:
            return f"⏸ выключено (в {times_str})"
        nxt = compute_next_run(cfg, now_utc=now_utc)
        return f"🟢 В {times_str} · след.: {nxt.strftime('%d.%m %H:%M')}"

    phrase = format_every_hours_phrase(cfg.interval_hours)
    if not cfg.enabled:
        return f"⏸ выключено ({phrase.lower()})"
    nxt = compute_next_run(cfg, now_utc=now_utc)
    return f"🟢 {phrase} · след.: {nxt.strftime('%d.%m %H:%M')}"


class ScheduleStore:
    """Персистентное хранилище настроек интервальной автовыгрузки с in-memory кэшем."""

    def __init__(self, path, default_timezone: str = DEFAULT_BOT_TIMEZONE) -> None:
        self.path = Path(path)
        self.default_timezone = normalize_timezone_name(default_timezone)
        self._lock = threading.RLock()
        self._cached_stat_key: Optional[Tuple[int, int, int]] = None
        self._cached_settings: Optional[ScheduleSettings] = None
        self._wake_event: Optional[asyncio.Event] = None

    def _stat_key(self) -> Optional[Tuple[int, int, int]]:
        try:
            st = self.path.stat()
            return (st.st_mtime_ns, st.st_size, st.st_ino)
        except OSError:
            return None

    def _notify_changed(self) -> None:
        if self._wake_event is not None:
            self._wake_event.set()

    def attach_wake_event(self, event: asyncio.Event) -> None:
        self._wake_event = event

    def load(self) -> ScheduleSettings:
        with self._lock:
            if not self.path.exists():
                self._cached_stat_key = None
                self._cached_settings = None
                return ScheduleSettings(timezone=self.default_timezone).normalized(self.default_timezone)
            stat_key = self._stat_key()
            if (
                stat_key is not None
                and stat_key == self._cached_stat_key
                and self._cached_settings is not None
            ):
                return ScheduleSettings(**asdict(self._cached_settings))
            try:
                raw: Dict[str, Any] = json.loads(self.path.read_text(encoding="utf-8"))
            except json.JSONDecodeError as e:
                logger.warning("Не удалось прочитать %s (%s) — сохраняю бэкап.", self.path, e)
                try:
                    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                    backup = self.path.with_name(f"{self.path.name}.corrupt.{ts}")
                    if not backup.exists():
                        shutil.copy2(self.path, backup)
                        os.chmod(backup, 0o600)
                except OSError:
                    pass
                return ScheduleSettings(timezone=self.default_timezone).normalized(self.default_timezone)
            except Exception as e:
                logger.warning("Не удалось прочитать %s: %s", self.path, e)
                return ScheduleSettings(timezone=self.default_timezone).normalized(self.default_timezone)
            if not isinstance(raw, dict):
                return ScheduleSettings(timezone=self.default_timezone).normalized(self.default_timezone)
            try:
                raw_hours = int(raw.get("interval_hours", DEFAULT_INTERVAL_HOURS))
            except (TypeError, ValueError):
                raw_hours = DEFAULT_INTERVAL_HOURS
            loaded = ScheduleSettings(
                enabled=bool(raw.get("enabled", False)),
                interval_hours=raw_hours,
                fixed_times=_normalize_fixed_times_list(raw.get("fixed_times")),
                timezone=str(raw.get("timezone") or self.default_timezone),
                updated_at=raw.get("updated_at"),
                last_slot_key=raw.get("last_slot_key"),
                last_run_at=raw.get("last_run_at"),
                last_run_status=raw.get("last_run_status"),
                last_run_summary=raw.get("last_run_summary"),
            ).normalized(self.default_timezone)
            # Если расписание включено, но опорная точка отсутствует, фиксируем anchor один раз,
            # иначе планировщик никогда не сработает (anchor == now на каждом тике).
            if loaded.enabled and loaded.last_run_at is None and loaded.updated_at is None:
                loaded.updated_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
                return self.save(loaded, notify=False)
            self._cached_stat_key = stat_key
            self._cached_settings = ScheduleSettings(**asdict(loaded))
            return loaded

    def save(self, settings: ScheduleSettings, *, notify: bool = True) -> ScheduleSettings:
        with self._lock:
            normalized = settings.normalized(self.default_timezone)
            atomic_write_json(self.path, asdict(normalized), mode=0o600)
            self._cached_stat_key = self._stat_key()
            self._cached_settings = ScheduleSettings(**asdict(normalized))
        if notify:
            self._notify_changed()
        return normalized

    def update(
        self,
        *,
        enabled: Optional[bool] = None,
        interval_hours: Optional[int] = None,
        fixed_times: Optional[Sequence[str]] = None,
        timezone_name: Optional[str] = None,
        now_utc: Optional[datetime] = None,
    ) -> ScheduleSettings:
        with self._lock:
            current = self.load()
            was_enabled = current.enabled
            prev_hours = current.interval_hours
            prev_fixed = list(current.fixed_times)
            prev_tz = current.timezone

            if enabled is not None:
                current.enabled = bool(enabled)
            if interval_hours is not None:
                hours = int(interval_hours)
                if not (MIN_INTERVAL_HOURS <= hours <= MAX_INTERVAL_HOURS):
                    raise ValueError(
                        f"Интервал должен быть от {MIN_INTERVAL_HOURS} до {MAX_INTERVAL_HOURS} часов."
                    )
                current.interval_hours = hours
            if fixed_times is not None:
                current.fixed_times = _normalize_fixed_times_list(list(fixed_times))
            if timezone_name is not None:
                current.timezone = validate_timezone_name(timezone_name)

            ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
            if (
                (interval_hours is not None and current.interval_hours != prev_hours)
                or (fixed_times is not None and current.fixed_times != prev_fixed)
                or (timezone_name is not None and current.timezone != prev_tz)
                or (enabled is True and not was_enabled)
            ):
                current.updated_at = ref_utc.isoformat(timespec="seconds")
                current.last_slot_key = None
            elif current.updated_at is None:
                current.updated_at = ref_utc.isoformat(timespec="seconds")

            return self.save(current, notify=True)

    def mark_slot_started(self, slot_key: str, now_utc: Optional[datetime] = None) -> ScheduleSettings:
        with self._lock:
            current = self.load()
            ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
            current.last_slot_key = slot_key
            current.last_run_at = ref_utc.isoformat(timespec="seconds")
            current.last_run_status = "running"
            return self.save(current, notify=False)

    def mark_slot_finished(
        self,
        slot_key: str,
        status: str,
        summary: str,
        now_utc: Optional[datetime] = None,
    ) -> ScheduleSettings:
        with self._lock:
            current = self.load()
            ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
            current.last_slot_key = slot_key
            current.last_run_at = ref_utc.isoformat(timespec="seconds")
            current.last_run_status = status
            current.last_run_summary = summary
            return self.save(current, notify=False)


async def run_scheduler_tick(
    schedule_store: ScheduleStore,
    run_callback: Callable[[str], Awaitable[Tuple[str, str]]],
    *,
    now_utc: Optional[datetime] = None,
    **_unused: Any,
) -> bool:
    """Проверяет один тик расписания; возвращает True, если был выполнен запуск."""
    settings = schedule_store.load()
    due = get_due_slot(settings, now_utc=now_utc)
    if due is None:
        return False

    slot_key, slot_dt = due
    logger.info("⏰ Сработало расписание автовыгрузки: slot=%s (%s)", slot_key, slot_dt.isoformat())
    schedule_store.mark_slot_started(slot_key, now_utc=now_utc)
    try:
        status, summary = await run_callback(slot_key)
    except asyncio.CancelledError:
        try:
            schedule_store.mark_slot_finished(
                slot_key,
                "interrupted",
                "Прервано перезапуском сервиса",
                now_utc=now_utc,
            )
        except Exception:
            pass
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
    if delta <= 0:
        return 1.0
    if delta <= min_interval:
        return max(1.0, delta + 0.5)
    return min(max_interval, max(min_interval, delta - 5.0))


async def scheduler_loop(
    schedule_store: ScheduleStore,
    run_callback: Callable[[str], Awaitable[Tuple[str, str]]],
    *,
    poll_interval_seconds: float = 20.0,
    max_idle_interval_seconds: float = 300.0,
    **_unused: Any,
) -> None:
    """Фоновый цикл проверки интервального расписания с адаптивным сном и мгновенным пробуждением."""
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
