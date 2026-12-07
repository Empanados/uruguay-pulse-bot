import asyncio
from dataclasses import asdict, dataclass, field
from datetime import datetime, time, timezone
import json
import logging
import os
from pathlib import Path
import re
import shutil
import threading
from typing import Any, Dict, List, Optional, Sequence, Tuple

from src.atomic_io import atomic_write_json
from src.config import DEFAULT_BOT_TIMEZONE, normalize_timezone_name
from src.scheduler import validate_timezone_name

logger = logging.getLogger(__name__)

ALL_EVENT_SOURCES: Tuple[str, ...] = (
    "montevideo",
    "redtickets",
    "tickantel",
    "teatro_solis",
    "antel_arena",
    "sodre",
    "community",
    "cerca",
)

EVENT_SOURCE_LABELS: Dict[str, str] = {
    "montevideo": "Montevideo (IM)",
    "redtickets": "RedTickets",
    "tickantel": "Tickantel",
    "teatro_solis": "Teatro Solís",
    "antel_arena": "Antel Arena",
    "sodre": "SODRE",
    "community": "Комьюнити (чаты)",
    "cerca": "Cerca (@diaspora_uy_bot)",
}

ALL_MONTEVIDEO_CATEGORIES: Tuple[str, ...] = (
    "artes-escenicas",
    "musica",
    "audiovisual",
    "artes-visuales",
    "literatura",
    "gastronomia",
    "paseos",
    "recreacion",
    "carnaval",
    "deportes",
    "institucional",
)

DEFAULT_EVENT_CATEGORIES: Tuple[str, ...] = tuple(
    c for c in ALL_MONTEVIDEO_CATEGORIES if c != "institucional"
)

MONTEVIDEO_CATEGORY_LABELS_RU: Dict[str, str] = {
    "artes-escenicas": "Театр и сцена",
    "musica": "Музыка",
    "audiovisual": "Кино",
    "artes-visuales": "Выставки",
    "literatura": "Литература",
    "gastronomia": "Гастрономия",
    "paseos": "Прогулки",
    "recreacion": "Отдых и досуг",
    "carnaval": "Карнавал",
    "deportes": "Спорт",
    "institucional": "Официальные",
}

WEEKDAY_NAMES_RU: Tuple[str, ...] = (
    "Понедельник",
    "Вторник",
    "Среда",
    "Четверг",
    "Пятница",
    "Суббота",
    "Воскресенье",
)

WEEKDAY_SHORT_RU: Tuple[str, ...] = ("Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс")

MIN_LOOKAHEAD_DAYS = 1
MAX_LOOKAHEAD_DAYS = 30
DEFAULT_LOOKAHEAD_DAYS = 7
LOOKAHEAD_DAYS_PRESETS: Tuple[int, ...] = (3, 5, 7, 10, 14)

EVENTS_TIME_PRESETS: Tuple[str, ...] = ("10:00", "12:00", "18:00", "20:00", "21:00")

HARDCODED_WEEKLY_WEEKDAY = 6
HARDCODED_WEEKLY_RUN_TIME = "12:00"
HARDCODED_WEEKLY_LOOKAHEAD_DAYS = 7
HARDCODED_WEEKEND_WEEKDAY = 4
HARDCODED_WEEKEND_RUN_TIME = "12:00"
HARDCODED_WEEKEND_LOOKAHEAD_DAYS = 2
WEEKEND_FRIDAY_START_TIME = time(14, 0)
WEEKLY_SUNDAY_START_TIME = time(14, 0)

DEFAULT_EVENTS_MAX_MESSAGES = 1
MIN_EVENTS_MAX_MESSAGES = 1
MAX_EVENTS_MAX_MESSAGES = 3
EVENTS_MAX_MESSAGES_PRESETS: Tuple[int, ...] = (1, 2, 3)

MAX_CUSTOM_INSTRUCTIONS_LEN = 20000

_TIME_TOKEN_RE = re.compile(r"^\s*(\d{1,2})(?::(\d{2}))?\s*$")
_LOOKAHEAD_DAYS_RE = re.compile(
    r"^\s*(\d{1,3})\s*(?:д(?:н(?:я|ей)?)?|d(?:ays?)?)?\s*$", re.IGNORECASE
)


def _safe_int(val: Any, default: int = 0) -> int:
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def parse_run_time(raw: str) -> str:
    """Разбирает строку времени ('20', '20:00', '9:30') и возвращает 'HH:MM'."""
    match = _TIME_TOKEN_RE.match(str(raw or ""))
    if not match:
        raise ValueError(
            "Неверный формат времени. Используйте ЧЧ:ММ или час (например: 20:00 или 9:30)."
        )
    hour = int(match.group(1))
    minute = int(match.group(2)) if match.group(2) is not None else 0
    if hour == 24 and minute == 0:
        hour = 0
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ValueError(
            "Некорректное время. Часы должны быть 0–23, минуты 00–59."
        )
    return f"{hour:02d}:{minute:02d}"


def parse_lookahead_days(raw: str) -> int:
    """Разбирает горизонт планирования в днях (1..30)."""
    match = _LOOKAHEAD_DAYS_RE.match(str(raw or ""))
    if not match:
        raise ValueError(
            f"Неверный формат. Укажите целое число дней от {MIN_LOOKAHEAD_DAYS} до {MAX_LOOKAHEAD_DAYS}."
        )
    days = int(match.group(1))
    if not (MIN_LOOKAHEAD_DAYS <= days <= MAX_LOOKAHEAD_DAYS):
        raise ValueError(
            f"Горизонт должен быть от {MIN_LOOKAHEAD_DAYS} до {MAX_LOOKAHEAD_DAYS} дней."
        )
    return days


def _normalize_slug_list(
    raw_list: Any,
    allowed_order: Sequence[str],
    default_values: Sequence[str],
) -> List[str]:
    if not isinstance(raw_list, (list, tuple)):
        return list(default_values)
    allowed_set = set(allowed_order)
    seen = set()
    result: List[str] = []
    for item in raw_list:
        slug = str(item or "").strip()
        if slug in allowed_set and slug not in seen:
            seen.add(slug)
            result.append(slug)
    return result


@dataclass
class EventsSettings:
    """Настройки и состояние еженедельной афиши мероприятий Уругвая."""

    enabled: bool = False
    weekday: int = HARDCODED_WEEKLY_WEEKDAY
    run_time: str = HARDCODED_WEEKLY_RUN_TIME
    timezone: str = DEFAULT_BOT_TIMEZONE
    lookahead_days: int = HARDCODED_WEEKLY_LOOKAHEAD_DAYS
    enabled_sources: List[str] = field(default_factory=lambda: list(ALL_EVENT_SOURCES))
    categories_filter: List[str] = field(default_factory=lambda: list(DEFAULT_EVENT_CATEGORIES))
    max_messages: int = DEFAULT_EVENTS_MAX_MESSAGES
    auto_react: bool = False
    custom_instructions: str = ""
    updated_at: Optional[str] = None
    last_slot_key: Optional[str] = None
    last_run_at: Optional[str] = None
    last_run_status: Optional[str] = None
    last_run_summary: Optional[str] = None
    last_model_used: Optional[str] = None
    total_runs: int = 0
    total_input_tokens: int = 0
    total_output_tokens: int = 0
    weekend_enabled: bool = False
    weekend_weekday: int = HARDCODED_WEEKEND_WEEKDAY
    weekend_run_time: str = HARDCODED_WEEKEND_RUN_TIME
    weekend_lookahead_days: int = HARDCODED_WEEKEND_LOOKAHEAD_DAYS
    weekend_updated_at: Optional[str] = None
    weekend_last_slot_key: Optional[str] = None
    weekend_last_run_at: Optional[str] = None
    weekend_last_run_status: Optional[str] = None
    weekend_last_run_summary: Optional[str] = None
    community_source_migrated: bool = False
    cerca_source_migrated: bool = False

    def normalized(self, fallback_tz: str = DEFAULT_BOT_TIMEZONE) -> "EventsSettings":
        clean_tz = normalize_timezone_name(self.timezone, default=fallback_tz)

        clean_sources = _normalize_slug_list(
            self.enabled_sources, ALL_EVENT_SOURCES, ALL_EVENT_SOURCES
        )
        clean_categories = _normalize_slug_list(
            self.categories_filter, ALL_MONTEVIDEO_CATEGORIES, DEFAULT_EVENT_CATEGORIES
        )

        raw_max_msg = _safe_int(self.max_messages, DEFAULT_EVENTS_MAX_MESSAGES)
        clean_max_msg = max(MIN_EVENTS_MAX_MESSAGES, min(MAX_EVENTS_MAX_MESSAGES, raw_max_msg))

        instructions = str(self.custom_instructions or "").strip()[:MAX_CUSTOM_INSTRUCTIONS_LEN]

        return EventsSettings(
            enabled=bool(self.enabled),
            weekday=HARDCODED_WEEKLY_WEEKDAY,
            run_time=HARDCODED_WEEKLY_RUN_TIME,
            timezone=clean_tz,
            lookahead_days=HARDCODED_WEEKLY_LOOKAHEAD_DAYS,
            enabled_sources=clean_sources,
            categories_filter=clean_categories,
            max_messages=clean_max_msg,
            auto_react=bool(self.auto_react),
            custom_instructions=instructions,
            updated_at=str(self.updated_at) if self.updated_at else None,
            last_slot_key=str(self.last_slot_key) if self.last_slot_key else None,
            last_run_at=str(self.last_run_at) if self.last_run_at else None,
            last_run_status=str(self.last_run_status) if self.last_run_status else None,
            last_run_summary=str(self.last_run_summary) if self.last_run_summary else None,
            last_model_used=str(self.last_model_used) if self.last_model_used else None,
            total_runs=max(0, _safe_int(self.total_runs, 0)),
            total_input_tokens=max(0, _safe_int(self.total_input_tokens, 0)),
            total_output_tokens=max(0, _safe_int(self.total_output_tokens, 0)),
            weekend_enabled=bool(self.weekend_enabled),
            weekend_weekday=HARDCODED_WEEKEND_WEEKDAY,
            weekend_run_time=HARDCODED_WEEKEND_RUN_TIME,
            weekend_lookahead_days=HARDCODED_WEEKEND_LOOKAHEAD_DAYS,
            weekend_updated_at=str(self.weekend_updated_at) if self.weekend_updated_at else None,
            weekend_last_slot_key=(
                str(self.weekend_last_slot_key) if self.weekend_last_slot_key else None
            ),
            weekend_last_run_at=(
                str(self.weekend_last_run_at) if self.weekend_last_run_at else None
            ),
            weekend_last_run_status=(
                str(self.weekend_last_run_status) if self.weekend_last_run_status else None
            ),
            weekend_last_run_summary=(
                str(self.weekend_last_run_summary) if self.weekend_last_run_summary else None
            ),
            community_source_migrated=self.community_source_migrated is True,
            cerca_source_migrated=self.cerca_source_migrated is True,
        )


def _clone_settings(settings: EventsSettings) -> EventsSettings:
    return EventsSettings(**asdict(settings))


class EventsStore:
    """Персистентное хранилище настроек афиши мероприятий с in-memory кэшем."""

    def __init__(self, path: Path, default_timezone: str = DEFAULT_BOT_TIMEZONE) -> None:
        self.path = Path(path)
        self.default_timezone = normalize_timezone_name(default_timezone)
        self._lock = threading.RLock()
        self._cached_stat_key: Optional[Tuple[int, int, int]] = None
        self._cached_settings: Optional[EventsSettings] = None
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

    def load(self) -> EventsSettings:
        with self._lock:
            if not self.path.exists():
                self._cached_stat_key = None
                self._cached_settings = None
                return EventsSettings(
                    timezone=self.default_timezone,
                    community_source_migrated=True,
                    cerca_source_migrated=True,
                ).normalized(self.default_timezone)

            stat_key = self._stat_key()
            if (
                stat_key is not None
                and stat_key == self._cached_stat_key
                and self._cached_settings is not None
            ):
                return _clone_settings(self._cached_settings)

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
                return EventsSettings(timezone=self.default_timezone).normalized(
                    self.default_timezone
                )
            except Exception as e:
                logger.warning("Не удалось прочитать %s: %s", self.path, e)
                return EventsSettings(timezone=self.default_timezone).normalized(
                    self.default_timezone
                )

            if not isinstance(raw, dict):
                return EventsSettings(timezone=self.default_timezone).normalized(
                    self.default_timezone
                )

            loaded = EventsSettings(
                enabled=bool(raw.get("enabled", False)),
                weekday=HARDCODED_WEEKLY_WEEKDAY,
                run_time=HARDCODED_WEEKLY_RUN_TIME,
                timezone=str(raw.get("timezone") or self.default_timezone),
                lookahead_days=HARDCODED_WEEKLY_LOOKAHEAD_DAYS,
                enabled_sources=(
                    raw["enabled_sources"]
                    if isinstance(raw.get("enabled_sources"), list)
                    else list(ALL_EVENT_SOURCES)
                ),
                categories_filter=(
                    raw["categories_filter"]
                    if isinstance(raw.get("categories_filter"), list)
                    else list(DEFAULT_EVENT_CATEGORIES)
                ),
                max_messages=_safe_int(raw.get("max_messages"), DEFAULT_EVENTS_MAX_MESSAGES),
                auto_react=bool(raw.get("auto_react", False)),
                custom_instructions=str(raw.get("custom_instructions") or ""),
                updated_at=raw.get("updated_at"),
                last_slot_key=raw.get("last_slot_key"),
                last_run_at=raw.get("last_run_at"),
                last_run_status=raw.get("last_run_status"),
                last_run_summary=raw.get("last_run_summary"),
                last_model_used=raw.get("last_model_used"),
                total_runs=_safe_int(raw.get("total_runs"), 0),
                total_input_tokens=_safe_int(raw.get("total_input_tokens"), 0),
                total_output_tokens=_safe_int(raw.get("total_output_tokens"), 0),
                weekend_enabled=bool(raw.get("weekend_enabled", False)),
                weekend_weekday=HARDCODED_WEEKEND_WEEKDAY,
                weekend_run_time=HARDCODED_WEEKEND_RUN_TIME,
                weekend_lookahead_days=HARDCODED_WEEKEND_LOOKAHEAD_DAYS,
                weekend_updated_at=raw.get("weekend_updated_at"),
                weekend_last_slot_key=raw.get("weekend_last_slot_key"),
                weekend_last_run_at=raw.get("weekend_last_run_at"),
                weekend_last_run_status=raw.get("weekend_last_run_status"),
                weekend_last_run_summary=raw.get("weekend_last_run_summary"),
                community_source_migrated=raw.get("community_source_migrated") is True,
                cerca_source_migrated=raw.get("cerca_source_migrated") is True,
            ).normalized(self.default_timezone)

            new_sources = set()
            if not loaded.community_source_migrated:
                new_sources.add("community")
                loaded.community_source_migrated = True
            if not loaded.cerca_source_migrated:
                new_sources.add("cerca")
                loaded.cerca_source_migrated = True
            if new_sources:
                enabled = set(loaded.enabled_sources) | new_sources
                loaded.enabled_sources = [source for source in ALL_EVENT_SOURCES if source in enabled]
                return self.save(loaded, notify=False)

            self._cached_stat_key = stat_key
            self._cached_settings = _clone_settings(loaded)
            return loaded

    def save(self, settings: EventsSettings, *, notify: bool = True) -> EventsSettings:
        with self._lock:
            normalized = settings.normalized(self.default_timezone)
            atomic_write_json(self.path, asdict(normalized), mode=0o600)
            self._cached_stat_key = self._stat_key()
            self._cached_settings = _clone_settings(normalized)
        if notify:
            self._notify_changed()
        return normalized

    def update(
        self,
        *,
        enabled: Optional[bool] = None,
        weekday: Optional[int] = None,
        run_time: Optional[str] = None,
        timezone_name: Optional[str] = None,
        lookahead_days: Optional[int] = None,
        enabled_sources: Optional[Sequence[str]] = None,
        categories_filter: Optional[Sequence[str]] = None,
        max_messages: Optional[int] = None,
        auto_react: Optional[bool] = None,
        custom_instructions: Optional[str] = None,
        weekend_enabled: Optional[bool] = None,
        weekend_weekday: Optional[int] = None,
        weekend_run_time: Optional[str] = None,
        weekend_lookahead_days: Optional[int] = None,
        now_utc: Optional[datetime] = None,
    ) -> EventsSettings:
        with self._lock:
            current = self.load()
            was_enabled = current.enabled
            prev_weekday = current.weekday
            prev_run_time = current.run_time
            prev_tz = current.timezone
            was_weekend_enabled = current.weekend_enabled
            prev_weekend_weekday = current.weekend_weekday
            prev_weekend_run_time = current.weekend_run_time

            if enabled is not None:
                current.enabled = bool(enabled)
            if weekday is not None:
                wd = int(weekday)
                if not (0 <= wd <= 6):
                    raise ValueError("День недели должен быть от 0 (Пн) до 6 (Вс).")
                current.weekday = wd
            if run_time is not None:
                current.run_time = parse_run_time(run_time)
            if timezone_name is not None:
                current.timezone = validate_timezone_name(timezone_name)
            if lookahead_days is not None:
                days = int(lookahead_days)
                if not (MIN_LOOKAHEAD_DAYS <= days <= MAX_LOOKAHEAD_DAYS):
                    raise ValueError(
                        f"Горизонт должен быть от {MIN_LOOKAHEAD_DAYS} до {MAX_LOOKAHEAD_DAYS} дней."
                    )
                current.lookahead_days = days
            if enabled_sources is not None:
                current.enabled_sources = _normalize_slug_list(
                    list(enabled_sources), ALL_EVENT_SOURCES, ALL_EVENT_SOURCES
                )
            if categories_filter is not None:
                current.categories_filter = _normalize_slug_list(
                    list(categories_filter), ALL_MONTEVIDEO_CATEGORIES, DEFAULT_EVENT_CATEGORIES
                )
            if max_messages is not None:
                msg_limit = int(max_messages)
                if not (MIN_EVENTS_MAX_MESSAGES <= msg_limit <= MAX_EVENTS_MAX_MESSAGES):
                    raise ValueError(
                        f"Лимит сообщений должен быть от {MIN_EVENTS_MAX_MESSAGES} до {MAX_EVENTS_MAX_MESSAGES}."
                    )
                current.max_messages = msg_limit
            if auto_react is not None:
                current.auto_react = bool(auto_react)
            if custom_instructions is not None:
                current.custom_instructions = str(custom_instructions).strip()[
                    :MAX_CUSTOM_INSTRUCTIONS_LEN
                ]
            if weekend_enabled is not None:
                current.weekend_enabled = bool(weekend_enabled)
            if weekend_weekday is not None:
                wwd = int(weekend_weekday)
                if not (0 <= wwd <= 6):
                    raise ValueError("День недели должен быть от 0 (Пн) до 6 (Вс).")
                current.weekend_weekday = wwd
            if weekend_run_time is not None:
                current.weekend_run_time = parse_run_time(weekend_run_time)
            if weekend_lookahead_days is not None:
                wdays = int(weekend_lookahead_days)
                if not (MIN_LOOKAHEAD_DAYS <= wdays <= MAX_LOOKAHEAD_DAYS):
                    raise ValueError(
                        f"Горизонт должен быть от {MIN_LOOKAHEAD_DAYS} до {MAX_LOOKAHEAD_DAYS} дней."
                    )
                current.weekend_lookahead_days = wdays

            ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
            ref_iso = ref_utc.isoformat(timespec="seconds")
            if (
                (weekday is not None and current.weekday != prev_weekday)
                or (run_time is not None and current.run_time != prev_run_time)
                or (timezone_name is not None and current.timezone != prev_tz)
                or (enabled is True and not was_enabled)
            ):
                current.updated_at = ref_iso
                current.last_slot_key = None
            elif current.updated_at is None:
                current.updated_at = ref_iso

            if (
                (weekend_weekday is not None and current.weekend_weekday != prev_weekend_weekday)
                or (weekend_run_time is not None and current.weekend_run_time != prev_weekend_run_time)
                or (timezone_name is not None and current.timezone != prev_tz)
                or (weekend_enabled is True and not was_weekend_enabled)
            ):
                current.weekend_updated_at = ref_iso
                current.weekend_last_slot_key = None
            elif current.weekend_updated_at is None:
                current.weekend_updated_at = ref_iso

            return self.save(current, notify=True)

    def mark_slot_started(
        self, slot_key: str, now_utc: Optional[datetime] = None
    ) -> EventsSettings:
        with self._lock:
            current = self.load()
            ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
            current.last_slot_key = slot_key
            current.last_run_at = ref_utc.isoformat(timespec="seconds")
            current.last_run_status = "running"
            return self.save(current, notify=False)

    def _apply_run_metrics(
        self,
        current: EventsSettings,
        *,
        status: str,
        summary: str,
        model_used: str = "",
        input_tokens: int = 0,
        output_tokens: int = 0,
        count_run: bool = False,
        now_utc: Optional[datetime] = None,
        weekend: bool = False,
    ) -> None:
        ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
        ref_iso = ref_utc.isoformat(timespec="seconds")
        if weekend:
            current.weekend_last_run_at = ref_iso
            current.weekend_last_run_status = status
            current.weekend_last_run_summary = summary
        else:
            current.last_run_at = ref_iso
            current.last_run_status = status
            current.last_run_summary = summary
        if model_used:
            current.last_model_used = model_used
        if count_run:
            current.total_runs = max(0, int(current.total_runs or 0)) + 1
        current.total_input_tokens = max(0, int(current.total_input_tokens or 0)) + max(
            0, int(input_tokens or 0)
        )
        current.total_output_tokens = max(0, int(current.total_output_tokens or 0)) + max(
            0, int(output_tokens or 0)
        )

    def mark_slot_finished(
        self,
        slot_key: str,
        status: str,
        summary: str,
        *,
        model_used: str = "",
        input_tokens: int = 0,
        output_tokens: int = 0,
        count_run: bool = False,
        now_utc: Optional[datetime] = None,
    ) -> EventsSettings:
        with self._lock:
            current = self.load()
            current.last_slot_key = slot_key
            self._apply_run_metrics(
                current,
                status=status,
                summary=summary,
                model_used=model_used,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                count_run=count_run,
                now_utc=now_utc,
            )
            return self.save(current, notify=False)

    def mark_weekend_slot_started(
        self, slot_key: str, now_utc: Optional[datetime] = None
    ) -> EventsSettings:
        with self._lock:
            current = self.load()
            ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
            current.weekend_last_slot_key = slot_key
            current.weekend_last_run_at = ref_utc.isoformat(timespec="seconds")
            current.weekend_last_run_status = "running"
            return self.save(current, notify=False)

    def mark_weekend_slot_finished(
        self,
        slot_key: str,
        status: str,
        summary: str,
        *,
        model_used: str = "",
        input_tokens: int = 0,
        output_tokens: int = 0,
        count_run: bool = False,
        now_utc: Optional[datetime] = None,
    ) -> EventsSettings:
        with self._lock:
            current = self.load()
            current.weekend_last_slot_key = slot_key
            self._apply_run_metrics(
                current,
                status=status,
                summary=summary,
                model_used=model_used,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                count_run=count_run,
                now_utc=now_utc,
                weekend=True,
            )
            return self.save(current, notify=False)

    def record_manual_run(
        self,
        status: str,
        summary: str,
        *,
        model_used: str = "",
        input_tokens: int = 0,
        output_tokens: int = 0,
        count_run: bool = False,
        now_utc: Optional[datetime] = None,
        weekend: bool = False,
    ) -> EventsSettings:
        with self._lock:
            current = self.load()
            self._apply_run_metrics(
                current,
                status=status,
                summary=summary,
                model_used=model_used,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                count_run=count_run,
                now_utc=now_utc,
                weekend=weekend,
            )
            return self.save(current, notify=False)
