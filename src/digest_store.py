from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import shutil
import threading
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from src.atomic_io import atomic_write_json
from src.config import is_valid_gemini_model_id

logger = logging.getLogger(__name__)

MAX_RECENT_ITEMS_PER_SOURCE = 10
MAX_GLOBAL_RECENT_ITEMS = 80
MAX_CUSTOM_INSTRUCTIONS_LEN = 20000
DEFAULT_DIGEST_MAX_MESSAGES = 2
MIN_DIGEST_MAX_MESSAGES = 1
MAX_DIGEST_MAX_MESSAGES = 10
DIGEST_MAX_MESSAGES_PRESETS = (1, 2, 3, 4, 5)
# Канонические строки для Telegram Bot API ReactionTypeEmoji (без variation selector \uFE0F)
DIGEST_AUTO_REACTIONS: Tuple[str, ...] = ("👍", "🔥", "❤", "⚡")
_DIGEST_REACTION_DISPLAY_MAP: Dict[str, str] = {
    "❤": "❤️",
    "⚡": "⚡️",
}


def format_digest_reaction_display(emoji: str) -> str:
    """Возвращает человекочитаемый вид эмодзи реакции для интерфейса."""
    return _DIGEST_REACTION_DISPLAY_MAP.get(emoji, emoji)


def _safe_int(val: Any, default: int = 0) -> int:
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def _now_iso_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _normalize_username(raw: Optional[str]) -> Optional[str]:
    if not raw:
        return None
    cleaned = str(raw).strip().lstrip("@").lower()
    return cleaned or None


def _normalize_raw_channel_id(chat_id: Optional[int]) -> Optional[int]:
    """Приводит Bot API ID канала (-100123456) и Telethon ID (123456) к единому положительному ID."""
    if chat_id is None:
        return None
    try:
        val = int(chat_id)
    except (TypeError, ValueError):
        return None
    if val <= -1_000_000_000_000:
        return abs(val + 1_000_000_000_000)
    if val < 0:
        s = str(abs(val))
        if s.startswith("100") and len(s) > 6:
            return int(s[3:])
        return abs(val)
    return val


@dataclass
class DigestSettings:
    """Настройки и состояние автоматического публичного канала-дайджеста."""

    enabled: bool = False
    target_channel_id: Optional[int] = None
    target_channel_username: Optional[str] = None
    target_channel_title: Optional[str] = None
    filter_ads: bool = True
    auto_react: bool = True
    show_source_names: bool = False
    reaction_cursor: int = 0
    max_messages: int = DEFAULT_DIGEST_MAX_MESSAGES
    custom_instructions: str = ""
    model_chain: List[str] = field(default_factory=list)
    cursors: Dict[str, int] = field(default_factory=dict)
    recent_items: Dict[str, List[str]] = field(default_factory=dict)
    global_recent_items: List[str] = field(default_factory=list)
    last_run_at: Optional[str] = None
    last_window_end_ts: Optional[int] = None
    last_run_status: Optional[str] = None
    last_run_summary: Optional[str] = None
    last_model_used: Optional[str] = None
    total_runs: int = 0
    total_input_tokens: int = 0
    total_output_tokens: int = 0

    def is_ready_to_publish(self) -> bool:
        return bool(self.enabled and self.target_channel_id is not None)

    def should_retain_tail(self) -> bool:
        return bool(self.enabled or self.target_channel_id is not None)

    def target_channel_label(self) -> str:
        title = (self.target_channel_title or "").strip()
        uname = _normalize_username(self.target_channel_username)
        if title and uname:
            return f"{title} (@{uname})"
        if uname:
            return f"@{uname}"
        if title:
            return title
        if self.target_channel_id is not None:
            return f"ID {self.target_channel_id}"
        return "не подключён"

    def matches_target_channel(
        self,
        username: Optional[str] = None,
        chat_id: Optional[int] = None,
    ) -> bool:
        target_uname = _normalize_username(self.target_channel_username)
        cand_uname = _normalize_username(username)
        if target_uname and cand_uname and target_uname == cand_uname:
            return True
        target_raw_id = _normalize_raw_channel_id(self.target_channel_id)
        cand_raw_id = _normalize_raw_channel_id(chat_id)
        if target_raw_id is not None and cand_raw_id is not None and target_raw_id == cand_raw_id:
            return True
        return False

    def normalized(self) -> "DigestSettings":
        clean_cursors: Dict[str, int] = {}
        if isinstance(self.cursors, dict):
            for k, v in self.cursors.items():
                key = _normalize_username(k)
                if not key:
                    continue
                try:
                    cid = int(v)
                except (TypeError, ValueError):
                    continue
                if cid > 0:
                    clean_cursors[key] = cid

        clean_recent: Dict[str, List[str]] = {}
        if isinstance(self.recent_items, dict):
            for k, v in self.recent_items.items():
                key = _normalize_username(k)
                if not key or not isinstance(v, list):
                    continue
                items = [str(x).strip()[:240] for x in v if str(x).strip()]
                if items:
                    clean_recent[key] = items[-MAX_RECENT_ITEMS_PER_SOURCE:]

        clean_global_recent: List[str] = []
        if isinstance(self.global_recent_items, (list, tuple)):
            seen_global = set()
            for x in self.global_recent_items:
                s = str(x or "").strip()[:240]
                low_s = s.lower()
                if s and low_s not in seen_global:
                    seen_global.add(low_s)
                    clean_global_recent.append(s)
            clean_global_recent = clean_global_recent[-MAX_GLOBAL_RECENT_ITEMS:]

        target_id: Optional[int] = None
        if self.target_channel_id is not None:
            try:
                target_id = int(self.target_channel_id)
            except (TypeError, ValueError):
                target_id = None

        instructions = str(self.custom_instructions or "").strip()[:MAX_CUSTOM_INSTRUCTIONS_LEN]
        clean_models: List[str] = []
        seen_models = set()
        if isinstance(self.model_chain, (list, tuple)):
            for m in self.model_chain:
                cleaned_m = str(m or "").strip()
                if cleaned_m and is_valid_gemini_model_id(cleaned_m) and cleaned_m not in seen_models:
                    seen_models.add(cleaned_m)
                    clean_models.append(cleaned_m)

        raw_max_msg = _safe_int(self.max_messages, DEFAULT_DIGEST_MAX_MESSAGES)
        clean_max_messages = max(MIN_DIGEST_MAX_MESSAGES, min(MAX_DIGEST_MAX_MESSAGES, raw_max_msg))

        raw_win_end = _safe_int(self.last_window_end_ts, 0)
        clean_win_end = raw_win_end if raw_win_end > 0 else None

        return DigestSettings(
            enabled=bool(self.enabled and target_id is not None),
            target_channel_id=target_id,
            target_channel_username=_normalize_username(self.target_channel_username),
            target_channel_title=str(self.target_channel_title or "").strip() or None,
            filter_ads=bool(self.filter_ads),
            auto_react=bool(self.auto_react),
            show_source_names=bool(self.show_source_names),
            reaction_cursor=max(0, _safe_int(self.reaction_cursor, 0)) % len(DIGEST_AUTO_REACTIONS),
            max_messages=clean_max_messages,
            custom_instructions=instructions,
            model_chain=clean_models[:10],
            cursors=clean_cursors,
            recent_items=clean_recent,
            global_recent_items=clean_global_recent,
            last_run_at=str(self.last_run_at) if self.last_run_at else None,
            last_window_end_ts=clean_win_end,
            last_run_status=str(self.last_run_status) if self.last_run_status else None,
            last_run_summary=str(self.last_run_summary) if self.last_run_summary else None,
            last_model_used=str(self.last_model_used) if self.last_model_used else None,
            total_runs=max(0, _safe_int(self.total_runs, 0)),
            total_input_tokens=max(0, _safe_int(self.total_input_tokens, 0)),
            total_output_tokens=max(0, _safe_int(self.total_output_tokens, 0)),
        )


def _clone_settings(settings: DigestSettings) -> DigestSettings:
    data = asdict(settings)
    return DigestSettings(
        enabled=bool(data["enabled"]),
        target_channel_id=data["target_channel_id"],
        target_channel_username=data["target_channel_username"],
        target_channel_title=data["target_channel_title"],
        filter_ads=bool(data["filter_ads"]),
        auto_react=bool(data.get("auto_react", True)),
        show_source_names=bool(data.get("show_source_names", False)),
        reaction_cursor=int(data.get("reaction_cursor", 0)),
        max_messages=int(data.get("max_messages", DEFAULT_DIGEST_MAX_MESSAGES)),
        custom_instructions=str(data["custom_instructions"]),
        model_chain=list(data.get("model_chain") or []),
        cursors=dict(data["cursors"]),
        recent_items={k: list(v) for k, v in data["recent_items"].items()},
        global_recent_items=list(data.get("global_recent_items") or []),
        last_run_at=data["last_run_at"],
        last_window_end_ts=data.get("last_window_end_ts"),
        last_run_status=data["last_run_status"],
        last_run_summary=data["last_run_summary"],
        last_model_used=data["last_model_used"],
        total_runs=int(data["total_runs"]),
        total_input_tokens=int(data["total_input_tokens"]),
        total_output_tokens=int(data["total_output_tokens"]),
    )


class DigestStore:
    """Персистентное хранилище настроек и курсоров публичного канала-дайджеста."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self._lock = threading.RLock()
        self._cached_stat_key: Optional[Tuple[int, int, int]] = None
        self._cached_settings: Optional[DigestSettings] = None

    def _stat_key(self) -> Optional[Tuple[int, int, int]]:
        try:
            st = self.path.stat()
            return (st.st_mtime_ns, st.st_size, st.st_ino)
        except OSError:
            return None

    def load(self) -> DigestSettings:
        with self._lock:
            if not self.path.exists():
                self._cached_stat_key = None
                self._cached_settings = None
                return DigestSettings()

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
                return DigestSettings()
            except Exception as e:
                logger.warning("Не удалось прочитать %s: %s", self.path, e)
                return DigestSettings()

            if not isinstance(raw, dict):
                return DigestSettings()

            loaded = DigestSettings(
                enabled=bool(raw.get("enabled", False)),
                target_channel_id=raw.get("target_channel_id"),
                target_channel_username=raw.get("target_channel_username"),
                target_channel_title=raw.get("target_channel_title"),
                filter_ads=bool(raw.get("filter_ads", True)),
                auto_react=bool(raw.get("auto_react", True)),
                show_source_names=bool(raw.get("show_source_names", False)),
                reaction_cursor=_safe_int(raw.get("reaction_cursor"), 0),
                max_messages=_safe_int(raw.get("max_messages"), DEFAULT_DIGEST_MAX_MESSAGES),
                custom_instructions=str(raw.get("custom_instructions") or ""),
                model_chain=raw.get("model_chain") if isinstance(raw.get("model_chain"), list) else [],
                cursors=raw.get("cursors") if isinstance(raw.get("cursors"), dict) else {},
                recent_items=raw.get("recent_items") if isinstance(raw.get("recent_items"), dict) else {},
                global_recent_items=raw.get("global_recent_items") if isinstance(raw.get("global_recent_items"), list) else [],
                last_run_at=raw.get("last_run_at"),
                last_window_end_ts=_safe_int(raw.get("last_window_end_ts"), 0) or None,
                last_run_status=raw.get("last_run_status"),
                last_run_summary=raw.get("last_run_summary"),
                last_model_used=raw.get("last_model_used"),
                total_runs=_safe_int(raw.get("total_runs"), 0),
                total_input_tokens=_safe_int(raw.get("total_input_tokens"), 0),
                total_output_tokens=_safe_int(raw.get("total_output_tokens"), 0),
            ).normalized()

            self._cached_stat_key = stat_key
            self._cached_settings = _clone_settings(loaded)
            return loaded

    def save(self, settings: DigestSettings) -> DigestSettings:
        with self._lock:
            normalized = settings.normalized()
            atomic_write_json(self.path, asdict(normalized), mode=0o600)
            self._cached_stat_key = self._stat_key()
            self._cached_settings = _clone_settings(normalized)
            return normalized

    def prune_removed_sources(self, active_usernames: Iterable[str]) -> bool:
        """Удаляет устаревшие курсоры и recent_items для чатов, удалённых из списка бота."""
        allowed = {_normalize_username(u) for u in active_usernames}
        allowed.discard(None)
        with self._lock:
            current = self.load()
            new_cursors = {k: v for k, v in current.cursors.items() if k in allowed}
            new_recent = {k: v for k, v in current.recent_items.items() if k in allowed}
            if new_cursors == current.cursors and new_recent == current.recent_items:
                return False
            current.cursors = new_cursors
            current.recent_items = new_recent
            self.save(current)
            return True

    def is_ready_to_publish(self) -> bool:
        return self.load().is_ready_to_publish()

    def should_retain_tail(self) -> bool:
        return self.load().should_retain_tail()

    def get_cursor(self, username: str) -> int:
        key = _normalize_username(username)
        if not key:
            return 0
        return int(self.load().cursors.get(key, 0))

    def set_target_channel(
        self,
        chat_id: int,
        title: Optional[str] = None,
        username: Optional[str] = None,
        *,
        auto_enable: Optional[bool] = None,
    ) -> DigestSettings:
        with self._lock:
            current = self.load()
            current.target_channel_id = int(chat_id)
            current.target_channel_title = (title or "").strip() or current.target_channel_title
            current.target_channel_username = _normalize_username(username)
            if auto_enable is not None:
                current.enabled = bool(auto_enable)
            return self.save(current)

    def clear_target_channel(self) -> DigestSettings:
        with self._lock:
            current = self.load()
            current.enabled = False
            current.target_channel_id = None
            current.target_channel_username = None
            current.target_channel_title = None
            return self.save(current)

    def update(
        self,
        *,
        enabled: Optional[bool] = None,
        filter_ads: Optional[bool] = None,
        auto_react: Optional[bool] = None,
        show_source_names: Optional[bool] = None,
        max_messages: Optional[int] = None,
        custom_instructions: Optional[str] = None,
    ) -> DigestSettings:
        with self._lock:
            current = self.load()
            if enabled is not None:
                if enabled and current.target_channel_id is None:
                    raise ValueError("Сначала подключите целевой канал для публикации дайджестов.")
                current.enabled = bool(enabled)
            if filter_ads is not None:
                current.filter_ads = bool(filter_ads)
            if auto_react is not None:
                current.auto_react = bool(auto_react)
            if show_source_names is not None:
                current.show_source_names = bool(show_source_names)
            if max_messages is not None:
                current.max_messages = max(
                    MIN_DIGEST_MAX_MESSAGES,
                    min(MAX_DIGEST_MAX_MESSAGES, _safe_int(max_messages, DEFAULT_DIGEST_MAX_MESSAGES)),
                )
            if custom_instructions is not None:
                current.custom_instructions = str(custom_instructions).strip()[:MAX_CUSTOM_INSTRUCTIONS_LEN]
            return self.save(current)

    def set_model_chain(self, models: Sequence[str]) -> DigestSettings:
        with self._lock:
            current = self.load()
            current.model_chain = [
                str(m or "").strip()
                for m in models
                if str(m or "").strip() and is_valid_gemini_model_id(str(m or "").strip())
            ]
            return self.save(current)

    def commit_digest_run(
        self,
        *,
        new_cursors: Dict[str, int],
        new_recent_items: Dict[str, List[str]],
        status: str,
        summary: str,
        model_used: str = "",
        input_tokens: int = 0,
        output_tokens: int = 0,
        reaction_cursor: Optional[int] = None,
        window_end_ts: Optional[int] = None,
        now_utc: Optional[datetime] = None,
    ) -> DigestSettings:
        with self._lock:
            current = self.load()
            for uname, msg_id in new_cursors.items():
                key = _normalize_username(uname)
                if not key:
                    continue
                cid = int(msg_id or 0)
                if cid > 0:
                    current.cursors[key] = max(int(current.cursors.get(key, 0)), cid)

            for uname, items in new_recent_items.items():
                key = _normalize_username(uname)
                if not key:
                    continue
                cleaned = [str(x).strip()[:240] for x in items if str(x).strip()]
                if cleaned:
                    current.recent_items[key] = cleaned[-MAX_RECENT_ITEMS_PER_SOURCE:]

            combined_global = list(current.global_recent_items)
            seen_g = {x.lower() for x in combined_global}
            for items in new_recent_items.values():
                for x in items:
                    s = str(x or "").strip()[:240]
                    if s and s.lower() not in seen_g:
                        seen_g.add(s.lower())
                        combined_global.append(s)
            current.global_recent_items = combined_global[-MAX_GLOBAL_RECENT_ITEMS:]

            ref_dt = now_utc.astimezone(timezone.utc) if now_utc is not None else datetime.now(timezone.utc)
            current.last_run_at = ref_dt.isoformat(timespec="seconds")
            if window_end_ts is not None and int(window_end_ts) > 0:
                current.last_window_end_ts = int(window_end_ts)
            else:
                current.last_window_end_ts = int(ref_dt.timestamp())
            current.last_run_status = status
            current.last_run_summary = summary
            if model_used:
                current.last_model_used = model_used
            current.total_runs = int(current.total_runs or 0) + 1
            current.total_input_tokens = int(current.total_input_tokens or 0) + max(0, int(input_tokens))
            current.total_output_tokens = int(current.total_output_tokens or 0) + max(0, int(output_tokens))
            if reaction_cursor is not None:
                current.reaction_cursor = max(0, _safe_int(reaction_cursor, 0)) % len(DIGEST_AUTO_REACTIONS)
            return self.save(current)

    def record_run_result(
        self,
        *,
        status: str,
        summary: str,
        model_used: str = "",
        input_tokens: int = 0,
        output_tokens: int = 0,
        now_utc: Optional[datetime] = None,
    ) -> DigestSettings:
        """Фиксирует статус пропуска/ошибки без сдвига курсоров last_digested_msg_id."""
        with self._lock:
            current = self.load()
            ref_iso = (
                now_utc.astimezone(timezone.utc).isoformat(timespec="seconds")
                if now_utc is not None
                else _now_iso_utc()
            )
            current.last_run_at = ref_iso
            current.last_run_status = status
            current.last_run_summary = summary
            if model_used:
                current.last_model_used = model_used
            if input_tokens > 0 or output_tokens > 0:
                current.total_input_tokens = int(current.total_input_tokens or 0) + max(0, int(input_tokens))
                current.total_output_tokens = int(current.total_output_tokens or 0) + max(0, int(output_tokens))
            return self.save(current)
