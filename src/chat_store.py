import json
from datetime import datetime, timezone
import logging
import os
from pathlib import Path
import re
import shutil
import threading
from typing import Any, Dict, List, Optional, Sequence, Tuple
from urllib.parse import urlparse

from src.atomic_io import atomic_write_json
from src.chat_downloader import (
    is_private_chat_key,
    make_private_chat_key,
    normalize_username,
    parse_chats_config,
    parse_private_chat_key,
    read_chat_archive_header,
)

logger = logging.getLogger(__name__)
_ALLOWED_TG_HOSTS = frozenset({"t.me", "www.t.me", "telegram.me", "www.telegram.me", "telegram.dog"})


def _atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    atomic_write_json(path, payload, mode=0o600)


def is_private_chat_entry(entry: Dict[str, Any]) -> bool:
    """Возвращает True, если запись чата представляет приватный чат."""
    return bool(entry.get("is_private")) or is_private_chat_key(str(entry.get("username") or ""))


def clean_chat_reference(raw: str) -> str:
    """
    Нормализует ввод пользователя (@user, user, https://t.me/user/123, https://t.me/c/123456/7, priv_c_123456)
    к canonical lowercase username или ключу приватного чата.
    """
    value = raw.strip()
    if not value:
        raise ValueError("Пустое имя чата. Укажите @username или ссылку вида https://t.me/username.")

    if "joinchat/" in value.lower() or re.search(r"t\.me/\+", value, flags=re.IGNORECASE):
        raise ValueError(
            "Приватные invite-ссылки (t.me/+...) не поддерживаются. "
            "Для приватных чатов используйте кнопку «🔒 Приватный чат» (выбор из ваших диалогов) "
            "или укажите публичный @username."
        )

    if is_private_chat_key(value):
        low = value.lower()
        parts = low.split("_")
        if len(parts) == 3 and parts[2].isdigit():
            return f"{parts[0]}_{parts[1]}_{int(parts[2])}"
        return low

    if re.match(r"^https?://", value, flags=re.IGNORECASE) or "t.me/" in value.lower() or "telegram.me/" in value.lower() or "telegram.dog/" in value.lower():
        if not re.match(r"^https?://", value, flags=re.IGNORECASE):
            value = f"https://{value}"
        parsed = urlparse(value)
        host = (parsed.hostname or "").lower()
        if host not in _ALLOWED_TG_HOSTS:
            raise ValueError(
                f"Неподдерживаемый домен в ссылке: {raw!r}. Укажите @username или ссылку вида https://t.me/username."
            )
        parts = [p for p in parsed.path.split("/") if p]
        if len(parts) >= 2 and parts[0].lower() == "c" and parts[1].isdigit():
            return f"priv_c_{int(parts[1])}"
        if parts and parts[0].lower() == "s":
            parts = parts[1:]
        if not parts:
            raise ValueError(f"Не удалось извлечь @username из ссылки: {raw!r}")
        value = parts[0]
    else:
        value = value.lstrip("@").split("/")[0].split("?")[0]

    canonical = normalize_username(value).lower()
    return canonical


def split_chat_references(raw_input: str) -> List[str]:
    """Разбирает строку с одним или несколькими @username / ссылками (через пробел, запятую, ; или перенос строки)."""
    if not raw_input or not raw_input.strip():
        return []
    return [part.strip() for part in re.split(r"[\s,;]+", raw_input.strip()) if part.strip()]


class ChatListStore:
    """Персистентное хранилище списка целевых Telegram-чатов с начальным seed из chats.txt."""

    def __init__(
        self,
        list_path: Path,
        archive_dir: Path,
        seed_path: Optional[Path] = None,
    ) -> None:
        self.list_path = Path(list_path)
        self.archive_dir = Path(archive_dir)
        self.seed_path = Path(seed_path) if seed_path else None
        self._lock = threading.RLock()
        self._cached_stat_key: Optional[Tuple[int, int, int]] = None
        self._cached_data: Optional[Dict[str, Any]] = None

    def _now_iso(self) -> str:
        return datetime.now(timezone.utc).isoformat(timespec="seconds")

    def _stat_key(self) -> Optional[Tuple[int, int, int]]:
        try:
            st = self.list_path.stat()
            return (st.st_mtime_ns, st.st_size, st.st_ino)
        except OSError:
            return None

    def _save_raw(self, payload: Dict[str, Any]) -> None:
        _atomic_write_json(self.list_path, payload)
        self._cached_stat_key = self._stat_key()
        self._cached_data = {
            "version": payload.get("version", 1),
            "chats": [dict(c) for c in payload.get("chats", []) if isinstance(c, dict)],
        }

    def _make_public_entry(self, norm: str) -> Dict[str, Any]:
        entry: Dict[str, Any] = {
            "username": norm,
            "added_at": self._now_iso(),
            "title": None,
            "chat_type": None,
            "last_sync_at": None,
            "total_messages": None,
            "last_message_id": 0,
            "archive_exported_last_id": 0,
            "live_doc_id": None,
            "live_doc_url": None,
            "live_doc_name": None,
            "live_doc_part": 0,
            "live_doc_last_id": 0,
        }
        archive_path = self.archive_dir / f"{norm}.json"
        if archive_path.exists():
            meta = read_chat_archive_header(archive_path)
            if meta:
                entry["title"] = meta.get("name")
                entry["chat_type"] = meta.get("type")
                entry["total_messages"] = int(meta.get("total_messages") or 0)
                entry["last_message_id"] = int(meta.get("last_message_id") or 0)
                if meta.get("id") is not None:
                    entry["chat_id"] = int(meta["id"])
                if meta.get("access_hash") is not None:
                    entry["access_hash"] = int(meta["access_hash"])
        return entry

    def _seed_entries(self) -> List[Dict[str, Any]]:
        usernames: List[str] = []
        seen = set()

        if self.seed_path and self.seed_path.exists():
            for raw_user in parse_chats_config(self.seed_path):
                norm = clean_chat_reference(raw_user)
                if norm not in seen:
                    seen.add(norm)
                    usernames.append(norm)

        if self.archive_dir.exists():
            for json_file in sorted(self.archive_dir.glob("*.json")):
                stem = json_file.stem.strip()
                try:
                    norm = clean_chat_reference(stem)
                except ValueError:
                    continue
                if norm not in seen:
                    seen.add(norm)
                    usernames.append(norm)

        now = self._now_iso()
        return [
            {
                "username": uname,
                "added_at": now,
                "title": None,
                "chat_type": None,
                "last_sync_at": None,
                "total_messages": None,
                "last_message_id": 0,
            }
            for uname in usernames
        ]

    def _load_raw(self) -> Dict[str, Any]:
        with self._lock:
            if not self.list_path.exists():
                payload = {"version": 1, "chats": self._seed_entries()}
                self._save_raw(payload)
                return {
                    "version": payload["version"],
                    "chats": [dict(c) for c in payload["chats"]],
                }

            stat_key = self._stat_key()
            if (
                stat_key is not None
                and stat_key == self._cached_stat_key
                and self._cached_data is not None
            ):
                return {
                    "version": self._cached_data.get("version", 1),
                    "chats": [dict(c) for c in self._cached_data.get("chats", [])],
                }

            try:
                with self.list_path.open("r", encoding="utf-8") as fh:
                    data = json.load(fh)
            except json.JSONDecodeError as e:
                logger.warning("Не удалось прочитать %s (%s) — сохраняю бэкап и возвращаю пустой список.", self.list_path, e)
                try:
                    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                    backup = self.list_path.with_name(f"{self.list_path.name}.corrupt.{ts}")
                    if not backup.exists():
                        shutil.copy2(self.list_path, backup)
                        os.chmod(backup, 0o600)
                except OSError:
                    pass
                return {"version": 1, "chats": []}
            except Exception as e:
                logger.warning("Не удалось прочитать %s (%s) — возвращаю пустой список.", self.list_path, e)
                return {"version": 1, "chats": []}
            if not isinstance(data, dict) or not isinstance(data.get("chats"), list):
                return {"version": 1, "chats": []}
            cleaned_chats = [dict(c) for c in data["chats"] if isinstance(c, dict)]
            self._cached_stat_key = stat_key
            self._cached_data = {"version": data.get("version", 1), "chats": cleaned_chats}
            return {
                "version": data.get("version", 1),
                "chats": [dict(c) for c in cleaned_chats],
            }

    def archive_path_for(self, username: str) -> Path:
        norm = clean_chat_reference(username)
        return self.archive_dir / f"{norm}.json"

    def _delete_chat_archive_files(self, norm: str) -> None:
        for suffix in (".json", ".md", ".json.tmp"):
            (self.archive_dir / f"{norm}{suffix}").unlink(missing_ok=True)

    def list_chats(self) -> List[Dict[str, Any]]:
        with self._lock:
            data = self._load_raw()
            chats: List[Dict[str, Any]] = []
            changed = False

            for entry in data.get("chats", []):
                item = dict(entry)
                raw_uname = str(item.get("username", "")).strip()
                if not raw_uname:
                    continue
                try:
                    uname = clean_chat_reference(raw_uname)
                except ValueError:
                    continue
                item["username"] = uname
                if is_private_chat_key(uname) and not item.get("is_private"):
                    item["is_private"] = True
                    parsed_priv = parse_private_chat_key(uname)
                    if parsed_priv and not item.get("chat_id"):
                        item["chat_id"] = parsed_priv[1]
                archive_path = self.archive_dir / f"{uname}.json"
                if archive_path.exists():
                    try:
                        arch_mtime = archive_path.stat().st_mtime_ns
                    except OSError:
                        arch_mtime = 0
                    needs_header = (
                        item.get("total_messages") is None
                        or (
                            (item.get("chat_id") is None or item.get("access_hash") is None)
                            and item.get("_header_mtime_ns") != arch_mtime
                        )
                    )
                    if needs_header:
                        meta = read_chat_archive_header(archive_path)
                        if meta:
                            item["title"] = meta.get("name") or item.get("title")
                            item["chat_type"] = meta.get("type") or item.get("chat_type")
                            if item.get("total_messages") is None:
                                item["total_messages"] = int(meta.get("total_messages") or 0)
                            if not item.get("last_message_id"):
                                item["last_message_id"] = int(meta.get("last_message_id") or 0)
                            if meta.get("id") is not None and item.get("chat_id") is None:
                                item["chat_id"] = int(meta["id"])
                            if meta.get("access_hash") is not None and item.get("access_hash") is None:
                                item["access_hash"] = int(meta["access_hash"])
                            item["_header_mtime_ns"] = arch_mtime
                            changed = True
                chats.append(item)

            if changed:
                data["chats"] = chats
                self._save_raw(data)
            return chats

    def get_usernames(self) -> List[str]:
        return [c["username"] for c in self.list_chats()]

    def get_chat(self, username: str) -> Optional[Dict[str, Any]]:
        norm = clean_chat_reference(username)
        for item in self.list_chats():
            if item["username"] == norm:
                return item
        return None

    def add_chat(self, raw_input: str) -> Tuple[str, bool]:
        """Добавляет чат в список. Возвращает (username, added_newly)."""
        norm = clean_chat_reference(raw_input)
        with self._lock:
            data = self._load_raw()
            chats = list(data.get("chats", []))
            for existing in chats:
                if str(existing.get("username", "")).lower() == norm:
                    return norm, False

            chats.append(self._make_public_entry(norm))
            data["chats"] = chats
            self._save_raw(data)
            return norm, True

    def add_chats(
        self, raw_inputs: Sequence[str]
    ) -> Tuple[List[str], List[str], List[Tuple[str, str]]]:
        """
        Массово добавляет чаты за одно чтение/запись.
        Возвращает (added_newly, already_existed, errors[(raw, reason)]).
        """
        with self._lock:
            data = self._load_raw()
            chats = list(data.get("chats", []))
            existing_set = {
                str(item.get("username", "")).lower()
                for item in chats
                if item.get("username")
            }

            added: List[str] = []
            already: List[str] = []
            errors: List[Tuple[str, str]] = []
            seen_in_batch = set()

            for raw in raw_inputs:
                try:
                    norm = clean_chat_reference(raw)
                except ValueError as exc:
                    errors.append((raw, str(exc)))
                    continue
                if norm in seen_in_batch:
                    continue
                seen_in_batch.add(norm)
                if norm in existing_set:
                    already.append(norm)
                    continue

                chats.append(self._make_public_entry(norm))
                existing_set.add(norm)
                added.append(norm)

            if added:
                data["chats"] = chats
                self._save_raw(data)
            return added, already, errors

    def filter_unadded_private_dialogs(
        self, dialogs: Sequence[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """
        Отфильтровывает из списка приватных диалогов Telegram те, которые ещё НЕ добавлены в хранилище.
        """
        existing_chats = self.list_chats()
        existing_keys = {str(c.get("username") or "").strip().lower() for c in existing_chats if c.get("username")}
        existing_peer_ids = set()
        for c in existing_chats:
            uname = str(c.get("username") or "").strip().lower()
            parsed = parse_private_chat_key(uname)
            if parsed is not None:
                existing_peer_ids.add(parsed)
            elif c.get("is_private") and c.get("chat_id") is not None:
                pt = str(c.get("peer_type") or "channel").lower()
                kind = "c" if pt in ("c", "channel") else ("g" if pt in ("g", "chat") else "u")
                existing_peer_ids.add((kind, abs(int(c["chat_id"]))))

        result: List[Dict[str, Any]] = []
        seen_keys = set()
        for dlg in dialogs:
            if not isinstance(dlg, dict):
                continue
            key = str(dlg.get("key") or dlg.get("username") or "").strip().lower()
            if not key and dlg.get("chat_id") is not None:
                key = make_private_chat_key(str(dlg.get("peer_type") or "channel"), int(dlg["chat_id"]))
            if not key or key in seen_keys:
                continue
            parsed = parse_private_chat_key(key)
            if key in existing_keys or (parsed is not None and parsed in existing_peer_ids):
                continue
            seen_keys.add(key)
            item = dict(dlg)
            item["key"] = key
            result.append(item)
        return result

    def add_private_chats(
        self, dialogs: Sequence[Dict[str, Any]]
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """
        Добавляет выбранные приватные чаты (из Telethon dialogs) за одно чтение/запись.
        Возвращает (added_entries, already_entries).
        """
        with self._lock:
            data = self._load_raw()
            chats = list(data.get("chats", []))
            existing_keys = {
                str(item.get("username", "")).strip().lower()
                for item in chats
                if item.get("username")
            }

            added: List[Dict[str, Any]] = []
            already: List[Dict[str, Any]] = []
            seen_in_batch = set()

            for dlg in dialogs:
                if not isinstance(dlg, dict):
                    continue
                key = str(dlg.get("key") or dlg.get("username") or "").strip().lower()
                if not key and dlg.get("chat_id") is not None:
                    key = make_private_chat_key(str(dlg.get("peer_type") or "channel"), int(dlg["chat_id"]))
                if not is_private_chat_key(key):
                    continue
                if key in seen_in_batch:
                    continue
                seen_in_batch.add(key)
                if key in existing_keys:
                    already.append(dict(dlg, key=key))
                    continue

                parsed = parse_private_chat_key(key)
                raw_id = int(dlg.get("chat_id") or (parsed[1] if parsed else 0))
                peer_type = str(
                    dlg.get("peer_type")
                    or ({"c": "channel", "g": "chat", "u": "user"}.get(parsed[0], "channel") if parsed else "channel")
                )
                entry: Dict[str, Any] = {
                    "username": key,
                    "is_private": True,
                    "chat_id": raw_id,
                    "peer_type": peer_type,
                    "access_hash": int(dlg["access_hash"]) if dlg.get("access_hash") is not None else None,
                    "added_at": self._now_iso(),
                    "title": str(dlg.get("title") or "").strip() or None,
                    "chat_type": str(dlg.get("chat_type") or "").strip() or None,
                    "last_sync_at": None,
                    "total_messages": None,
                    "last_message_id": 0,
                    "archive_exported_last_id": 0,
                    "live_doc_id": None,
                    "live_doc_url": None,
                    "live_doc_name": None,
                    "live_doc_part": 0,
                    "live_doc_last_id": 0,
                }
                archive_path = self.archive_dir / f"{key}.json"
                if archive_path.exists():
                    meta = read_chat_archive_header(archive_path)
                    if meta:
                        entry["title"] = entry["title"] or meta.get("name")
                        entry["chat_type"] = entry["chat_type"] or meta.get("type")
                        entry["total_messages"] = int(meta.get("total_messages") or 0)
                        entry["last_message_id"] = int(meta.get("last_message_id") or 0)

                chats.append(entry)
                existing_keys.add(key)
                added.append(entry)

            if added:
                data["chats"] = chats
                self._save_raw(data)
            return added, already

    def remove_chat(self, raw_input: str, delete_archive: bool = False) -> Tuple[str, bool]:
        """Удаляет чат из списка. Возвращает (username, removed)."""
        norm = clean_chat_reference(raw_input)
        with self._lock:
            data = self._load_raw()
            chats = list(data.get("chats", []))
            remaining = [c for c in chats if str(c.get("username", "")).lower() != norm]
            removed = len(remaining) != len(chats)
            if removed:
                data["chats"] = remaining
                self._save_raw(data)
            if delete_archive:
                self._delete_chat_archive_files(norm)
            return norm, removed

    def remove_chats(
        self, raw_inputs: Sequence[str], delete_archive: bool = False
    ) -> Tuple[List[str], List[str], List[Tuple[str, str]]]:
        """
        Массово удаляет чаты за одно чтение/запись.
        Возвращает (removed, not_found, errors[(raw, reason)]).
        """
        with self._lock:
            data = self._load_raw()
            chats = list(data.get("chats", []))
            existing_set = {
                str(item.get("username", "")).lower()
                for item in chats
                if item.get("username")
            }

            to_remove = set()
            removed: List[str] = []
            not_found: List[str] = []
            errors: List[Tuple[str, str]] = []
            seen_in_batch = set()

            for raw in raw_inputs:
                try:
                    norm = clean_chat_reference(raw)
                except ValueError as exc:
                    errors.append((raw, str(exc)))
                    continue
                if norm in seen_in_batch:
                    continue
                seen_in_batch.add(norm)
                if norm in existing_set:
                    to_remove.add(norm)
                    removed.append(norm)
                else:
                    not_found.append(norm)

            if to_remove:
                data["chats"] = [
                    c for c in chats if str(c.get("username", "")).lower() not in to_remove
                ]
                self._save_raw(data)
            if delete_archive:
                for norm in removed:
                    self._delete_chat_archive_files(norm)
            return removed, not_found, errors

    def update_live_doc_state(
        self,
        username: str,
        *,
        archive_exported_last_id: Optional[int] = None,
        live_doc_id: Optional[str] = None,
        live_doc_url: Optional[str] = None,
        live_doc_name: Optional[str] = None,
        live_doc_part: Optional[int] = None,
        live_doc_last_id: Optional[int] = None,
    ) -> None:
        """Атомарно обновляет состояние live Google Doc и экспортированного архива для чата."""
        norm = clean_chat_reference(username)
        with self._lock:
            data = self._load_raw()
            chats = list(data.get("chats", []))
            updated = False
            for item in chats:
                if str(item.get("username", "")).lower() != norm:
                    continue
                item["username"] = norm
                if archive_exported_last_id is not None:
                    prev_arch = int(item.get("archive_exported_last_id") or 0)
                    item["archive_exported_last_id"] = max(prev_arch, int(archive_exported_last_id))
                if live_doc_id is not None:
                    item["live_doc_id"] = str(live_doc_id)
                if live_doc_url is not None:
                    item["live_doc_url"] = str(live_doc_url)
                if live_doc_name is not None:
                    item["live_doc_name"] = str(live_doc_name)
                if live_doc_part is not None:
                    item["live_doc_part"] = int(live_doc_part)
                if live_doc_last_id is not None:
                    prev_live = int(item.get("live_doc_last_id") or 0)
                    item["live_doc_last_id"] = max(prev_live, int(live_doc_last_id))
                updated = True
                break
            if updated:
                data["chats"] = chats
                self._save_raw(data)

    def update_chat_stats(
        self,
        username: str,
        sync_result: Dict[str, Any],
        *,
        create_if_missing: bool = True,
    ) -> None:
        norm = clean_chat_reference(username)
        with self._lock:
            data = self._load_raw()
            chats = list(data.get("chats", []))
            now = self._now_iso()
            updated = False
            for item in chats:
                if str(item.get("username", "")).lower() == norm:
                    item["title"] = sync_result.get("title") or item.get("title")
                    item["chat_type"] = sync_result.get("type") or item.get("chat_type")
                    item["total_messages"] = sync_result.get("total_messages")
                    item["last_message_id"] = sync_result.get("last_message_id", 0)
                    item["last_sync_at"] = now
                    if sync_result.get("is_private") or is_private_chat_key(norm):
                        item["is_private"] = True
                    if sync_result.get("chat_id") is not None:
                        item["chat_id"] = int(sync_result["chat_id"])
                    if sync_result.get("access_hash") is not None:
                        item["access_hash"] = int(sync_result["access_hash"])
                    updated = True
                    break
            if not updated:
                if not create_if_missing:
                    return
                new_entry = self._make_public_entry(norm)
                new_entry["title"] = sync_result.get("title") or new_entry["title"]
                new_entry["chat_type"] = sync_result.get("type") or new_entry["chat_type"]
                new_entry["last_sync_at"] = now
                new_entry["total_messages"] = sync_result.get("total_messages")
                new_entry["last_message_id"] = sync_result.get("last_message_id", 0)
                if sync_result.get("is_private") or is_private_chat_key(norm):
                    new_entry["is_private"] = True
                if sync_result.get("chat_id") is not None:
                    new_entry["chat_id"] = int(sync_result["chat_id"])
                if sync_result.get("access_hash") is not None:
                    new_entry["access_hash"] = int(sync_result["access_hash"])
                chats.append(new_entry)
            data["chats"] = chats
            self._save_raw(data)
