import asyncio
from datetime import datetime, timezone
import inspect
import json
import logging
import os
from pathlib import Path
import re
import shutil
import tempfile
import time
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from dotenv import load_dotenv

logger = logging.getLogger(__name__)

_USERNAME_URL_RE = re.compile(
    r"^(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog)/(?:s/)?([A-Za-z0-9_]+)(?:[/?#].*)?$",
    re.IGNORECASE,
)
_PRIVATE_TME_C_URL_RE = re.compile(
    r"^(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog)/c/(\d+)(?:[/?#].*)?$",
    re.IGNORECASE,
)
_PRIVATE_CHAT_KEY_RE = re.compile(r"^priv_([cgu])_(\d+)$", re.IGNORECASE)
_VALID_USERNAME_RE = re.compile(r"^[A-Za-z0-9_]{3,}$")
_MESSAGES_ARRAY_KEY_RE = re.compile(r',\s*"messages"\s*:\s*\[')


def is_private_chat_key(value: str) -> bool:
    """Возвращает True, если идентификатор соответствует приватному чату (priv_c_/priv_g_/priv_u_)."""
    return bool(_PRIVATE_CHAT_KEY_RE.fullmatch(str(value or "").strip()))


def parse_private_chat_key(value: str) -> Optional[Tuple[str, int]]:
    """Разбирает ключ приватного чата вида 'priv_c_123456' в ('c'|'g'|'u', raw_entity_id)."""
    m = _PRIVATE_CHAT_KEY_RE.fullmatch(str(value or "").strip())
    if not m:
        return None
    return m.group(1).lower(), int(m.group(2))


def make_private_chat_key(peer_type: str, entity_id: int) -> str:
    """Строит канонический ключ приватного чата по типу peer и числовому ID сущности."""
    pt = str(peer_type or "").strip().lower()
    if pt in ("c", "channel", "supergroup", "private_channel", "private_supergroup"):
        prefix = "c"
    elif pt in ("g", "chat", "group", "private_group"):
        prefix = "g"
    elif pt in ("u", "user", "personal_chat", "dm"):
        prefix = "u"
    else:
        raise ValueError(f"Неизвестный тип приватного чата: {peer_type!r}")
    return f"priv_{prefix}_{abs(int(entity_id))}"


def normalize_username(raw: str) -> str:
    """
    Normalizes a target chat entry from config into a clean Telegram public username (without @)
    or canonical private chat key (priv_c_<id>, priv_g_<id>, priv_u_<id>).
    Supports '@username', 'username', 'https://t.me/username', 'https://t.me/c/<id>/<msg>', and inline '# comment'.
    Returns '' for blank/comment-only lines.
    """
    cleaned = raw.split("#", 1)[0].strip()
    if not cleaned:
        return ""

    if _PRIVATE_CHAT_KEY_RE.fullmatch(cleaned):
        return cleaned.lower()

    priv_url_match = _PRIVATE_TME_C_URL_RE.match(cleaned)
    if priv_url_match:
        return f"priv_c_{priv_url_match.group(1)}"

    url_match = _USERNAME_URL_RE.match(cleaned)
    if url_match:
        username = url_match.group(1)
    else:
        username = cleaned.lstrip("@").strip()

    if _PRIVATE_CHAT_KEY_RE.fullmatch(username):
        return username.lower()

    if not _VALID_USERNAME_RE.match(username):
        raise ValueError(
            f"Некорректный публичный юзернейм '{raw.strip()}'. "
            "Ожидается @username, username или ссылка https://t.me/username."
        )
    return username


def parse_chats_config(config_path: Path) -> List[str]:
    """Reads and deduplicates public chat/channel usernames from a config file."""
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(
            f"Файл со списком чатов не найден: {path}. "
            "Создайте его и добавьте юзернеймы чатов/каналов (по одному на строке)."
        )

    usernames: List[str] = []
    seen_lower: Set[str] = set()
    with open(path, "r", encoding="utf-8") as f:
        for line_no, line in enumerate(f, start=1):
            stripped = line.split("#", 1)[0].strip()
            if not stripped:
                continue
            try:
                uname = normalize_username(stripped)
            except ValueError as e:
                logger.warning(f"Строка {line_no} в {path.name} пропущена: {e}")
                continue
            key = uname.lower()
            if key not in seen_lower:
                seen_lower.add(key)
                usernames.append(uname)
    return usernames


def extract_text_entities(message: Any) -> Tuple[str, List[Dict[str, str]]]:
    """
    Extracts plain text and Telegram Desktop-compatible text_entities from a Telethon message.
    Handles UTF-16 code unit offsets safely when emojis/surrogates are present.
    """
    raw_text = getattr(message, "message", None) or ""
    if not raw_text.strip():
        return "", []

    entities = getattr(message, "entities", None) or []
    if not entities:
        return raw_text.strip(), [{"type": "plain", "text": raw_text.strip()}]

    utf16_bytes = raw_text.encode("utf-16-le")
    total_units = len(utf16_bytes) // 2

    def _slice_utf16(start_u: int, end_u: int) -> str:
        s = max(0, min(start_u, total_units))
        e = max(s, min(end_u, total_units))
        return utf16_bytes[s * 2 : e * 2].decode("utf-16-le", errors="replace")

    def _map_entity_type(ent: Any) -> Tuple[str, Optional[str]]:
        cls_name = type(ent).__name__
        if cls_name == "MessageEntityTextUrl":
            return "text_link", getattr(ent, "url", None)
        mapping = {
            "MessageEntityUrl": "link",
            "MessageEntityMention": "mention",
            "MessageEntityMentionName": "mention_name",
            "MessageEntityHashtag": "hashtag",
            "MessageEntityCashtag": "cashtag",
            "MessageEntityBotCommand": "bot_command",
            "MessageEntityEmail": "email",
            "MessageEntityPhone": "phone",
            "MessageEntityBold": "bold",
            "MessageEntityItalic": "italic",
            "MessageEntityCode": "code",
            "MessageEntityPre": "pre",
            "MessageEntityStrike": "strikethrough",
            "MessageEntityUnderline": "underline",
            "MessageEntitySpoiler": "spoiler",
            "MessageEntityBlockquote": "blockquote",
        }
        return mapping.get(cls_name, "plain"), None

    sorted_ents = sorted(entities, key=lambda e: (getattr(e, "offset", 0), -getattr(e, "length", 0)))
    result_entities: List[Dict[str, str]] = []
    cursor = 0

    for ent in sorted_ents:
        offset = int(getattr(ent, "offset", 0))
        length = int(getattr(ent, "length", 0))
        if length <= 0 or offset < cursor or offset >= total_units:
            continue

        if offset > cursor:
            plain_chunk = _slice_utf16(cursor, offset)
            if plain_chunk:
                result_entities.append({"type": "plain", "text": plain_chunk})

        end = min(offset + length, total_units)
        ent_text = _slice_utf16(offset, end)
        if ent_text:
            ent_type, href = _map_entity_type(ent)
            item: Dict[str, str] = {"type": ent_type, "text": ent_text}
            if href:
                item["href"] = href
            result_entities.append(item)
        cursor = end

    if cursor < total_units:
        tail = _slice_utf16(cursor, total_units)
        if tail:
            result_entities.append({"type": "plain", "text": tail})

    if not result_entities:
        result_entities = [{"type": "plain", "text": raw_text.strip()}]

    return raw_text.strip(), result_entities


def extract_author(message: Any, chat_title: str, chat_id: int) -> Tuple[Optional[str], Optional[str]]:
    """Extracts author display name and canonical from_id without extra network RPC calls."""
    post_author = getattr(message, "post_author", None)
    sender = getattr(message, "sender", None)

    if sender is not None:
        first_name = getattr(sender, "first_name", None)
        last_name = getattr(sender, "last_name", None)
        title = getattr(sender, "title", None)
        username = getattr(sender, "username", None)
        sid = getattr(sender, "id", None)

        if title is not None:
            author_name = f"{title} ({post_author})" if post_author else title
            from_id = f"channel{abs(int(sid))}" if sid is not None else f"channel{abs(int(chat_id))}"
            return author_name, from_id

        full_name = " ".join(p for p in (first_name, last_name) if p).strip()
        if not full_name:
            full_name = f"@{username}" if username else (f"User {sid}" if sid is not None else chat_title)
        from_id = f"user{sid}" if sid is not None else None
        return full_name, from_id

    sender_id = getattr(message, "sender_id", None)
    if sender_id is not None:
        sid = int(sender_id)
        if sid < 0:
            name = f"{chat_title} ({post_author})" if post_author else chat_title
            return name, f"channel{abs(sid)}"
        return post_author or f"User {sid}", f"user{sid}"

    name = f"{chat_title} ({post_author})" if post_author else chat_title
    return name, f"channel{abs(int(chat_id))}"


def extract_topic_action(message: Any) -> Optional[Tuple[int, str]]:
    """
    Извлекает (topic_id, topic_title) из сервисных сообщений создания или переименования ветки форума
    (MessageActionTopicCreate / MessageActionTopicEdit).
    """
    action = getattr(message, "action", None)
    if action is None:
        return None
    action_cls = type(action).__name__
    if action_cls not in ("MessageActionTopicCreate", "MessageActionTopicEdit"):
        return None
    raw_title = getattr(action, "title", None)
    if not raw_title or not str(raw_title).strip():
        return None
    title = str(raw_title).strip()
    if action_cls == "MessageActionTopicCreate":
        return int(message.id), title
    reply_obj = getattr(message, "reply_to", None)
    top_id = (
        getattr(reply_obj, "reply_to_top_id", None)
        or getattr(reply_obj, "reply_to_msg_id", None)
    )
    if top_id is None:
        return None
    return int(top_id), title


def serialize_message(
    message: Any,
    username: str,
    chat_title: str,
    chat_id: int,
    topics: Optional[Dict[str, str]] = None,
) -> Optional[Dict[str, Any]]:
    """
    Converts a Telethon Message into a structured JSON dict (text + metadata only, zero media downloads).
    Returns None for service messages or messages without text content.
    """
    if getattr(message, "action", None) is not None:
        return None

    text, text_entities = extract_text_entities(message)
    if not text:
        return None

    msg_dt: Optional[datetime] = getattr(message, "date", None)
    if msg_dt is None:
        msg_dt = datetime.now(timezone.utc)
    elif msg_dt.tzinfo is None:
        msg_dt = msg_dt.replace(tzinfo=timezone.utc)
    else:
        msg_dt = msg_dt.astimezone(timezone.utc)

    from_name, from_id = extract_author(message, chat_title=chat_title, chat_id=chat_id)
    reply_obj = getattr(message, "reply_to", None)
    reply_to_id = getattr(reply_obj, "reply_to_msg_id", None) if reply_obj is not None else None
    reply_to_top_id = getattr(reply_obj, "reply_to_top_id", None) if reply_obj is not None else None
    is_forum_topic = bool(getattr(reply_obj, "forum_topic", False)) if reply_obj is not None else False

    topic_id: Optional[int] = None
    if reply_to_top_id is not None:
        topic_id = int(reply_to_top_id)
    elif is_forum_topic and reply_to_id is not None:
        topic_id = int(reply_to_id)

    media = getattr(message, "media", None)
    media_type = None
    if media is not None and type(media).__name__ != "MessageMediaWebPage":
        media_type = type(media).__name__

    msg_id = int(message.id)
    has_rich_entities = bool(
        text_entities
        and not (
            len(text_entities) == 1
            and text_entities[0].get("type") == "plain"
            and str(text_entities[0].get("text") or "").strip() == text
        )
    )
    priv_parsed = parse_private_chat_key(username)
    if priv_parsed is not None:
        msg_link = f"https://t.me/c/{priv_parsed[1]}/{msg_id}" if priv_parsed[0] == "c" else ""
    else:
        msg_link = f"https://t.me/{username}/{msg_id}"

    payload: Dict[str, Any] = {
        "id": msg_id,
        "type": "message",
        "date": msg_dt.isoformat(),
        "date_unixtime": str(int(msg_dt.timestamp())),
        "from": from_name,
        "from_id": from_id,
        "reply_to_message_id": int(reply_to_id) if reply_to_id is not None else None,
        "link": msg_link,
        "text": text,
    }
    if has_rich_entities:
        payload["text_entities"] = text_entities
    if topic_id is not None:
        payload["topic_id"] = topic_id
        if topics and str(topic_id) in topics:
            payload["topic_title"] = topics[str(topic_id)]
    if media_type:
        payload["media_skipped"] = media_type
    return payload


def read_chat_archive_header(archive_path: Path) -> Dict[str, Any]:
    """
    Быстро читает только метаданные архива (name, type, total_messages, last_message_id, topics)
    без загрузки и парсинга всего массива messages в RAM.
    """
    if not archive_path.exists():
        return {}

    try:
        with open(archive_path, "rb") as f:
            raw_prefix = f.read(512 * 1024)
        text_prefix = raw_prefix.decode("utf-8", errors="ignore")
        match = _MESSAGES_ARRAY_KEY_RE.search(text_prefix)
        if match and match.start() > 0:
            head_part = text_prefix[: match.start()].rstrip()
            meta = json.loads(head_part + "}")
            if isinstance(meta, dict) and ("last_message_id" in meta or "total_messages" in meta or "name" in meta):
                return meta
    except Exception:
        pass

    meta, messages, _, last_id = load_chat_archive(archive_path)
    if not meta:
        return {}
    pruned_count = int(meta.get("pruned_messages_count") or 0)
    header = {k: v for k, v in meta.items() if k != "messages"}
    header["total_messages"] = max(int(meta.get("total_messages") or 0), pruned_count + len(messages))
    header["last_message_id"] = last_id
    return header


def _backup_corrupt_file(path: Path) -> None:
    try:
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        backup = path.with_name(f"{path.name}.corrupt.{ts}")
        if not backup.exists():
            shutil.copy2(path, backup)
            try:
                os.chmod(backup, 0o600)
            except OSError:
                pass
    except OSError:
        pass


def load_chat_archive(archive_path: Path) -> Tuple[Dict[str, Any], List[Dict[str, Any]], Set[int], int]:
    """
    Loads existing chat archive JSON for incremental syncing.
    Returns (metadata_dict, messages_list, seen_ids_set, last_message_id).
    """
    if not archive_path.exists():
        return {}, [], set(), 0

    try:
        with open(archive_path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except json.JSONDecodeError as e:
        logger.warning("Не удалось прочитать архив %s (%s) — сохраняю резервную копию и начинаю с пустого состояния.", archive_path, e)
        _backup_corrupt_file(archive_path)
        return {}, [], set(), 0
    except Exception as e:
        logger.warning("Не удалось прочитать архив %s (%s) — начинаю с пустого состояния.", archive_path, e)
        return {}, [], set(), 0

    if not isinstance(data, dict):
        return {}, [], set(), 0

    raw_messages = data.pop("messages", None) or []
    seen_ids: Set[int] = set()
    deduped_messages: List[Dict[str, Any]] = []
    max_msg_id = 0
    for m in raw_messages:
        if not isinstance(m, dict) or "id" not in m:
            continue
        mid = int(m["id"])
        if mid not in seen_ids:
            seen_ids.add(mid)
            deduped_messages.append(m)
            if mid > max_msg_id:
                max_msg_id = mid

    recorded_last_id = int(data.get("last_message_id") or 0)
    pruned_up_to_id = int(data.get("pruned_up_to_id") or 0)
    last_message_id = max(recorded_last_id, pruned_up_to_id, max_msg_id)
    return data, deduped_messages, seen_ids, last_message_id


def _ensure_sorted_messages(messages: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Возвращает список сообщений, отсортированный по id (без лишнего копирования, если уже отсортирован)."""
    if len(messages) <= 1:
        return messages
    prev_id = int(messages[0]["id"])
    for m in messages[1:]:
        cur_id = int(m["id"])
        if cur_id < prev_id:
            return sorted(messages, key=lambda item: int(item["id"]))
        prev_id = cur_id
    return messages


def save_chat_archive_atomic(
    archive_path: Path,
    chat_id: int,
    chat_title: str,
    chat_type: str,
    username: str,
    last_message_id: int,
    messages: List[Dict[str, Any]],
    topics: Optional[Dict[str, str]] = None,
    *,
    pruned_up_to_id: int = 0,
    pruned_messages_count: int = 0,
    access_hash: Optional[int] = None,
) -> None:
    """Atomically writes the structured chat JSON archive to disk in compact format."""
    archive_path.parent.mkdir(parents=True, exist_ok=True)
    messages_sorted = _ensure_sorted_messages(messages)
    total_messages = int(pruned_messages_count) + len(messages_sorted)
    payload: Dict[str, Any] = {
        "name": chat_title,
        "type": chat_type,
        "id": int(chat_id),
        "username": username,
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "last_message_id": int(last_message_id),
        "total_messages": total_messages,
    }
    if access_hash is not None:
        payload["access_hash"] = int(access_hash)
    if pruned_up_to_id > 0:
        payload["pruned_up_to_id"] = int(pruned_up_to_id)
    if pruned_messages_count > 0:
        payload["pruned_messages_count"] = int(pruned_messages_count)
    if topics:
        payload["topics"] = dict(topics)
    payload["messages"] = messages_sorted
    fd, tmp_name = tempfile.mkstemp(
        dir=str(archive_path.parent),
        prefix=f".{archive_path.name}.",
        suffix=".tmp",
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, separators=(",", ":"))
            f.flush()
            os.fsync(f.fileno())
        try:
            os.chmod(tmp_path, 0o600)
        except OSError:
            pass
        os.replace(tmp_path, archive_path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def prune_chat_archive(
    archive_path: Path,
    up_to_id: int,
    *,
    keep_after_id: Optional[int] = None,
    keep_after_unixtime: Optional[int] = None,
) -> bool:
    """
    Удаляет из локального JSON-архива уже выгруженные в Google Drive сообщения (id <= up_to_id),
    сохраняя все метаданные, счётчик total_messages, last_message_id и словарь topics.
    Если заданы keep_after_id / keep_after_unixtime, сообщения новее этих границ сохраняются
    (например, пока их не обработает дайджест или для контекста reply-тредов).
    Возвращает True, если архив был сжат.
    """
    if up_to_id <= 0 or not archive_path.exists():
        return False

    meta, messages, _, last_id = load_chat_archive(archive_path)
    if not meta or not messages:
        return False

    effective_max_prune_id = int(up_to_id)
    if keep_after_id is not None and keep_after_id >= 0:
        effective_max_prune_id = min(effective_max_prune_id, int(keep_after_id))
    if effective_max_prune_id <= 0:
        return False

    remaining: List[Dict[str, Any]] = []
    pruned_now = 0
    max_pruned_id = 0
    for m in messages:
        try:
            mid = int(m.get("id", 0))
        except (TypeError, ValueError):
            continue
        can_prune = mid <= effective_max_prune_id
        if can_prune and keep_after_unixtime is not None:
            raw_ts = m.get("date_unixtime")
            try:
                msg_ts = int(raw_ts) if raw_ts is not None else 0
            except (TypeError, ValueError):
                msg_ts = 0
            if msg_ts > 0 and msg_ts >= int(keep_after_unixtime):
                can_prune = False
        if can_prune:
            pruned_now += 1
            if mid > max_pruned_id:
                max_pruned_id = mid
        else:
            remaining.append(m)

    if pruned_now == 0:
        return False

    prev_pruned_count = int(meta.get("pruned_messages_count") or 0)
    prev_pruned_up_to = int(meta.get("pruned_up_to_id") or 0)
    raw_topics = meta.get("topics")
    topics_map = (
        {str(k): str(v) for k, v in raw_topics.items() if v}
        if isinstance(raw_topics, dict)
        else None
    )
    raw_access_hash = meta.get("access_hash")
    saved_access_hash = int(raw_access_hash) if raw_access_hash is not None else None
    save_chat_archive_atomic(
        archive_path=archive_path,
        chat_id=int(meta.get("id") or 0),
        chat_title=str(meta.get("name") or meta.get("username") or archive_path.stem),
        chat_type=str(meta.get("type") or "public_chat"),
        username=str(meta.get("username") or archive_path.stem),
        last_message_id=max(last_id, up_to_id),
        messages=remaining,
        topics=topics_map,
        pruned_up_to_id=max(prev_pruned_up_to, max_pruned_id),
        pruned_messages_count=prev_pruned_count + pruned_now,
        access_hash=saved_access_hash,
    )
    return True


def export_markdown_copy(
    md_path: Path,
    chat_title: str,
    username: str,
    messages: List[Dict[str, Any]],
) -> None:
    """Optionally writes a readable Markdown copy alongside the primary JSON archive."""
    md_path.parent.mkdir(parents=True, exist_ok=True)
    messages_sorted = sorted(messages, key=lambda m: int(m["id"]))
    fd, tmp_name = tempfile.mkstemp(
        dir=str(md_path.parent),
        prefix=f".{md_path.name}.",
        suffix=".tmp",
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(f"# {chat_title} (@{username})\n\n")
            f.write(f"Всего текстовых сообщений: {len(messages_sorted)}\n\n---\n\n")
            for m in messages_sorted:
                date_str = str(m.get("date", ""))[:19].replace("T", " ")
                author = m.get("from") or username
                link = m.get("link") or ""
                reply_id = m.get("reply_to_message_id")
                reply_part = f" | ответ на #{reply_id}" if reply_id else ""
                f.write(f"### [{m['id']}]({link}) · {date_str} · {author}{reply_part}\n\n")
                f.write(f"{m.get('text', '')}\n\n---\n\n")
            f.flush()
            os.fsync(f.fileno())
        try:
            os.chmod(tmp_path, 0o600)
        except OSError:
            pass
        os.replace(tmp_path, md_path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def resolve_telegram_credentials(env_file: Optional[Path] = None) -> Tuple[int, str]:
    """Reads TG_API_ID / API_ID and TG_API_HASH / API_HASH from environment/.env."""
    if env_file is not None and env_file.exists():
        load_dotenv(dotenv_path=env_file, override=False)
    else:
        load_dotenv(override=False)

    raw_id = (os.getenv("TG_API_ID") or os.getenv("API_ID") or "").strip()
    raw_hash = (os.getenv("TG_API_HASH") or os.getenv("API_HASH") or "").strip()

    if not raw_id or not raw_hash:
        raise RuntimeError(
            "Не заданы TG_API_ID и TG_API_HASH в файле .env!\n"
            "1. Откройте https://my.telegram.org -> 'API development tools' и создайте приложение.\n"
            "2. Впишите полученные значения в файл .env:\n"
            "   TG_API_ID=12345678\n"
            "   TG_API_HASH=abcdef0123456789abcdef0123456789"
        )
    if not raw_id.isdigit():
        raise ValueError(f"TG_API_ID должен быть целым числом, получено: {raw_id!r}")
    return int(raw_id), raw_hash


def _detect_chat_type(entity: Any) -> str:
    cls_name = type(entity).__name__
    if cls_name == "Channel":
        has_public_username = bool(getattr(entity, "username", None))
        if getattr(entity, "megagroup", False):
            return "public_supergroup" if has_public_username else "private_supergroup"
        return "public_channel" if has_public_username else "private_channel"
    if cls_name == "Chat":
        return "private_group"
    return "personal_chat"


def _entity_matches_private_kind(entity: Any, kind: str) -> bool:
    cls_name = type(entity).__name__
    if kind == "c":
        return cls_name == "Channel" or bool(getattr(entity, "broadcast", False) or getattr(entity, "megagroup", False))
    if kind == "g":
        return cls_name == "Chat"
    if kind == "u":
        return cls_name == "User" or hasattr(entity, "first_name")
    return False


async def _lookup_entity_in_client_dialogs(
    client: Any,
    *,
    username: Optional[str] = None,
    raw_id: Optional[int] = None,
    private_kind: Optional[str] = None,
) -> Optional[Any]:
    """
    Однократно за сессию клиента прогревает кэш диалогов через iter_dialogs()/get_dialogs()
    и ищет сущность по @username или ID без вызова лимитируемого contacts.ResolveUsernameRequest.
    """
    by_uname: Optional[Dict[str, Any]] = getattr(client, "_cached_dialogs_by_uname", None)
    by_id: Optional[List[Any]] = getattr(client, "_cached_dialog_entities", None)
    if by_uname is None or by_id is None:
        by_uname = {}
        by_id = []
        try:
            def _index_dialog_entity(ent: Any) -> None:
                by_id.append(ent)
                u = getattr(ent, "username", None)
                if isinstance(u, str) and u.strip():
                    by_uname[u.strip().lower()] = ent
                for u_obj in getattr(ent, "usernames", None) or []:
                    u_extra = getattr(u_obj, "username", None)
                    if getattr(u_obj, "active", True) and isinstance(u_extra, str) and u_extra.strip():
                        by_uname[u_extra.strip().lower()] = ent

            if hasattr(client, "iter_dialogs"):
                try:
                    dialog_iter = client.iter_dialogs(limit=800)
                except TypeError:
                    dialog_iter = client.iter_dialogs()
                async for dialog in dialog_iter:
                    ent = getattr(dialog, "entity", None)
                    if ent is not None:
                        _index_dialog_entity(ent)
            elif hasattr(client, "get_dialogs"):
                try:
                    dialogs = await client.get_dialogs(limit=800)
                except TypeError:
                    dialogs = await client.get_dialogs()
                for dialog in dialogs or []:
                    ent = getattr(dialog, "entity", None)
                    if ent is not None:
                        _index_dialog_entity(ent)
        except Exception:
            pass
        try:
            setattr(client, "_cached_dialogs_by_uname", by_uname)
            setattr(client, "_cached_dialog_entities", by_id)
        except Exception:
            pass

    if username:
        found = by_uname.get(username.lstrip("@").strip().lower())
        if found is not None:
            return found

    if raw_id is not None:
        for ent in by_id:
            ent_id = getattr(ent, "id", None)
            if ent_id is not None and int(ent_id) == int(raw_id):
                if private_kind is None or _entity_matches_private_kind(ent, private_kind):
                    return ent
    return None


async def resolve_chat_entity(
    client: Any,
    target: str,
    access_hash: Optional[int] = None,
    chat_id: Optional[int] = None,
) -> Any:
    """
    Резолвит Telethon entity по публичному @username или ключу приватного чата (priv_c_/priv_g_/priv_u_).
    Чтобы не упираться в жёсткий суточный лимит Telegram на contacts.ResolveUsernameRequest (~200 запросов/сутки),
    сначала использует сохранённые (chat_id, access_hash) через InputPeerChannel и кэш диалогов аккаунта.
    """
    from telethon.errors import FloodWaitError

    parsed = parse_private_chat_key(target)
    if parsed is None:
        # 1. Быстрый путь без ResolveUsernameRequest: если уже известны chat_id и access_hash
        if chat_id is not None and access_hash is not None and int(chat_id) > 0:
            try:
                from telethon.tl.types import InputPeerChannel

                peer = InputPeerChannel(int(chat_id), int(access_hash))
                ent = await client.get_entity(peer)
                ent_uname = getattr(ent, "username", None)
                ent_title = getattr(ent, "title", None)
                if (
                    ent is not None
                    and getattr(ent, "id", None) is not None
                    and (ent_uname is None or isinstance(ent_uname, str))
                    and (ent_title is None or isinstance(ent_title, str))
                ):
                    return ent
            except Exception:
                pass

        # 2. Проверяем кэш диалогов аккаунта (один запрос GetDialogs вместо десятков ResolveUsernameRequest)
        if hasattr(client, "iter_dialogs") or hasattr(client, "get_dialogs"):
            from_dialogs = await _lookup_entity_in_client_dialogs(
                client, username=target, raw_id=chat_id
            )
            if from_dialogs is not None:
                return from_dialogs

        cached_flood: Optional[Exception] = getattr(client, "_resolve_username_flood_exc", None)
        if cached_flood is not None:
            raise cached_flood

        # 3. Плавный троттлинг между вызовами ResolveUsernameRequest в реальной сессии Telethon
        if type(client).__module__.startswith("telethon"):
            last_resolve_ts = float(getattr(client, "_last_resolve_username_ts", 0.0) or 0.0)
            if last_resolve_ts > 0:
                elapsed = time.monotonic() - last_resolve_ts
                if elapsed < 0.85:
                    await asyncio.sleep(0.85 - elapsed)
            try:
                setattr(client, "_last_resolve_username_ts", time.monotonic())
            except Exception:
                pass

        try:
            return await client.get_entity(target)
        except FloodWaitError as e:
            from_dialogs = await _lookup_entity_in_client_dialogs(
                client, username=target, raw_id=chat_id
            )
            if from_dialogs is not None:
                return from_dialogs
            wait_sec = int(getattr(e, "seconds", 0) or 0)
            if 0 < wait_sec <= 30:
                logger.warning(f"⏳ Короткий FloodWait на резолве @{target}: жду {wait_sec + 1} сек...")
                await asyncio.sleep(wait_sec + 1)
                return await client.get_entity(target)
            if wait_sec > 30:
                try:
                    setattr(client, "_resolve_username_flood_exc", e)
                except Exception:
                    pass
            raise

    kind, raw_id = parsed
    candidates: List[Any] = []
    try:
        from telethon.tl.types import InputPeerChannel, InputPeerUser, PeerChannel, PeerChat, PeerUser

        if kind == "c":
            if access_hash is not None:
                candidates.append(InputPeerChannel(raw_id, int(access_hash)))
            candidates.append(PeerChannel(raw_id))
        elif kind == "g":
            candidates.append(PeerChat(raw_id))
        elif kind == "u":
            if access_hash is not None:
                candidates.append(InputPeerUser(raw_id, int(access_hash)))
            candidates.append(PeerUser(raw_id))
    except Exception:
        pass

    for peer in candidates:
        try:
            return await client.get_entity(peer)
        except Exception:
            continue

    # Прогреваем кэш диалогов (StringSession не хранит entity cache между перезапусками).
    from_dialogs = await _lookup_entity_in_client_dialogs(
        client, raw_id=raw_id, private_kind=kind
    )
    if from_dialogs is not None:
        return from_dialogs

    raise ValueError(
        f"Приватный чат {target} не найден в диалогах подключённого Telegram-аккаунта. "
        "Убедитесь, что аккаунт всё ещё состоит в этом чате."
    )


async def sync_single_chat(
    client: Any,
    username: str,
    out_dir: Path,
    limit: Optional[int] = None,
    checkpoint_every: int = 500,
    also_md: bool = False,
    progress_callback: Optional[Callable[[int, int], Any]] = None,
    access_hash: Optional[int] = None,
    chat_id: Optional[int] = None,
) -> Dict[str, Any]:
    """
    Incrementally downloads text messages for a single public or private chat/channel.
    Never downloads media files.
    """
    from telethon.errors import FloodWaitError

    out_dir.mkdir(parents=True, exist_ok=True)
    normalized_target = normalize_username(username)
    if not normalized_target:
        raise ValueError(f"Некорректный идентификатор чата: {username!r}")
    file_slug = normalized_target.lower()
    archive_path = (out_dir / f"{file_slug}.json").resolve()
    if not archive_path.is_relative_to(out_dir.resolve()):
        raise ValueError(f"Недопустимый путь архива для чата: {username!r}")
    archive_existed = archive_path.exists()
    if archive_existed:
        archive_meta = await asyncio.to_thread(read_chat_archive_header, archive_path)
        existing_messages: Optional[List[Dict[str, Any]]] = None
        seen_ids: Optional[Set[int]] = None
        min_id = max(
            int(archive_meta.get("last_message_id") or 0),
            int(archive_meta.get("pruned_up_to_id") or 0),
        )
        recorded_total_messages = int(archive_meta.get("total_messages") or 0)
    else:
        archive_meta = {}
        existing_messages = []
        seen_ids = set()
        min_id = 0
        recorded_total_messages = 0
    pruned_up_to_id = int(archive_meta.get("pruned_up_to_id") or 0)
    pruned_messages_count = int(archive_meta.get("pruned_messages_count") or 0)
    raw_topics = archive_meta.get("topics")
    topics_map: Dict[str, str] = (
        {str(k): str(v) for k, v in raw_topics.items() if v}
        if isinstance(raw_topics, dict)
        else {}
    )
    topics_dirty = False

    async def _ensure_archive_loaded() -> None:
        nonlocal archive_meta, existing_messages, seen_ids, pruned_up_to_id, pruned_messages_count
        if existing_messages is not None and seen_ids is not None:
            return
        loaded_meta, loaded_msgs, loaded_seen, _ = await asyncio.to_thread(
            load_chat_archive, archive_path
        )
        if loaded_meta:
            archive_meta = loaded_meta
            pruned_up_to_id = int(loaded_meta.get("pruned_up_to_id") or 0)
            pruned_messages_count = int(loaded_meta.get("pruned_messages_count") or 0)
            loaded_topics = loaded_meta.get("topics")
            if isinstance(loaded_topics, dict):
                for k, v in loaded_topics.items():
                    if v and str(k) not in topics_map:
                        topics_map[str(k)] = str(v)
        existing_messages = loaded_msgs
        seen_ids = loaded_seen

    is_private = is_private_chat_key(normalized_target)
    effective_chat_id = chat_id if chat_id is not None else (int(archive_meta.get("id") or 0) or None)
    effective_access_hash = (
        access_hash
        if access_hash is not None
        else (int(archive_meta["access_hash"]) if archive_meta.get("access_hash") is not None else None)
    )
    entity = await resolve_chat_entity(
        client,
        normalized_target,
        access_hash=effective_access_hash,
        chat_id=effective_chat_id,
    )
    ent_uname_raw = getattr(entity, "username", None)
    if not is_private and isinstance(ent_uname_raw, str) and ent_uname_raw.strip():
        if ent_uname_raw.strip().lower() != normalized_target.lower():
            logger.warning(
                "Публичный юзернейм чата @%s изменился в Telegram на @%s (сохраняю ключ архива @%s).",
                normalized_target,
                ent_uname_raw.strip(),
                normalized_target,
            )
    canonical_username = normalized_target.lower() if is_private else normalized_target
    chat_title = getattr(entity, "title", None) or (
        " ".join(p for p in (getattr(entity, "first_name", None), getattr(entity, "last_name", None)) if p).strip()
        or canonical_username
    )
    chat_id = int(entity.id)
    chat_type = _detect_chat_type(entity)
    resolved_access_hash = getattr(entity, "access_hash", None)
    if resolved_access_hash is None and effective_access_hash is not None:
        resolved_access_hash = effective_access_hash

    if min_id > 0:
        mode_label = f"дозагрузка (min_id > {min_id})"
    elif archive_existed:
        mode_label = "дозагрузка (пустой архив)"
    else:
        mode_label = "полная первичная выгрузка"
    log_ref = f"🔒 {chat_title} [{canonical_username}]" if is_private else f"@{canonical_username} ({chat_title})"
    logger.info(f"📥 {log_ref}: {mode_label}...")

    new_count = 0
    scanned_count = 0
    highest_seen_id = min_id
    last_flushed_id = min_id
    last_flush_ts = time.monotonic()

    async def _flush_archive() -> None:
        await _ensure_archive_loaded()
        assert existing_messages is not None
        await asyncio.to_thread(
            save_chat_archive_atomic,
            archive_path,
            chat_id,
            chat_title,
            chat_type,
            canonical_username,
            highest_seen_id,
            existing_messages,
            topics_map if topics_map else None,
            pruned_up_to_id=pruned_up_to_id,
            pruned_messages_count=pruned_messages_count,
            access_hash=int(resolved_access_hash) if resolved_access_hash is not None else None,
        )

    iter_kwargs: Dict[str, Any] = {"min_id": min_id, "reverse": True}
    if limit is not None and limit > 0:
        iter_kwargs["limit"] = limit

    while True:
        try:
            async for message in client.iter_messages(entity, **iter_kwargs):
                scanned_count += 1
                msg_id = int(message.id)
                if msg_id > highest_seen_id:
                    highest_seen_id = msg_id

                topic_action = extract_topic_action(message)
                if topic_action is not None:
                    t_id, t_title = topic_action
                    if topics_map.get(str(t_id)) != t_title:
                        topics_map[str(t_id)] = t_title
                        topics_dirty = True

                serialized = serialize_message(
                    message=message,
                    username=canonical_username,
                    chat_title=chat_title,
                    chat_id=chat_id,
                    topics=topics_map,
                )
                if serialized is not None:
                    await _ensure_archive_loaded()
                    assert seen_ids is not None and existing_messages is not None
                    if msg_id not in seen_ids:
                        seen_ids.add(msg_id)
                        existing_messages.append(serialized)
                        new_count += 1

                if checkpoint_every > 0 and scanned_count % checkpoint_every == 0 and highest_seen_id > last_flushed_id:
                    now_mono = time.monotonic()
                    should_flush_disk = (
                        checkpoint_every < 500
                        or (existing_messages is not None and len(existing_messages) < 5000)
                        or (now_mono - last_flush_ts) >= 30.0
                    )
                    if should_flush_disk:
                        await _flush_archive()
                        last_flushed_id = highest_seen_id
                        last_flush_ts = now_mono
                    logger.info(
                        f"   ↳ @{canonical_username}: обработано {scanned_count}, "
                        f"новых текстовых: {new_count} (чекпоинт id={highest_seen_id})"
                    )
                    if progress_callback is not None:
                        cb_res = progress_callback(scanned_count, new_count)
                        if inspect.isawaitable(cb_res):
                            await cb_res
            break
        except FloodWaitError as e:
            wait_sec = int(getattr(e, "seconds", 5)) + 1
            logger.warning(f"⏳ FloodWait от Telegram для @{canonical_username}: жду {wait_sec} сек...")
            if highest_seen_id > last_flushed_id:
                await _flush_archive()
                last_flushed_id = highest_seen_id
                last_flush_ts = time.monotonic()
            iter_kwargs["min_id"] = highest_seen_id
            if limit is not None and limit > 0:
                remaining_limit = limit - scanned_count
                if remaining_limit <= 0:
                    break
                iter_kwargs["limit"] = remaining_limit
            await asyncio.sleep(wait_sec)

    metadata_changed = (
        not archive_existed
        or highest_seen_id > last_flushed_id
        or new_count > 0
        or topics_dirty
        or archive_meta.get("name") != chat_title
        or archive_meta.get("type") != chat_type
    )
    if metadata_changed:
        await _flush_archive()
    if also_md:
        await _ensure_archive_loaded()
        assert existing_messages is not None
        await asyncio.to_thread(
            export_markdown_copy,
            out_dir / f"{file_slug}.md",
            chat_title,
            canonical_username,
            existing_messages,
        )

    total_messages = (
        pruned_messages_count + len(existing_messages)
        if existing_messages is not None
        else recorded_total_messages
    )
    result: Dict[str, Any] = {
        "username": canonical_username,
        "chat_id": chat_id,
        "is_private": is_private,
        "title": chat_title,
        "type": chat_type,
        "file": str(archive_path),
        "new_messages": new_count,
        "scanned": scanned_count,
        "total_messages": total_messages,
        "last_message_id": highest_seen_id,
    }
    if resolved_access_hash is not None:
        result["access_hash"] = int(resolved_access_hash)
    return result


async def sync_all_chats(
    config_path: Path,
    out_dir: Path,
    session_path: Path,
    api_id: int,
    api_hash: str,
    limit: Optional[int] = None,
    also_md: bool = False,
) -> List[Dict[str, Any]]:
    """Connects via Telethon session and incrementally syncs all chats listed in config_path."""
    from telethon import TelegramClient

    usernames = parse_chats_config(config_path)
    if not usernames:
        raise ValueError(f"Список чатов в {config_path} пуст! Добавьте хотя бы один @username.")

    session_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(session_path.parent, 0o700)
    except OSError:
        pass
    out_dir.mkdir(parents=True, exist_ok=True)

    results: List[Dict[str, Any]] = []
    client = TelegramClient(
        str(session_path),
        api_id,
        api_hash,
        receive_updates=False,
        entity_cache_limit=500,
    )
    await client.start()
    try:
        for candidate in (session_path, Path(f"{session_path}.session")):
            if candidate.exists():
                try:
                    os.chmod(candidate, 0o600)
                except OSError:
                    pass
        for uname in usernames:
            try:
                res = await sync_single_chat(
                    client=client,
                    username=uname,
                    out_dir=out_dir,
                    limit=limit,
                    also_md=also_md,
                )
                results.append(res)
                logger.info(
                    f"✅ @{res['username']}: +{res['new_messages']} новых "
                    f"(всего в файле: {res['total_messages']}, файл: {res['file']})"
                )
            except Exception as e:
                logger.error(f"❌ Ошибка при выгрузке @{uname}: {e}")
                results.append({"username": uname, "error": str(e)})
    finally:
        await client.disconnect()

    return results
