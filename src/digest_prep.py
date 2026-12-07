from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import re
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from src.chat_downloader import is_private_chat_key, load_chat_archive, read_chat_archive_header
from src.chat_store import ChatListStore, clean_chat_reference, is_private_chat_entry
from src.digest_store import DigestSettings
from src.memory_utils import release_unused_memory
from src.notebook_export import render_entities_markdown

MAX_MESSAGE_CHARS = 1200
MAX_CONTEXT_SNIPPET_CHARS = 180
MAX_MESSAGES_PER_SOURCE = 250
MIN_CROSSPOST_NORMALIZED_CHARS = 80
_DELIMITER_ESCAPE_RE = re.compile(r"(===\s*ИСТОЧНИК|</?source_data[^>]*>)", re.IGNORECASE)
_WHITESPACE_RE = re.compile(r"\s+")


def _crosspost_fingerprint(text: str) -> str:
    """Возвращает SHA-1 отпечаток нормализованного длинного поста для локального отсева кросспостов."""
    norm = _WHITESPACE_RE.sub(" ", (text or "").strip().lower())
    if len(norm) < MIN_CROSSPOST_NORMALIZED_CHARS:
        return ""
    return hashlib.sha1(norm.encode("utf-8")).hexdigest()


def _sanitize_untrusted_text(text: str) -> str:
    """Нейтрализует псевдо-разделители промпта внутри пользовательского контента."""
    if not text:
        return ""
    return _DELIMITER_ESCAPE_RE.sub(lambda m: m.group(0).replace("=", "≡").replace("<", "‹").replace(">", "›"), text)

_TRIVIAL_CHAT_TEXT_RE = re.compile(
    r"^(?:"
    r"[+!?.…\-_*~()\"'«»\s]+"
    r"|(?:ок|окей|ok|okay|да|нет|ага|угу|ясно|понял|поняла|понятно|спасибо|спс|благодарю|thx|thanks|"
    r"привет|прив|здравствуйте|добрый день|доброе утро|добрый вечер|пока|лол|lol|хаха+|ахах+|кек|плюс|"
    r"супер|класс|круто|отлично|удачи|пожалуйста|пж|плз|норм|согласен|согласна|верно|точно)"
    r"[!?.…)\s]*"
    r")$",
    re.IGNORECASE,
)
_NO_WORD_CHARS_RE = re.compile(r"^[\W_]+$", re.UNICODE)
_AD_DISCLOSURE_RE = re.compile(
    r"(?:"
    r"(?:^|\s)#реклама\b"
    r"|\berid\s*[:=]\s*[A-Za-z0-9_-]{4,}"
    r"|\bреклама\.\s*(?:ооо|ип|ао|пао|зао|инн|erid|огрн)"
    r"|\bтокен\s+рекламы\b"
    r")",
    re.IGNORECASE,
)


@dataclass
class IndexedMessage:
    tag: str
    msg_id: int
    chat_username: str
    url: str
    author: str
    date_str: str
    unixtime: int
    text: str
    reply_to_id: Optional[int] = None
    topic_title: Optional[str] = None


@dataclass
class PreparedSource:
    username: str
    title: str
    chat_type: str
    is_channel: bool
    total_new_messages: int
    kept_messages: int
    max_msg_id: int
    min_unixtime: int
    max_unixtime: int
    index_map: Dict[str, IndexedMessage] = field(default_factory=dict)
    messages: List[IndexedMessage] = field(default_factory=list)
    formatted_block: str = ""
    estimated_tokens: int = 0
    recent_items: List[str] = field(default_factory=list)
    skipped_ads: int = 0
    skipped_noise: int = 0


@dataclass
class PreparedDigestInput:
    sources: List[PreparedSource]
    total_public_sources: int
    skipped_empty_sources: List[str]
    skipped_private_count: int
    window_start_ts: int
    window_end_ts: int
    cursors_for_empty: Dict[str, int] = field(default_factory=dict)
    empty_window_count: int = 0
    filtered_only_count: int = 0
    total_skipped_ads: int = 0
    total_skipped_noise: int = 0


def estimate_tokens(text: str) -> int:
    """Консервативная оценка токенов для русско/испаноязычного текста (~3 символа на токен)."""
    if not text:
        return 0
    return max(1, (len(text) + 2) // 3)


def _extract_msg_unixtime(msg: Dict[str, Any]) -> int:
    raw_ts = msg.get("date_unixtime")
    if raw_ts is not None:
        try:
            return int(raw_ts)
        except (TypeError, ValueError):
            pass
    raw_date = str(msg.get("date") or "").strip()
    if raw_date:
        try:
            dt = datetime.fromisoformat(raw_date.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return int(dt.timestamp())
        except ValueError:
            pass
    return 0


def _format_short_dt(msg: Dict[str, Any], unix_ts: int) -> str:
    if unix_ts > 0:
        try:
            dt = datetime.fromtimestamp(unix_ts, tz=timezone.utc)
            return dt.strftime("%Y-%m-%d %H:%M")
        except (OverflowError, OSError, ValueError):
            pass
    raw_date = str(msg.get("date") or "").strip()
    if len(raw_date) >= 16:
        return raw_date[:16].replace("T", " ")
    return "без даты"


def _is_channel_type(chat_type: str) -> bool:
    ct = (chat_type or "").strip().lower()
    return "channel" in ct and "group" not in ct


def is_ad_message(text: str) -> bool:
    if not text:
        return False
    return bool(_AD_DISCLOSURE_RE.search(text))


def is_trivial_chat_noise(text: str) -> bool:
    cleaned = (text or "").strip()
    if not cleaned:
        return True
    if _NO_WORD_CHARS_RE.fullmatch(cleaned):
        return True
    if len(cleaned) <= 24 and _TRIVIAL_CHAT_TEXT_RE.fullmatch(cleaned):
        return True
    return False


def _truncate_text(text: str, max_chars: int) -> str:
    cleaned = re.sub(r"\n{3,}", "\n\n", (text or "").strip())
    if len(cleaned) <= max_chars:
        return cleaned
    return cleaned[: max_chars - 1].rstrip() + "…"


def _build_source_prompt_block(
    *,
    username: str,
    title: str,
    is_channel: bool,
    indexed_messages: Sequence[IndexedMessage],
    id_to_tag: Dict[int, str],
    parent_lookup: Dict[int, Dict[str, Any]],
    recent_items: Sequence[str],
) -> str:
    source_kind = "КАНАЛ" if is_channel else "ЧАТ"
    safe_title = _sanitize_untrusted_text(title)
    lines: List[str] = [
        f"=== ИСТОЧНИК: source_key={username} | тип={source_kind} | название={safe_title} ===",
    ]
    if recent_items:
        lines.append("Уже было в прошлом выпуске (не повторяй без новых фактов):")
        for prev in recent_items[-5:]:
            lines.append(f"  - {_sanitize_untrusted_text(prev)}")

    lines.append("Сообщения за период:")
    for item in indexed_messages:
        meta_parts = [f"[{item.tag}]", item.date_str]
        if not is_channel and item.author:
            meta_parts.append(_sanitize_untrusted_text(item.author))
        if item.topic_title:
            meta_parts.append(f"ветка: {_sanitize_untrusted_text(item.topic_title)}")

        context_note = ""
        if item.reply_to_id is not None:
            parent_tag = id_to_tag.get(item.reply_to_id)
            if parent_tag:
                meta_parts.append(f"ответ на [{parent_tag}]")
            else:
                parent_msg = parent_lookup.get(item.reply_to_id)
                if parent_msg is not None:
                    parent_text = render_entities_markdown(parent_msg)
                    if parent_text:
                        parent_author = _sanitize_untrusted_text(
                            str(parent_msg.get("from") or "").replace("\n", " ").strip()
                        )
                        snippet = _sanitize_untrusted_text(
                            _truncate_text(parent_text.replace("\n", " "), MAX_CONTEXT_SNIPPET_CHARS)
                        )
                        who = f" ({parent_author})" if parent_author else ""
                        context_note = f' [контекст родителя{who}: "{snippet}"]'

        header = " · ".join(meta_parts) + context_note
        lines.append(header)
        lines.append(_sanitize_untrusted_text(item.text))
        lines.append("")

    return "\n".join(lines).strip()


_TAIL_UNIXTIME_RE = re.compile(r'"date_unixtime"\s*:\s*"?(\d{9,11})"?')
_TAIL_ISO_DATE_RE = re.compile(r'"date"\s*:\s*"([^"]{10,40})"')


def _peek_archive_latest_unixtime(archive_path: Path, tail_bytes: int = 16384) -> int:
    """
    Быстро (за O(1) памяти, читая только хвост файла) извлекает unix-время последнего
    сообщения в JSON-архиве чата.
    """
    try:
        size = archive_path.stat().st_size
        if size <= 0:
            return 0
        with archive_path.open("rb") as f:
            if size > tail_bytes:
                f.seek(size - tail_bytes)
            chunk = f.read().decode("utf-8", errors="ignore")
    except OSError:
        return 0

    ts_matches = _TAIL_UNIXTIME_RE.findall(chunk)
    if ts_matches:
        try:
            return max(int(x) for x in ts_matches)
        except ValueError:
            pass

    iso_matches = _TAIL_ISO_DATE_RE.findall(chunk)
    best_ts = 0
    for raw_date in iso_matches:
        try:
            dt = datetime.fromisoformat(raw_date.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            best_ts = max(best_ts, int(dt.timestamp()))
        except ValueError:
            continue
    return best_ts


def prepare_public_digest_input(
    *,
    chat_store: ChatListStore,
    archive_dir: Path,
    digest_settings: DigestSettings,
    lookback_hours: int = 8,
    dry_run: bool = False,
    ignore_cursors: bool = False,
    anchor_to_latest: Optional[bool] = None,
    now_utc: Optional[datetime] = None,
) -> PreparedDigestInput:
    """
    Собирает срез новых сообщений по всем публичным чатам/каналам из списка бота,
    исключая приватные чаты и сам целевой канал-дайджест.
    При anchor_to_latest=True (по умолчанию для dry_run без синхронизации) отсчитывает период
    lookback_hours назад от самого свежего доступного сообщения в локальных архивах,
    защищаясь от перекоса одним точечно обновлённым чатом.
    При ignore_cursors=True пересобирает окно lookback_hours и убирает подсказки
    об уже опубликованных материалах из контекста каждого источника.
    """
    ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    now_ts = int(ref_utc.timestamp())
    resolved_archive_dir = Path(archive_dir).resolve()
    all_entries = chat_store.list_chats()

    should_anchor = bool(dry_run) if anchor_to_latest is None else bool(anchor_to_latest)
    peeked_latest_ts: Dict[str, int] = {}
    anchor_end_ts = now_ts
    if should_anchor:
        for entry in all_entries:
            raw_uname = str(entry.get("username") or "").strip()
            if not raw_uname:
                continue
            if is_private_chat_entry(entry) or is_private_chat_key(raw_uname):
                continue
            try:
                uname = clean_chat_reference(raw_uname)
            except ValueError:
                continue
            if digest_settings.matches_target_channel(username=uname, chat_id=entry.get("chat_id")):
                continue
            arch_path = (Path(archive_dir) / f"{uname}.json").resolve()
            if arch_path.is_relative_to(resolved_archive_dir) and arch_path.exists():
                ts = _peek_archive_latest_unixtime(arch_path)
                if ts > 0:
                    peeked_latest_ts[uname] = ts

        if peeked_latest_ts:
            sorted_ts = sorted(peeked_latest_ts.values(), reverse=True)
            outlier_gap = max(3600, max(1, int(lookback_hours)) * 1800)
            if len(sorted_ts) >= 4 and (sorted_ts[0] - sorted_ts[1]) > outlier_gap:
                anchor_end_ts = sorted_ts[1]
            else:
                anchor_end_ts = sorted_ts[0]

    prev_window_end = int(digest_settings.last_window_end_ts or 0)
    has_seamless_prev = (
        not should_anchor
        and not ignore_cursors
        and prev_window_end > 0
        and prev_window_end < anchor_end_ts
        and (anchor_end_ts - prev_window_end) <= 7 * 86400
    )
    cutoff_ts = prev_window_end if has_seamless_prev else (anchor_end_ts - max(1, int(lookback_hours)) * 3600)

    sources: List[PreparedSource] = []
    skipped_empty: List[str] = []
    cursors_for_empty: Dict[str, int] = {}
    skipped_private = 0
    total_public = 0
    empty_window_count = 0
    filtered_only_count = 0
    total_skipped_ads = 0
    total_skipped_noise = 0
    used_cursor_mode_any = False
    seen_crosspost_hashes: Set[str] = set()

    for entry in all_entries:
        raw_uname = str(entry.get("username") or "").strip()
        if not raw_uname:
            continue
        if is_private_chat_entry(entry) or is_private_chat_key(raw_uname):
            skipped_private += 1
            continue
        try:
            uname = clean_chat_reference(raw_uname)
        except ValueError:
            continue
        if digest_settings.matches_target_channel(username=uname, chat_id=entry.get("chat_id")):
            continue

        total_public += 1
        archive_path = (Path(archive_dir) / f"{uname}.json").resolve()
        if not archive_path.is_relative_to(resolved_archive_dir) or not archive_path.exists():
            skipped_empty.append(uname)
            empty_window_count += 1
            continue

        cursor_id = int(digest_settings.cursors.get(uname, 0))
        use_time_window = dry_run or ignore_cursors or cursor_id <= 0
        if not use_time_window:
            used_cursor_mode_any = True

        # Быстрый пропуск крупных неактивных архивов без полного json.load() в память
        try:
            file_size = archive_path.stat().st_size
        except OSError:
            file_size = 0
        if file_size > 16384:
            if not use_time_window:
                hdr = read_chat_archive_header(archive_path)
                hdr_last_id = int((hdr or {}).get("last_message_id") or 0)
                if 0 < hdr_last_id <= cursor_id:
                    skipped_empty.append(uname)
                    empty_window_count += 1
                    continue
            else:
                tail_ts = peeked_latest_ts.get(uname)
                if tail_ts is None:
                    tail_ts = _peek_archive_latest_unixtime(archive_path)
                if 0 < tail_ts < cutoff_ts:
                    hdr_last_id = 0
                    if ignore_cursors and cursor_id > 0:
                        hdr = read_chat_archive_header(archive_path)
                        hdr_last_id = int((hdr or {}).get("last_message_id") or 0)
                    if hdr_last_id == 0 or hdr_last_id <= cursor_id:
                        skipped_empty.append(uname)
                        empty_window_count += 1
                        continue

        meta, raw_messages, _, archive_last_id = load_chat_archive(archive_path)
        raw_count = len(raw_messages)
        title = str(meta.get("name") or entry.get("title") or f"@{uname}").strip()
        chat_type = str(meta.get("type") or entry.get("chat_type") or "public_chat")
        is_channel = _is_channel_type(chat_type)
        raw_topics = meta.get("topics")
        topics_map: Dict[str, str] = (
            {str(k): str(v) for k, v in raw_topics.items() if v}
            if isinstance(raw_topics, dict)
            else {}
        )

        window_raw: List[Tuple[int, int, Dict[str, Any]]] = []
        window_ids: Set[int] = set()
        max_seen_id = max(int(archive_last_id or 0), int(entry.get("last_message_id") or 0))

        for msg in raw_messages:
            if not isinstance(msg, dict):
                continue
            try:
                mid = int(msg.get("id", 0))
            except (TypeError, ValueError):
                continue
            if mid <= 0:
                continue
            if mid > max_seen_id:
                max_seen_id = mid
            msg_ts = _extract_msg_unixtime(msg)
            if use_time_window:
                if msg_ts >= cutoff_ts or (ignore_cursors and cursor_id > 0 and mid > cursor_id):
                    window_raw.append((mid, msg_ts, msg))
                    window_ids.add(mid)
            else:
                if mid > cursor_id:
                    window_raw.append((mid, msg_ts, msg))
                    window_ids.add(mid)

        if not window_raw:
            skipped_empty.append(uname)
            empty_window_count += 1
            if not dry_run and max_seen_id > cursor_id:
                cursors_for_empty[uname] = max_seen_id
            del meta, raw_messages, window_raw, window_ids
            if raw_count >= 3000:
                release_unused_memory()
            continue

        window_raw.sort(key=lambda item: (item[0], item[1]))
        total_new_count = len(window_raw)
        max_window_id = max(item[0] for item in window_raw)

        # Определяем, на какие сообщения внутри окна есть ответы (чтобы не выбросить родительскую короткую реплику)
        # и какие родительские сообщения ВНЕ окна нужно подтянуть для контекста (экономим RAM вместо full all_by_id).
        replied_in_window: Set[int] = set()
        needed_external_parents: Set[int] = set()
        for _, _, msg in window_raw:
            rid = msg.get("reply_to_message_id")
            if rid is not None:
                try:
                    rid_int = int(rid)
                    replied_in_window.add(rid_int)
                    if rid_int not in window_ids:
                        needed_external_parents.add(rid_int)
                except (TypeError, ValueError):
                    pass

        parent_lookup: Dict[int, Dict[str, Any]] = {}
        if needed_external_parents:
            for msg in raw_messages:
                if not isinstance(msg, dict):
                    continue
                try:
                    mid = int(msg.get("id", 0))
                except (TypeError, ValueError):
                    continue
                if mid in needed_external_parents:
                    parent_lookup[mid] = msg
                    if len(parent_lookup) >= len(needed_external_parents):
                        break

        # Освобождаем весь исторический архив сразу после отбора окна и нужных родителей
        del meta, raw_messages, window_ids

        filtered_candidates: List[Tuple[int, int, Dict[str, Any], str]] = []
        skipped_ads = 0
        skipped_noise = 0
        for mid, msg_ts, msg in window_raw:
            body = render_entities_markdown(msg)
            if not body:
                skipped_noise += 1
                continue
            if digest_settings.filter_ads and is_ad_message(body):
                skipped_ads += 1
                continue
            if not is_channel and mid not in replied_in_window and is_trivial_chat_noise(body):
                skipped_noise += 1
                continue
            fp = _crosspost_fingerprint(body) if mid not in replied_in_window else ""
            if fp:
                if fp in seen_crosspost_hashes:
                    skipped_noise += 1
                    continue
                seen_crosspost_hashes.add(fp)
            filtered_candidates.append((mid, msg_ts, msg, _truncate_text(body, MAX_MESSAGE_CHARS)))

        del window_raw
        total_skipped_ads += skipped_ads
        total_skipped_noise += skipped_noise
        if not filtered_candidates:
            skipped_empty.append(uname)
            filtered_only_count += 1
            if not dry_run and max_window_id > cursor_id:
                cursors_for_empty[uname] = max_window_id
            del parent_lookup, filtered_candidates
            if raw_count >= 3000:
                release_unused_memory()
            continue

        # Если за окно накопилось слишком много сообщений, берём самые свежие MAX_MESSAGES_PER_SOURCE
        if len(filtered_candidates) > MAX_MESSAGES_PER_SOURCE:
            filtered_candidates = filtered_candidates[-MAX_MESSAGES_PER_SOURCE:]

        indexed_messages: List[IndexedMessage] = []
        index_map: Dict[str, IndexedMessage] = {}
        id_to_tag: Dict[int, str] = {}
        min_ts = 0
        max_ts = 0

        for idx_num, (mid, msg_ts, msg, body) in enumerate(filtered_candidates, start=1):
            tag = f"M{idx_num}"
            id_to_tag[mid] = tag
            if msg_ts > 0:
                min_ts = msg_ts if min_ts == 0 else min(min_ts, msg_ts)
                max_ts = max(max_ts, msg_ts)

            topic_id = msg.get("topic_id")
            raw_topic_title = msg.get("topic_title") or (
                topics_map.get(str(topic_id)) if topic_id is not None else None
            )
            clean_topic = str(raw_topic_title).replace("\n", " ").strip() if raw_topic_title else None

            reply_id: Optional[int] = None
            raw_reply = msg.get("reply_to_message_id")
            if raw_reply is not None:
                try:
                    rid_int = int(raw_reply)
                    if topic_id is None or rid_int != int(topic_id):
                        reply_id = rid_int
                except (TypeError, ValueError):
                    pass

            author = str(msg.get("from") or "").replace("\n", " ").strip()
            item = IndexedMessage(
                tag=tag,
                msg_id=mid,
                chat_username=uname,
                url=f"https://t.me/{uname}/{mid}",
                author=author,
                date_str=_format_short_dt(msg, msg_ts),
                unixtime=msg_ts,
                text=body,
                reply_to_id=reply_id,
                topic_title=clean_topic,
            )
            indexed_messages.append(item)
            index_map[tag] = item

        recent = [] if ignore_cursors else list(digest_settings.recent_items.get(uname, []))
        formatted_block = _build_source_prompt_block(
            username=uname,
            title=title,
            is_channel=is_channel,
            indexed_messages=indexed_messages,
            id_to_tag=id_to_tag,
            parent_lookup=parent_lookup,
            recent_items=recent,
        )
        del parent_lookup, filtered_candidates
        sources.append(
            PreparedSource(
                username=uname,
                title=title,
                chat_type=chat_type,
                is_channel=is_channel,
                total_new_messages=total_new_count,
                kept_messages=len(indexed_messages),
                max_msg_id=max_window_id,
                min_unixtime=min_ts or cutoff_ts,
                max_unixtime=max_ts or anchor_end_ts,
                index_map=index_map,
                messages=indexed_messages,
                formatted_block=formatted_block,
                estimated_tokens=estimate_tokens(formatted_block),
                recent_items=recent,
                skipped_ads=skipped_ads,
                skipped_noise=skipped_noise,
            )
        )
        if raw_count >= 3000:
            release_unused_memory()

    effective_start_ts = cutoff_ts
    if not has_seamless_prev and used_cursor_mode_any and sources:
        actual_min = min((s.min_unixtime for s in sources if s.min_unixtime > 0), default=cutoff_ts)
        effective_start_ts = min(cutoff_ts, actual_min)

    return PreparedDigestInput(
        sources=sources,
        total_public_sources=total_public,
        skipped_empty_sources=skipped_empty,
        skipped_private_count=skipped_private,
        window_start_ts=effective_start_ts,
        window_end_ts=anchor_end_ts,
        cursors_for_empty=cursors_for_empty,
        empty_window_count=empty_window_count,
        filtered_only_count=filtered_only_count,
        total_skipped_ads=total_skipped_ads,
        total_skipped_noise=total_skipped_noise,
    )


def pack_sources_into_batches(
    sources: Sequence[PreparedSource],
    *,
    max_batch_tokens: int = 90_000,
    large_source_threshold: int = 75_000,
    max_sources_per_batch: int = 40,
) -> List[List[PreparedSource]]:
    """
    Адаптивно упаковывает источники в батчи для Gemini API:
    - Крупные активные чаты (>= large_source_threshold токенов) идут отдельным запросом,
      не разрывая текущий компактный батч небольших источников (экономия RPD/RPM).
    - Небольшие каналы/чаты объединяются в компактные батчи до max_batch_tokens.
    """
    batches: List[List[PreparedSource]] = []
    current_batch: List[PreparedSource] = []
    current_tokens = 0

    for src in sources:
        if src.estimated_tokens >= large_source_threshold:
            batches.append([src])
            continue

        if current_batch and (
            current_tokens + src.estimated_tokens > max_batch_tokens
            or len(current_batch) >= max_sources_per_batch
        ):
            batches.append(current_batch)
            current_batch = []
            current_tokens = 0

        current_batch.append(src)
        current_tokens += src.estimated_tokens

    if current_batch:
        batches.append(current_batch)
    return batches
