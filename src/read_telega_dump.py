import datetime
from typing import Iterable, Dict, List, Optional, Tuple
import ijson
from tqdm import tqdm

import src.config as cfg
from src.data_classes import TelegaMessage


def extract_channel_metadata(dump_path: str) -> Tuple[Optional[int], Optional[str]]:
    """Reads top-level channel id and name from Telegram Desktop result.json without loading all messages."""
    chat_id: Optional[int] = cfg.telegram_group_id
    chat_name: Optional[str] = None
    try:
        with open(dump_path, "rb") as f:
            for prefix, event, value in ijson.parse(f):
                if prefix == "id" and event == "number":
                    chat_id = int(value)
                elif prefix == "name" and event == "string":
                    chat_name = str(value)
                elif prefix == "messages" and event == "start_array":
                    break
    except Exception:
        pass
    return chat_id, chat_name


def telega_dump_parse_raw_docs(dump_path: str) -> Iterable[Dict]:
    """Streams non-service messages from Telegram Desktop export JSON using ijson."""
    with open(dump_path, "rb") as f:
        msgs = (
            msg
            for msg in ijson.items(f, "messages.item")
            if msg.get("type") == "message"
        )
        for raw_msg in msgs:
            yield raw_msg


def _extract_text_from_raw_msg(msg: Dict) -> str:
    """Extracts plain text (preserving inline URLs) from text_entities or text field."""
    tes = msg.get("text_entities")
    if tes and isinstance(tes, list):
        parts: List[str] = []
        for mp in tes:
            if not isinstance(mp, dict):
                continue
            txt = mp.get("text", "")
            href = mp.get("href")
            if href and href not in txt:
                parts.append(f"{txt} ({href})")
            else:
                parts.append(txt)
        return "".join(parts).strip()

    raw_text = msg.get("text", "")
    if isinstance(raw_text, str):
        return raw_text.strip()
    if isinstance(raw_text, list):
        parts = []
        for item in raw_text:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                txt = item.get("text", "")
                href = item.get("href")
                if href and href not in txt:
                    parts.append(f"{txt} ({href})")
                else:
                    parts.append(txt)
        return "".join(parts).strip()
    return ""


def _extract_message_data(
    msg: Dict,
    chat_id: Optional[int],
    chat_name: Optional[str],
) -> Optional[TelegaMessage]:
    text = _extract_text_from_raw_msg(msg)
    if not text:
        return None

    date_str = msg.get("date", "")
    try:
        msg_date = datetime.datetime.fromisoformat(date_str)
    except ValueError:
        msg_date = datetime.datetime.strptime(date_str[:19], "%Y-%m-%dT%H:%M:%S")

    msg_id = int(msg["id"])
    return TelegaMessage(
        msg_id=msg_id,
        msg_date=msg_date,
        user_id=str(msg.get("from_id")) if msg.get("from_id") is not None else None,
        user_name=msg.get("from") or chat_name,
        reply_to_msg_id=msg.get("reply_to_message_id"),
        msg_text=text,
        chat_id=chat_id,
        channel_username=cfg.channel_username or None,
        merged_msg_ids=[msg_id],
    )


def telega_dump_parse_essential(
    dump_path: str,
    merge_consecutive: bool = True,
    max_gap_seconds: Optional[int] = None,
    show_progress: bool = True,
) -> Iterable[TelegaMessage]:
    """
    Streams and parses messages from Telegram Desktop result.json.
    Optionally merges consecutive short posts (< 3 minutes apart) from the same author/channel.
    """
    chat_id, chat_name = extract_channel_metadata(dump_path)
    raw_docs = telega_dump_parse_raw_docs(dump_path)
    iterator = tqdm(raw_docs, desc="Чтение result.json", unit="msg") if show_progress else raw_docs

    gap_sec = cfg.merge_consecutive_seconds if max_gap_seconds is None else max_gap_seconds
    max_chars = cfg.merge_max_chars

    buffer_msg: Optional[TelegaMessage] = None
    last_date: Optional[datetime.datetime] = None

    for raw_msg in iterator:
        tm = _extract_message_data(raw_msg, chat_id=chat_id, chat_name=chat_name)
        if tm is None:
            continue

        if not merge_consecutive or gap_sec <= 0:
            yield tm
            continue

        if buffer_msg is None:
            buffer_msg = tm
            last_date = tm.msg_date
            continue

        time_diff = (tm.msg_date - last_date).total_seconds() if last_date else 999999
        same_author = buffer_msg.user_id == tm.user_id
        # Merge if within time window, same author, and either no reply_to or replying to part of the current burst
        is_continuation = (
            tm.reply_to_msg_id is None
            or tm.reply_to_msg_id in buffer_msg.merged_msg_ids
        )
        combined_len = len(buffer_msg.msg_text) + 2 + len(tm.msg_text)

        if 0 <= time_diff <= gap_sec and same_author and is_continuation and combined_len <= max_chars:
            buffer_msg.msg_text = f"{buffer_msg.msg_text}\n\n{tm.msg_text}"
            buffer_msg.merged_msg_ids.append(tm.msg_id)
            last_date = tm.msg_date
        else:
            yield buffer_msg
            buffer_msg = tm
            last_date = tm.msg_date

    if buffer_msg is not None:
        yield buffer_msg
