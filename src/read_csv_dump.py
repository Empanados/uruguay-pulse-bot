import csv
import datetime
from pathlib import Path
import re
from typing import Dict, Iterable, List, Optional, Tuple
import zipfile
import gzip

from tqdm import tqdm

import src.config as cfg
from src.data_classes import TelegaMessage


def detect_csv_dialect_and_encoding(file_path: Path) -> Tuple[str, csv.Dialect]:
    """Detects encoding (utf-8, utf-8-sig, cp1251) and delimiter (comma, semicolon, tab)."""
    encodings_to_try = ["utf-8-sig", "utf-8", "cp1251", "latin-1"]
    sample_bytes = b""
    with open(file_path, "rb") as f:
        sample_bytes = f.read(65536)

    detected_enc = "utf-8"
    sample_text = ""
    for enc in encodings_to_try:
        try:
            sample_text = sample_bytes.decode(enc)
            detected_enc = enc
            break
        except UnicodeDecodeError:
            continue

    try:
        dialect = csv.Sniffer().sniff(sample_text, delimiters=";,|\t,")
    except Exception:
        # Fallback heuristic
        first_line = sample_text.splitlines()[0] if sample_text else ""
        if ";" in first_line:
            delimiter = ";"
        elif "\t" in first_line:
            delimiter = "\t"
        else:
            delimiter = ","

        class SimpleDialect(csv.Dialect):
            delimiter = delimiter
            quotechar = '"'
            escapechar = None
            doublequote = True
            skipinitialspace = True
            lineterminator = "\r\n"
            quoting = csv.QUOTE_MINIMAL

        dialect = SimpleDialect()

    return detected_enc, dialect


def _find_column(fieldnames: List[str], candidate_names: List[str]) -> Optional[str]:
    """Case-insensitive fuzzy matcher for column names."""
    normalized = {re.sub(r"[\s_\-]+", "", col.lower()): col for col in fieldnames if col}
    for cand in candidate_names:
        key = re.sub(r"[\s_\-]+", "", cand.lower())
        if key in normalized:
            return normalized[key]
    return None


def _parse_flexible_date(val: Optional[str]) -> datetime.datetime:
    if not val:
        return datetime.datetime.now()
    val = str(val).strip()
    # Unix timestamp
    if val.isdigit() and len(val) >= 9:
        try:
            return datetime.datetime.fromtimestamp(float(val))
        except Exception:
            pass

    formats = [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S%z",
        "%Y-%m-%dT%H:%M:%S%z",
        "%d.%m.%Y %H:%M:%S",
        "%d.%m.%Y %H:%M",
        "%Y-%m-%d",
        "%d.%m.%Y",
        "%m/%d/%Y %H:%M:%S",
    ]
    for fmt in formats:
        try:
            return datetime.datetime.strptime(val[:19], fmt)
        except Exception:
            continue
    try:
        return datetime.datetime.fromisoformat(val)
    except Exception:
        return datetime.datetime.now()


def _extract_id_and_username_from_link(link: str) -> Tuple[Optional[int], Optional[str]]:
    if not link:
        return None, None
    m = re.search(r"t\.me/(?:c/(\d+)|([a-zA-Z0-9_+]+))/(\d+)", link)
    if not m:
        return None, None
    c_id, username, msg_id = m.groups()
    parsed_id = int(msg_id) if msg_id else None
    parsed_chat_id = int(c_id) if c_id else None
    return parsed_id, username


def telega_csv_parse_essential(
    csv_path: str,
    merge_consecutive: bool = True,
    max_gap_seconds: Optional[int] = None,
    show_progress: bool = True,
) -> Iterable[TelegaMessage]:
    """
    Parses Telegram posts from a CSV file.
    Supports columns: id/msg_id, text/message/content, date/datetime/timestamp, reply_to, link/url, author/channel.
    """
    path = Path(csv_path)
    enc, dialect = detect_csv_dialect_and_encoding(path)

    gap_sec = cfg.merge_consecutive_seconds if max_gap_seconds is None else max_gap_seconds
    max_chars = cfg.merge_max_chars

    with open(path, "r", encoding=enc, errors="replace") as f:
        reader = csv.DictReader(f, dialect=dialect)
        fieldnames = reader.fieldnames or []

        col_text = _find_column(fieldnames, ["text", "message", "msg_text", "content", "body", "post_text"])
        col_id = _find_column(fieldnames, ["id", "msg_id", "message_id", "post_id"])
        col_date = _find_column(fieldnames, ["date", "datetime", "msg_date", "timestamp", "time", "created_at"])
        col_reply = _find_column(fieldnames, ["reply_to", "reply_to_msg_id", "reply_to_message_id", "reply"])
        col_link = _find_column(fieldnames, ["link", "url", "post_url"])
        col_user = _find_column(fieldnames, ["from", "author", "sender", "channel", "channel_name", "user_name"])
        col_user_id = _find_column(fieldnames, ["from_id", "user_id", "channel_id", "sender_id"])

        if not col_text:
            raise ValueError(
                f"В файле {path.name} не найдена колонка с текстом сообщения! "
                f"Обнаруженные колонки: {', '.join(fieldnames)}"
            )

        buffer_msg: Optional[TelegaMessage] = None
        last_date: Optional[datetime.datetime] = None

        iterator = enumerate(reader, start=1)
        if show_progress:
            iterator = tqdm(iterator, desc=f"Чтение {path.name}", unit="rows")

        for row_idx, row in iterator:
            raw_text = (row.get(col_text) or "").strip()
            if not raw_text:
                continue

            raw_link = (row.get(col_link) or "").strip() if col_link else ""
            link_id, link_user = _extract_id_and_username_from_link(raw_link)

            # Resolve msg_id
            msg_id = None
            if col_id and row.get(col_id):
                try:
                    msg_id = int(float(str(row[col_id]).strip()))
                except ValueError:
                    pass
            if msg_id is None:
                msg_id = link_id or row_idx

            msg_date = _parse_flexible_date(row.get(col_date) if col_date else None)

            # Reply to
            reply_to_id = None
            if col_reply and row.get(col_reply):
                try:
                    reply_to_id = int(float(str(row[col_reply]).strip()))
                except ValueError:
                    pass

            user_name = (row.get(col_user) or "").strip() if col_user else (link_user or cfg.chat_description)
            user_id = (row.get(col_user_id) or "").strip() if col_user_id else None
            chan_user = link_user or cfg.channel_username or None

            tm = TelegaMessage(
                msg_id=msg_id,
                msg_date=msg_date,
                user_id=user_id,
                user_name=user_name,
                reply_to_msg_id=reply_to_id,
                msg_text=raw_text,
                channel_username=chan_user,
                merged_msg_ids=[msg_id],
            )

            if not merge_consecutive or gap_sec <= 0:
                yield tm
                continue

            if buffer_msg is None:
                buffer_msg = tm
                last_date = tm.msg_date
                continue

            time_diff = (tm.msg_date - last_date).total_seconds() if last_date else 999999
            same_author = buffer_msg.user_id == tm.user_id
            is_continuation = tm.reply_to_msg_id is None or tm.reply_to_msg_id in buffer_msg.merged_msg_ids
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
