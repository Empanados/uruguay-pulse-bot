from dataclasses import dataclass, field
from datetime import datetime, timezone
import glob as glob_mod
import os
from pathlib import Path
import re
import shutil
import tempfile
from typing import Any, Dict, List, Optional, Tuple

from src.chat_downloader import is_private_chat_key, load_chat_archive, normalize_username, parse_private_chat_key

_SAFE_SLUG_RE = re.compile(r"[^a-z0-9_]+")


def _safe_int(val: Any, default: int = 0) -> int:
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def _sanitize_export_slug(raw: str) -> str:
    cleaned = str(raw or "").strip()
    if cleaned:
        try:
            norm = normalize_username(cleaned)
            if norm:
                return norm.lower()
        except ValueError:
            pass
    slug = _SAFE_SLUG_RE.sub("_", cleaned.lstrip("@").lower()).strip("_")
    return slug or "chat"


@dataclass
class NotebookExportResult:
    """Результат преобразования архива чата в Markdown-файлы для Google NotebookLM."""

    username: str
    chat_title: str
    total_messages: int
    total_words: int
    files: List[Path] = field(default_factory=list)
    part_stats: List[Dict[str, Any]] = field(default_factory=list)


def _wrap_inline_marker(text: str, marker: str) -> str:
    if not text:
        return ""
    stripped = text.strip()
    if not stripped:
        return text
    lead_len = len(text) - len(text.lstrip())
    trail_len = len(text) - len(text.rstrip())
    lead = text[:lead_len]
    trail = text[len(text) - trail_len :] if trail_len else ""
    return f"{lead}{marker}{stripped}{marker}{trail}"


def _format_inline_code(text: str) -> str:
    if not text:
        return ""
    fence = "``" if "`" in text else "`"
    pad = " " if (text.startswith("`") or text.endswith("`")) else ""
    return f"{fence}{pad}{text}{pad}{fence}"


def _flatten_plain_text(raw_text: Any) -> str:
    if isinstance(raw_text, str):
        return raw_text
    if isinstance(raw_text, list):
        parts: List[str] = []
        for item in raw_text:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                parts.append(str(item.get("text", "")))
        return "".join(parts)
    return ""


def render_entities_markdown(msg: Dict[str, Any]) -> str:
    """Рендерит текст сообщения с сохранением гиперссылок и базового Markdown-форматирования."""
    entities = msg.get("text_entities")
    if not isinstance(entities, list) or not entities:
        text = _flatten_plain_text(msg.get("text"))
        return re.sub(r"\n{4,}", "\n\n\n", text).strip()

    chunks: List[str] = []
    for ent in entities:
        if not isinstance(ent, dict):
            continue
        etype = str(ent.get("type", "plain"))
        etext = str(ent.get("text", ""))
        href = str(ent.get("href", "") or "").strip()

        if etype in ("text_link", "text_url") and href:
            safe_label = etext.strip().replace("[", "\\[").replace("]", "\\]")
            safe_href = href.replace("(", "%28").replace(")", "%29")
            if safe_label and safe_label != href:
                lead = etext[: len(etext) - len(etext.lstrip())]
                trail = etext[len(etext.rstrip()) :]
                chunks.append(f"{lead}[{safe_label}]({safe_href}){trail}")
            else:
                chunks.append(href)
        elif etype == "link":
            target = href or etext.strip()
            chunks.append(target if target else etext)
        elif etype == "bold":
            chunks.append(_wrap_inline_marker(etext, "**"))
        elif etype == "italic":
            chunks.append(_wrap_inline_marker(etext, "*"))
        elif etype == "strikethrough":
            chunks.append(_wrap_inline_marker(etext, "~~"))
        elif etype == "code":
            chunks.append(_format_inline_code(etext))
        elif etype == "pre":
            code_body = etext.strip("\n")
            fence = "````" if "```" in code_body else "```"
            chunks.append(f"\n{fence}\n{code_body}\n{fence}\n")
        elif etype == "blockquote":
            quoted = "\n".join(f"> {line}" if line else ">" for line in etext.splitlines())
            chunks.append(f"\n{quoted}\n")
        else:
            chunks.append(etext)

    rendered = "".join(chunks)
    rendered = re.sub(r"\n{4,}", "\n\n\n", rendered)
    return rendered.strip()


def _format_msg_datetime(msg: Dict[str, Any]) -> Tuple[str, str]:
    """Возвращает (YYYY-MM для группировки, YYYY-MM-DD HH:MM для заголовка поста)."""
    raw_date = str(msg.get("date") or "").strip()
    if raw_date:
        try:
            dt = datetime.fromisoformat(raw_date.replace("Z", "+00:00"))
            return dt.strftime("%Y-%m"), dt.strftime("%Y-%m-%d %H:%M")
        except ValueError:
            pass
        if len(raw_date) >= 16:
            return raw_date[:7], raw_date[:16].replace("T", " ")

    unix_raw = msg.get("date_unixtime")
    if unix_raw is not None:
        try:
            dt = datetime.fromtimestamp(int(unix_raw), tz=timezone.utc)
            return dt.strftime("%Y-%m"), dt.strftime("%Y-%m-%d %H:%M")
        except (ValueError, TypeError, OSError):
            pass

    return "Без даты", "Без даты"


def _render_single_post(
    msg: Dict[str, Any],
    username: str,
    topics_map: Optional[Dict[str, str]] = None,
) -> Tuple[str, str, str]:
    """Возвращает (month_key, date_str, rendered_post_block)."""
    month_key, dt_str = _format_msg_datetime(msg)
    msg_id = msg.get("id", "?")
    author = str(msg.get("from") or "Неизвестный автор").replace("\n", " ").strip()
    priv_parsed = parse_private_chat_key(username)
    if priv_parsed is not None:
        link = f"https://t.me/c/{priv_parsed[1]}/{msg_id}" if priv_parsed[0] == "c" else ""
    else:
        link = f"https://t.me/{username}/{msg_id}"

    lines = [f"### #{msg_id} · {dt_str} · {author}"]
    meta_bits: List[str] = []
    topic_id = msg.get("topic_id")
    raw_topic_title = msg.get("topic_title") or (
        (topics_map or {}).get(str(topic_id)) if topic_id is not None else None
    )
    if raw_topic_title:
        clean_topic = str(raw_topic_title).replace("\n", " ").strip()
        if clean_topic:
            meta_bits.append(f"Ветка: {clean_topic}")
    elif topic_id is not None:
        meta_bits.append(f"Ветка #{topic_id}")

    reply_id = msg.get("reply_to_message_id")
    reply_int = _safe_int(reply_id, 0) if reply_id is not None else 0
    topic_int = _safe_int(topic_id, 0) if topic_id is not None else 0
    if reply_int and (topic_id is None or reply_int != topic_int):
        meta_bits.append(f"Ответ на #{reply_int}")
    if link:
        meta_bits.append(link)
    if meta_bits:
        lines.append(" · ".join(meta_bits))

    body = render_entities_markdown(msg)
    if body:
        lines.append("")
        lines.append(body)

    lines.append("")
    lines.append("---")
    lines.append("")
    return month_key, dt_str, "\n".join(lines)


def _count_words(text: str) -> int:
    return len(text.split())


@dataclass
class LiveDocEntry:
    msg_id: int
    date_str: str
    text: str
    char_count: int
    word_count: int


def render_live_doc_header(
    username: str,
    title: str,
    *,
    part_number: int = 1,
    baseline_msg_id: int = 0,
    prev_doc_name: str = "",
) -> str:
    """Формирует шапку для live Google Doc (первого или очередного тома при ротации)."""
    clean_username = str(username or "").lstrip("@").strip() or "chat"
    is_priv = is_private_chat_key(clean_username)
    clean_title = str(title or "").strip() or (clean_username if is_priv else f"@{clean_username}")
    heading = (
        f"# {clean_title} (приватный чат) — Live-лента для NotebookLM (Том {part_number})"
        if is_priv
        else f"# @{clean_username} ({clean_title}) — Live-лента для NotebookLM (Том {part_number})"
    )
    header_lines = [
        heading,
        "",
    ]
    if part_number <= 1:
        if baseline_msg_id > 0:
            header_lines.append(
                f"Базовая история по #{baseline_msg_id} включительно выгружена в стартовые .md-файлы."
            )
        else:
            header_lines.append("Начальная лента новых сообщений канала.")
    else:
        prev_label = prev_doc_name or f"{clean_username}_live"
        header_lines.append(
            f"Продолжение после {prev_label} (предыдущий документ заполнен по лимиту)."
        )
        if baseline_msg_id > 0:
            header_lines.append(f"Предыдущий том завершён на сообщении #{baseline_msg_id}.")
    header_lines.extend(
        [
            "Новые сообщения автоматически добавляются ниже при каждой синхронизации.",
            "",
            "---",
            "",
        ]
    )
    return "\n".join(header_lines)


def render_live_doc_entries(
    messages: List[Dict[str, Any]],
    username: str,
    *,
    after_msg_id: int = 0,
    topics_map: Optional[Dict[str, str]] = None,
) -> List[LiveDocEntry]:
    """Готовит отсортированный список новых записей (id > after_msg_id) для Google Docs."""
    clean_username = str(username or "").lstrip("@").strip().lower() or "chat"
    filtered: List[Dict[str, Any]] = []
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        raw_id = msg.get("id")
        try:
            msg_id = int(raw_id)
        except (TypeError, ValueError):
            continue
        if msg_id <= after_msg_id:
            continue
        filtered.append(msg)

    filtered.sort(key=lambda m: int(m["id"]))

    entries: List[LiveDocEntry] = []
    for msg in filtered:
        _, dt_str, block = _render_single_post(msg, clean_username, topics_map=topics_map)
        text = block if block.endswith("\n") else (block + "\n")
        entries.append(
            LiveDocEntry(
                msg_id=int(msg["id"]),
                date_str=dt_str,
                text=text,
                char_count=len(text.encode("utf-16-le")) // 2,
                word_count=_count_words(text),
            )
        )
    return entries


def _build_document_header(
    chat_title: str,
    username: str,
    chat_type: str,
    part_index: int,
    total_parts: int,
    first_dt: str,
    last_dt: str,
    msg_count: int,
    exported_at: str,
) -> str:
    priv_parsed = parse_private_chat_key(username)
    if priv_parsed is not None:
        title_line = f"# {chat_title} (приватный чат)\n\n"
        source_line = (
            f"- **Источник:** https://t.me/c/{priv_parsed[1]} (приватный чат)\n"
            if priv_parsed[0] == "c"
            else "- **Источник:** Приватный чат Telegram\n"
        )
    else:
        title_line = f"# {chat_title} (@{username})\n\n"
        source_line = f"- **Источник:** https://t.me/{username}\n"
    return (
        f"{title_line}"
        f"{source_line}"
        f"- **Тип:** {chat_type}\n"
        f"- **Часть:** {part_index} из {total_parts}\n"
        f"- **Период сообщений:** {first_dt} — {last_dt}\n"
        f"- **Сообщений в файле:** {msg_count}\n"
        f"- **Экспортировано (UTC):** {exported_at}\n\n"
        "---\n\n"
    )


def _cleanup_old_exports(
    export_dir: Path,
    username: str,
    *,
    keep_names: Optional[set] = None,
) -> None:
    if not export_dir.exists():
        return
    keep = keep_names or set()
    safe_name = _sanitize_export_slug(username)
    exact_name = f"{safe_name}.md"
    if exact_name not in keep:
        (export_dir / exact_name).unlink(missing_ok=True)
    escaped = glob_mod.escape(safe_name)
    for old_part in export_dir.glob(f"{escaped}_part*.md"):
        if old_part.name not in keep:
            old_part.unlink(missing_ok=True)


def export_notebooklm_markdown(
    archive_path: Path,
    export_dir: Path,
    username: Optional[str] = None,
    chat_title: Optional[str] = None,
    max_words_per_file: int = 350_000,
    max_bytes_per_file: int = 30 * 1024 * 1024,
    preloaded_archive: Optional[Tuple[Dict[str, Any], List[Dict[str, Any]]]] = None,
) -> NotebookExportResult:
    """
    Преобразует локальный JSON-архив чата в .md файл(ы), оптимизированные для Google NotebookLM.
    Автоматически разбивает слишком большие чаты на части, не превышая max_words_per_file и max_bytes_per_file.
    """
    if preloaded_archive is not None:
        meta, messages = preloaded_archive
    else:
        meta, messages, _, _ = load_chat_archive(archive_path)
    raw_topics = meta.get("topics")
    topics_map: Optional[Dict[str, str]] = (
        {str(k): str(v) for k, v in raw_topics.items() if v}
        if isinstance(raw_topics, dict)
        else None
    )
    resolved_username = _sanitize_export_slug(username or meta.get("username") or archive_path.stem)
    resolved_title = chat_title or meta.get("name") or f"@{resolved_username}"
    chat_type = str(meta.get("type") or "public_chat")

    export_dir.mkdir(parents=True, exist_ok=True)
    resolved_export_dir = export_dir.resolve()

    if not messages:
        _cleanup_old_exports(export_dir, resolved_username)
        return NotebookExportResult(
            username=resolved_username,
            chat_title=resolved_title,
            total_messages=0,
            total_words=0,
            files=[],
            part_stats=[],
        )

    sorted_messages = sorted(
        messages,
        key=lambda m: (_safe_int(m.get("id"), 0), _safe_int(m.get("date_unixtime"), 0)),
    )

    # Резерв на заголовок документа и заголовки месяцев внутри части
    header_word_reserve = 250
    header_byte_reserve = 4096
    word_budget = max(50, max_words_per_file - header_word_reserve)
    byte_budget = max(2048, max_bytes_per_file - header_byte_reserve)

    # Потоково записываем тело каждой части во временный файл, чтобы не держать
    # одновременно в RAM весь список отрендеренных постов и склеенный текст файла.
    part_records: List[Dict[str, Any]] = []
    temp_paths: List[Path] = []
    staged_outputs: List[Tuple[Path, Path]] = []
    active_fh = None
    cur_record: Optional[Dict[str, Any]] = None
    cur_words = 0
    cur_bytes = 0
    last_month_in_part: Optional[str] = None

    def _open_next_part() -> None:
        nonlocal active_fh, cur_record, cur_words, cur_bytes, last_month_in_part
        if active_fh is not None:
            active_fh.close()
            active_fh = None
        part_num = len(part_records) + 1
        fd, tmp_name = tempfile.mkstemp(
            dir=str(export_dir),
            prefix=f".{resolved_username}.part{part_num}.",
            suffix=".tmp",
        )
        tmp_path = Path(tmp_name)
        temp_paths.append(tmp_path)
        active_fh = os.fdopen(fd, "w", encoding="utf-8")
        cur_record = {
            "tmp_path": tmp_path,
            "first_dt": "",
            "last_dt": "",
            "msg_count": 0,
            "body_words": 0,
        }
        part_records.append(cur_record)
        cur_words = 0
        cur_bytes = 0
        last_month_in_part = None

    try:
        for msg in sorted_messages:
            month_key, dt_str, block = _render_single_post(msg, resolved_username, topics_map=topics_map)
            words = _count_words(block)
            nbytes = len(block.encode("utf-8"))

            month_changed = month_key != last_month_in_part
            month_header = f"## {month_key}\n\n" if month_changed else ""
            month_overhead_words = _count_words(month_header) if month_changed else 0
            month_overhead_bytes = len(month_header.encode("utf-8")) if month_changed else 0

            exceeds_words = cur_record is not None and cur_record["msg_count"] > 0 and (
                cur_words + words + month_overhead_words > word_budget
            )
            exceeds_bytes = cur_record is not None and cur_record["msg_count"] > 0 and (
                cur_bytes + nbytes + month_overhead_bytes > byte_budget
            )

            if cur_record is None or exceeds_words or exceeds_bytes:
                _open_next_part()
                month_changed = True
                month_header = f"## {month_key}\n\n"
                month_overhead_words = _count_words(month_header)
                month_overhead_bytes = len(month_header.encode("utf-8"))

            assert active_fh is not None and cur_record is not None
            if month_changed:
                active_fh.write(month_header)
                last_month_in_part = month_key
            active_fh.write(block)

            if cur_record["msg_count"] == 0:
                cur_record["first_dt"] = dt_str
            cur_record["last_dt"] = dt_str
            cur_record["msg_count"] += 1
            cur_record["body_words"] += words + month_overhead_words
            cur_words += words + month_overhead_words
            cur_bytes += nbytes + month_overhead_bytes

        if active_fh is not None:
            active_fh.close()
            active_fh = None

        total_parts = len(part_records)
        exported_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
        output_files: List[Path] = []
        part_stats: List[Dict[str, Any]] = []
        total_words = 0

        for idx, rec in enumerate(part_records, start=1):
            filename = (
                f"{resolved_username}.md"
                if total_parts == 1
                else f"{resolved_username}_part{idx}_of_{total_parts}.md"
            )
            out_path = (export_dir / filename).resolve()
            if not out_path.is_relative_to(resolved_export_dir):
                raise ValueError(f"Недопустимый путь экспорта: {filename!r}")
            header_text = _build_document_header(
                chat_title=resolved_title,
                username=resolved_username,
                chat_type=chat_type,
                part_index=idx,
                total_parts=total_parts,
                first_dt=rec["first_dt"],
                last_dt=rec["last_dt"],
                msg_count=rec["msg_count"],
                exported_at=exported_at,
            )
            fd_out, staged_name = tempfile.mkstemp(
                dir=str(export_dir),
                prefix=f".{filename}.",
                suffix=".tmp",
            )
            staged_path = Path(staged_name)
            temp_paths.append(staged_path)
            with os.fdopen(fd_out, "wb") as dst_fh:
                dst_fh.write(header_text.encode("utf-8"))
                with rec["tmp_path"].open("rb") as src_fh:
                    shutil.copyfileobj(src_fh, dst_fh, length=64 * 1024)
                dst_fh.flush()
            try:
                os.chmod(staged_path, 0o600)
            except OSError:
                pass
            rec["tmp_path"].unlink(missing_ok=True)
            staged_outputs.append((staged_path, export_dir / filename))

            part_word_count = _count_words(header_text) + int(rec["body_words"])
            part_byte_count = staged_path.stat().st_size
            total_words += part_word_count
            output_files.append(export_dir / filename)
            part_stats.append(
                {
                    "file": str(export_dir / filename),
                    "filename": filename,
                    "part": idx,
                    "total_parts": total_parts,
                    "messages": rec["msg_count"],
                    "words": part_word_count,
                    "bytes": part_byte_count,
                    "period": f"{rec['first_dt']} — {rec['last_dt']}",
                }
            )

        for staged_path, final_path in staged_outputs:
            os.replace(staged_path, final_path)
        _cleanup_old_exports(
            export_dir,
            resolved_username,
            keep_names={p.name for p in output_files},
        )
    finally:
        if active_fh is not None:
            try:
                active_fh.close()
            except Exception:
                pass
        for tmp_path in temp_paths:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass

    return NotebookExportResult(
        username=resolved_username,
        chat_title=resolved_title,
        total_messages=len(sorted_messages),
        total_words=total_words,
        files=output_files,
        part_stats=part_stats,
    )
