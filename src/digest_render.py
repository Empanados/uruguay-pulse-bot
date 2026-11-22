from dataclasses import dataclass, field
from datetime import datetime, timezone
import html
import re
from typing import Any, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from src.digest_prep import PreparedSource

TELEGRAM_MAX_POST_LEN = 3950
MAX_CITATIONS_PER_ITEM = 4
MAX_ITEMS_PER_SOURCE = 6
MAX_ITEM_TEXT_CHARS = 1000

DIGEST_CATEGORIES: Tuple[Tuple[str, str, str], ...] = (
    ("finance", "🏦", "Банки, переводы и налоги"),
    ("docs_laws", "🛂", "Документы, легализация и законы"),
    ("housing", "🏠", "Жильё и недвижимость"),
    ("events", "📅", "Предстоящие мероприятия"),
    ("services", "🛠", "Услуги"),
    ("general", "📌", "Другое важное"),
)
_CATEGORY_META: Dict[str, Tuple[str, str]] = {k: (emoji, title) for k, emoji, title in DIGEST_CATEGORIES}
_CATEGORY_PREFIX_HINTS: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("finance", ("банк", "перевод", "валют", "налог", "крипт", "финанс", "карт", "счёт", "счет", "курс")),
    ("docs_laws", ("документ", "легализац", "внж", "пмж", "гражданств", "миграц", "закон", "седул", "виз", "паспорт")),
    ("housing", ("жиль", "аренд", "недвижим", "квартир", "дом", "жкх", "ипотек")),
    ("events", ("мероприят", "событ", "афиш", "встреч", "концерт", "фестивал", "мастер-класс", "клуб", "турнир")),
    ("services", ("услуг", "мастер", "врач", "юрист", "переводчик", "доставк", "ремонт", "сервис")),
)
_SOURCE_FAMILY_SUFFIX_RE = re.compile(r"(?:_?chats?|_?channel|_?group|_?uy)$", re.IGNORECASE)
_REDUNDANT_CATEGORY_PREFIX_RE = re.compile(
    r"^(?:\*\*\s*)?(?:"
    r"банки(?:\s+и\s+переводы|\s*,\s*переводы\s+и\s+налоги)?|переводы|финансы|налоги"
    r"|документы(?:\s+и\s+законы|\s*,\s*легализация\s+и\s+законы)?|легализация(?:\s+и\s+документы)?|законы|миграция"
    r"|жиль[её](?:\s+и\s+недвижимость)?|недвижимость|аренда"
    r"|(?:предстоящие\s+)?(?:мероприятия|события)|мероприятие|событие|афиша"
    r"|услуги|услуга"
    r"|другое(?:\s+важное)?"
    r")(?:\s*:\s*\*\*|\s*\*\*\s*:|\s*:)\s*",
    re.IGNORECASE,
)

_TAG_TOKEN_RE = re.compile(r"\bM(\d+)\b", re.IGNORECASE)
_INLINE_TAG_LEAK_RE = re.compile(
    r"\s*(?:\(\s*\[?M\d+\]?(?:\s*,\s*\[?M\d+\]?)*\s*\)|\[\s*M\d+(?:\s*,\s*M\d+)*\s*\])",
    re.IGNORECASE,
)
_LEADING_BULLET_RE = re.compile(r"^\s*(?:[•▪▸–—\-*]|\d+[.)])\s+")
_LEADING_BOLD_PREFIX_RE = re.compile(r"^\*\*([^*]{2,90})\*\*\s*(.*)$", re.DOTALL)

_RU_MONTHS_SHORT = {
    1: "янв",
    2: "фев",
    3: "мар",
    4: "апр",
    5: "май",
    6: "июн",
    7: "июл",
    8: "авг",
    9: "сен",
    10: "окт",
    11: "ноя",
    12: "дек",
}


@dataclass
class VerifiedItem:
    text: str
    citations: List[Tuple[int, str]] = field(default_factory=list)
    category: str = "general"


def _normalize_category(raw_category: Any, text: str = "") -> str:
    """Нормализует ключ рубрики; если модель не передала category, мягко определяет по жирному префиксу."""
    cand = str(raw_category or "").strip().lower()
    if cand in _CATEGORY_META:
        return cand
    match = _LEADING_BOLD_PREFIX_RE.match((text or "").strip())
    if match:
        prefix = match.group(1).strip().lower()
        for cat_key, hints in _CATEGORY_PREFIX_HINTS:
            if any(h in prefix for h in hints):
                return cat_key
    return "general"


def _source_family_key(username: str) -> str:
    """Группирует рядом связанные пары вида @uruguays и @uruguays_chat."""
    clean = (username or "").strip().lstrip("@").lower()
    stripped = _SOURCE_FAMILY_SUFFIX_RE.sub("", clean)
    return stripped or clean


@dataclass
class VerifiedSourceDigest:
    username: str
    title: str
    is_channel: bool
    total_new_messages: int
    items: List[VerifiedItem] = field(default_factory=list)
    dropped_unverified_count: int = 0
    skip_reason: Optional[str] = None


def _plural_ru(n: int, form1: str, form2: str, form5: str) -> str:
    val = abs(int(n))
    mod100 = val % 100
    mod10 = val % 10
    if 11 <= mod100 <= 14:
        return form5
    if mod10 == 1:
        return form1
    if 2 <= mod10 <= 4:
        return form2
    return form5


def _clean_item_text(raw_text: str) -> str:
    text = (raw_text or "").strip()
    text = _LEADING_BULLET_RE.sub("", text)
    text = _INLINE_TAG_LEAK_RE.sub("", text)
    text = re.sub(r"\s{2,}", " ", text)
    text = re.sub(r"\s+([.,;:!?])", r"\1", text)
    text = text.strip()
    if len(text) > MAX_ITEM_TEXT_CHARS:
        cut = text[: MAX_ITEM_TEXT_CHARS - 1].rsplit(" ", 1)[0].rstrip(" ,;:-")
        if len(cut) < MAX_ITEM_TEXT_CHARS // 2:
            cut = text[: MAX_ITEM_TEXT_CHARS - 1].rstrip()
        text = cut + "…"
    return text


def _format_item_html(text: str) -> str:
    """Безопасно экранирует HTML и преобразует опциональный префикс **Тема:** в <b>Тема:</b>."""
    if len(text) > MAX_ITEM_TEXT_CHARS:
        cut = text[: MAX_ITEM_TEXT_CHARS - 1].rsplit(" ", 1)[0].rstrip(" ,;:-")
        if len(cut) < MAX_ITEM_TEXT_CHARS // 2:
            cut = text[: MAX_ITEM_TEXT_CHARS - 1].rstrip()
        text = cut + "…"
    match = _LEADING_BOLD_PREFIX_RE.match(text)
    if match:
        prefix = html.escape(match.group(1).strip())
        rest = html.escape(match.group(2).replace("**", "").strip())
        if rest:
            return f"<b>{prefix}</b> {rest}"
        return f"<b>{prefix}</b>"
    # Удаляем случайные markdown-звёздочки, если остались
    cleaned = text.replace("**", "")
    return html.escape(cleaned)


def _extract_valid_citations(
    raw_ids: Any,
    source: PreparedSource,
) -> List[Tuple[int, str]]:
    if not isinstance(raw_ids, list):
        return []
    seen_msg_ids = set()
    citations: List[Tuple[int, str]] = []
    for raw_entry in raw_ids:
        for match in _TAG_TOKEN_RE.finditer(str(raw_entry or "")):
            canonical_tag = f"M{int(match.group(1))}"
            indexed = source.index_map.get(canonical_tag)
            if indexed is None:
                continue
            if indexed.msg_id in seen_msg_ids:
                continue
            seen_msg_ids.add(indexed.msg_id)
            citations.append((indexed.msg_id, indexed.url))
            if len(citations) >= MAX_CITATIONS_PER_ITEM:
                return citations
    return citations


def verify_digest_sources(
    raw_sources_payload: Sequence[Dict[str, Any]],
    prepared_sources: Sequence[PreparedSource],
) -> List[VerifiedSourceDigest]:
    """
    Жёсткий анти-галлюцинационный верификатор:
    - Проверяет, что каждый source_key есть в текущем батче.
    - Проверяет каждый M-тег строго внутри index_map своего источника.
    - Отбрасывает любые тезисы без валидных ссылок на реальные сообщения.
    - Сохраняет порядок источников из списка пользователя.
    """
    sources_by_key: Dict[str, PreparedSource] = {s.username: s for s in prepared_sources}
    grouped_raw: Dict[str, List[Dict[str, Any]]] = {}
    skip_reasons: Dict[str, Optional[str]] = {}

    for entry in raw_sources_payload:
        if not isinstance(entry, dict):
            continue
        key = str(entry.get("source_key") or "").strip().lstrip("@").lower()
        if key not in sources_by_key:
            continue
        raw_items = entry.get("items")
        if isinstance(raw_items, list):
            grouped_raw.setdefault(key, []).extend(x for x in raw_items if isinstance(x, dict))
        sr = entry.get("skip_reason")
        if sr and str(sr).strip():
            skip_reasons[key] = str(sr).strip()

    verified_list: List[VerifiedSourceDigest] = []
    for src in prepared_sources:
        raw_items = grouped_raw.get(src.username, [])
        verified_items: List[VerifiedItem] = []
        dropped = 0
        seen_texts = set()

        for item in raw_items:
            text = _clean_item_text(str(item.get("text") or ""))
            if not text:
                dropped += 1
                continue
            citations = _extract_valid_citations(item.get("source_ids"), src)
            if not citations:
                dropped += 1
                continue
            dedup_key = text.lower()
            if dedup_key in seen_texts:
                continue
            seen_texts.add(dedup_key)
            cat = _normalize_category(item.get("category"), text=text)
            verified_items.append(VerifiedItem(text=text, citations=citations, category=cat))
            if len(verified_items) >= MAX_ITEMS_PER_SOURCE:
                break

        verified_list.append(
            VerifiedSourceDigest(
                username=src.username,
                title=src.title,
                is_channel=src.is_channel,
                total_new_messages=src.total_new_messages,
                items=verified_items,
                dropped_unverified_count=dropped,
                skip_reason=skip_reasons.get(src.username),
            )
        )
    return verified_list


def _format_window_header(
    *,
    window_start_ts: int,
    window_end_ts: int,
    timezone_name: str,
    channel_title: Optional[str] = None,
    dry_run: bool = False,
) -> str:
    try:
        tz = ZoneInfo(timezone_name)
    except Exception:
        tz = timezone.utc

    try:
        start_dt = datetime.fromtimestamp(window_start_ts, tz=tz)
        end_dt = datetime.fromtimestamp(window_end_ts, tz=tz)
    except (OverflowError, OSError, ValueError):
        now_dt = datetime.now(tz)
        start_dt = now_dt
        end_dt = now_dt
    end_mon = _RU_MONTHS_SHORT.get(end_dt.month, str(end_dt.month))

    if start_dt.date() == end_dt.date():
        period_str = f"{end_dt.day} {end_mon} · {start_dt.strftime('%H:%M')}–{end_dt.strftime('%H:%M')}"
    else:
        start_mon = _RU_MONTHS_SHORT.get(start_dt.month, str(start_dt.month))
        period_str = (
            f"{start_dt.day} {start_mon} {start_dt.strftime('%H:%M')} – "
            f"{end_dt.day} {end_mon} {end_dt.strftime('%H:%M')}"
        )

    title_safe = html.escape((channel_title or "Сводка").strip())
    lines: List[str] = []
    if dry_run:
        lines.append("🧪 <b>ТЕСТОВЫЙ ДАЙДЖЕСТ</b> <i>(только в личку, в канал не отправлено)</i>")
        lines.append("")
    lines.append(f"📰 <b>{title_safe}</b>")
    lines.append(f"🕒 <i>{html.escape(period_str)}</i>")
    return "\n".join(lines)


def _render_source_block_lines(src: VerifiedSourceDigest) -> Tuple[str, List[str]]:
    icon = "📢" if src.is_channel else "💬"
    count_word = (
        _plural_ru(src.total_new_messages, "пост", "поста", "постов")
        if src.is_channel
        else _plural_ru(src.total_new_messages, "сообщение", "сообщения", "сообщений")
    )
    chan_url = html.escape(f"https://t.me/{src.username}")
    title_safe = html.escape(src.title)
    header = f'{icon} <b><a href="{chan_url}">{title_safe}</a></b> <i>({src.total_new_messages} {count_word})</i>'

    bullet_lines: List[str] = []
    cite_num = 1
    for item in src.items:
        links: List[str] = []
        for _, url in item.citations:
            links.append(f'<a href="{html.escape(url)}">[{cite_num}]</a>')
            cite_num += 1
        body_html = _format_item_html(item.text)
        bullet_lines.append(f"• {body_html} — {' '.join(links)}")
    return header, bullet_lines


def _strip_redundant_category_prefix(text: str) -> str:
    """Убирает дублирующий заголовок рубрики в начале буллита ('Документы и законы: ...')."""
    if not text:
        return ""
    stripped = _REDUNDANT_CATEGORY_PREFIX_RE.sub("", text, count=1).strip()
    if not stripped:
        return text
    if stripped[0].islower():
        stripped = stripped[0].upper() + stripped[1:]
    return stripped


def _render_category_block_lines(
    category_key: str,
    entries: Sequence[Tuple[VerifiedSourceDigest, VerifiedItem]],
) -> Tuple[str, List[str]]:
    emoji, cat_title = _CATEGORY_META.get(category_key, ("📌", "Другое важное"))
    header = f"{emoji} <b>{html.escape(cat_title)}</b>"

    # Сортируем пункты внутри рубрики так, чтобы связанные канал+чат и одинаковые источники стояли рядом
    ordered = sorted(
        entries,
        key=lambda pair: (
            _source_family_key(pair[0].username),
            0 if pair[0].is_channel else 1,
            pair[0].username,
        ),
    )

    # Лёгкая кросс-источниковая дедупликация: одинаковый тезис из канала и его чата склеиваем со ссылками обоих
    merged: List[Tuple[str, List[Tuple[str, List[Tuple[int, str]]]]]] = []
    seen_index: Dict[str, int] = {}
    for src, item in ordered:
        cleaned_text = _strip_redundant_category_prefix(item.text)
        norm_key = re.sub(r"\s+", " ", cleaned_text.strip().lower())
        if norm_key in seen_index:
            merged[seen_index[norm_key]][1].append((src.title, item.citations))
        else:
            seen_index[norm_key] = len(merged)
            merged.append((cleaned_text, [(src.title, item.citations)]))

    bullet_lines: List[str] = []
    cite_num = 1
    for item_text, src_cites in merged:
        body_html = _format_item_html(item_text)
        source_refs: List[str] = []
        for src_title, citations in src_cites:
            links: List[str] = []
            for _, url in citations:
                links.append(f'<a href="{html.escape(url)}">[{cite_num}]</a>')
                cite_num += 1
            if links:
                source_refs.append(f"<i>{html.escape(src_title)}</i> {' '.join(links)}")
        bullet_lines.append(f"• {body_html} — {'; '.join(source_refs)}")
    return header, bullet_lines


def render_digest_messages(
    verified_sources: Sequence[VerifiedSourceDigest],
    *,
    total_public_sources: int,
    window_start_ts: int,
    window_end_ts: int,
    timezone_name: str = "America/Montevideo",
    channel_title: Optional[str] = None,
    dry_run: bool = False,
    max_len: int = TELEGRAM_MAX_POST_LEN,
    group_by_topic: bool = True,
) -> List[str]:
    """
    Собирает готовые Telegram HTML-сообщения.
    При group_by_topic=True (по умолчанию) группирует тезисы по тематическим рубрикам
    (Банки/налоги, Документы/законы, Жильё, Мероприятия, Услуги, Другое) с указанием источника и ссылок.
    Разбиение при превышении max_len выполняется строго по границам блоков (или по границам буллитов).
    Возвращает [] если ни по одному источнику нет валидных тезисов.
    """
    active_sources = [s for s in verified_sources if s.items]
    if not active_sources:
        return []

    header_html = _format_window_header(
        window_start_ts=window_start_ts,
        window_end_ts=window_end_ts,
        timezone_name=timezone_name,
        channel_title=channel_title,
        dry_run=dry_run,
    )

    quiet_count = max(0, int(total_public_sources) - len(active_sources))
    if quiet_count > 0:
        footer_html = (
            f"<i>В выпуске {len(active_sources)} из {total_public_sources} источников "
            f"(в остальных без значимых обновлений).</i>"
        )
    else:
        footer_html = f"<i>Источников в выпуске: {len(active_sources)}.</i>"

    # Готовим атомарные блоки (по рубрикам или по каналам); учитываем длину шапки, чтобы не плодить «пустую» первую часть
    rendered_blocks: List[str] = []
    block_budget = max(400, max_len - len(header_html) - 2)

    raw_sections: List[Tuple[str, List[str]]] = []
    if group_by_topic:
        by_category: Dict[str, List[Tuple[VerifiedSourceDigest, VerifiedItem]]] = {}
        for src in active_sources:
            for item in src.items:
                cat = _normalize_category(item.category, text=item.text)
                by_category.setdefault(cat, []).append((src, item))
        for cat_key, _, _ in DIGEST_CATEGORIES:
            entries = by_category.get(cat_key)
            if entries:
                raw_sections.append(_render_category_block_lines(cat_key, entries))
    else:
        for src in active_sources:
            raw_sections.append(_render_source_block_lines(src))

    for sec_header, bullet_lines in raw_sections:
        full_block = "\n".join([sec_header, *bullet_lines])
        if len(full_block) <= block_budget:
            rendered_blocks.append(full_block)
            continue

        cur_header = sec_header
        cur_lines = [cur_header]
        cur_len = len(cur_header)
        for bullet in bullet_lines:
            addition = len(bullet) + 1
            if len(cur_lines) > 1 and cur_len + addition > block_budget:
                rendered_blocks.append("\n".join(cur_lines))
                cur_header = f"{sec_header} <i>(продолжение)</i>"
                cur_lines = [cur_header, bullet]
                cur_len = len(cur_header) + addition
            else:
                cur_lines.append(bullet)
                cur_len += addition
        if len(cur_lines) > 1:
            rendered_blocks.append("\n".join(cur_lines))

    # Собираем сообщения, не разрывая блоки
    messages: List[str] = []
    current_parts: List[str] = [header_html]
    current_len = len(header_html)

    for block in rendered_blocks:
        sep_len = 2  # "\n\n"
        if len(current_parts) > 1 and current_len + sep_len + len(block) > max_len:
            messages.append("\n\n".join(current_parts))
            current_parts = [block]
            current_len = len(block)
        elif len(current_parts) == 1 and current_len + sep_len + len(block) > max_len:
            # Даже первый блок + шапка чуть больше max_len — отправляем шапку с первым блоком в пределах лимита
            messages.append("\n\n".join(current_parts))
            current_parts = [block]
            current_len = len(block)
        else:
            current_parts.append(block)
            current_len += sep_len + len(block)

    if current_len + 2 + len(footer_html) <= max_len:
        current_parts.append(footer_html)
        messages.append("\n\n".join(current_parts))
    else:
        messages.append("\n\n".join(current_parts))
        messages.append(footer_html)

    # Если вышло несколько частей, добавим аккуратную нумерацию продолжениям
    if len(messages) > 1:
        total_parts = len(messages)
        for idx in range(1, total_parts):
            prefix = f"📰 <i>Продолжение сводки ({idx + 1}/{total_parts})</i>\n\n"
            if len(prefix) + len(messages[idx]) <= max_len:
                messages[idx] = prefix + messages[idx]

    return messages
