from dataclasses import dataclass, field
from datetime import date, datetime, timezone
import html
import logging
import re
from typing import Any, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from src.digest_prep import PreparedSource

logger = logging.getLogger(__name__)

TELEGRAM_MAX_POST_LEN = 3950
MAX_CITATIONS_PER_ITEM = 3
MAX_ITEMS_PER_SOURCE = 4
MAX_ITEM_TEXT_CHARS = 1000

DIGEST_CATEGORIES: Tuple[Tuple[str, str, str], ...] = (
    ("docs_laws", "🛂", "Документы, визы и перелёты"),
    ("finance", "🏦", "Деньги, банки и налоги"),
    ("housing", "🏠", "Жильё и рынок"),
    ("general", "💬", "Жизнь и опыт в Уругвае"),
    ("events", "📅", "Афиша и встречи"),
    ("services", "🛠", "Услуги"),
)
_CATEGORY_META: Dict[str, Tuple[str, str]] = {k: (emoji, title) for k, emoji, title in DIGEST_CATEGORIES}
_CATEGORY_PREFIX_HINTS: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("docs_laws", ("документ", "легализац", "внж", "пмж", "гражданств", "миграц", "закон", "седул", "виз", "паспорт", "перелёт", "перелет", "границ", "консульств", "штраф")),
    ("finance", ("деньг", "денег", "банк", "перевод", "валют", "налог", "крипт", "финанс", "карт", "счёт", "счет", "курс", "dgi", "bps")),
    ("housing", ("жиль", "аренд", "недвижим", "квартир", "дом", "жкх", "ипотек", "рынок", "рынк", "строительств", "участ")),
    ("general", ("жизнь", "опыт", "медицин", "страховк", "транспорт", "безопасност", "школ", "быт", "адаптац")),
    ("events", ("мероприят", "событ", "афиш", "встреч", "концерт", "фестивал", "мастер-класс", "клуб", "турнир", "кружок", "кружк", "спорт")),
    ("services", ("услуг", "мастер", "врач", "юрист", "переводчик", "доставк", "ремонт", "сервис", "обменник", "окази")),
)
_SOURCE_FAMILY_SUFFIX_RE = re.compile(r"(?:_?chats?|_?channel|_?group|_?uy)$", re.IGNORECASE)
_REDUNDANT_CATEGORY_PREFIX_RE = re.compile(
    r"^(?:\*\*\s*)?(?:"
    r"(?:деньги\s*,\s*)?банки(?:\s+и\s+(?:переводы|налоги)|\s*,\s*переводы\s+и\s+налоги|\s+и\s+налоги)?|деньги\s*,\s*банки\s+и\s+налоги|переводы|финансы|налоги"
    r"|документы(?:\s+и\s+законы|\s*,\s*(?:легализация\s+и\s+законы|визы\s+и\s+перел[её]ты))?|легализация(?:\s+и\s+документы)?|законы|миграция"
    r"|жиль[её](?:\s+и\s+(?:недвижимость|рынок))?|недвижимость|аренда"
    r"|(?:предстоящие\s+)?(?:мероприятия|события)|мероприятие|событие|афиша(?:\s+и\s+встречи)?"
    r"|услуги|услуга"
    r"|другое(?:\s+важное)?|жизнь\s+и\s+опыт(?:\s+в\s+уругвае)?"
    r")(?:\s*:\s*\*\*|\s*\*\*\s*:|\s*:)\s*",
    re.IGNORECASE,
)

_TAG_TOKEN_RE = re.compile(r"\bM(\d+)\b", re.IGNORECASE)
_INLINE_TAG_LEAK_RE = re.compile(
    r"[ \t]*(?:\(\s*\[?M\d+\]?(?:\s*,\s*\[?M\d+\]?)*\s*\)|\[\s*M\d+(?:\s*,\s*M\d+)*\s*\])",
    re.IGNORECASE,
)
_LEADING_BULLET_RE = re.compile(r"^\s*(?:[•◦▪▸–—\-*]|\d+[.)])\s+")
_SUB_BULLET_LINE_RE = re.compile(r"^\s*(?:[•◦▪▸–—\-*]|\d+[.)])\s+(.+)$")
_LEADING_BOLD_PREFIX_RE = re.compile(r"^\*\*([^*]{2,90})\*\*[ \t]*(.*)$", re.DOTALL)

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
    text = (raw_text or "").replace("\r\n", "\n").replace("\r", "\n").strip()
    text = _LEADING_BULLET_RE.sub("", text)
    text = _INLINE_TAG_LEAK_RE.sub("", text)

    cleaned_lines: List[str] = []
    for idx, raw_line in enumerate(text.split("\n")):
        line = re.sub(r"[ \t]{2,}", " ", raw_line).strip()
        line = re.sub(r"[ \t]+([.,;:!?])", r"\1", line)
        if not line:
            continue
        if idx > 0:
            sub_m = _SUB_BULLET_LINE_RE.match(line)
            if sub_m:
                body = sub_m.group(1).strip()
                if body:
                    cleaned_lines.append(f"  ◦ {body}")
                continue
        cleaned_lines.append(line)

    text = "\n".join(cleaned_lines).strip()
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
        raw_rest = match.group(2).replace("**", "")
        if raw_rest.startswith("\n"):
            rest_clean = raw_rest.rstrip()
            if rest_clean:
                return f"<b>{prefix}</b>{html.escape(rest_clean)}"
            return f"<b>{prefix}</b>"
        rest = html.escape(raw_rest.strip())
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

    lines: List[str] = []
    if dry_run:
        lines.append("🧪 <b>ТЕСТОВЫЙ ДАЙДЖЕСТ</b> <i>(только в личку, в канал не отправлено)</i>")
        lines.append("")
    lines.append(f"🕒 <b>#Сводка за {html.escape(period_str)}</b>")
    return "\n".join(lines)


@dataclass
class _RenderedBullet:
    body_html: str
    ref_groups: List[Tuple[Optional[str], List[str]]]

    def render(self, start_cite_num: int) -> Tuple[str, int]:
        cite_num = start_cite_num
        if not self.ref_groups:
            return f"• {self.body_html}", cite_num
        named_parts: List[str] = []
        compact_links: List[str] = []
        has_named = False
        for src_title_escaped, urls in self.ref_groups:
            links: List[str] = []
            for url_escaped in urls:
                links.append(f'<a href="{url_escaped}">[{cite_num}]</a>')
                cite_num += 1
            if not links:
                continue
            if src_title_escaped is not None:
                has_named = True
                named_parts.append(f"<i>{src_title_escaped}</i> {' '.join(links)}")
            else:
                compact_links.extend(links)
        if has_named:
            if compact_links:
                named_parts.append(" ".join(compact_links))
            return f"• {self.body_html} — {'; '.join(named_parts)}", cite_num
        if not compact_links:
            return f"• {self.body_html}", cite_num
        return f"• {self.body_html} {' '.join(compact_links)}", cite_num


def _render_source_block_lines(src: VerifiedSourceDigest) -> Tuple[str, List[_RenderedBullet]]:
    icon = "📢" if src.is_channel else "💬"
    count_word = (
        _plural_ru(src.total_new_messages, "пост", "поста", "постов")
        if src.is_channel
        else _plural_ru(src.total_new_messages, "сообщение", "сообщения", "сообщений")
    )
    chan_url = html.escape(f"https://t.me/{src.username}")
    title_safe = html.escape(src.title)
    header = f'{icon} <b><a href="{chan_url}">{title_safe}</a></b> <i>({src.total_new_messages} {count_word})</i>'

    bullets: List[_RenderedBullet] = []
    for item in src.items:
        urls = [html.escape(url) for _, url in item.citations]
        body_html = _format_item_html(item.text)
        bullets.append(_RenderedBullet(body_html=body_html, ref_groups=[(None, urls)] if urls else []))
    return header, bullets


def _strip_redundant_category_prefix(text: str) -> str:
    """Убирает дублирующий заголовок рубрики в начале буллита ('Документы и законы: ...')."""
    if not text:
        return ""
    stripped, prefix_count = _REDUNDANT_CATEGORY_PREFIX_RE.subn("", text, count=1)
    stripped = stripped.strip()
    if prefix_count:
        stripped = _LEADING_BULLET_RE.sub("", stripped)
    if not stripped:
        return text
    if stripped[0].islower():
        stripped = stripped[0].upper() + stripped[1:]
    return stripped


_STOP_WORDS = frozenset(
    {
        "это",
        "как",
        "что",
        "для",
        "при",
        "или",
        "так",
        "уже",
        "ещё",
        "еще",
        "без",
        "под",
        "над",
        "про",
        "все",
        "всё",
        "было",
        "будет",
        "быть",
        "можно",
        "нужно",
        "также",
        "только",
        "после",
        "через",
        "очень",
        "более",
        "менее",
        "чате",
        "чата",
        "канале",
        "участники",
        "обсуждали",
        "сообщили",
        "уругвай",
        "уругвая",
        "уругвае",
        "монтевидео",
    }
)
_WORD_TOKEN_RE = re.compile(r"[a-zа-яё0-9]{3,}", re.IGNORECASE)
_DATE_MONTHS = {
    name: month
    for month, name in enumerate(
        "января февраля марта апреля мая июня июля августа сентября октября ноября декабря".split(),
        start=1,
    )
}
_EXPLICIT_DATE_RE = re.compile(
    r"(?<![\w./:])(?:"
    r"(?P<iso>\d{4}-\d{2}-\d{2})"
    r"|(?P<day>\d{1,2})(?:"
    r"(?P<sep>[./])(?P<month>\d{1,2})(?:(?P=sep)(?P<numeric_year>\d{4}))?"
    rf"|\s+(?P<name>{'|'.join(_DATE_MONTHS)})(?:\s+(?P<named_year>\d{{4}}))?"
    r"))(?![\w/]|\.\d)",
    re.IGNORECASE,
)
_EXPLICIT_TIME_RE = re.compile(r"(?<![\w:])([01]?\d|2[0-3]):([0-5]\d)(?![\w:])")


def _explicit_dates(text: str) -> set[tuple[int | None, int, int]]:
    dates = set()
    for match in _EXPLICIT_DATE_RE.finditer(text):
        try:
            if match["iso"]:
                parsed = date.fromisoformat(match["iso"])
                year = parsed.year
            else:
                raw_year = match["numeric_year"] or match["named_year"]
                year = int(raw_year) if raw_year else None
                month = int(match["month"]) if match["month"] else _DATE_MONTHS[match["name"].lower()]
                parsed = date(year if year is not None else 2000, month, int(match["day"]))
        except ValueError:
            continue
        dates.add((year, parsed.month, parsed.day))
    return dates


def _significant_tokens(text: str) -> set[str]:
    return {
        tok
        for tok in _WORD_TOKEN_RE.findall((text or "").lower())
        if tok not in _STOP_WORDS
    }


def _items_lexically_similar(text_a: str, text_b: str) -> bool:
    """Консервативный локальный фоллбэк похожести на случай отсутствия LLM-кластеров."""
    ta = _significant_tokens(text_a)
    tb = _significant_tokens(text_b)
    if len(ta) < 4 or len(tb) < 4:
        return False
    inter = ta & tb
    if len(inter) < 4:
        return False
    dates_a, dates_b = _explicit_dates(text_a), _explicit_dates(text_b)
    if dates_a and dates_b and dates_a != dates_b:
        return False
    times_a, times_b = (
        {(int(hour), int(minute)) for hour, minute in _EXPLICIT_TIME_RE.findall(text)}
        for text in (text_a, text_b)
    )
    if times_a and times_b and times_a != times_b:
        return False
    jaccard = len(inter) / len(ta | tb)
    overlap = len(inter) / min(len(ta), len(tb))
    return jaccard >= 0.48 or overlap >= 0.68


def _iter_ordered_category_items(
    verified_sources: Sequence[VerifiedSourceDigest],
) -> List[Tuple[str, VerifiedSourceDigest, VerifiedItem]]:
    """Возвращает упорядоченный список (category, src, item) для детерминированной индексации I1..IN."""
    by_category: Dict[str, List[Tuple[VerifiedSourceDigest, VerifiedItem]]] = {}
    for src in verified_sources:
        if not src.items:
            continue
        for item in src.items:
            cat = _normalize_category(item.category, text=item.text)
            by_category.setdefault(cat, []).append((src, item))

    ordered_all: List[Tuple[str, VerifiedSourceDigest, VerifiedItem]] = []
    for cat_key, _, _ in DIGEST_CATEGORIES:
        entries = by_category.get(cat_key)
        if not entries:
            continue
        entries_sorted = sorted(
            entries,
            key=lambda pair: (
                _source_family_key(pair[0].username),
                0 if pair[0].is_channel else 1,
                pair[0].username,
            ),
        )
        for src, item in entries_sorted:
            ordered_all.append((cat_key, src, item))
    return ordered_all


def build_dedup_prompt_items(
    verified_sources: Sequence[VerifiedSourceDigest],
) -> List[Dict[str, Any]]:
    """Формирует компактный список верифицированных тезисов I1..IN для второго прохода склейки."""
    ordered = _iter_ordered_category_items(verified_sources)
    result: List[Dict[str, Any]] = []
    for idx, (cat_key, src, item) in enumerate(ordered, start=1):
        cleaned = _strip_redundant_category_prefix(item.text)
        result.append(
            {
                "id": f"I{idx}",
                "category": cat_key,
                "source_key": src.username,
                "source_title": src.title,
                "text": cleaned,
            }
        )
    return result


def _merge_source_citations(
    src_entries: Sequence[Tuple[VerifiedSourceDigest, List[Tuple[int, str]]]],
) -> List[Tuple[str, List[Tuple[int, str]]]]:
    """Группирует ссылки по источникам без дублирования названий и message_id."""
    by_user: Dict[str, Tuple[str, List[Tuple[int, str]], set[int]]] = {}
    order: List[str] = []
    for src, cits in src_entries:
        if src.username not in by_user:
            by_user[src.username] = (src.title, [], set())
            order.append(src.username)
        _, cit_list, seen_ids = by_user[src.username]
        for mid, url in cits:
            if mid not in seen_ids:
                seen_ids.add(mid)
                cit_list.append((mid, url))
    return [(by_user[u][0], by_user[u][1]) for u in order if by_user[u][1]]


def _cap_source_citations(
    src_cites: Sequence[Tuple[str, List[Tuple[int, str]]]],
    max_links: int = MAX_CITATIONS_PER_ITEM,
) -> List[Tuple[str, List[Tuple[int, str]]]]:
    """Ограничивает общее число ссылок на один буллит, равномерно сохраняя разные источники."""
    total_links = sum(len(cits) for _, cits in src_cites)
    if total_links <= max_links or max_links <= 0:
        return list(src_cites)

    selected: List[List[Tuple[int, str]]] = [[] for _ in src_cites]
    remaining = max_links
    round_idx = 0
    while remaining > 0:
        progressed = False
        for src_idx, (_, cits) in enumerate(src_cites):
            if round_idx < len(cits):
                selected[src_idx].append(cits[round_idx])
                remaining -= 1
                progressed = True
                if remaining <= 0:
                    break
        if not progressed:
            break
        round_idx += 1

    return [(src_cites[idx][0], cits) for idx, cits in enumerate(selected) if cits]


def _normalize_dedup_text(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").strip().lower())


def _format_merged_groups_to_bullets(
    merged_groups: Sequence[Tuple[str, List[Tuple[VerifiedSourceDigest, List[Tuple[int, str]]]]]],
    *,
    show_source_names: bool = False,
) -> List[_RenderedBullet]:
    bullets: List[_RenderedBullet] = []
    for item_text, raw_src_cites in merged_groups:
        src_cites = _cap_source_citations(_merge_source_citations(raw_src_cites))
        body_html = _format_item_html(item_text)
        ref_groups: List[Tuple[Optional[str], List[str]]] = []
        if show_source_names:
            for src_title, citations in src_cites:
                urls = [html.escape(url) for _, url in citations]
                if urls:
                    ref_groups.append((html.escape(src_title), urls))
        else:
            urls = [html.escape(url) for _, citations in src_cites for _, url in citations]
            if urls:
                ref_groups.append((None, urls))
        bullets.append(_RenderedBullet(body_html=body_html, ref_groups=ref_groups))
    return bullets


def _render_category_block_lines(
    category_key: str,
    entries: Sequence[Tuple[VerifiedSourceDigest, VerifiedItem]],
    *,
    dedup_clusters: Optional[Sequence[Dict[str, Any]]] = None,
    id_by_item_obj: Optional[Dict[int, str]] = None,
    show_source_names: bool = False,
) -> Tuple[str, List[_RenderedBullet]]:
    emoji, cat_title = _CATEGORY_META.get(category_key, ("💬", "Жизнь и опыт в Уругвае"))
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

    id_to_pair: Dict[str, Tuple[VerifiedSourceDigest, VerifiedItem]] = {}
    if id_by_item_obj is not None:
        for src, item in ordered:
            iid = id_by_item_obj.get(id(item))
            if iid:
                id_to_pair[iid] = (src, item)

    # 1. Применяем LLM-кластеры дублей/сжатия и список drop_ids (если переданы), проверяя валидность ID внутри этой рубрики
    merged_groups: List[Tuple[str, List[Tuple[VerifiedSourceDigest, List[Tuple[int, str]]]]]] = []
    consumed_ids: set[int] = set()
    dropped_item_objs: set[int] = set()

    if dedup_clusters and id_to_pair:
        for cluster in dedup_clusters:
            if not isinstance(cluster, dict):
                continue
            raw_ids = cluster.get("item_ids")
            if not isinstance(raw_ids, list):
                continue
            if cluster.get("drop"):
                for raw_id in raw_ids:
                    iid = str(raw_id or "").strip().upper()
                    pair = id_to_pair.get(iid)
                    if pair is not None:
                        dropped_item_objs.add(id(pair[1]))
                continue

            picked: List[Tuple[VerifiedSourceDigest, VerifiedItem]] = []
            picked_objs: set[int] = set()
            for raw_id in raw_ids:
                iid = str(raw_id or "").strip().upper()
                pair = id_to_pair.get(iid)
                if (
                    pair is None
                    or id(pair[1]) in consumed_ids
                    or id(pair[1]) in dropped_item_objs
                    or id(pair[1]) in picked_objs
                ):
                    continue
                picked_objs.add(id(pair[1]))
                picked.append(pair)
            if not picked:
                continue
            raw_merged = _clean_item_text(str(cluster.get("merged_text") or ""))
            merged_text = _strip_redundant_category_prefix(raw_merged)
            if len(picked) == 1:
                if not merged_text:
                    continue
                consumed_ids.add(id(picked[0][1]))
                merged_groups.append(
                    (merged_text, [(picked[0][0], list(picked[0][1].citations))])
                )
                continue
            for _, it in picked:
                consumed_ids.add(id(it))
            if not merged_text:
                merged_text = max(
                    (_strip_redundant_category_prefix(it.text) for _, it in picked),
                    key=len,
                )
            merged_groups.append(
                (merged_text, [(s, list(it.citations)) for s, it in picked])
            )

        consumed_ids.update(dropped_item_objs)

    # 2. Все оставшиеся пункты доклеиваем точным/лексическим фоллбэком (если это дубль с другим источником)
    for src, item in ordered:
        if id(item) in consumed_ids:
            continue
        cleaned_text = _strip_redundant_category_prefix(item.text)
        norm_key = _normalize_dedup_text(cleaned_text)
        matched_idx: Optional[int] = None
        for idx, (existing_text, existing_srcs) in enumerate(merged_groups):
            existing_norm = _normalize_dedup_text(existing_text)
            if norm_key == existing_norm:
                matched_idx = idx
                break
            if any(s.username != src.username for s, _ in existing_srcs) and _items_lexically_similar(
                cleaned_text, existing_text
            ):
                matched_idx = idx
                break
        if matched_idx is not None:
            ex_text, ex_srcs = merged_groups[matched_idx]
            best_text = ex_text if len(ex_text) >= len(cleaned_text) else cleaned_text
            ex_srcs.append((src, list(item.citations)))
            merged_groups[matched_idx] = (best_text, ex_srcs)
        else:
            merged_groups.append((cleaned_text, [(src, list(item.citations))]))

    bullets = _format_merged_groups_to_bullets(
        merged_groups,
        show_source_names=show_source_names,
    )
    return header, bullets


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
    max_messages: Optional[int] = None,
    group_by_topic: bool = True,
    dedup_clusters: Optional[Sequence[Dict[str, Any]]] = None,
    show_source_names: bool = False,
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

    # Готовим атомарные блоки (по рубрикам или по каналам); учитываем длину шапки, чтобы не плодить «пустую» первую часть
    block_budget = max(400, max_len - len(header_html) - 2)

    raw_sections: List[Tuple[str, List[_RenderedBullet]]] = []
    section_cats: List[str] = []
    if group_by_topic:
        ordered_all = _iter_ordered_category_items(active_sources)
        id_to_entry: Dict[str, Tuple[str, VerifiedSourceDigest, VerifiedItem]] = {
            f"I{idx}": (cat, src, it) for idx, (cat, src, it) in enumerate(ordered_all, start=1)
        }
        by_category: Dict[str, List[Tuple[VerifiedSourceDigest, VerifiedItem]]] = {}
        for cat, src, item in ordered_all:
            by_category.setdefault(cat, []).append((src, item))

        def _build_topic_sections(clusters_seq: Optional[Sequence[Dict[str, Any]]]) -> None:
            raw_sections.clear()
            section_cats.clear()
            cat_order = [cat_key for cat_key, _, _ in DIGEST_CATEGORIES]
            merged_groups_by_cat: Dict[
                str, List[Tuple[str, List[Tuple[VerifiedSourceDigest, List[Tuple[int, str]]]]]]
            ] = {cat_key: [] for cat_key in cat_order}
            consumed_ids: set[int] = set()
            dropped_item_objs: set[int] = set()
            global_norm_index: Dict[str, Tuple[str, int]] = {}

            def _append_or_merge_norm(
                target_cat: str,
                text: str,
                cites: List[Tuple[VerifiedSourceDigest, List[Tuple[int, str]]]],
            ) -> None:
                norm_key = _normalize_dedup_text(text)
                existing = global_norm_index.get(norm_key)
                if existing is not None:
                    ex_cat, ex_idx = existing
                    ex_text, ex_srcs = merged_groups_by_cat[ex_cat][ex_idx]
                    best_text = ex_text if len(ex_text) >= len(text) else text
                    ex_srcs.extend(cites)
                    merged_groups_by_cat[ex_cat][ex_idx] = (best_text, ex_srcs)
                    best_norm = _normalize_dedup_text(best_text)
                    if best_norm not in global_norm_index:
                        global_norm_index[best_norm] = (ex_cat, ex_idx)
                else:
                    merged_groups_by_cat[target_cat].append((text, list(cites)))
                    global_norm_index[norm_key] = (
                        target_cat,
                        len(merged_groups_by_cat[target_cat]) - 1,
                    )

            # 1. Применяем LLM-кластеры дублей/сжатия и список drop_ids глобально (включая кросс-рубричные дубли)
            if clusters_seq and id_to_entry:
                for cluster in clusters_seq:
                    if not isinstance(cluster, dict):
                        continue
                    raw_ids = cluster.get("item_ids")
                    if not isinstance(raw_ids, list):
                        continue
                    if cluster.get("drop"):
                        for raw_id in raw_ids:
                            iid = str(raw_id or "").strip().upper()
                            entry = id_to_entry.get(iid)
                            if entry is not None:
                                dropped_item_objs.add(id(entry[2]))
                        continue

                    picked: List[Tuple[str, VerifiedSourceDigest, VerifiedItem]] = []
                    picked_objs: set[int] = set()
                    for raw_id in raw_ids:
                        iid = str(raw_id or "").strip().upper()
                        entry = id_to_entry.get(iid)
                        if entry is None:
                            continue
                        item_obj_id = id(entry[2])
                        if (
                            item_obj_id in consumed_ids
                            or item_obj_id in dropped_item_objs
                            or item_obj_id in picked_objs
                        ):
                            continue
                        picked_objs.add(item_obj_id)
                        picked.append(entry)
                    if not picked:
                        continue

                    raw_merged = _clean_item_text(str(cluster.get("merged_text") or ""))
                    merged_text = _strip_redundant_category_prefix(raw_merged)
                    if len(picked) == 1:
                        if not merged_text:
                            continue
                        consumed_ids.add(id(picked[0][2]))
                        target_cat = picked[0][0]
                        raw_cites = [(picked[0][1], list(picked[0][2].citations))]
                    else:
                        for _, _, it in picked:
                            consumed_ids.add(id(it))
                        if not merged_text:
                            merged_text = max(
                                (_strip_redundant_category_prefix(it.text) for _, _, it in picked),
                                key=len,
                            )
                        raw_cat = str(cluster.get("category") or "").strip().lower()
                        target_cat = raw_cat if raw_cat in _CATEGORY_META else picked[0][0]
                        raw_cites = [(s, list(it.citations)) for _, s, it in picked]

                    _append_or_merge_norm(target_cat, merged_text, raw_cites)

                consumed_ids.update(dropped_item_objs)

            # 2. Все оставшиеся пункты доклеиваем точным (глобально) и лексическим (в т.ч. кросс-рубричным) фоллбэком
            for cat_key in cat_order:
                entries = by_category.get(cat_key)
                if not entries:
                    continue
                for src, item in entries:
                    if id(item) in consumed_ids:
                        continue
                    cleaned_text = _strip_redundant_category_prefix(item.text)
                    norm_key = _normalize_dedup_text(cleaned_text)
                    existing = global_norm_index.get(norm_key)
                    if existing is not None:
                        ex_cat, ex_idx = existing
                        ex_text, ex_srcs = merged_groups_by_cat[ex_cat][ex_idx]
                        best_text = ex_text if len(ex_text) >= len(cleaned_text) else cleaned_text
                        ex_srcs.append((src, list(item.citations)))
                        merged_groups_by_cat[ex_cat][ex_idx] = (best_text, ex_srcs)
                        best_norm = _normalize_dedup_text(best_text)
                        if best_norm not in global_norm_index:
                            global_norm_index[best_norm] = (ex_cat, ex_idx)
                        continue

                    matched_target: Optional[Tuple[str, int]] = None
                    search_cats = [cat_key] + [c for c in cat_order if c != cat_key]
                    for search_cat in search_cats:
                        for idx, (existing_text, existing_srcs) in enumerate(merged_groups_by_cat[search_cat]):
                            if any(s.username != src.username for s, _ in existing_srcs) and _items_lexically_similar(
                                cleaned_text, existing_text
                            ):
                                matched_target = (search_cat, idx)
                                break
                        if matched_target is not None:
                            break

                    if matched_target is not None:
                        ex_cat, ex_idx = matched_target
                        ex_text, ex_srcs = merged_groups_by_cat[ex_cat][ex_idx]
                        best_text = ex_text if len(ex_text) >= len(cleaned_text) else cleaned_text
                        ex_srcs.append((src, list(item.citations)))
                        merged_groups_by_cat[ex_cat][ex_idx] = (best_text, ex_srcs)
                        best_norm = _normalize_dedup_text(best_text)
                        if best_norm not in global_norm_index:
                            global_norm_index[best_norm] = (ex_cat, ex_idx)
                    else:
                        merged_groups_by_cat[cat_key].append((cleaned_text, [(src, list(item.citations))]))
                        global_norm_index[norm_key] = (cat_key, len(merged_groups_by_cat[cat_key]) - 1)

            for cat_key, emoji, cat_title in DIGEST_CATEGORIES:
                groups = merged_groups_by_cat.get(cat_key)
                if groups:
                    sec_hdr = f"{emoji} <b>{html.escape(cat_title)}</b>"
                    sec_bullets = _format_merged_groups_to_bullets(
                        groups,
                        show_source_names=show_source_names,
                    )
                    if sec_bullets:
                        raw_sections.append((sec_hdr, sec_bullets))
                        section_cats.append(cat_key)

        _build_topic_sections(dedup_clusters)
        total_bullets = sum(len(bullets) for _, bullets in raw_sections)
        if (
            total_bullets < 4
            and dedup_clusters
            and any(isinstance(c, dict) and c.get("drop") for c in dedup_clusters)
        ):
            safe_clusters = [
                c for c in dedup_clusters if not (isinstance(c, dict) and c.get("drop"))
            ]
            saved_sections = list(raw_sections)
            saved_cats = list(section_cats)
            _build_topic_sections(safe_clusters)
            post_merge_bullets = sum(len(bullets) for _, bullets in raw_sections)
            min_expected = max(2, min(4, post_merge_bullets // 4)) if post_merge_bullets >= 6 else 1
            if total_bullets < min_expected:
                logger.warning(
                    "Переагрессивный drop_ids оставил %d из %d пунктов после склейки; "
                    "игнорируем drop_ids и сохраняем склейки.",
                    total_bullets,
                    post_merge_bullets,
                )
            else:
                raw_sections[:] = saved_sections
                section_cats[:] = saved_cats
    else:
        for src in active_sources:
            sec_hdr, sec_bullets = _render_source_block_lines(src)
            if sec_bullets:
                raw_sections.append((sec_hdr, list(sec_bullets)))
                section_cats.append("")

    if not raw_sections:
        return []

    def _pack_sections_to_messages(sections: Sequence[Tuple[str, List[_RenderedBullet]]]) -> List[str]:
        # Верхняя оценка длины каждого буллита при сквозной нумерации 1..N (при перенумерации с 1 в сообщении длина <=)
        est_cite = 1
        chunked_blocks: List[Tuple[str, List[_RenderedBullet], int]] = []
        for sec_header, bullets in sections:
            if not bullets:
                continue
            bullet_lens: List[int] = []
            for b in bullets:
                rendered_b, est_cite = b.render(est_cite)
                bullet_lens.append(len(rendered_b))

            full_len = len(sec_header) + sum(1 + bl for bl in bullet_lens)
            if full_len <= block_budget:
                chunked_blocks.append((sec_header, list(bullets), full_len))
                continue

            cur_header = sec_header
            cur_bullets: List[_RenderedBullet] = []
            cur_len = len(cur_header)
            for b, b_len in zip(bullets, bullet_lens):
                addition = b_len + 1
                if cur_bullets and cur_len + addition > block_budget:
                    chunked_blocks.append((cur_header, cur_bullets, cur_len))
                    cur_header = f"{sec_header} <i>(продолжение)</i>"
                    cur_bullets = [b]
                    cur_len = len(cur_header) + addition
                else:
                    cur_bullets.append(b)
                    cur_len += addition
            if cur_bullets:
                chunked_blocks.append((cur_header, cur_bullets, cur_len))

        packed_groups: List[List[Tuple[str, List[_RenderedBullet]]]] = []
        current_parts: List[Tuple[str, List[_RenderedBullet]]] = [(header_html, [])]
        current_len = len(header_html)

        for blk_hdr, blk_bullets, blk_len in chunked_blocks:
            sep_len = 2  # "\n\n"
            if len(current_parts) > 1 and current_len + sep_len + blk_len > max_len:
                packed_groups.append(current_parts)
                current_parts = [(blk_hdr, blk_bullets)]
                current_len = blk_len
            elif len(current_parts) == 1 and current_len + sep_len + blk_len > max_len:
                packed_groups.append(current_parts)
                current_parts = [(blk_hdr, blk_bullets)]
                current_len = blk_len
            else:
                current_parts.append((blk_hdr, blk_bullets))
                current_len += sep_len + blk_len

        if current_parts:
            packed_groups.append(current_parts)

        # Сквозная нумерация ссылок [1], [2], ... на всё сообщение целиком
        packed: List[str] = []
        for group in packed_groups:
            msg_cite = 1
            rendered_parts: List[str] = []
            for blk_hdr, blk_bullets in group:
                if not blk_bullets:
                    rendered_parts.append(blk_hdr)
                    continue
                lines = [blk_hdr]
                for b in blk_bullets:
                    line, msg_cite = b.render(msg_cite)
                    lines.append(line)
                rendered_parts.append("\n".join(lines))
            packed.append("\n\n".join(rendered_parts))
        return packed

    messages = _pack_sections_to_messages(raw_sections)

    if max_messages is not None and int(max_messages) >= 1:
        target_max_msg = int(max_messages)
        # Если после LLM-склейки (или при её пропуске) объём всё ещё превышает max_messages,
        # равномерно сокращаем лишние пункты в самых длинных рубриках, сохраняя все рубрики в выпуске.
        def _pick_trim_idx() -> int:
            # Приоритет урезания: сначала general (до 1, затем до 0), затем прочие не-events, и только в конце events.
            tiers = (
                (lambda c: c == "general", 1),
                (lambda c: c not in ("general", "events"), 1),
                (lambda c: c == "general", 0),
                (lambda c: c not in ("general", "events"), 0),
                (lambda c: c == "events", 1),
                (lambda c: c == "events", 0),
            )
            for cat_pred, min_keep in tiers:
                best_idx = -1
                best_len = min_keep
                for idx, (_, bullets) in enumerate(raw_sections):
                    if cat_pred(section_cats[idx]) and len(bullets) > best_len:
                        best_len = len(bullets)
                        best_idx = idx
                if best_idx >= 0:
                    return best_idx
            return -1

        while len(messages) > target_max_msg:
            longest_idx = _pick_trim_idx()
            if longest_idx < 0:
                break
            raw_sections[longest_idx][1].pop()
            messages = _pack_sections_to_messages(raw_sections)

        if len(messages) > target_max_msg:
            messages = messages[:target_max_msg]

    # Если вышло несколько частей, добавим аккуратную нумерацию продолжениям
    if len(messages) > 1:
        total_parts = len(messages)
        for idx in range(1, total_parts):
            prefix = f"📰 <i>Продолжение сводки ({idx + 1}/{total_parts})</i>\n\n"
            if len(prefix) + len(messages[idx]) <= max_len:
                messages[idx] = prefix + messages[idx]

    return messages
