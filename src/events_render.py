from dataclasses import dataclass
from datetime import date, datetime
import html
import re
from typing import Any, Dict, List, Sequence, Set, Tuple

TELEGRAM_MAX_EVENTS_POST_LEN = 3950
MAX_SUB_LINKS_PER_CARD = 5

EVENT_TOPICS: Tuple[Tuple[str, str, str], ...] = (
    ("music_party", "🎵", "Музыка и вечеринки"),
    ("culture_theater", "🎭", "Культура и театр"),
    ("cinema_art", "🎬", "Кино и выставки"),
    ("city_festivals", "🚶", "Городские прогулки и фестивали"),
    ("sports", "⚽", "Спорт"),
)
_TOPIC_ORDER = tuple(k for k, _, _ in EVENT_TOPICS)
_TOPIC_META: Dict[str, Tuple[str, str]] = {k: (emoji, title) for k, emoji, title in EVENT_TOPICS}

_EVENT_ID_RE = re.compile(r"\bE(\d+)\b", re.IGNORECASE)
_INLINE_EVENT_TAG_LEAK_RE = re.compile(
    r"[ \t]*(?:\(\s*\[?E\d+\]?(?:\s*,\s*\[?E\d+\]?)*\s*\)|\[\s*E\d+(?:\s*,\s*E\d+)*\s*\])",
    re.IGNORECASE,
)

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

_RU_MONTHS_GENITIVE = {
    1: "января",
    2: "февраля",
    3: "марта",
    4: "апреля",
    5: "мая",
    6: "июня",
    7: "июля",
    8: "августа",
    9: "сентября",
    10: "октября",
    11: "ноября",
    12: "декабря",
}


@dataclass
class VerifiedEventCard:
    topic: str
    title: str
    date_label: str
    venue: str
    summary: str
    primary_url: str
    sub_links: List[Tuple[str, str]]
    sort_dt: datetime
    event_ids: List[str]


def _clean_text(raw: Any) -> str:
    text = str(raw or "").replace("\r\n", "\n").replace("\r", "\n").strip()
    text = _INLINE_EVENT_TAG_LEAK_RE.sub("", text)
    text = text.replace("**", "")
    text = re.sub(r"[ \t]{2,}", " ", text)
    text = re.sub(r"\n{2,}", " ", text)
    return text.strip()


def _sanitize_url(raw: Any) -> str:
    url = str(raw or "").strip()
    if url.startswith(("http://", "https://")):
        return url
    return ""


def _event_primary_url(ev: Any) -> str:
    primary = _sanitize_url(getattr(ev, "primary_link", ""))
    if primary:
        return primary
    ev_link = _sanitize_url(getattr(ev, "event_link", ""))
    if ev_link:
        return ev_link
    return _sanitize_url(getattr(ev, "buy_tickets", ""))


def _format_day_short(dt: datetime) -> str:
    mon = _RU_MONTHS_SHORT.get(dt.month, str(dt.month))
    return f"{dt.day} {mon}"


def verify_events_groups(
    raw_groups: Sequence[Dict[str, Any]],
    batch: Any,
) -> Tuple[Dict[str, List[VerifiedEventCard]], int]:
    """
    Жёстко верифицирует карточки афиши по batch.index_map:
    - Отбрасывает пункты без валидных event_ids (возвращает dropped_count).
    - Очищает утекшие теги [E1] и markdown **.
    - Подставляет проверенные URL (primary_link и sub_links для многодневных серий).
    - Дедуплицирует карточки по набору event_ids и нормализованному заголовку.
    - Сортирует карточки внутри каждой рубрики хронологически по (sort_dt, title).
    """
    index_map: Dict[str, Any] = getattr(batch, "index_map", None) or {}
    verified_by_topic: Dict[str, List[VerifiedEventCard]] = {k: [] for k in _TOPIC_ORDER}
    dropped_count = 0
    seen_id_sets: Set[frozenset] = set()
    seen_titles: Set[str] = set()

    for group in raw_groups or ():
        if not isinstance(group, dict):
            continue
        raw_topic = str(group.get("topic") or "").strip()
        topic = raw_topic if raw_topic in _TOPIC_META else "city_festivals"
        raw_items = group.get("items")
        if not isinstance(raw_items, list):
            continue

        for item in raw_items:
            if not isinstance(item, dict):
                continue

            raw_ids = item.get("event_ids")
            if isinstance(raw_ids, str):
                raw_ids_list: List[Any] = [raw_ids]
            elif isinstance(raw_ids, list):
                raw_ids_list = raw_ids
            else:
                raw_ids_list = []

            matched_pairs: List[Tuple[str, Any]] = []
            seen_local_ids: Set[str] = set()
            for entry in raw_ids_list:
                for m in _EVENT_ID_RE.finditer(str(entry or "")):
                    canonical = f"E{int(m.group(1))}"
                    if canonical in seen_local_ids:
                        continue
                    ev = index_map.get(canonical)
                    if ev is not None:
                        seen_local_ids.add(canonical)
                        matched_pairs.append((canonical, ev))

            if not matched_pairs:
                dropped_count += 1
                continue

            title = _clean_text(item.get("title"))
            if not title:
                dropped_count += 1
                continue

            date_label = _clean_text(item.get("date_label"))
            venue = _clean_text(item.get("venue"))
            summary = _clean_text(item.get("summary"))

            ids_key = frozenset(eid for eid, _ in matched_pairs)
            norm_title = re.sub(r"\s+", " ", title.lower()).strip()
            if ids_key in seen_id_sets or (norm_title and norm_title in seen_titles):
                continue
            seen_id_sets.add(ids_key)
            if norm_title:
                seen_titles.add(norm_title)

            first_ev = matched_pairs[0][1]
            primary_url = _event_primary_url(first_ev)
            if not primary_url:
                for _, ev in matched_pairs[1:]:
                    cand = _event_primary_url(ev)
                    if cand:
                        primary_url = cand
                        break

            # Для многодневных серий собираем до 5 уникальных ссылок по дням
            distinct_sub_links: List[Tuple[str, str]] = []
            seen_urls: Set[str] = set()
            for _, ev in matched_pairs:
                u = _event_primary_url(ev)
                if not u or u in seen_urls:
                    continue
                seen_urls.add(u)
                dt_val = getattr(ev, "start_local", None)
                day_lbl = _format_day_short(dt_val) if isinstance(dt_val, datetime) else "ссылка"
                distinct_sub_links.append((day_lbl, u))
                if len(distinct_sub_links) >= MAX_SUB_LINKS_PER_CARD:
                    break
            sub_links = distinct_sub_links if len(distinct_sub_links) >= 2 else []

            start_dts = [
                ev.start_local
                for _, ev in matched_pairs
                if isinstance(getattr(ev, "start_local", None), datetime)
            ]
            sort_dt = min(start_dts) if start_dts else datetime.min

            verified_by_topic[topic].append(
                VerifiedEventCard(
                    topic=topic,
                    title=title,
                    date_label=date_label,
                    venue=venue,
                    summary=summary,
                    primary_url=primary_url,
                    sub_links=sub_links,
                    sort_dt=sort_dt,
                    event_ids=[eid for eid, _ in matched_pairs],
                )
            )

    for topic in _TOPIC_ORDER:
        verified_by_topic[topic].sort(key=lambda c: (c.sort_dt, c.title.lower()))

    return verified_by_topic, dropped_count


def _format_holiday_date_span(h: Any) -> str:
    d_start = getattr(h, "date_local", None)
    if not isinstance(d_start, date):
        return ""
    d_end = getattr(h, "end_date_local", None)
    start_mon = _RU_MONTHS_GENITIVE.get(d_start.month, str(d_start.month))
    if isinstance(d_end, date) and d_end > d_start:
        end_mon = _RU_MONTHS_GENITIVE.get(d_end.month, str(d_end.month))
        if d_start.month == d_end.month:
            return f"{d_start.day}–{d_end.day} {end_mon}"
        return f"{d_start.day} {start_mon} – {d_end.day} {end_mon}"
    return f"{d_start.day} {start_mon}"


def format_holiday_banner_html(holidays: Sequence[Any]) -> str:
    """Форматирует HTML-баннер государственных праздников Уругвая для шапки афиши."""
    if not holidays:
        return ""
    entries: List[str] = []
    for h in holidays:
        raw_name = str(getattr(h, "name_ru", "") or getattr(h, "name_es", "")).strip()
        if not raw_name:
            continue
        name_esc = html.escape(raw_name)
        span = _format_holiday_date_span(h)
        part = f"<b>{name_esc}</b> ({html.escape(span)})" if span else f"<b>{name_esc}</b>"
        if getattr(h, "is_long_weekend", False):
            part += " — длинные выходные"
        entries.append(part)
    if not entries:
        return ""
    return f"🇺🇾 <i>На этой неделе: {'; '.join(entries)}.</i>"


def _render_card_html(card: VerifiedEventCard) -> str:
    title_esc = html.escape(card.title)
    if card.primary_url:
        title_line = f'<b><a href="{html.escape(card.primary_url, quote=True)}">{title_esc}</a></b>'
    else:
        title_line = f"<b>{title_esc}</b>"

    date_esc = html.escape(card.date_label)
    venue_esc = html.escape(card.venue)
    if date_esc and venue_esc:
        meta_line = f"📅 {date_esc} · 📍 <i>{venue_esc}</i>"
    elif date_esc:
        meta_line = f"📅 {date_esc}"
    elif venue_esc:
        meta_line = f"📍 <i>{venue_esc}</i>"
    else:
        meta_line = ""

    summary_esc = html.escape(card.summary)
    if len(card.sub_links) >= 2:
        links_html = " · ".join(
            f'<a href="{html.escape(url, quote=True)}">{html.escape(lbl)}</a>'
            for lbl, url in card.sub_links
        )
        summary_line = f"{summary_esc} ({links_html})" if summary_esc else f"({links_html})"
    else:
        summary_line = summary_esc

    lines = [line for line in (title_line, meta_line, summary_line) if line]
    return "\n".join(lines)


def render_events_messages(
    verified_by_topic: Dict[str, List[VerifiedEventCard]],
    *,
    window_start_local: date,
    window_end_local: date,
    holidays: Sequence[Any] = (),
    dry_run: bool = False,
    max_len: int = TELEGRAM_MAX_EVENTS_POST_LEN,
    max_messages: int = 1,
) -> List[str]:
    """
    Собирает готовые Telegram HTML-сообщения с афишей (Вариант B).
    Строго соблюдает лимит max_len, не разрывает карточки и при необходимости
    равномерно урезает длинные рубрики под max_messages.
    """
    active_topics: List[Tuple[str, str, List[str]]] = []
    for topic_id, emoji, topic_title in EVENT_TOPICS:
        cards = verified_by_topic.get(topic_id) or []
        if not cards:
            continue
        sec_hdr = f"{emoji} <b>{html.escape(topic_title)}</b>"
        rendered_cards = [_render_card_html(c) for c in cards]
        active_topics.append((topic_id, sec_hdr, rendered_cards))

    if not active_topics:
        return []

    header_parts: List[str] = []
    if dry_run:
        header_parts.append(
            "🧪 <b>ТЕСТОВЫЙ АНОНС МЕРОПРИЯТИЙ</b> <i>(только в личку, в канал не отправлено)</i>"
        )
    header_parts.append(
        f"🎭 <b>Предстоящие культурные события ({window_start_local:%d.%m} – {window_end_local:%d.%m})</b>"
    )
    holiday_banner = format_holiday_banner_html(holidays)
    if holiday_banner:
        header_parts.append(holiday_banner)
    header_html = "\n\n".join(header_parts)

    block_budget = max(400, max_len - len(header_html) - 2)

    def _pack(topics_state: Sequence[Tuple[str, str, List[str]]]) -> List[str]:
        chunked_blocks: List[str] = []
        for _, sec_hdr, cards_html in topics_state:
            if not cards_html:
                continue
            full_block = "\n\n".join([sec_hdr] + cards_html)
            if len(full_block) <= block_budget:
                chunked_blocks.append(full_block)
                continue

            cur_hdr = sec_hdr
            cur_cards: List[str] = []
            cur_len = len(cur_hdr)
            for card_html in cards_html:
                addition = 2 + len(card_html)
                if cur_cards and cur_len + addition > block_budget:
                    chunked_blocks.append("\n\n".join([cur_hdr] + cur_cards))
                    cur_hdr = f"{sec_hdr} <i>(продолжение)</i>"
                    cur_cards = [card_html]
                    cur_len = len(cur_hdr) + 2 + len(card_html)
                else:
                    cur_cards.append(card_html)
                    cur_len += addition
            if cur_cards:
                chunked_blocks.append("\n\n".join([cur_hdr] + cur_cards))

        if not chunked_blocks:
            return []

        packed_messages: List[str] = []
        cur_parts: List[str] = [header_html]
        cur_msg_len = len(header_html)

        for block in chunked_blocks:
            sep_len = 2
            if cur_msg_len + sep_len + len(block) > max_len:
                packed_messages.append("\n\n".join(cur_parts))
                cur_parts = [block]
                cur_msg_len = len(block)
            else:
                cur_parts.append(block)
                cur_msg_len += sep_len + len(block)

        if cur_parts:
            packed_messages.append("\n\n".join(cur_parts))
        return packed_messages

    messages = _pack(active_topics)

    if max_messages is not None and int(max_messages) >= 1:
        target_max = int(max_messages)

        def _pick_trim_idx() -> int:
            for min_keep in (1, 0):
                best_idx = -1
                best_len = min_keep
                for idx, (_, _, cards_html) in enumerate(active_topics):
                    if len(cards_html) > best_len:
                        best_len = len(cards_html)
                        best_idx = idx
                if best_idx >= 0:
                    return best_idx
            return -1

        while len(messages) > target_max:
            trim_idx = _pick_trim_idx()
            if trim_idx < 0:
                break
            active_topics[trim_idx][2].pop()
            messages = _pack(active_topics)

        if len(messages) > target_max:
            messages = messages[:target_max]

    if len(messages) > 1:
        total_parts = len(messages)
        for idx in range(1, total_parts):
            prefix = f"🎭 <i>Продолжение афиши ({idx + 1}/{total_parts})</i>\n\n"
            if len(prefix) + len(messages[idx]) <= max_len:
                messages[idx] = prefix + messages[idx]

    return messages
