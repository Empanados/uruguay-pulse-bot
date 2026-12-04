from dataclasses import dataclass
from datetime import date, datetime
import html
import re
from typing import Any, Dict, List, Sequence, Set, Tuple
import urllib.parse

from src.events_store import WEEKDAY_SHORT_RU

TELEGRAM_MAX_EVENTS_POST_LEN = 3950
MAX_SUB_LINKS_PER_CARD = 5

EVENT_TOPICS: Tuple[Tuple[str, str, str], ...] = (
    ("music_party", "🎵", "Музыка и вечеринки"),
    ("culture_theater", "🎭", "Культура и театр"),
    ("cinema_art", "🎬", "Кино и выставки"),
    ("city_festivals", "🚶", "Городские прогулки и фестивали"),
    ("sports", "⚽", "Спорт"),
    ("community", "🤝", "Мероприятия комьюнити"),
)
_TOPIC_ORDER = tuple(k for k, _, _ in EVENT_TOPICS)
_TOPIC_META: Dict[str, Tuple[str, str]] = {k: (emoji, title) for k, emoji, title in EVENT_TOPICS}

_EVENT_ID_RE = re.compile(r"\bE(\d+)\b", re.IGNORECASE)
_INLINE_EVENT_TAG_LEAK_RE = re.compile(
    r"[ \t]*(?:\(\s*\[?E\d+\]?(?:\s*,\s*\[?E\d+\]?)*\s*\)|\[\s*E\d+(?:\s*,\s*E\d+)*\s*\])",
    re.IGNORECASE,
)

_RU_WEEKDAYS_FULL = (
    "Понедельник",
    "Вторник",
    "Среда",
    "Четверг",
    "Пятница",
    "Суббота",
    "Воскресенье",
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
_DATE_WITH_TIME_RE = re.compile(
    rf"(?:\b\d{{1,2}}\s+(?:{'|'.join(_RU_MONTHS_SHORT.values())})\b"
    r"|\b\d{1,2}[./]\d{1,2}\b|\b\d{4}-\d{2}-\d{2}\b).*\b\d{1,2}:\d{2}\b",
    re.IGNORECASE,
)

_GENERIC_VENUES = frozenset(
    {
        "монтевидео",
        "montevideo",
        "уругвай",
        "uruguay",
        "salas y espacios de montevideo",
        "espacios y plazas",
        "centros y espacios públicos de montevideo",
        "centros y espacios publicos de montevideo",
    }
)
_OTHER_URUGUAY_CITIES = (
    "colonia",
    "maldonado",
    "punta del este",
    "canelones",
    "rocha",
    "salto",
    "paysand",
)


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
    price_label: str = ""
    is_multiday: bool = False


def build_google_maps_url(venue: str) -> str:
    """Строит ссылку на поиск площадки в Google Maps или возвращает '' для общих локаций."""
    clean = re.sub(r"\s+", " ", str(venue or "").strip())
    if not clean:
        return ""
    low = clean.lower()
    if low in _GENERIC_VENUES:
        return ""

    if "uruguay" in low or "уругвай" in low:
        query = clean
    elif any(city in low for city in _OTHER_URUGUAY_CITIES):
        query = f"{clean}, Uruguay"
    else:
        query = f"{clean}, Montevideo, Uruguay"

    return f"https://www.google.com/maps/search/?api=1&query={urllib.parse.quote_plus(query)}"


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


def _format_community_date(
    start: datetime, matched_pairs: Sequence[Tuple[str, Any]], is_multiday: bool
) -> str:
    first_day = f"{WEEKDAY_SHORT_RU[start.weekday()]} {_format_day_short(start)}"
    if is_multiday:
        end = max(
            (
                dt for _, ev in matched_pairs
                for dt in (getattr(ev, "start_local", None), getattr(ev, "end_local", None))
                if isinstance(dt, datetime)
            ),
            default=start,
        )
        if end.date() > start.date():
            last_day = f"{WEEKDAY_SHORT_RU[end.weekday()]} {_format_day_short(end)}"
            first_day += f" – {last_day}"
    return f"{first_day}, {start:%H:%M}"


def _ordered_section_keys(buckets: Dict[str, List[VerifiedEventCard]]) -> List[str]:
    trailing = ("multi", "community")
    keys = sorted(key for key, cards in buckets.items() if cards and key not in trailing)
    return keys + [key for key in trailing if buckets.get(key)]


def _resolve_day_key(
    *,
    is_multiday_flag: bool,
    matched_pairs: Sequence[Tuple[str, Any]],
    sort_dt: datetime,
    win_start: Any,
    win_end: Any,
    is_community: bool = False,
) -> Tuple[str, bool]:
    start_dates: Set[date] = set()
    spans_multiple_days = False
    for _, ev in matched_pairs:
        s_dt = getattr(ev, "start_local", None)
        e_dt = getattr(ev, "end_local", None)
        if isinstance(s_dt, datetime):
            start_dates.add(s_dt.date())
            if isinstance(e_dt, datetime) and e_dt.date() > s_dt.date():
                spans_multiple_days = True

    is_multiday = is_multiday_flag and (len(start_dates) >= 2 or spans_multiple_days)
    if is_community:
        return "community", is_multiday
    if is_multiday:
        return "multi", True

    target_date = sort_dt.date() if sort_dt != datetime.min else (
        win_start if isinstance(win_start, date) else date.today()
    )
    if isinstance(win_start, date) and target_date < win_start:
        target_date = win_start
    if isinstance(win_end, date) and target_date > win_end:
        target_date = win_end
    return target_date.isoformat(), False


def verify_events_items(
    raw_items: Sequence[Dict[str, Any]],
    batch: Any,
) -> Tuple[Dict[str, List[VerifiedEventCard]], int]:
    """
    Жёстко верифицирует карточки афиши по batch.index_map и группирует по дням недели:
    - Ключи результата: 'YYYY-MM-DD' по порядку, затем 'multi' и 'community'.
    - Отбрасывает пункты без валидных event_ids (возвращает dropped_count).
    - Очищает утекшие теги [E1] и markdown **.
    - Подставляет проверенные URL (primary_link и sub_links) и price_info (если price_label пуст).
    - Дедуплицирует карточки по набору event_ids и нормализованному заголовку.
    - Сортирует карточки внутри каждой секции хронологически по (sort_dt, title).
    """
    index_map: Dict[str, Any] = getattr(batch, "index_map", None) or {}
    win_start = getattr(batch, "window_start_local", None)
    win_end = getattr(batch, "window_end_local", None)
    buckets: Dict[str, List[VerifiedEventCard]] = {}
    dropped_count = 0
    seen_id_sets: Set[frozenset] = set()
    seen_titles: Set[Tuple[str, ...]] = set()

    for item in raw_items or ():
        if not isinstance(item, dict):
            continue

        raw_topic = str(item.get("topic") or "").strip()
        topic = raw_topic if raw_topic in _TOPIC_META else "city_festivals"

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

        community_pairs = [
            (eid, ev) for eid, ev in matched_pairs
            if getattr(ev, "theme_hint", None) == "community" or getattr(ev, "source", None) == "community"
        ]
        if community_pairs and len(community_pairs) != len(matched_pairs):
            dropped_count += 1
            continue
        is_community = bool(community_pairs)
        if is_community:
            topic = "community"
        elif topic == "community":
            topic = "city_festivals"
        start_dts = [
            ev.start_local
            for _, ev in matched_pairs
            if isinstance(getattr(ev, "start_local", None), datetime)
        ]
        sort_dt = min(start_dts) if start_dts else datetime.min

        title = _clean_text(item.get("title"))
        if not title:
            dropped_count += 1
            continue

        time_label = _clean_text(item.get("time_label") or item.get("date_label"))
        venue = _clean_text(item.get("venue"))
        summary = _clean_text(item.get("summary"))
        price_label = _clean_text(item.get("price_label"))
        if not price_label:
            for _, ev in matched_pairs:
                ev_price = _clean_text(getattr(ev, "price_info", ""))
                if ev_price:
                    price_label = ev_price
                    break

        ids_key = frozenset(eid for eid, _ in matched_pairs)
        norm_title = re.sub(r"\s+", " ", title.lower()).strip()
        title_key = ("community", norm_title, sort_dt.isoformat()) if is_community else (norm_title,)
        if ids_key in seen_id_sets or title_key in seen_titles:
            continue
        seen_id_sets.add(ids_key)
        seen_titles.add(title_key)

        first_ev = matched_pairs[0][1]
        primary_url = _event_primary_url(first_ev)
        if not primary_url:
            for _, ev in matched_pairs[1:]:
                cand = _event_primary_url(ev)
                if cand:
                    primary_url = cand
                    break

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

        day_key, is_multiday = _resolve_day_key(
            is_multiday_flag=bool(item.get("is_multiday")),
            matched_pairs=matched_pairs,
            sort_dt=sort_dt,
            win_start=win_start,
            win_end=win_end,
            is_community=is_community,
        )
        if is_community and sort_dt != datetime.min:
            time_label = _format_community_date(sort_dt, matched_pairs, is_multiday)

        buckets.setdefault(day_key, []).append(
            VerifiedEventCard(
                topic=topic,
                title=title,
                date_label=time_label,
                venue=venue,
                summary=summary,
                primary_url=primary_url,
                sub_links=sub_links,
                sort_dt=sort_dt,
                event_ids=[eid for eid, _ in matched_pairs],
                price_label=price_label,
                is_multiday=is_multiday,
            )
        )

    ordered_by_day: Dict[str, List[VerifiedEventCard]] = {}
    for k in _ordered_section_keys(buckets):
        cards = buckets[k]
        cards.sort(key=lambda c: (c.sort_dt, c.title.lower()))
        ordered_by_day[k] = cards

    return ordered_by_day, dropped_count


def verify_events_groups(
    raw_groups: Sequence[Dict[str, Any]],
    batch: Any,
) -> Tuple[Dict[str, List[VerifiedEventCard]], int]:
    """
    Обёртка совместимости для verify_events_items: принимает как плоский список items,
    так и старый формат [{'topic': ..., 'items': [...]}].
    """
    flat_items: List[Dict[str, Any]] = []
    for entry in raw_groups or ():
        if not isinstance(entry, dict):
            continue
        nested = entry.get("items")
        if isinstance(nested, list):
            group_topic = str(entry.get("topic") or "").strip()
            for sub in nested:
                if not isinstance(sub, dict):
                    continue
                if group_topic and not sub.get("topic"):
                    merged = dict(sub)
                    merged["topic"] = group_topic
                    flat_items.append(merged)
                else:
                    flat_items.append(sub)
        else:
            flat_items.append(entry)
    return verify_events_items(flat_items, batch)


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


def _render_card_html(card: VerifiedEventCard, section_key: str = "") -> str:
    topic_emoji = _TOPIC_META.get(card.topic, ("🎭", ""))[0]
    title_esc = html.escape(card.title)
    if card.primary_url:
        title_line = (
            f'{topic_emoji} <b><a href="{html.escape(card.primary_url, quote=True)}">{title_esc}</a></b>'
        )
    else:
        title_line = f"{topic_emoji} <b>{title_esc}</b>"

    meta_parts: List[str] = []
    time_esc = html.escape(card.date_label)
    if time_esc:
        has_date = card.is_multiday or section_key == "community" or _DATE_WITH_TIME_RE.search(card.date_label)
        time_icon = "🗓" if has_date else "🕒"
        meta_parts.append(f"{time_icon} {time_esc}")

    price_esc = html.escape(card.price_label)
    if price_esc:
        meta_parts.append(f"💰 {price_esc}")

    venue_esc = html.escape(card.venue)
    if venue_esc:
        maps_url = build_google_maps_url(card.venue)
        if maps_url:
            meta_parts.append(
                f'📍 <a href="{html.escape(maps_url, quote=True)}"><i>{venue_esc}</i></a>'
            )
        else:
            meta_parts.append(f"📍 <i>{venue_esc}</i>")

    meta_line = " · ".join(meta_parts)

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


def _format_section_header(section_key: str) -> str:
    if section_key == "multi":
        return "📌 <b>Идёт несколько дней</b>"
    if section_key in _TOPIC_META:
        emoji, topic_title = _TOPIC_META[section_key]
        return f"{emoji} <b>{html.escape(topic_title)}</b>"
    try:
        d = date.fromisoformat(section_key)
        wd_name = _RU_WEEKDAYS_FULL[d.weekday()]
        mon_name = _RU_MONTHS_GENITIVE.get(d.month, str(d.month))
        return f"🗓 <b>{wd_name}, {d.day} {mon_name}</b>"
    except ValueError:
        return f"🗓 <b>{html.escape(section_key)}</b>"


def render_events_messages(
    verified_by_day: Dict[str, List[VerifiedEventCard]],
    *,
    window_start_local: date,
    window_end_local: date,
    holidays: Sequence[Any] = (),
    dry_run: bool = False,
    max_len: int = TELEGRAM_MAX_EVENTS_POST_LEN,
    max_messages: int = 1,
    mode: str = "weekly",
) -> List[str]:
    """
    Собирает готовые Telegram HTML-сообщения с афишей, сгруппированной по дням недели
    с отдельными блоками многодневных событий и мероприятий комьюнити.
    Строго соблюдает лимит max_len, не разрывает карточки и при необходимости
    равномерно урезает длинные секции под max_messages.
    """
    active_sections: List[Tuple[str, str, List[str]]] = []
    for sec_key in _ordered_section_keys(verified_by_day or {}):
        cards = verified_by_day.get(sec_key) or []
        if not cards:
            continue
        sec_hdr = _format_section_header(sec_key)
        rendered_cards = [_render_card_html(c, sec_key) for c in cards]
        active_sections.append((sec_key, sec_hdr, rendered_cards))

    if not active_sections:
        return []

    is_weekend = str(mode or "weekly").strip().lower() == "weekend"
    header_parts: List[str] = []
    if dry_run:
        header_parts.append(
            "🧪 <b>ТЕСТОВЫЙ АНОНС МЕРОПРИЯТИЙ</b> <i>(только в личку, в канал не отправлено)</i>"
        )
    if is_weekend:
        header_parts.append(
            f"🎭 <b>#Афиша на выходные ({window_start_local:%d.%m} – {window_end_local:%d.%m})</b>"
        )
    else:
        header_parts.append(
            f"🎭 <b>Предстоящие культурные события ({window_start_local:%d.%m} – {window_end_local:%d.%m})</b>"
        )
    holiday_banner = format_holiday_banner_html(holidays)
    if holiday_banner:
        header_parts.append(holiday_banner)
    header_html = "\n\n".join(header_parts)

    block_budget = max(400, max_len - len(header_html) - 2)

    def _pack(sections_state: Sequence[Tuple[str, str, List[str]]]) -> List[str]:
        chunked_blocks: List[str] = []
        for _, sec_hdr, cards_html in sections_state:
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

    messages = _pack(active_sections)

    if max_messages is not None and int(max_messages) >= 1:
        target_max = int(max_messages)

        def _pick_trim_idx() -> int:
            for min_keep in (1, 0):
                best_idx = -1
                best_len = min_keep
                for idx, (_, _, cards_html) in enumerate(active_sections):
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
            active_sections[trim_idx][2].pop()
            messages = _pack(active_sections)

        if len(messages) > target_max:
            messages = messages[:target_max]

    if len(messages) > 1:
        total_parts = len(messages)
        for idx in range(1, total_parts):
            prefix = f"🎭 <i>Продолжение афиши ({idx + 1}/{total_parts})</i>\n\n"
            if len(prefix) + len(messages[idx]) <= max_len:
                messages[idx] = prefix + messages[idx]

    return messages
