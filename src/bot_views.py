from dataclasses import dataclass
from datetime import datetime, timezone
import html
import re
from typing import Any, Dict, List, Optional, Sequence, Set
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, Message

from src.chat_downloader import is_private_chat_key
from src.chat_store import is_private_chat_entry
from src.config import BotConfig
from src.digest_store import DigestSettings
from src.gdrive_client import GDriveLiveSyncResult, GDriveStatus, GDriveUploadResult
from src.scheduler import (
    FIXED_TIME_PRESETS,
    INTERVAL_PRESETS_HOURS,
    ScheduleSettings,
    compute_next_run,
    format_every_hours_phrase,
    format_schedule_line,
)

PRIVATE_PICKER_PAGE_SIZE = 8
REMOVE_PAGE_SIZE = 10

_GEMINI_VERSION_RE = re.compile(r"gemini-(?:omni-)?(\d+)(?:\.(\d+))?", re.IGNORECASE)
_HOMOGLYPH_TRANS = str.maketrans(
    {
        "ё": "е",
        "а": "a",
        "в": "b",
        "е": "e",
        "к": "k",
        "м": "m",
        "н": "h",
        "о": "o",
        "р": "p",
        "с": "c",
        "т": "t",
        "у": "y",
        "х": "x",
    }
)


@dataclass
class ChatSyncOutcome:
    ok: bool
    username: str
    title: str = ""
    new_messages: int = 0
    total_messages: int = 0
    total_words: int = 0
    period: str = ""
    drive_result: Optional[GDriveUploadResult] = None
    live_result: Optional[GDriveLiveSyncResult] = None
    initial_setup_done: bool = False
    live_sync_mode: bool = False
    live_doc_url: str = ""
    live_doc_name: str = ""
    error: str = ""
    fatal_auth: bool = False
    error_type: str = ""


def _truncate_btn_text(text: str, max_len: int = 34) -> str:
    clean = " ".join(str(text or "").split())
    if len(clean) <= max_len:
        return clean
    return clean[: max_len - 1].rstrip() + "…"


def _private_chat_icon(chat_type: Optional[str]) -> str:
    ct = str(chat_type or "").lower()
    if ct == "private_channel":
        return "📢"
    if ct in ("private_supergroup", "private_group", "group"):
        return "👥"
    if ct == "personal_chat":
        return "💬"
    return "🔒"


def _format_chat_label(
    username: str,
    title: Optional[str] = None,
    *,
    is_private: Optional[bool] = None,
) -> str:
    """Возвращает человекочитаемое имя чата: '@username' для публичных и '🔒 Title' для приватных."""
    clean_u = str(username or "").lstrip("@").strip()
    priv = is_private if is_private is not None else is_private_chat_key(clean_u)
    if priv:
        clean_title = str(title or "").strip()
        return f"🔒 {clean_title}" if clean_title else f"🔒 {clean_u}"
    return f"@{clean_u}"


def _format_chat_label_from_entry(entry: Dict[str, Any]) -> str:
    return _format_chat_label(
        str(entry.get("username") or ""),
        title=entry.get("title"),
        is_private=is_private_chat_entry(entry),
    )


def _format_bytes_human(num_bytes: int) -> str:
    if num_bytes < 1024:
        return f"{num_bytes} Б"
    if num_bytes < 1024 * 1024:
        return f"{num_bytes / 1024:.1f} КБ"
    return f"{num_bytes / (1024 * 1024):.2f} МБ"


def _format_digest_status_short(dcfg: DigestSettings, bot_cfg: BotConfig) -> str:
    if not bot_cfg.get_gemini_api_key(dry_run=False):
        if bot_cfg.GEMINI_DRY_RUN_API_KEY:
            return "🟡 только тест-ключ"
        return "🔴 нет GEMINI_API_KEY"
    if dcfg.target_channel_id is None:
        return "🟡 канал не подключён"
    target = html.escape(dcfg.target_channel_label())
    if dcfg.enabled:
        return f"🟢 → {target}"
    return f"⏸ выключен ({target})"


def _is_channel_entry(entry: Dict[str, Any]) -> bool:
    """Возвращает True для Telegram-каналов (public_channel / private_channel) и False для чатов/групп."""
    ct = str(entry.get("chat_type") or "").strip().lower()
    return "channel" in ct and "group" not in ct


def _parse_iso_datetime_utc(raw: Optional[str]) -> Optional[datetime]:
    cleaned = str(raw or "").strip()
    if not cleaned:
        return None
    try:
        if len(cleaned) == 10 and cleaned[4] == "-" and cleaned[7] == "-":
            return datetime.fromisoformat(cleaned).replace(tzinfo=timezone.utc)
        dt = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def _format_last_general_sync_line(
    chats: Sequence[Dict[str, Any]],
    sched_cfg: ScheduleSettings,
) -> str:
    """Определяет время последней общей синхронизации по расписанию и архивам чатов."""
    candidates: List[datetime] = []
    sched_dt = _parse_iso_datetime_utc(sched_cfg.last_run_at)
    if sched_dt is not None:
        candidates.append(sched_dt)
    for item in chats:
        chat_dt = _parse_iso_datetime_utc(item.get("last_sync_at"))
        if chat_dt is not None:
            candidates.append(chat_dt)
    if not candidates:
        return "ещё не выполнялась"
    latest_utc = max(candidates)
    try:
        tz = ZoneInfo(sched_cfg.timezone)
    except Exception:
        tz = timezone.utc
    local_dt = latest_utc.astimezone(tz)
    return f"{local_dt.strftime('%d.%m.%Y %H:%M')} ({html.escape(sched_cfg.timezone)})"


def _format_chat_list_entry_line(idx: int, item: Dict[str, Any]) -> str:
    uname = html.escape(str(item.get("username") or ""))
    title = html.escape(str(item.get("title") or ""))
    total = item.get("total_messages")
    last_sync = item.get("last_sync_at")
    if total is not None:
        sync_day = html.escape(str(last_sync)[:10]) if last_sync else ""
        date_note = f", обн. {sync_day}" if sync_day else ""
        stats_part = f" ({int(total):,} сообщ.{date_note})".replace(",", " ")
    else:
        stats_part = " (ещё не выгружен)"
    if is_private_chat_entry(item):
        priv_label = title or uname
        return f"{idx}. 🔒 {priv_label}{stats_part}"
    title_part = f" — {title}" if title else ""
    return f"{idx}. @{uname}{title_part}{stats_part}"


def build_chat_list_view(
    chats: List[Dict[str, Any]],
    kind: str,
    *,
    page: int = 0,
    max_chars: int = 3500,
) -> tuple[str, InlineKeyboardMarkup]:
    """
    Строит экран со списком только публичных ('public') или только приватных ('private')
    отслеживаемых источников, разделённым на заголовки 'Каналы' и 'Чаты' с пагинацией.
    """
    is_private_view = str(kind).strip().lower() == "private"
    subset = [c for c in chats if is_private_chat_entry(c) == is_private_view]
    channels = [c for c in subset if _is_channel_entry(c)]
    group_chats = [c for c in subset if not _is_channel_entry(c)]

    header_title = (
        f"🔒 <b>Приватные чаты и каналы ({len(subset)})</b>"
        if is_private_view
        else f"🌐 <b>Публичные чаты и каналы ({len(subset)})</b>"
    )

    lines_with_sections: List[str] = [f"📢 <b>Каналы ({len(channels)}):</b>"]
    if channels:
        for idx, item in enumerate(channels, start=1):
            lines_with_sections.append(_format_chat_list_entry_line(idx, item))
    else:
        lines_with_sections.append("<i>— нет —</i>")

    lines_with_sections.append("")
    lines_with_sections.append(f"💬 <b>Чаты ({len(group_chats)}):</b>")
    if group_chats:
        for idx, item in enumerate(group_chats, start=1):
            lines_with_sections.append(_format_chat_list_entry_line(idx, item))
    else:
        lines_with_sections.append("<i>— нет —</i>")

    pages: List[List[str]] = []
    cur_page: List[str] = []
    cur_len = len(header_title) + 40
    for line in lines_with_sections:
        add_len = len(line) + 1
        if cur_page and cur_len + add_len > max_chars:
            pages.append(cur_page)
            cur_page = [line]
            cur_len = len(header_title) + 40 + add_len
        else:
            cur_page.append(line)
            cur_len += add_len
    if cur_page:
        pages.append(cur_page)
    if not pages:
        pages = [[]]

    total_pages = len(pages)
    safe_page = max(0, min(int(page), total_pages - 1))
    page_note = f" · стр. {safe_page + 1}/{total_pages}" if total_pages > 1 else ""
    body_lines = [f"{header_title}{page_note}", "", *pages[safe_page]]

    kb_rows: List[List[InlineKeyboardButton]] = []
    if total_pages > 1:
        nav_row: List[InlineKeyboardButton] = []
        kind_key = "private" if is_private_view else "public"
        if safe_page > 0:
            nav_row.append(
                InlineKeyboardButton(
                    text="⬅️ Назад",
                    callback_data=f"menu:list:{kind_key}:{safe_page - 1}",
                )
            )
        if safe_page + 1 < total_pages:
            nav_row.append(
                InlineKeyboardButton(
                    text="Вперёд ➡️",
                    callback_data=f"menu:list:{kind_key}:{safe_page + 1}",
                )
            )
        if nav_row:
            kb_rows.append(nav_row)

    other_kind = "public" if is_private_view else "private"
    other_label = "🌐 Публичные чаты и каналы" if is_private_view else "🔒 Приватные чаты и каналы"
    kb_rows.append([InlineKeyboardButton(text=other_label, callback_data=f"menu:list:{other_kind}:0")])
    kb_rows.append(
        [
            InlineKeyboardButton(text="⬅️ К чатам", callback_data="menu:chats"),
            InlineKeyboardButton(text="🏠 В главное меню", callback_data="menu:refresh"),
        ]
    )
    return "\n".join(body_lines), InlineKeyboardMarkup(inline_keyboard=kb_rows)


def build_chats_menu_view(chats: List[Dict]) -> tuple[str, InlineKeyboardMarkup]:
    """Строит отдельный экран управления отслеживаемыми чатами и каналами."""
    pub_count = sum(1 for c in chats if not is_private_chat_entry(c))
    priv_count = sum(1 for c in chats if is_private_chat_entry(c))
    text = (
        "💬 <b>Управление чатами</b>\n\n"
        f"Отслеживаемых источников: <b>{len(chats)}</b> "
        f"(🌐 публичных: {pub_count}, 🔒 приватных: {priv_count})\n"
        "Выберите действие:"
    )
    rows: List[List[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(
                text=f"🌐 Публичные ({pub_count})",
                callback_data="menu:list:public:0",
            ),
            InlineKeyboardButton(
                text=f"🔒 Приватные ({priv_count})",
                callback_data="menu:list:private:0",
            ),
        ],
        [
            InlineKeyboardButton(text="➕ Добавить публичный", callback_data="menu:add"),
            InlineKeyboardButton(text="🔒 Добавить приватный", callback_data="menu:add_private"),
        ],
    ]
    if chats:
        rows.append([InlineKeyboardButton(text="🗑 Удалить чат", callback_data="menu:remove")])
    rows.append([InlineKeyboardButton(text="🏠 В главное меню", callback_data="menu:refresh")])
    return text, InlineKeyboardMarkup(inline_keyboard=rows)


def build_main_menu_keyboard(chats: List[Dict]) -> InlineKeyboardMarkup:
    rows: List[List[InlineKeyboardButton]] = []
    if chats:
        rows.append([InlineKeyboardButton(text="🔄 Синхронизировать все", callback_data="dl:__all__")])

    chats_label = f"💬 Чаты ({len(chats)})" if chats else "💬 Чаты"
    rows.append(
        [
            InlineKeyboardButton(text=chats_label, callback_data="menu:chats"),
            InlineKeyboardButton(text="📰 Дайджест", callback_data="menu:digest"),
        ]
    )
    rows.append(
        [
            InlineKeyboardButton(text="⚙️ Настройки", callback_data="menu:settings"),
            InlineKeyboardButton(text="🔄 Обновить", callback_data="menu:refresh"),
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def build_chat_added_keyboard(
    chats: List[Dict],
    *,
    added_username: Optional[str] = None,
) -> InlineKeyboardMarkup:
    """Клавиатура после добавления чата: предлагает добавить ещё чат или остановить первичную синхронизацию."""
    rows: List[List[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(text="➕ Добавить публичный", callback_data="menu:add"),
            InlineKeyboardButton(text="🔒 Добавить приватный", callback_data="menu:add_private"),
        ]
    ]
    if added_username:
        clean_u = added_username.lstrip("@").strip().lower()
        rows.append(
            [
                InlineKeyboardButton(
                    text="🛑 Остановить синхронизацию",
                    callback_data=f"sync_stop:{clean_u}",
                )
            ]
        )
    if chats:
        rows.append([InlineKeyboardButton(text="🔄 Синхронизировать все", callback_data="dl:__all__")])

    chats_label = f"💬 Чаты ({len(chats)})" if chats else "💬 Чаты"
    rows.append(
        [
            InlineKeyboardButton(text=chats_label, callback_data="menu:chats"),
            InlineKeyboardButton(text="📰 Дайджест", callback_data="menu:digest"),
        ]
    )
    rows.append(
        [
            InlineKeyboardButton(text="⚙️ Настройки", callback_data="menu:settings"),
            InlineKeyboardButton(text="🔄 Обновить", callback_data="menu:refresh"),
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)



def build_gdrive_panel_view(
    status: GDriveStatus,
    *,
    default_folder_name: str = "tg-sum-bot",
) -> tuple[str, InlineKeyboardMarkup]:
    """Строит экран настроек Google Диска с понятной подсказкой под текущее состояние."""
    folder_raw = status.root_folder_name or default_folder_name
    folder_safe = html.escape(folder_raw)

    if not status.configured:
        text = (
            "🔴 <b>Google Диск пока не подключён к серверу</b>\n\n"
            "Бот ещё не видит переменные окружения <code>GOOGLE_CLIENT_ID</code> и "
            "<code>GOOGLE_CLIENT_SECRET</code>.\n"
            "Их нужно один раз создать в Google Cloud Console и добавить в Railway:\n\n"
            "1️⃣ Включить <b>Google Drive API</b> в личном Google Cloud проекте\n"
            "2️⃣ Настроить <b>OAuth consent screen / Audience</b> (External → <b>In production</b>, "
            "чтобы доступ не отключался через 7 дней)\n"
            "3️⃣ Создать OAuth Client с типом <b>Desktop app</b> и добавить "
            "<code>GOOGLE_CLIENT_ID</code> + <code>GOOGLE_CLIENT_SECRET</code> в <b>Railway → Variables</b>\n"
            "4️⃣ Дождаться перезапуска (~1 мин), вернуться сюда и войти в Google\n\n"
            "👇 Нажмите на инструкцию ниже — там есть прямые ссылки и каждый клик разобран по шагам:"
        )
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="📖 Пошаговая инструкция (шаг 1 из 4)", callback_data="gd:guide:1")],
                [
                    InlineKeyboardButton(
                        text="🔗 Google Cloud Credentials",
                        url="https://console.cloud.google.com/apis/credentials",
                    ),
                    InlineKeyboardButton(text="🔗 Railway", url="https://railway.app/dashboard"),
                ],
                [InlineKeyboardButton(text="🔄 Проверить переменные", callback_data="menu:gdrive")],
                [
                    InlineKeyboardButton(text="⬅️ В настройки", callback_data="menu:settings"),
                    InlineKeyboardButton(text="🏠 В меню", callback_data="menu:refresh"),
                ],
            ]
        )
        return text, kb

    if status.authorized and not status.error:
        folder_link = (
            f'<a href="{html.escape(status.root_folder_url)}">{folder_safe}</a>'
            if status.root_folder_url
            else f"<code>{folder_safe}</code>"
        )
        email_line = f"\n• Аккаунт: <code>{html.escape(status.owner_email)}</code>" if status.owner_email else ""
        text = (
            "🟢 <b>Google Диск подключён (безопасный режим drive.file)</b>\n"
            f"{email_line}\n"
            f"• Корневая папка: {folder_link}\n"
            "• Структура: <code>&lt;папка&gt;/&lt;username&gt;/&lt;username&gt;.md</code>\n\n"
            "💡 Бот видит только созданную им папку и её подпапки. "
            "При желании можете перетащить эту папку внутрь вашей папки <b>chats</b> на Google Диске — "
            "привязка сохранится автоматически."
        )
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="📂 Проверить / создать папку", callback_data="gd:check_folder")],
                [InlineKeyboardButton(text="🔄 Переподключить Google", callback_data="gd:connect")],
                [InlineKeyboardButton(text="📖 Подсказка (папка chats / OAuth)", callback_data="gd:guide:4")],
                [InlineKeyboardButton(text="🚪 Отключить Google Диск", callback_data="gd:logout")],
                [
                    InlineKeyboardButton(text="⬅️ В настройки", callback_data="menu:settings"),
                    InlineKeyboardButton(text="🏠 В меню", callback_data="menu:refresh"),
                ],
            ]
        )
        return text, kb

    err_hint = f"\n⚠️ <i>{html.escape(status.error)}</i>\n" if status.error else ""
    text = (
        "☁️ <b>Подключение Google Диска</b>\n"
        f"{err_hint}\n"
        "Все выгруженные <code>.md</code> файлы сохраняются прямо на ваш Google Диск "
        "в отдельные подпапки по каждому чату (в переписку Telegram файлы не отправляются).\n\n"
        "Используется безопасное разрешение <code>drive.file</code>: бот не видит остальные файлы на вашем Диске.\n\n"
        "<b>Как подключиться:</b>\n"
        "1. Нажмите <b>🔐 Подключить Google Диск</b> и откройте ссылку в браузере.\n"
        "2. На предупреждении «Приложение не проверено» нажмите <b>Дополнительно → Перейти</b> и поставьте галочку <code>drive.file</code>.\n"
        "3. Браузер откроет <code>http://localhost/?code=...</code> с ошибкой сайта — <b>это нормально</b>: "
        "скопируйте <b>всю ссылку</b> из адресной строки и пришлите сюда."
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🔐 Подключить Google Диск", callback_data="gd:connect")],
            [InlineKeyboardButton(text="📖 Подробная инструкция (шаги 1–4)", callback_data="gd:guide:4")],
            [
                InlineKeyboardButton(text="⬅️ В настройки", callback_data="menu:settings"),
                InlineKeyboardButton(text="🏠 В меню", callback_data="menu:refresh"),
            ],
        ]
    )
    return text, kb


def build_gdrive_guide_view(
    step: int = 1,
    folder_name: Optional[str] = None,
    public_base_url: Optional[str] = None,
    *,
    default_folder_name: str = "tg-sum-bot",
) -> tuple[str, InlineKeyboardMarkup]:
    """Строит интерактивный пошаговый гайд (шаги 1–4) по настройке Google Диска."""
    normalized_step = step if 1 <= step <= 4 else 1
    safe_folder = html.escape(folder_name or default_folder_name)
    resolved_base = (public_base_url or "").strip().rstrip("/")
    parsed_host = (urlparse(resolved_base).hostname or "").strip() if resolved_base else ""
    if resolved_base and parsed_host:
        branding_domain_hint = (
            "   • Вкладка <b>Branding → App domain / Authorized domains</b> (если просит для Publish):\n"
            f"     - Home page: <code>{html.escape(resolved_base)}/</code>\n"
            f"     - Privacy policy: <code>{html.escape(resolved_base)}/privacy</code>\n"
            f"     - Authorized domains: <code>{html.escape(parsed_host)}</code>\n"
            "     - Логотип (App logo) НЕ загружайте → нажмите <b>Save</b>.\n"
        )
    else:
        branding_domain_hint = (
            "   • На вкладке <b>Branding</b> заполните поля со <code>*</code>, логотип (App logo) НЕ загружайте → <b>Save</b>.\n"
        )

    steps: Dict[int, tuple[str, List[List[InlineKeyboardButton]]]] = {
        1: (
            "📖 <b>Инструкция Google Диск — Шаг 1 из 4</b>\n"
            "<b>Проект в Google Cloud и включение Drive API + Docs API</b>\n\n"
            "1. Откройте Google Cloud Console под <b>вашим личным Google-аккаунтом</b> "
            "(тем же, где находится ваш Google Диск).\n"
            "2. Вверху слева нажмите на выбор проекта → <b>New Project</b> → введите имя "
            "(например, <code>tg-sum-bot</code>) → <b>Create</b>.\n"
            "   <i>(Банковская карта и биллинг НЕ нужны — для Drive и Docs API всё бесплатно.)</i>\n"
            "3. Убедитесь, что новый проект выбран вверху, и включите <b>оба API</b> "
            "(по кнопкам ниже нажмите синюю кнопку <b>Enable</b>):\n"
            "   • <b>Google Drive API</b> — для папок и стартовых <code>.md</code>-файлов\n"
            "   • <b>Google Docs API</b> — для дописывания новых сообщений в live-документ (нужен для автообновления NotebookLM)\n\n"
            "Когда оба API будут включены (<i>Enabled / Manage</i>) — переходите к Шагу 2.",
            [
                [
                    InlineKeyboardButton(
                        text="🔗 1а. Включить Google Drive API",
                        url="https://console.cloud.google.com/apis/library/drive.googleapis.com",
                    )
                ],
                [
                    InlineKeyboardButton(
                        text="📄 1б. Включить Google Docs API",
                        url="https://console.cloud.google.com/apis/library/docs.googleapis.com",
                    )
                ],
            ],
        ),
        2: (
            "📖 <b>Инструкция Google Диск — Шаг 2 из 4</b>\n"
            "<b>Экран доступа и защита от 7-дневного сброса</b>\n\n"
            "1. Откройте по кнопке ниже экран согласия (<b>Google Auth Platform → Overview / Audience</b> "
            "или <b>APIs &amp; Services → OAuth consent screen</b>).\n"
            "2. Если просит создать конфигурацию (<b>Get started</b>):\n"
            "   • App name: <code>tg-sum-bot</code> | User support &amp; Developer email: ваш email\n"
            "   • Audience: выберите <b>External</b> → Save / Create.\n"
            "3. <b>ВАЖНО (чтобы токен не отключался каждые 7 дней):</b>\n"
            f"{branding_domain_hint}"
            "   • Откройте вкладку <b>Audience</b> → нажмите <b>Publish App</b> и переведите статус из "
            "<b>Testing</b> в <b>In production</b>.\n\n"
            "<i>В Verification Center (Prepare for verification) ничего отправлять НЕ нужно — для личного входа достаточно In production.</i>",
            [
                [
                    InlineKeyboardButton(
                        text="🔗 2. Открыть Audience / Экран согласия",
                        url="https://console.cloud.google.com/apis/credentials/consent",
                    )
                ]
            ],
        ),
        3: (
            "📖 <b>Инструкция Google Диск — Шаг 3 из 4</b>\n"
            "<b>Ключи Desktop app и переменные в Railway</b>\n\n"
            "1. Откройте <b>Credentials</b> (или <b>Google Auth Platform → Clients</b>) → "
            "<b>+ Create Credentials → OAuth client ID</b> (либо <b>+ Create Client</b>).\n"
            "2. В поле <b>Application type</b> обязательно выберите <b>Desktop app</b>!\n"
            "   <i>(НЕ Web application — иначе вход через localhost выдаст ошибку redirect_uri_mismatch.)</i>\n"
            "3. Name: любое (например <code>tg-sum-bot</code>) → <b>Create</b>.\n"
            "4. Скопируйте оба значения (если секрет не показался сразу — откройте созданный клиент в списке):\n"
            "   • <code>GOOGLE_CLIENT_ID</code> = <i>Client ID (...apps.googleusercontent.com)</i>\n"
            "   • <code>GOOGLE_CLIENT_SECRET</code> = <i>Client secret (GOCSPX-...)</i>\n"
            "5. В <b>Railway → ваш сервис → Variables</b> добавьте обе переменные с этими точными именами, "
            "нажмите <b>Deploy / Apply changes</b> и через ~1 мин проверьте статус кнопкой ниже.",
            [
                [
                    InlineKeyboardButton(
                        text="🔗 3. Google Cloud Credentials",
                        url="https://console.cloud.google.com/apis/credentials",
                    ),
                    InlineKeyboardButton(text="🔗 Railway Dashboard", url="https://railway.app/dashboard"),
                ],
                [InlineKeyboardButton(text="🔄 Проверить переменные в боте", callback_data="menu:gdrive")],
            ],
        ),
        4: (
            "📖 <b>Инструкция Google Диск — Шаг 4 из 4</b>\n"
            "<b>Вход в Telegram и перенос папки в chats</b>\n\n"
            "1. Откройте панель Google Диска кнопкой ниже и нажмите <b>🔐 Подключить Google Диск</b>.\n"
            "2. Перейдите по ссылке входа и выберите ваш личный Google-аккаунт.\n"
            "3. <b>Если появится «Google hasn't verified this app» / «Приложение не проверено»:</b>\n"
            "   нажмите <b>Advanced</b> (Дополнительно) → <b>Go to ... (unsafe)</b>.\n"
            "4. На экране прав <b>поставьте галочку</b> доступа к файлам приложения "
            "(<code>drive.file</code>) и нажмите <b>Continue</b>.\n"
            "5. Браузер откроет <code>http://localhost/?code=...</code> с ошибкой подключения "
            "(<code>ERR_CONNECTION_REFUSED</code>) — <b>это нормально!</b>\n"
            "   Скопируйте <b>всю ссылку из адресной строки</b> (на телефоне нажмите на адресную строку и "
            "«Копировать», даже если видно только <code>localhost</code>) и отправьте боту.\n\n"
            f"📂 <b>Как положить в chats:</b> бот создаст папку <code>{safe_folder}</code> "
            f"(внутри <code>{safe_folder}/&lt;чат&gt;/&lt;чат&gt;.md</code>). После подключения перетащите "
            f"папку <code>{safe_folder}</code> внутрь вашей <b>chats</b> на Диске — привязка по ID сохранится!",
            [],
        ),
    }

    text, step_rows = steps[normalized_step]
    rows: List[List[InlineKeyboardButton]] = list(step_rows)

    nav_row: List[InlineKeyboardButton] = []
    if normalized_step > 1:
        nav_row.append(
            InlineKeyboardButton(
                text=f"⬅️ Шаг {normalized_step - 1}",
                callback_data=f"gd:guide:{normalized_step - 1}",
            )
        )
    if normalized_step < 4:
        nav_row.append(
            InlineKeyboardButton(
                text=f"Шаг {normalized_step + 1} ➡️",
                callback_data=f"gd:guide:{normalized_step + 1}",
            )
        )
    if nav_row:
        rows.append(nav_row)

    rows.append(
        [
            InlineKeyboardButton(text="☁️ Панель Google Диска", callback_data="menu:gdrive"),
            InlineKeyboardButton(text="🏠 Меню", callback_data="menu:refresh"),
        ]
    )
    return text, InlineKeyboardMarkup(inline_keyboard=rows)


def build_schedule_panel_view(settings: ScheduleSettings) -> tuple[str, InlineKeyboardMarkup]:
    norm = settings.normalized()
    now_utc = datetime.now(timezone.utc)
    now_local = now_utc.astimezone(ZoneInfo(norm.timezone))
    next_local = compute_next_run(norm, now_utc=now_utc)

    if norm.fixed_times:
        mode_line = f"• Точное время старта: <b>{html.escape(', '.join(norm.fixed_times))}</b>"
    else:
        phrase = format_every_hours_phrase(norm.interval_hours)
        mode_line = f"• Периодичность (на все чаты): <b>{html.escape(phrase)}</b>"

    lines = [
        "⏰ <b>Настройка расписания автовыгрузки</b>",
        "",
        f"• Статус: {'🟢 <b>Включено</b>' if norm.enabled else '⏸ <b>Выключено</b>'}",
        mode_line,
        f"• Часовой пояс: <code>{html.escape(norm.timezone)}</code> (сейчас {now_local.strftime('%d.%m %H:%M')})",
    ]
    if norm.enabled:
        lines.append(f"• Ближайший запуск: <b>{next_local.strftime('%d.%m.%Y %H:%M')}</b>")
    if norm.last_run_at:
        try:
            last_dt = datetime.fromisoformat(norm.last_run_at.replace("Z", "+00:00")).astimezone(
                ZoneInfo(norm.timezone)
            )
            last_str = last_dt.strftime("%d.%m.%Y %H:%M")
        except ValueError:
            last_str = html.escape(str(norm.last_run_at))
        lines.append(f"• Последний автозапуск: {last_str} ({html.escape(norm.last_run_status or 'ok')})")
        if norm.last_run_summary:
            lines.append(f"  <i>{html.escape(norm.last_run_summary)}</i>")

    def _preset_btn(hours: int) -> InlineKeyboardButton:
        mark = "✅ " if (not norm.fixed_times and norm.interval_hours == hours) else ""
        if hours == 168:
            label = f"{mark}168 ч (7 д)"
        elif hours == 48:
            label = f"{mark}48 ч (2 д)"
        elif hours == 24:
            label = f"{mark}24 ч (1 д)"
        else:
            label = f"{mark}{hours} ч"
        return InlineKeyboardButton(text=label, callback_data=f"sched:hours:{hours}")

    preset_btns = [_preset_btn(h) for h in INTERVAL_PRESETS_HOURS]
    preset_rows = [preset_btns[i : i + 3] for i in range(0, len(preset_btns), 3)]

    toggle_label = "⏸ Выключить расписание" if norm.enabled else "▶️ Включить расписание"
    times_btn_label = (
        f"🕒 Точное время ({len(norm.fixed_times)}) ✅"
        if norm.fixed_times
        else "🕒 Точное время старта"
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=toggle_label, callback_data="sched:toggle")],
            *preset_rows,
            [
                InlineKeyboardButton(text="✏️ Свой интервал (ч)", callback_data="sched:hours_custom"),
                InlineKeyboardButton(text=times_btn_label, callback_data="sched:times_menu"),
            ],
            [InlineKeyboardButton(text="🌍 Часовой пояс", callback_data="sched:tz_menu")],
            [
                InlineKeyboardButton(text="⬅️ В настройки", callback_data="menu:settings"),
                InlineKeyboardButton(text="🏠 В меню", callback_data="menu:refresh"),
            ],
        ]
    )
    return "\n".join(lines), kb


def build_schedule_times_view(settings: ScheduleSettings) -> tuple[str, InlineKeyboardMarkup]:
    norm = settings.normalized()
    current_str = ", ".join(norm.fixed_times) if norm.fixed_times else "не задано (режим интервала)"
    text = (
        "🕒 <b>Точное время старта по часам</b>\n\n"
        f"• Текущее: <b>{html.escape(current_str)}</b>\n"
        f"• Часовой пояс: <code>{html.escape(norm.timezone)}</code>\n\n"
        "Выберите готовый пресет или введите свои часы старта "
        "(например: <code>06:00, 12:00, 18:00, 00:00</code>):"
    )
    rows: List[List[InlineKeyboardButton]] = []
    for idx, (label, preset_times) in enumerate(FIXED_TIME_PRESETS):
        mark = "✅ " if list(norm.fixed_times) == list(preset_times) else ""
        rows.append([InlineKeyboardButton(text=f"{mark}{label}", callback_data=f"sched:times_preset:{idx}")])
    rows.append([InlineKeyboardButton(text="✏️ Ввести своё время (ЧЧ:ММ)", callback_data="sched:times_custom")])
    if norm.fixed_times:
        rows.append([InlineKeyboardButton(text="🔄 Вернуться к интервалу (раз в N ч)", callback_data="sched:times_clear")])
    rows.append([InlineKeyboardButton(text="⬅️ Назад к расписанию", callback_data="menu:schedule")])
    return text, InlineKeyboardMarkup(inline_keyboard=rows)


def build_schedule_timezone_keyboard(current_tz: str) -> InlineKeyboardMarkup:
    presets = [
        ("🇺🇾 Монтевидео (UTC-3)", "America/Montevideo"),
        ("🇦🇷 Буэнос-Айрес (UTC-3)", "America/Argentina/Buenos_Aires"),
        ("🇷🇺 Москва (UTC+3)", "Europe/Moscow"),
        ("🌐 UTC", "UTC"),
    ]
    rows = [
        [
            InlineKeyboardButton(
                text=f"{'✅ ' if current_tz == tz_id else ''}{label}",
                callback_data=f"sched:tz:{tz_id}",
            )
        ]
        for label, tz_id in presets
    ]
    rows.append([InlineKeyboardButton(text="✏️ Ввести пояс вручную", callback_data="sched:tz_custom")])
    rows.append([InlineKeyboardButton(text="⬅️ Назад к расписанию", callback_data="menu:schedule")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def build_digest_panel_view(
    digest_cfg: DigestSettings,
    sched_cfg: ScheduleSettings,
    chats: List[Dict[str, Any]],
    *,
    bot_cfg: BotConfig,
) -> tuple[str, InlineKeyboardMarkup]:
    """Строит панель управления публичным каналом-дайджестом (/digest)."""
    dcfg = digest_cfg.normalized()
    scfg = sched_cfg.normalized()

    public_sources = [
        c
        for c in chats
        if not is_private_chat_entry(c)
        and not dcfg.matches_target_channel(username=c.get("username"), chat_id=c.get("chat_id"))
    ]
    private_count = sum(1 for c in chats if is_private_chat_entry(c))

    model_chain = bot_cfg.get_digest_model_chain(dcfg.model_chain)
    chain_preview = " → ".join(f"<code>{html.escape(m)}</code>" for m in model_chain[:3])
    if len(model_chain) > 3:
        chain_preview += f" <i>(+{len(model_chain) - 3})</i>"
    dry_key_badge = " <i>(тесты: 🟢 отдельный ключ)</i>" if bot_cfg.GEMINI_DRY_RUN_API_KEY else ""
    live_key = bot_cfg.get_gemini_api_key(dry_run=False)
    live_fallbacks = bot_cfg.get_gemini_fallback_api_keys(dry_run=False)
    if live_key:
        reserve_badge = " <i>(Free → резерв)</i>" if (bot_cfg.GEMINI_FREE_API_KEY and live_fallbacks) else ""
        api_line = f"🟢 подключён ({chain_preview}){reserve_badge}{dry_key_badge}"
    elif bot_cfg.GEMINI_DRY_RUN_API_KEY:
        api_line = f"🟡 подключён только тестовый ключ ({chain_preview})"
    else:
        api_line = "🔴 не задан <code>GEMINI_API_KEY</code> (добавьте ключ из Google AI Studio в переменные окружения)"

    if dcfg.target_channel_id is not None:
        ch_label = html.escape(dcfg.target_channel_label())
        if dcfg.target_channel_username:
            ch_line = f'📢 <a href="https://t.me/{html.escape(dcfg.target_channel_username)}">{ch_label}</a>'
        else:
            ch_line = f"📢 <b>{ch_label}</b>"
    else:
        ch_line = "🟡 <i>не подключён</i>"

    status_line = "🟢 <b>Включён</b> (публикуется автоматически после плановой выгрузки)" if dcfg.enabled else "⏸ <b>Выключен</b>"
    sched_line = html.escape(format_schedule_line(scfg))
    ads_line = "включён" if dcfg.filter_ads else "выключен"

    lines = [
        "📰 <b>Публичный канал-дайджест (сводки на русском)</b>",
        "",
        f"• Автопубликация: {status_line}",
        f"• Канал: {ch_line}",
        f"• Gemini API: {api_line}",
        f"• Общее расписание: {sched_line}",
        f"• Публичных источников: <b>{len(public_sources)}</b>"
        + (f" <i>(приватных исключено: {private_count})</i>" if private_count else ""),
        f"• Лимит объёма сводки: <b>до {dcfg.max_messages} сообщ.</b> <i>(~{dcfg.max_messages * 3600:,} симв.)</i>".replace(",", " "),
        f"• Фильтр рекламы: <b>{ads_line}</b>",
    ]
    if dcfg.custom_instructions:
        lines.append(f"• Доп. инструкции: <i>{html.escape(dcfg.custom_instructions)}</i>")

    if dcfg.last_run_at:
        try:
            last_dt = datetime.fromisoformat(dcfg.last_run_at.replace("Z", "+00:00")).astimezone(
                ZoneInfo(scfg.timezone)
            )
            last_str = last_dt.strftime("%d.%m.%Y %H:%M")
        except Exception:
            last_str = html.escape(str(dcfg.last_run_at))
        lines.append(f"• Последний выпуск: {last_str} ({html.escape(dcfg.last_run_status or 'ok')})")
        if dcfg.last_run_summary:
            lines.append(f"  <i>{html.escape(dcfg.last_run_summary)}</i>")

    if dcfg.total_runs > 0 or dcfg.total_input_tokens > 0:
        tok_total = dcfg.total_input_tokens + dcfg.total_output_tokens
        lines.append(
            f"• Всего выпусков: <b>{dcfg.total_runs}</b> · токенов: "
            f"<b>{tok_total:,}</b> (in {dcfg.total_input_tokens:,} / out {dcfg.total_output_tokens:,})".replace(",", " ")
        )

    lines.extend(
        [
            "",
            "💡 <i>Работает в едином проходе с выгрузкой на Google Диск: скачанные публичные посты "
            "сразу анализируются Gemini без повторного скачивания из Telegram.</i>",
        ]
    )

    rows: List[List[InlineKeyboardButton]] = []
    if dcfg.target_channel_id is not None:
        toggle_text = "⏸ Выключить автопубликацию" if dcfg.enabled else "▶️ Включить автопубликацию"
        rows.append([InlineKeyboardButton(text=toggle_text, callback_data="digest:toggle")])

    channel_btn_text = "📢 Сменить канал" if dcfg.target_channel_id is not None else "📢 Подключить канал"
    channel_row = [InlineKeyboardButton(text=channel_btn_text, callback_data="digest:set_channel")]
    if dcfg.target_channel_id is not None:
        channel_row.append(InlineKeyboardButton(text="🔌 Отключить канал", callback_data="digest:clear_channel"))
    rows.append(channel_row)

    rows.append(
        [
            InlineKeyboardButton(text="🧪 Тест в личку (dry-run)", callback_data="digest:test"),
            InlineKeyboardButton(text="🚀 Опубликовать сейчас", callback_data="digest:publish_now"),
        ]
    )
    rows.append(
        [
            InlineKeyboardButton(
                text=f"🚫 Реклама: {'скрывать' if dcfg.filter_ads else 'показывать'}",
                callback_data="digest:toggle_ads",
            ),
            InlineKeyboardButton(
                text=f"📏 Лимит: {dcfg.max_messages} сообщ.",
                callback_data="digest:cycle_max_msg",
            ),
        ]
    )
    rows.append(
        [
            InlineKeyboardButton(text="✏️ Инструкции", callback_data="digest:set_instructions"),
        ]
    )
    if not scfg.enabled:
        sched_btn = InlineKeyboardButton(
            text=f"⏰ Вкл. раз в {bot_cfg.DIGEST_DEFAULT_HOURS} ч",
            callback_data=f"digest:set_sched:{bot_cfg.DIGEST_DEFAULT_HOURS}",
        )
    else:
        sched_btn = InlineKeyboardButton(text="⏰ Расписание", callback_data="menu:schedule")
    rows.append(
        [
            InlineKeyboardButton(text="🤖 Модели Gemini", callback_data="digest:models"),
            sched_btn,
        ]
    )

    rows.append(
        [
            InlineKeyboardButton(text="⬅️ В настройки", callback_data="menu:settings"),
            InlineKeyboardButton(text="🏠 В меню", callback_data="menu:refresh"),
        ]
    )
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=rows)


def build_digest_models_view(
    digest_cfg: DigestSettings,
    *,
    bot_cfg: BotConfig,
    available_models: Optional[Sequence[Dict[str, str]]] = None,
    fetch_error: str = "",
) -> tuple[str, InlineKeyboardMarkup]:
    """Строит экран выбора и проверки доступных моделей Gemini без правки кода."""
    dcfg = digest_cfg.normalized()
    active_chain = bot_cfg.get_digest_model_chain(dcfg.model_chain)
    mode_label = "пользовательская" if dcfg.model_chain else "авто (по умолчанию)"

    lines = [
        "🤖 <b>Настройка моделей Gemini для дайджеста</b>",
        "",
        f"• Режим: <b>{mode_label}</b>",
        "• Активная цепочка (при 429/503/404 бот автоматически переходит к следующей):",
    ]
    for idx, model_id in enumerate(active_chain, start=1):
        role = "основная" if idx == 1 else f"резерв #{idx - 1}"
        lines.append(f"  {idx}. <code>{html.escape(model_id)}</code> <i>({role})</i>")

    if fetch_error:
        lines.append("")
        lines.append(f"⚠️ <i>Не удалось загрузить live-список моделей: {html.escape(fetch_error)}</i>")
    elif available_models is not None:
        lines.append("")
        lines.append(
            f"📡 <b>Доступно на вашем ключе ({len(available_models)}):</b> "
            "<i>нажмите на модель, чтобы сделать её основной</i>"
        )

    rows: List[List[InlineKeyboardButton]] = []
    if available_models:
        for idx, item in enumerate(available_models[:10]):
            mid = item["id"]
            mark = "✅ " if mid == active_chain[0] else ""
            rows.append([InlineKeyboardButton(text=f"{mark}{mid}", callback_data=f"digest:mp:{idx}")])

    rows.append([InlineKeyboardButton(text="✏️ Ввести модель / цепочку вручную", callback_data="digest:model_custom")])
    if dcfg.model_chain:
        rows.append([InlineKeyboardButton(text="🔄 Сбросить на авто (по умолчанию)", callback_data="digest:model_reset")])
    rows.append([InlineKeyboardButton(text="⬅️ Назад к дайджесту", callback_data="menu:digest")])
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=rows)


def build_digest_test_choice_view() -> tuple[str, InlineKeyboardMarkup]:
    text = (
        "🧪 <b>Тестовый дайджест в личку (dry-run)</b>\n\n"
        "Выберите режим проверки:\n"
        "• <b>С синхронизацией</b> — сначала докачает свежие сообщения из публичных чатов (без Google Диска), затем соберёт сводку.\n"
        "• <b>Без синхронизации</b> — сразу соберёт сводку по уже скачанным локальным архивам (быстро)."
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🔄 С синхронизацией чатов", callback_data="digest:test:sync")],
            [InlineKeyboardButton(text="⚡ Без синхронизации (быстро)", callback_data="digest:test:nosync")],
            [InlineKeyboardButton(text="⬅️ Назад к дайджесту", callback_data="menu:digest")],
        ]
    )
    return text, kb


def build_download_keyboard(chats: List[Dict]) -> InlineKeyboardMarkup:
    rows: List[List[InlineKeyboardButton]] = []
    if chats:
        rows.append([InlineKeyboardButton(text="🔄 Синхронизировать все", callback_data="dl:__all__")])
    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="menu:refresh")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _normalize_search_text(text: str) -> str:
    """Нормализует строку для нечёткого поиска: регистр, ё->е, омоглифы кириллица/латиница, невидимые символы."""
    cleaned = str(text or "").replace("\ufe0f", "").replace("\u200d", "").casefold()
    cleaned = " ".join(cleaned.split())
    return cleaned.translate(_HOMOGLYPH_TRANS)


def search_private_dialogs(dialogs: List[Dict[str, Any]], query: str) -> List[Dict[str, Any]]:
    """
    Ищет чаты по названию:
    - без учёта регистра, ё/е и визуально одинаковых букв кириллицы/латиницы;
    - игнорирует эмодзи и спецсимволы в обязательных токенах;
    - сначала точное вхождение фразы, затем совпадение всех буквенно-цифровых слов, затем мягкое (>= 60%);
    - приватные чаты идут перед публичными при равном уровне совпадения.
    """
    norm_q = _normalize_search_text(query)
    if not norm_q:
        return []
    word_tokens = re.findall(r"[0-9a-zа-яё]+", norm_q)
    if not word_tokens:
        word_tokens = [t for t in norm_q.split() if t]

    exact_matches: List[Dict[str, Any]] = []
    all_token_matches: List[Dict[str, Any]] = []
    fuzzy_matches: List[tuple[int, Dict[str, Any]]] = []

    for dlg in dialogs:
        if not isinstance(dlg, dict):
            continue
        title = _normalize_search_text(str(dlg.get("title") or ""))
        if not title:
            continue
        if norm_q in title:
            exact_matches.append(dlg)
            continue
        if word_tokens and all(tok in title for tok in word_tokens):
            all_token_matches.append(dlg)
            continue
        if len(word_tokens) >= 3:
            matched_cnt = sum(1 for tok in word_tokens if tok in title)
            if matched_cnt >= 2 and (matched_cnt / len(word_tokens)) >= 0.6:
                fuzzy_matches.append((matched_cnt, dlg))

    fuzzy_matches.sort(key=lambda pair: (-pair[0], 0 if pair[1].get("is_private", True) else 1))
    return (
        sorted(exact_matches, key=lambda d: 0 if d.get("is_private", True) else 1)
        + sorted(all_token_matches, key=lambda d: 0 if d.get("is_private", True) else 1)
        + [d for _, d in fuzzy_matches]
    )


def build_private_search_results_keyboard(
    matches: List[Dict[str, Any]],
    *,
    page: int = 0,
    page_size: int = PRIVATE_PICKER_PAGE_SIZE,
) -> InlineKeyboardMarkup:
    total_pages = max(1, (len(matches) + page_size - 1) // page_size)
    safe_page = max(0, min(page, total_pages - 1))
    start = safe_page * page_size
    page_items = matches[start : start + page_size]

    rows: List[List[InlineKeyboardButton]] = []
    for dlg in page_items:
        key = str(dlg.get("key") or dlg.get("username") or "").lower()
        title = str(dlg.get("title") or key)
        if dlg.get("is_private", True):
            icon = _private_chat_icon(dlg.get("chat_type"))
            btn_text = f"{icon} {_truncate_btn_text(title, 36)}"
        else:
            uname = str(dlg.get("username") or "").lstrip("@")
            label = f"{title} (@{uname})" if uname else title
            btn_text = f"🌐 {_truncate_btn_text(label, 36)}"
        rows.append([InlineKeyboardButton(text=btn_text, callback_data=f"pa_pick:{key}")])

    if total_pages > 1:
        nav_row: List[InlineKeyboardButton] = []
        if safe_page > 0:
            nav_row.append(InlineKeyboardButton(text="⬅️ Пред.", callback_data=f"pa_page:{safe_page - 1}"))
        nav_row.append(InlineKeyboardButton(text=f"Стр. {safe_page + 1}/{total_pages}", callback_data="pa_noop"))
        if safe_page + 1 < total_pages:
            nav_row.append(InlineKeyboardButton(text="След. ➡️", callback_data=f"pa_page:{safe_page + 1}"))
        rows.append(nav_row)

    rows.append(
        [
            InlineKeyboardButton(text="🔍 Новый поиск", callback_data="menu:add_private"),
            InlineKeyboardButton(text="⬅️ В меню", callback_data="menu:refresh"),
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _format_private_search_results_text(query: str, total_matches: int) -> str:
    return (
        f"🔒 <b>Найдено приватных чатов: {total_matches}</b>\n"
        f"Запрос: <code>{html.escape(query)}</code>\n\n"
        "Выберите нужный чат кнопкой ниже (или отправьте другое название для нового поиска):"
    )


def _filter_chats_for_remove(chats: List[Dict], chat_filter: str) -> List[Dict]:
    flt = str(chat_filter or "all").lower()
    if flt == "private":
        return [c for c in chats if is_private_chat_entry(c)]
    if flt == "public":
        return [c for c in chats if not is_private_chat_entry(c)]
    return list(chats)


def build_remove_keyboard(
    chats: List[Dict],
    selected: Optional[Set[str]] = None,
    *,
    chat_filter: str = "all",
    page: int = 0,
    page_size: int = REMOVE_PAGE_SIZE,
) -> InlineKeyboardMarkup:
    sel = {s.lower() for s in (selected or set())}
    priv_cnt = sum(1 for c in chats if is_private_chat_entry(c))
    pub_cnt = len(chats) - priv_cnt

    flt = str(chat_filter or "all").lower()
    if flt not in ("all", "private", "public"):
        flt = "all"
    if (flt == "private" and priv_cnt == 0) or (flt == "public" and pub_cnt == 0):
        flt = "all"

    filtered = _filter_chats_for_remove(chats, flt)
    total_pages = max(1, (len(filtered) + page_size - 1) // page_size)
    safe_page = max(0, min(page, total_pages - 1))
    start = safe_page * page_size
    page_items = filtered[start : start + page_size]

    rows: List[List[InlineKeyboardButton]] = []

    if priv_cnt > 0 and pub_cnt > 0:
        def _rtab(label: str, key: str) -> InlineKeyboardButton:
            prefix = "• " if flt == key else ""
            return InlineKeyboardButton(text=f"{prefix}{label}", callback_data=f"rm_flt:{key}")

        rows.append(
            [
                _rtab(f"Все ({len(chats)})", "all"),
                _rtab(f"🔒 Приватные ({priv_cnt})", "private"),
                _rtab(f"🌐 Публичные ({pub_cnt})", "public"),
            ]
        )

    for item in page_items:
        uname = item["username"]
        mark = "☑️" if uname.lower() in sel else "⬜️"
        if is_private_chat_entry(item):
            title = str(item.get("title") or uname)
            btn_label = f"{mark} 🔒 {_truncate_btn_text(title, 34)}"
        else:
            btn_label = f"{mark} @{uname}"
        rows.append([InlineKeyboardButton(text=btn_label, callback_data=f"rm_tog:{uname}")])

    if total_pages > 1:
        nav_row: List[InlineKeyboardButton] = []
        if safe_page > 0:
            nav_row.append(InlineKeyboardButton(text="⬅️ Пред.", callback_data=f"rm_page:{safe_page - 1}"))
        nav_row.append(InlineKeyboardButton(text=f"Стр. {safe_page + 1}/{total_pages}", callback_data="rm_noop"))
        if safe_page + 1 < total_pages:
            nav_row.append(InlineKeyboardButton(text="След. ➡️", callback_data=f"rm_page:{safe_page + 1}"))
        rows.append(nav_row)

    if len(filtered) > 1:
        rows.append(
            [
                InlineKeyboardButton(text="☑️ Выбрать все", callback_data="rm_all"),
                InlineKeyboardButton(text="⬜️ Снять выбор", callback_data="rm_none"),
            ]
        )
    if sel:
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"🗑 Удалить выбранные ({len(sel)})",
                    callback_data="rm_apply",
                )
            ]
        )
    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="menu:refresh")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _format_remove_prompt(
    chats_count: int,
    selected: Set[str],
    note: str = "",
    *,
    chat_filter: str = "all",
    private_count: int = 0,
) -> str:
    prefix = f"{note}\n\n" if note else ""
    flt_note = ""
    if private_count > 0 and private_count < chats_count:
        flt_label = {
            "all": "все чаты",
            "private": "только приватные 🔒",
            "public": "только публичные 🌐",
        }.get(chat_filter, "все чаты")
        flt_note = f"\n<i>Фильтр: {flt_label}.</i>"
    return (
        f"{prefix}🗑 <b>Удаление чатов</b> (выбрано: {len(selected)} из {chats_count}){flt_note}\n"
        "Отметьте нужные чаты и нажмите <b>🗑 Удалить выбранные</b>.\n"
        "Также можно удалить списком: <code>/remove @chat1 @chat2</code>"
    )


def build_code_keypad_text(
    delivery: str,
    entered_len: int,
    code_length: int,
    error_note: str = "",
) -> str:
    """Формирует текст экрана ввода OTP без показа самих цифр в переписке."""
    total_slots = max(code_length, entered_len)
    masked = " ".join(["●"] * entered_len + ["○"] * max(0, total_slots - entered_len))
    lines = [
        f"📲 <b>Код отправлен:</b> {html.escape(delivery or 'в Telegram')}",
        "",
        "🛡 <b>Не пишите код сообщением в чат</b> — Telegram сразу аннулирует его. "
        "Наберите цифры кнопками ниже и нажмите <b>✅ Войти</b>:",
        "",
        f"Введено: <b>{masked}</b> ({entered_len}/{code_length})",
    ]
    if error_note:
        lines.extend(["", f"⚠️ <i>{html.escape(error_note)}</i>"])
    return "\n".join(lines)


def build_code_keypad_keyboard(entered_len: int, code_length: int) -> InlineKeyboardMarkup:
    submit_label = (
        f"✅ Войти ({entered_len}/{code_length})"
        if entered_len >= code_length
        else f"✅ Войти ({entered_len})"
    )
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="1", callback_data="kp:1"),
                InlineKeyboardButton(text="2", callback_data="kp:2"),
                InlineKeyboardButton(text="3", callback_data="kp:3"),
            ],
            [
                InlineKeyboardButton(text="4", callback_data="kp:4"),
                InlineKeyboardButton(text="5", callback_data="kp:5"),
                InlineKeyboardButton(text="6", callback_data="kp:6"),
            ],
            [
                InlineKeyboardButton(text="7", callback_data="kp:7"),
                InlineKeyboardButton(text="8", callback_data="kp:8"),
                InlineKeyboardButton(text="9", callback_data="kp:9"),
            ],
            [
                InlineKeyboardButton(text="⌫", callback_data="kp:bksp"),
                InlineKeyboardButton(text="0", callback_data="kp:0"),
                InlineKeyboardButton(text="🧹 Сброс", callback_data="kp:clear"),
            ],
            [InlineKeyboardButton(text=submit_label, callback_data="kp:submit")],
            [
                InlineKeyboardButton(text="🔄 Новый код", callback_data="auth:resend"),
                InlineKeyboardButton(text="❌ Отмена", callback_data="auth:cancel"),
            ],
        ]
    )


def _build_code_retry_keyboard(has_saved_phone: bool) -> InlineKeyboardMarkup:
    rows: List[List[InlineKeyboardButton]] = []
    if has_saved_phone:
        rows.append([InlineKeyboardButton(text="🔄 Запросить новый код", callback_data="auth:resend")])
    rows.append([InlineKeyboardButton(text="📱 Ввести другой номер", callback_data="auth:phone")])
    rows.append([InlineKeyboardButton(text="⬅️ В меню", callback_data="menu:refresh")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _build_error_action_keyboard(error_type: str) -> Optional[InlineKeyboardMarkup]:
    if error_type == "telethon_auth":
        return InlineKeyboardMarkup(
            inline_keyboard=[[InlineKeyboardButton(text="🔑 Войти в Telegram", callback_data="menu:auth")]]
        )
    if error_type == "gdrive_setup":
        return InlineKeyboardMarkup(
            inline_keyboard=[[InlineKeyboardButton(text="📖 Как настроить Google Диск", callback_data="gd:guide:1")]]
        )
    if error_type == "gdrive_auth":
        return InlineKeyboardMarkup(
            inline_keyboard=[[InlineKeyboardButton(text="☁️ Подключить Google Диск", callback_data="menu:gdrive")]]
        )
    if error_type == "gdocs_enable":
        return InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(
                        text="📄 Включить Google Docs API",
                        url="https://console.cloud.google.com/apis/library/docs.googleapis.com",
                    )
                ]
            ]
        )
    return None


def format_chat_sync_report(outcome: ChatSyncOutcome) -> str:
    uname_safe = html.escape(outcome.username)
    is_priv = is_private_chat_key(outcome.username)
    label_safe = html.escape(_format_chat_label(outcome.username, outcome.title, is_private=is_priv))
    if not outcome.ok:
        return f"❌ Не удалось выгрузить <b>{label_safe}</b>:\n{html.escape(outcome.error)}"

    title_safe = html.escape(outcome.title or f"@{outcome.username}")
    header_ref = f"<b>{label_safe}</b>" if is_priv else f"<b>@{uname_safe}</b> ({title_safe})"

    if outcome.initial_setup_done and outcome.drive_result is not None and outcome.live_result is not None:
        res = outcome.drive_result
        live_res = outcome.live_result
        lines = [
            f"✅ {header_ref} — первичная выгрузка готова",
            f"• Выгружено сообщений: <b>{outcome.total_messages:,}</b> | Слов: {outcome.total_words:,}".replace(",", " "),
        ]
        if outcome.period:
            lines.append(f"• Период: {html.escape(outcome.period)}")
        lines.append(
            f'• Google Диск: <a href="{html.escape(res.chat_folder_url)}">{html.escape(res.root_folder_name)}/{uname_safe}</a>'
        )
        for item in res.files:
            act = "создан" if item.action == "created" else "обновлён"
            lines.append(
                f'  ↳ 📄 <a href="{html.escape(item.url)}">{html.escape(item.name)}</a> '
                f"({act}, {_format_bytes_human(item.size_bytes)})"
            )
        lines.append(
            f'  ↳ 📝 <a href="{html.escape(live_res.active_doc_url)}">{html.escape(live_res.active_doc_name)}</a> '
            "(создан live Google Документ для автообновлений)"
        )
        lines.extend(
            [
                "",
                "📌 <b>Добавьте в Google NotebookLM (1 раз вручную):</b>",
                "1. Все стартовые <code>.md</code> файлы выше (история сообщений)",
                f"2. Live Google Документ <code>{html.escape(live_res.active_doc_name)}</code>",
                "<i>При всех следующих синхронизациях бот будет дописывать новые посты в этот Google Документ — NotebookLM подхватит их сам.</i>",
            ]
        )
        return "\n".join(lines)

    if outcome.live_sync_mode:
        live_res = outcome.live_result
        if live_res is None:
            lines = [
                f"✅ {header_ref}",
                f"• Новых текстовых сообщений нет (всего в архиве: {outcome.total_messages:,})".replace(",", " "),
            ]
            if outcome.live_doc_url:
                doc_label = html.escape(outcome.live_doc_name or f"{outcome.username}_live")
                lines.append(f'• Активный live-документ: <a href="{html.escape(outcome.live_doc_url)}">{doc_label}</a>')
            return "\n".join(lines)

        lines = [
            f"✅ {header_ref}",
            f"• Дописано в Google Документ: <b>+{outcome.new_messages}</b> сообщ. ({outcome.total_words:,} слов)".replace(",", " "),
            f"• Всего в архиве: {outcome.total_messages:,}".replace(",", " "),
        ]
        if outcome.period:
            lines.append(f"• Период новых записей: {html.escape(outcome.period)}")
        lines.append(
            f'• Google Диск: <a href="{html.escape(live_res.chat_folder_url)}">{html.escape(live_res.root_folder_name)}/{uname_safe}</a>'
        )
        for doc_info in live_res.docs_touched:
            act = "создан новый том" if doc_info.created else "обновлён"
            lines.append(
                f'  ↳ 📝 <a href="{html.escape(doc_info.url)}">{html.escape(doc_info.name)}</a> '
                f"(+{doc_info.added_entries} сообщ., {act}; {doc_info.doc_words:,} слов)".replace(",", " ")
            )

        newly_created = [d for d in live_res.docs_touched if d.created]
        if newly_created:
            lines.append("")
            lines.append("⚠️ <b>Создан новый Google Документ (предыдущий достиг лимита или был удалён)!</b>")
            lines.append("Добавьте новый документ вручную в Google NotebookLM:")
            for doc_info in newly_created:
                lines.append(f'  ↳ <a href="{html.escape(doc_info.url)}">{html.escape(doc_info.name)}</a>')
            lines.append("<i>Новые сообщения теперь автоматически пишутся в него.</i>")
        return "\n".join(lines)

    if outcome.total_messages == 0 or outcome.drive_result is None:
        return f"ℹ️ {header_ref}\nПока нет текстовых сообщений для выгрузки."

    res = outcome.drive_result
    lines = [
        f"✅ {header_ref}",
        f"• Новых сообщений: <b>+{outcome.new_messages}</b>",
        f"• Всего в архиве: {outcome.total_messages:,} | Слов: {outcome.total_words:,}".replace(",", " "),
    ]
    if outcome.period:
        lines.append(f"• Период: {html.escape(outcome.period)}")
    lines.append(
        f'• Google Диск: <a href="{html.escape(res.chat_folder_url)}">{html.escape(res.root_folder_name)}/{uname_safe}</a>'
    )
    for item in res.files:
        act = "создан" if item.action == "created" else "обновлён"
        lines.append(
            f'  ↳ <a href="{html.escape(item.url)}">{html.escape(item.name)}</a> '
            f"({act}, {_format_bytes_human(item.size_bytes)})"
        )
    if res.trashed_stale_count:
        lines.append(f"• Устаревших частей в корзину: {res.trashed_stale_count}")
    return "\n".join(lines)


def _format_batch_new_files_section(outcomes: List[ChatSyncOutcome]) -> str:
    """Собирает все созданные за синхронизацию файлы (.md и live Google Docs) в один общий блок."""
    grouped_rows: List[str] = []
    has_overflow = False

    for o in outcomes:
        if not o.ok:
            continue
        links: List[str] = []
        reason = ""
        if o.initial_setup_done and o.drive_result is not None and o.live_result is not None:
            reason = "первичная выгрузка"
            for fitem in o.drive_result.files:
                links.append(f'📄 <a href="{html.escape(fitem.url)}">{html.escape(fitem.name)}</a>')
            links.append(
                f'📝 <a href="{html.escape(o.live_result.active_doc_url)}">{html.escape(o.live_result.active_doc_name)}</a>'
            )
        elif o.live_sync_mode and o.live_result is not None:
            created_docs = [d for d in o.live_result.docs_touched if d.created]
            if created_docs:
                has_overflow = True
                reason = "новый том"
                for d in created_docs:
                    links.append(f'📝 <a href="{html.escape(d.url)}">{html.escape(d.name)}</a>')

        if links:
            joined = " · ".join(links)
            chat_label = html.escape(_format_chat_label(o.username, o.title))
            grouped_rows.append(f"• <b>{chat_label}</b> <i>({reason})</i>:\n  {joined}")

    if not grouped_rows:
        return ""

    header = (
        "⚠️ <b>Созданы новые файлы — добавьте вручную в Google NotebookLM:</b>"
        if has_overflow
        else "📌 <b>Новые файлы — добавьте вручную в Google NotebookLM (1 раз):</b>"
    )
    return "\n".join([header, *grouped_rows])


def build_batch_sync_report_parts(
    trigger_label: str,
    outcomes: List[ChatSyncOutcome],
    *,
    default_folder_name: str = "tg-sum-bot",
) -> tuple[str, str, str, str]:
    """Возвращает (overall_status, short_summary, summary_html, new_files_html)."""
    ok_count = sum(1 for o in outcomes if o.ok)
    err_count = len(outcomes) - ok_count
    total_new = sum(o.new_messages for o in outcomes if o.ok)
    total_md_files = sum(len(o.drive_result.files) for o in outcomes if o.drive_result is not None)
    total_live_docs = sum(len(o.live_result.docs_touched) for o in outcomes if o.live_result is not None)

    if err_count == 0:
        status = "ok"
        header_icon = "✅"
    elif ok_count > 0:
        status = "partial"
        header_icon = "⚠️"
    else:
        status = "error"
        header_icon = "❌"

    short_summary = (
        f"чатов: {ok_count}/{len(outcomes)}, +{total_new} сообщ., "
        f"Google Docs: {total_live_docs}, .md: {total_md_files}"
    )
    root_url = next(
        (
            o.live_result.root_folder_url
            if o.live_result is not None
            else (o.drive_result.root_folder_url if o.drive_result is not None else None)
            for o in outcomes
            if o.live_result is not None or o.drive_result is not None
        ),
        None,
    )
    root_name = next(
        (
            o.live_result.root_folder_name
            if o.live_result is not None
            else (o.drive_result.root_folder_name if o.drive_result is not None else None)
            for o in outcomes
            if o.live_result is not None or o.drive_result is not None
        ),
        default_folder_name,
    )

    lines = [
        f"{header_icon} <b>{html.escape(trigger_label)}</b>",
        f"• Обработано чатов: <b>{ok_count}/{len(outcomes)}</b> (ошибок: {err_count})",
        f"• Новых текстовых сообщений: <b>+{total_new}</b>",
    ]
    if total_live_docs:
        lines.append(f"• Задействовано Google Документов: <b>{total_live_docs}</b>")
    if total_md_files:
        lines.append(f"• Стартовых .md файлов: <b>{total_md_files}</b>")
    if root_url:
        lines.append(f'• Корневая папка: <a href="{html.escape(root_url)}">{html.escape(root_name)}</a>')
    lines.append("")

    for o in outcomes:
        chat_label = html.escape(_format_chat_label(o.username, o.title))
        if not o.ok:
            lines.append(f"❌ <b>{chat_label}</b>: {html.escape(o.error)}")
            continue
        if o.initial_setup_done and o.drive_result is not None and o.live_result is not None:
            md_count = len(o.drive_result.files)
            lines.append(
                f'✅ <b>{chat_label}</b>: первичная выгрузка ({o.total_messages:,} сообщ., '
                f'{md_count} .md + live-док, <a href="{html.escape(o.drive_result.chat_folder_url)}">папка</a>)'.replace(",", " ")
            )
            continue
        if o.live_sync_mode:
            if o.live_result is not None:
                lines.append(
                    f'✅ <b>{chat_label}</b>: +{o.new_messages} в Google Док '
                    f'(<a href="{html.escape(o.live_result.active_doc_url)}">{html.escape(o.live_result.active_doc_name)}</a>, '
                    f'<a href="{html.escape(o.live_result.chat_folder_url)}">папка</a>)'
                )
            else:
                doc_link = (
                    f'<a href="{html.escape(o.live_doc_url)}">{html.escape(o.live_doc_name or "live-док")}</a>'
                    if o.live_doc_url
                    else "live-док актуален"
                )
                lines.append(f"ℹ️ <b>{chat_label}</b>: новых сообщений нет ({doc_link})")
            continue
        if o.drive_result is None or o.total_messages == 0:
            lines.append(f"ℹ️ <b>{chat_label}</b>: текстовых сообщений пока нет")
        else:
            files_count = len(o.drive_result.files)
            lines.append(
                f'✅ <b>{chat_label}</b>: +{o.new_messages} (всего {o.total_messages:,}, '
                f'{files_count} файл., <a href="{html.escape(o.drive_result.chat_folder_url)}">папка</a>)'.replace(",", " ")
            )

    summary_html = "\n".join(lines)
    new_files_html = _format_batch_new_files_section(outcomes)
    return status, short_summary, summary_html, new_files_html


def _sort_gemini_models(models: List[Dict[str, str]]) -> List[Dict[str, str]]:
    """Сортирует модели Gemini: сначала актуальные flash / gemini-4-hydrogen, внутри — более новые версии сверху."""
    def _key(item: Dict[str, str]) -> tuple[int, int, int, int, int, str]:
        mid = str(item.get("id") or "").lower()
        if ("flash" in mid and "lite" not in mid and "omni" not in mid) or "hydrogen" in mid:
            tier = 0
        elif ("pro" in mid and "omni" not in mid) or any(t in mid for t in ("neon", "argon", "carbon")):
            tier = 1
        elif "omni" in mid:
            tier = 2
        elif "lite" in mid:
            tier = 3
        else:
            tier = 4

        is_top_entry = 0 if (mid == "gemini-4-hydrogen" or mid.endswith("-latest")) else 1
        m = _GEMINI_VERSION_RE.search(mid)
        major = int(m.group(1)) if m else 0
        minor = int(m.group(2)) if (m and m.group(2) is not None) else 0
        is_preview = 1 if "preview" in mid else 0
        return (tier, is_top_entry, -major, -minor, is_preview, mid)

    return sorted(models, key=_key)


def _parse_digest_channel_input(message: Message) -> tuple[Optional[Any], str]:
    """
    Извлекает идентификатор канала (int ID или '@username') из пересланного поста канала или текста пользователя.
    Возвращает (chat_ref, error_text).
    """
    fwd_origin = getattr(message, "forward_origin", None)
    if fwd_origin is not None:
        origin_chat = getattr(fwd_origin, "chat", None)
        if origin_chat is not None and getattr(origin_chat, "id", None) is not None:
            return int(origin_chat.id), ""
    fwd_from_chat = getattr(message, "forward_from_chat", None)
    if fwd_from_chat is not None and getattr(fwd_from_chat, "id", None) is not None:
        return int(fwd_from_chat.id), ""

    raw = (message.text or "").strip()
    if not raw:
        return None, "Перешлите пост из канала или отправьте @username / ID канала (вида -100...)."

    if re.fullmatch(r"-?\d{5,20}", raw):
        return int(raw), ""

    m_url = re.match(r"^(?:https?://)?(?:t\.me|telegram\.me)/([A-Za-z0-9_]{3,})(?:/.*)?$", raw, flags=re.IGNORECASE)
    if m_url:
        return f"@{m_url.group(1)}", ""

    cleaned = raw.lstrip("@").strip()
    if re.fullmatch(r"[A-Za-z0-9_]{3,}", cleaned):
        return f"@{cleaned}", ""

    return None, "Не удалось распознать канал. Перешлите пост из канала либо укажите @username или ID (-100...)."
