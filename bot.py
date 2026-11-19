import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
import html
import logging
import os
from pathlib import Path
import secrets
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ChatType, ParseMode
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command, CommandObject
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    BotCommand,
    BotCommandScopeAllGroupChats,
    BotCommandScopeChat,
    BotCommandScopeDefault,
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    TelegramObject,
)
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application
from aiohttp import web

from src.chat_downloader import is_private_chat_key, load_chat_archive, prune_chat_archive
from src.chat_store import (
    ChatListStore,
    clean_chat_reference,
    is_private_chat_entry,
    split_chat_references,
)
from src.config import BotConfig, config as default_config
from src.gdrive_client import (
    GDocsApiDisabledError,
    GDriveApiError,
    GDriveLiveSyncResult,
    GDriveNotAuthorizedError,
    GDriveNotConfiguredError,
    GDriveStatus,
    GDriveUploadResult,
    GoogleDriveManager,
)
from src.memory_utils import release_unused_memory
from src.notebook_export import export_notebooklm_markdown, render_live_doc_entries
from src.public_web import register_public_routes, start_public_web_server
from src.scheduler import (
    TIME_PRESETS,
    WEEKDAY_SHORT_RU,
    ScheduleSettings,
    ScheduleStore,
    compute_next_run,
    format_every_week_phrase,
    format_schedule_line,
    parse_time_hhmm,
    scheduler_loop,
    validate_timezone_name,
)
from src.telethon_auth import (
    PendingAuthNotFoundError,
    TelethonManager,
    TelethonNotAuthorizedError,
    TelethonNotConfiguredError,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logging.getLogger("telethon").setLevel(logging.WARNING)
logger = logging.getLogger("tg-export-bot")

router = Router()

# Runtime singletons
cfg: BotConfig = default_config
chat_store = ChatListStore(
    list_path=cfg.CHATS_LIST_PATH,
    archive_dir=cfg.CHATS_ARCHIVE_DIR,
    seed_path=cfg.CHATS_SEED_PATH,
)
telethon_mgr = TelethonManager(cfg)
gdrive_mgr = GoogleDriveManager(cfg)
schedule_store = ScheduleStore(cfg.SCHEDULE_CONFIG_PATH, default_timezone=cfg.BOT_TIMEZONE)
_qr_wait_tasks: Dict[int, asyncio.Task] = {}
_auth_ui_locks: Dict[int, asyncio.Lock] = {}
_last_auth_phones: Dict[int, str] = {}
_sync_pipeline_lock = asyncio.Lock()
_active_sync_task: Optional[asyncio.Task] = None
_active_sync_label: str = ""


def _get_auth_ui_lock(user_id: int) -> asyncio.Lock:
    lock = _auth_ui_locks.get(user_id)
    if lock is None:
        lock = asyncio.Lock()
        _auth_ui_locks[user_id] = lock
    return lock


class BotStates(StatesGroup):
    waiting_add_chat = State()
    waiting_auth_phone = State()
    waiting_auth_code = State()
    waiting_auth_2fa = State()
    waiting_gdrive_oauth_code = State()
    waiting_schedule_time = State()
    waiting_schedule_tz = State()


def is_user_allowed(
    user_id: int,
    bot_cfg: Optional[BotConfig] = None,
    chat_type: Optional[str] = None,
) -> bool:
    """Строгая fail-closed проверка владельца и приватного типа чата."""
    active_cfg = bot_cfg or cfg
    allowed_ids = active_cfg.get_allowed_user_ids()
    if not allowed_ids:
        return False
    if chat_type is not None and str(chat_type).lower() != ChatType.PRIVATE:
        return False
    return user_id in allowed_ids


class OwnerAccessMiddleware(BaseMiddleware):
    """Централизованная защита всех сообщений и callback-кнопок от посторонних и групповых чатов."""

    def __init__(self, cfg_provider: Optional[Callable[[], BotConfig]] = None) -> None:
        super().__init__()
        self._cfg_provider = cfg_provider or (lambda: cfg)

    async def __call__(
        self,
        handler: Callable[[TelegramObject, Dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: Dict[str, Any],
    ) -> Any:
        from_user = getattr(event, "from_user", None)
        chat = getattr(event, "chat", None)
        if chat is None and isinstance(event, CallbackQuery) and event.message is not None:
            chat = event.message.chat

        user_id = getattr(from_user, "id", None)
        chat_type = getattr(chat, "type", None)
        chat_id = getattr(chat, "id", None)

        if user_id is None or chat_type is None or not is_user_allowed(
            user_id,
            bot_cfg=self._cfg_provider(),
            chat_type=chat_type,
        ):
            username = getattr(from_user, "username", None)
            logger.warning(
                "⛔ Заблокирован несанкционированный доступ: user_id=%s username=%s chat_id=%s chat_type=%s",
                user_id,
                username,
                chat_id,
                chat_type,
            )
            if isinstance(event, CallbackQuery):
                try:
                    await event.answer("⛔ Доступ запрещён", show_alert=True)
                except Exception:
                    pass
            return None

        return await handler(event, data)


_access_middleware = OwnerAccessMiddleware()
router.message.middleware(_access_middleware)
router.callback_query.middleware(_access_middleware)


def resolve_webhook_url(bot_cfg: Optional[BotConfig] = None) -> str:
    """Определяет внешний URL вебхука из WEBHOOK_URL или системных переменных Railway."""
    active_cfg = bot_cfg or cfg
    raw = active_cfg.WEBHOOK_URL or os.getenv("RAILWAY_PUBLIC_DOMAIN", "").strip()
    if not raw:
        return ""
    if raw.startswith("http://"):
        raw = f"https://{raw[len('http://'):]}"
    elif not raw.startswith("https://"):
        raw = f"https://{raw}"
    return raw.rstrip("/")


def format_telethon_error(exc: Exception) -> str:
    """Преобразует исключения Telethon, Google Drive и хранилища в понятные сообщения на русском."""
    if isinstance(
        exc,
        (
            TelethonNotConfiguredError,
            TelethonNotAuthorizedError,
            PendingAuthNotFoundError,
            GDriveNotConfiguredError,
            GDriveNotAuthorizedError,
            GDriveApiError,
            ValueError,
        ),
    ):
        return str(exc)

    name = type(exc).__name__
    if name in ("UsernameNotOccupiedError", "UsernameInvalidError"):
        return "Чат или канал с таким @username не найден в Telegram."
    if name in ("ChannelPrivateError", "ChatAdminRequiredError"):
        return "Нет доступа к этому чату/каналу (возможно, он стал приватным или аккаунт заблокирован)."
    if name == "FloodWaitError":
        sec = getattr(exc, "seconds", 60)
        return f"Telegram ограничил частоту запросов. Повторите через {sec} сек."
    if name == "PhoneNumberInvalidError":
        return "Неверный номер телефона. Проверьте международный формат (+...)."
    if name in ("PhoneNumberBannedError", "PhoneNumberFloodError"):
        return "Telegram временно ограничил авторизацию для этого номера. Попробуйте позже или войдите по QR-коду."
    if name == "PhoneCodeInvalidError":
        return "Неверный код подтверждения. Попробуйте набрать цифры заново с помощью кнопок."
    if name == "PhoneCodeExpiredError":
        return (
            "Код подтверждения истёк (Telegram аннулирует код, если его отправить текстом в чат — "
            "иногда даже с пробелами). Запросите новый код и введите его кнопками ниже."
        )
    if name == "PasswordHashInvalidError":
        return "Неверный облачный пароль 2FA. Попробуйте ещё раз."
    return f"{name}: {exc}"


async def send_safe_message(
    bot: Bot,
    chat_id: int,
    text: str,
    parse_mode: Optional[str] = ParseMode.HTML,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> Optional[Message]:
    try:
        return await bot.send_message(
            chat_id=chat_id,
            text=text,
            parse_mode=parse_mode,
            reply_markup=reply_markup,
            disable_web_page_preview=True,
        )
    except Exception as e:
        logger.warning(f"Не удалось отправить HTML-сообщение ({e}), пробую plain text")
        try:
            return await bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode=None,
                reply_markup=reply_markup,
                disable_web_page_preview=True,
            )
        except Exception as err:
            logger.error(f"Ошибка отправки сообщения в chat_id={chat_id}: {err}")
            return None


async def _safe_edit_text(
    message: Message,
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    parse_mode: Optional[str] = ParseMode.HTML,
) -> None:
    try:
        await message.edit_text(
            text=text,
            parse_mode=parse_mode,
            reply_markup=reply_markup,
            disable_web_page_preview=True,
        )
    except TelegramBadRequest as e:
        if "message is not modified" in str(e).lower():
            return
        try:
            await message.edit_text(
                text=text,
                parse_mode=None,
                reply_markup=reply_markup,
                disable_web_page_preview=True,
            )
        except Exception:
            pass
    except Exception:
        pass


PRIVATE_PICKER_PAGE_SIZE = 8
REMOVE_PAGE_SIZE = 10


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


def build_main_menu_text(
    chats: List[Dict],
    mgr: TelethonManager,
    gdrive: Optional[GoogleDriveManager] = None,
    sched_store: Optional[ScheduleStore] = None,
) -> str:
    active_gdrive = gdrive or gdrive_mgr
    active_sched = sched_store or schedule_store

    if not mgr.has_credentials():
        auth_line = "🔴 Telegram API не настроен (нет <code>TG_API_ID</code> / <code>TG_API_HASH</code>)"
    elif mgr.has_saved_session():
        auth_line = "🟢 Telegram-сессия подключена (готова к выгрузке)"
    else:
        auth_line = "🟡 Требуется вход в Telegram-аккаунт (<b>⚙️ Настройки → 🔑 Telegram-аккаунт</b>)"

    gd_status = active_gdrive.get_cached_status()
    if not gd_status.configured:
        gd_line = "🔴 Google Диск не настроен — откройте <b>⚙️ Настройки → ☁️ Google Диск</b> для инструкции"
    elif gd_status.authorized:
        folder_name = html.escape(gd_status.root_folder_name or cfg.GOOGLE_DRIVE_FOLDER_NAME)
        if gd_status.root_folder_url:
            folder_ref = f'<a href="{html.escape(gd_status.root_folder_url)}">{folder_name}</a>'
        else:
            folder_ref = f"<code>{folder_name}</code>"
        gd_line = f"🟢 Google Диск подключён (папка {folder_ref})"
    else:
        gd_line = "🟡 Требуется подключение Google Диска (<b>⚙️ Настройки → ☁️ Google Диск</b>)"

    sched_cfg = active_sched.load()
    sched_line = f"⏰ <b>Автовыгрузка:</b> {html.escape(format_schedule_line(sched_cfg))}"

    lines = [
        "📚 <b>Telegram → Google Drive (NotebookLM) Экспортёр</b>",
        "",
        auth_line,
        gd_line,
        sched_line,
    ]
    if is_sync_busy():
        busy_desc = html.escape(_active_sync_label or "выгрузка чатов")
        lines.append(f"⏳ <b>Сейчас выполняется:</b> {busy_desc}")
    lines.extend(
        [
            "",
            f"📋 <b>Отслеживаемые чаты ({len(chats)}):</b>",
        ]
    )
    if not chats:
        lines.append("<i>Список пуст. Добавьте публичный @username или выберите приватный чат кнопками ниже.</i>")
    else:
        for idx, item in enumerate(chats, start=1):
            uname = html.escape(item["username"])
            title = html.escape(str(item.get("title") or ""))
            total = item.get("total_messages")
            last_sync = item.get("last_sync_at")
            if total is not None:
                sync_day = str(last_sync)[:10] if last_sync else ""
                date_note = f", обн. {sync_day}" if sync_day else ""
                stats_part = f" ({total:,} сообщ.{date_note})".replace(",", " ")
            else:
                stats_part = " (ещё не выгружен)"
            if is_private_chat_entry(item):
                priv_label = title or uname
                lines.append(f"{idx}. 🔒 {priv_label}{stats_part}")
            else:
                title_part = f" — {title}" if title else ""
                lines.append(f"{idx}. @{uname}{title_part}{stats_part}")

    lines.extend(
        [
            "",
            "💡 Выгружается только текст (без медиа) в <code>.md</code> + live Google Документ для NotebookLM. "
            "Файлы сохраняются на Google Диске, в чат приходит отчёт.",
        ]
    )
    return "\n".join(lines)


def build_main_menu_keyboard(chats: List[Dict]) -> InlineKeyboardMarkup:
    rows: List[List[InlineKeyboardButton]] = []
    if chats:
        rows.append([InlineKeyboardButton(text="🔄 Синхронизировать все", callback_data="dl:__all__")])

    rows.append(
        [
            InlineKeyboardButton(text="➕ Публичный чат", callback_data="menu:add"),
            InlineKeyboardButton(text="🔒 Приватный чат", callback_data="menu:add_private"),
        ]
    )
    rows.append([InlineKeyboardButton(text="🗑 Удалить чат", callback_data="menu:remove")])
    rows.append(
        [
            InlineKeyboardButton(text="⚙️ Настройки", callback_data="menu:settings"),
            InlineKeyboardButton(text="🔄 Обновить", callback_data="menu:refresh"),
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def build_settings_view(
    mgr: TelethonManager,
    gdrive: Optional[GoogleDriveManager] = None,
    sched_store: Optional[ScheduleStore] = None,
) -> tuple[str, InlineKeyboardMarkup]:
    """Строит экран настроек: Telegram-аккаунт, Google Диск и расписание."""
    active_gdrive = gdrive or gdrive_mgr
    active_sched = sched_store or schedule_store

    if not mgr.has_credentials():
        tg_status = "🔴 не настроен (нет TG_API_ID / TG_API_HASH)"
    elif mgr.has_saved_session():
        tg_status = "🟢 подключён"
    else:
        tg_status = "🟡 требуется вход"

    gd_status = active_gdrive.get_cached_status()
    if not gd_status.configured:
        gd_line = "🔴 не настроен"
    elif gd_status.authorized:
        folder = html.escape(gd_status.root_folder_name or cfg.GOOGLE_DRIVE_FOLDER_NAME)
        gd_line = f"🟢 подключён (папка <code>{folder}</code>)"
    else:
        gd_line = "🟡 требуется подключение"

    sched_line = html.escape(format_schedule_line(active_sched.load()))
    text = (
        "⚙️ <b>Настройки бота</b>\n\n"
        f"• 🔑 Telegram-аккаунт: {tg_status}\n"
        f"• ☁️ Google Диск: {gd_line}\n"
        f"• ⏰ Автовыгрузка: {sched_line}\n\n"
        "Выберите раздел:"
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🔑 Telegram-аккаунт", callback_data="menu:auth")],
            [InlineKeyboardButton(text="☁️ Google Диск", callback_data="menu:gdrive")],
            [InlineKeyboardButton(text="⏰ Расписание", callback_data="menu:schedule")],
            [InlineKeyboardButton(text="⬅️ В главное меню", callback_data="menu:refresh")],
        ]
    )
    return text, kb


def build_gdrive_panel_view(status: GDriveStatus) -> tuple[str, InlineKeyboardMarkup]:
    """Строит экран настроек Google Диска с понятной подсказкой под текущее состояние."""
    folder_raw = status.root_folder_name or cfg.GOOGLE_DRIVE_FOLDER_NAME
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
                [
                    InlineKeyboardButton(text="🔄 Проверить переменные", callback_data="menu:gdrive"),
                ],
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
) -> tuple[str, InlineKeyboardMarkup]:
    """Строит интерактивный пошаговый гайд (шаги 1–4) по настройке Google Диска."""
    normalized_step = step if 1 <= step <= 4 else 1
    safe_folder = html.escape(folder_name or cfg.GOOGLE_DRIVE_FOLDER_NAME)
    resolved_base = (public_base_url if public_base_url is not None else resolve_webhook_url(cfg)).strip().rstrip("/")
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
    phrase = format_every_week_phrase(norm.weekday, norm.hour, norm.minute)

    lines = [
        "⏰ <b>Настройка расписания автовыгрузки</b>",
        "",
        f"• Статус: {'🟢 <b>Включено</b>' if norm.enabled else '⏸ <b>Выключено</b>'}",
        f"• График (на все чаты): <b>{html.escape(phrase)}</b>",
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
            last_str = norm.last_run_at
        lines.append(f"• Последний автозапуск: {last_str} ({html.escape(norm.last_run_status or 'ok')})")
        if norm.last_run_summary:
            lines.append(f"  <i>{html.escape(norm.last_run_summary)}</i>")

    day_row_1 = [
        InlineKeyboardButton(
            text=f"{'✅ ' if norm.weekday == wd else ''}{WEEKDAY_SHORT_RU[wd]}",
            callback_data=f"sched:wd:{wd}",
        )
        for wd in range(4)
    ]
    day_row_2 = [
        InlineKeyboardButton(
            text=f"{'✅ ' if norm.weekday == wd else ''}{WEEKDAY_SHORT_RU[wd]}",
            callback_data=f"sched:wd:{wd}",
        )
        for wd in range(4, 7)
    ]

    time_btns = [
        InlineKeyboardButton(
            text=f"{'✅ ' if (norm.hour == h and norm.minute == m) else ''}{h:02d}:{m:02d}",
            callback_data=f"sched:time:{h:02d}:{m:02d}",
        )
        for h, m in TIME_PRESETS
    ]

    toggle_label = "⏸ Выключить расписание" if norm.enabled else "▶️ Включить расписание"
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=toggle_label, callback_data="sched:toggle")],
            day_row_1,
            day_row_2,
            time_btns[:3],
            time_btns[3:],
            [
                InlineKeyboardButton(text="✏️ Своё время (ЧЧ:ММ)", callback_data="sched:time_custom"),
                InlineKeyboardButton(text="🌍 Часовой пояс", callback_data="sched:tz_menu"),
            ],
            [InlineKeyboardButton(text="🚀 Запустить все чаты сейчас", callback_data="sched:run_now")],
            [
                InlineKeyboardButton(text="⬅️ В настройки", callback_data="menu:settings"),
                InlineKeyboardButton(text="🏠 В меню", callback_data="menu:refresh"),
            ],
        ]
    )
    return "\n".join(lines), kb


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


def build_download_keyboard(chats: List[Dict]) -> InlineKeyboardMarkup:
    rows: List[List[InlineKeyboardButton]] = []
    if chats:
        rows.append([InlineKeyboardButton(text="🔄 Синхронизировать все", callback_data="dl:__all__")])
    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="menu:refresh")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _filter_private_dialogs_by_category(
    dialogs: List[Dict[str, Any]], category: str
) -> List[Dict[str, Any]]:
    cat = str(category or "all").lower()
    if cat == "groups":
        return [d for d in dialogs if str(d.get("chat_type") or "") != "personal_chat"]
    if cat == "personal":
        return [d for d in dialogs if str(d.get("chat_type") or "") == "personal_chat"]
    return list(dialogs)


def build_private_add_keyboard(
    dialogs: List[Dict[str, Any]],
    selected: Optional[Set[str]] = None,
    *,
    category: str = "all",
    page: int = 0,
    page_size: int = PRIVATE_PICKER_PAGE_SIZE,
) -> InlineKeyboardMarkup:
    sel = {s.lower() for s in (selected or set())}
    groups_cnt = sum(1 for d in dialogs if str(d.get("chat_type") or "") != "personal_chat")
    personal_cnt = sum(1 for d in dialogs if str(d.get("chat_type") or "") == "personal_chat")
    cat = str(category or "all").lower()
    if cat not in ("all", "groups", "personal"):
        cat = "all"

    filtered = _filter_private_dialogs_by_category(dialogs, cat)
    total_pages = max(1, (len(filtered) + page_size - 1) // page_size)
    safe_page = max(0, min(page, total_pages - 1))
    start = safe_page * page_size
    page_items = filtered[start : start + page_size]

    rows: List[List[InlineKeyboardButton]] = []

    if groups_cnt > 0 and personal_cnt > 0:
        def _tab(label: str, key: str) -> InlineKeyboardButton:
            prefix = "• " if cat == key else ""
            return InlineKeyboardButton(text=f"{prefix}{label}", callback_data=f"pa_flt:{key}")

        rows.append(
            [
                _tab(f"Все ({len(dialogs)})", "all"),
                _tab(f"Группы/каналы ({groups_cnt})", "groups"),
                _tab(f"Личные ({personal_cnt})", "personal"),
            ]
        )

    for dlg in page_items:
        key = str(dlg.get("key") or dlg.get("username") or "").lower()
        title = str(dlg.get("title") or key)
        icon = _private_chat_icon(dlg.get("chat_type"))
        mark = "☑️" if key in sel else "⬜️"
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{mark} {icon} {_truncate_btn_text(title, 34)}",
                    callback_data=f"pa_tog:{key}",
                )
            ]
        )

    if total_pages > 1:
        nav_row: List[InlineKeyboardButton] = []
        if safe_page > 0:
            nav_row.append(InlineKeyboardButton(text="⬅️ Пред.", callback_data=f"pa_page:{safe_page - 1}"))
        nav_row.append(InlineKeyboardButton(text=f"Стр. {safe_page + 1}/{total_pages}", callback_data="pa_noop"))
        if safe_page + 1 < total_pages:
            nav_row.append(InlineKeyboardButton(text="След. ➡️", callback_data=f"pa_page:{safe_page + 1}"))
        rows.append(nav_row)

    if len(page_items) > 1 or sel:
        bulk_row: List[InlineKeyboardButton] = []
        if len(page_items) > 1:
            bulk_row.append(InlineKeyboardButton(text="☑️ Выбрать стр.", callback_data="pa_sel_page"))
        if sel:
            bulk_row.append(InlineKeyboardButton(text="⬜️ Снять выбор", callback_data="pa_clear"))
        if bulk_row:
            rows.append(bulk_row)

    if sel:
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"✅ Добавить выбранные ({len(sel)})",
                    callback_data="pa_apply",
                )
            ]
        )

    rows.append(
        [
            InlineKeyboardButton(text="🔄 Обновить список", callback_data="pa_reload"),
            InlineKeyboardButton(text="⬅️ В меню", callback_data="menu:refresh"),
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _format_private_add_prompt(
    total_available: int,
    selected: Set[str],
    *,
    category: str = "all",
    note: str = "",
) -> str:
    prefix = f"{note}\n\n" if note else ""
    cat_hint = {
        "all": "все недобавленные приватные чаты",
        "groups": "приватные группы и каналы",
        "personal": "личные диалоги",
    }.get(category, "все недобавленные приватные чаты")
    return (
        f"{prefix}🔒 <b>Добавление приватных чатов</b>\n"
        f"Доступно новых: <b>{total_available}</b> | Выбрано: <b>{len(selected)}</b>\n"
        f"<i>Фильтр: {cat_hint}. Уже добавленные чаты скрыты.</i>\n\n"
        "Отметьте нужные чаты и нажмите <b>✅ Добавить выбранные</b> — бот выгрузит их через вашу Telegram-сессию без добавления бота в сами чаты."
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


def _cancel_qr_task(user_id: int) -> None:
    task = _qr_wait_tasks.pop(user_id, None)
    if task is not None and not task.done():
        task.cancel()


async def _cleanup_all_pending_auth(user_id: int) -> None:
    _cancel_qr_task(user_id)
    gdrive_mgr.cancel_pending_oauth(user_id)
    await telethon_mgr.cancel_pending_auth(user_id)


def _cleanup_export_files(files: List[Path]) -> None:
    for path in files:
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass


def is_sync_busy() -> bool:
    return (
        telethon_mgr.is_locked()
        or _sync_pipeline_lock.locked()
        or (_active_sync_task is not None and not _active_sync_task.done())
    )


def _launch_background_sync(coro: Awaitable[Any], label: str) -> asyncio.Task:
    """Запускает долгую синхронизацию в фоновом Task, не блокируя обработчик апдейтов aiogram."""
    global _active_sync_task, _active_sync_label
    _active_sync_label = label

    async def _runner() -> None:
        global _active_sync_label
        try:
            await coro
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("Ошибка фоновой синхронизации (%s): %s", label, exc)
        finally:
            _active_sync_label = ""

    task = asyncio.create_task(_runner())
    _active_sync_task = task
    return task


async def _send_long_safe_message(
    bot: Bot,
    chat_id: int,
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    max_len: int = 3900,
) -> None:
    if len(text) <= max_len:
        await send_safe_message(bot, chat_id, text, reply_markup=reply_markup)
        return

    chunks: List[str] = []
    current_lines: List[str] = []
    cur_len = 0
    for line in text.splitlines():
        line_len = len(line) + 1
        if current_lines and cur_len + line_len > max_len:
            chunks.append("\n".join(current_lines))
            current_lines = [line]
            cur_len = line_len
        else:
            current_lines.append(line)
            cur_len += line_len
    if current_lines:
        chunks.append("\n".join(current_lines))

    for idx, chunk in enumerate(chunks):
        is_last = idx == len(chunks) - 1
        await send_safe_message(bot, chat_id, chunk, reply_markup=reply_markup if is_last else None)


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

    # Первичная настройка: созданы стартовые .md файлы + стартовый live Google Документ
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

    # Инкрементальная live-синхронизация (при уже существующем live Google Документе)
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
        return (
            f"ℹ️ {header_ref}\n"
            "Пока нет текстовых сообщений для выгрузки."
        )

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
        uname = html.escape(o.username)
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
        cfg.GOOGLE_DRIVE_FOLDER_NAME,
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


def format_batch_sync_report(
    trigger_label: str,
    outcomes: List[ChatSyncOutcome],
) -> tuple[str, str, str]:
    """Возвращает (overall_status, short_summary, full_html_report)."""
    status, short_summary, summary_html, new_files_html = build_batch_sync_report_parts(
        trigger_label, outcomes
    )
    full_report = f"{summary_html}\n\n{new_files_html}" if new_files_html else summary_html
    return status, short_summary, full_report


async def _sync_one_chat_pipeline(
    username: str,
    *,
    progress_callback: Optional[Callable[[int, int], Awaitable[None]]] = None,
    stage_callback: Optional[Callable[[str, int, int], Awaitable[None]]] = None,
    active_telethon: Optional[TelethonManager] = None,
    active_gdrive: Optional[GoogleDriveManager] = None,
    active_chat_store: Optional[ChatListStore] = None,
    active_cfg: Optional[BotConfig] = None,
) -> ChatSyncOutcome:
    tm = active_telethon or telethon_mgr
    gm = active_gdrive or gdrive_mgr
    cs = active_chat_store or chat_store
    acfg = active_cfg or cfg
    username = username.lstrip("@").strip().lower()

    if not gm.has_credentials():
        return ChatSyncOutcome(
            ok=False,
            username=username,
            error="Google Диск не настроен (нет GOOGLE_CLIENT_ID / GOOGLE_CLIENT_SECRET). Откройте /gdrive для инструкции.",
            fatal_auth=True,
            error_type="gdrive_setup",
        )
    if not gm.has_authorized_token():
        return ChatSyncOutcome(
            ok=False,
            username=username,
            error="Сначала подключите Google Диск (/gdrive) — файлы выгружаются только туда.",
            fatal_auth=True,
            error_type="gdrive_auth",
        )

    export_files: List[Path] = []
    pre_entry = cs.get_chat(username) or {}
    pre_title = str(pre_entry.get("title") or "")
    pre_access_hash = pre_entry.get("access_hash")
    try:
        sync_kwargs: Dict[str, Any] = {
            "username": username,
            "archive_dir": acfg.CHATS_ARCHIVE_DIR,
            "progress_callback": progress_callback,
        }
        if pre_access_hash is not None:
            sync_kwargs["access_hash"] = int(pre_access_hash)
        sync_res = await tm.sync_chat(**sync_kwargs)
        cs.update_chat_stats(username, sync_res)

        chat_entry = cs.get_chat(username) or {}
        archive_path = Path(sync_res["file"])
        new_msgs = int(sync_res.get("new_messages") or 0)
        sync_last_id = int(sync_res.get("last_message_id") or 0)
        existing_live_doc_id = str(chat_entry.get("live_doc_id") or "").strip()

        # Быстрый путь: если live-документ уже создан и новых сообщений после since_id точно нет,
        # не перечитываем с диска многомегабайтный JSON-архив.
        if existing_live_doc_id:
            since_id = int(
                chat_entry.get("live_doc_last_id")
                or chat_entry.get("archive_exported_last_id")
                or 0
            )
            live_doc_name = str(
                chat_entry.get("live_doc_name")
                or gm.live_doc_name_for_part(username, int(chat_entry.get("live_doc_part") or 1))
            )
            live_doc_url = str(chat_entry.get("live_doc_url") or gm.live_doc_url(existing_live_doc_id))
            if since_id > 0 and new_msgs == 0 and sync_last_id <= since_id:
                fast_title = str(sync_res.get("title") or chat_entry.get("title") or f"@{username}")
                fast_total = int(sync_res.get("total_messages") or chat_entry.get("total_messages") or 0)
                return ChatSyncOutcome(
                    ok=True,
                    username=username,
                    title=fast_title,
                    new_messages=0,
                    total_messages=fast_total,
                    total_words=0,
                    live_sync_mode=True,
                    live_doc_url=live_doc_url,
                    live_doc_name=live_doc_name,
                )

        archive_data, raw_messages, _, archive_last_id = await asyncio.to_thread(
            load_chat_archive, archive_path
        )
        raw_topics = archive_data.get("topics")
        topics_map: Optional[Dict[str, str]] = (
            {str(k): str(v) for k, v in raw_topics.items() if v}
            if isinstance(raw_topics, dict)
            else None
        )
        title = str(sync_res.get("title") or archive_data.get("name") or f"@{username}")

        # Последующая синхронизация: .md не пересоздаём, пишем только новые сообщения в live Google Doc.
        if existing_live_doc_id:
            since_id = int(
                chat_entry.get("live_doc_last_id")
                or chat_entry.get("archive_exported_last_id")
                or 0
            )
            entries = await asyncio.to_thread(
                render_live_doc_entries,
                raw_messages,
                username,
                after_msg_id=since_id,
                topics_map=topics_map,
            )
            pruned_base_count = int(archive_data.get("pruned_messages_count") or 0)
            total_text_msgs = pruned_base_count + sum(
                1
                for m in raw_messages
                if isinstance(m, dict) and str(m.get("text") or "").strip()
            )
            # Освобождаем разобранный архив до сетевых вызовов Google Docs API
            del archive_data, raw_messages
            live_doc_name = str(chat_entry.get("live_doc_name") or gm.live_doc_name_for_part(username, int(chat_entry.get("live_doc_part") or 1)))
            live_doc_url = str(chat_entry.get("live_doc_url") or gm.live_doc_url(existing_live_doc_id))

            if not entries:
                return ChatSyncOutcome(
                    ok=True,
                    username=username,
                    title=title,
                    new_messages=0,
                    total_messages=total_text_msgs,
                    total_words=0,
                    live_sync_mode=True,
                    live_doc_url=live_doc_url,
                    live_doc_name=live_doc_name,
                )

            entries_words = sum(e.word_count for e in entries)
            if stage_callback is not None:
                await stage_callback("live_append", len(entries), entries_words)

            last_committed_id = 0

            def _on_doc_committed(doc_info: Any, committed_id: int) -> None:
                nonlocal last_committed_id
                last_committed_id = max(last_committed_id, int(committed_id))
                cs.update_live_doc_state(
                    username,
                    live_doc_id=doc_info.file_id,
                    live_doc_url=doc_info.url,
                    live_doc_name=doc_info.name,
                    live_doc_part=doc_info.part_number,
                    live_doc_last_id=committed_id,
                )

            live_res = await gm.append_entries_to_live_docs(
                username=username,
                title=title,
                entries=entries,
                current_doc_id=existing_live_doc_id,
                current_doc_name=chat_entry.get("live_doc_name"),
                current_doc_url=chat_entry.get("live_doc_url"),
                current_doc_part=int(chat_entry.get("live_doc_part") or 1),
                prev_last_msg_id=since_id,
                max_chars=acfg.GOOGLE_DOC_MAX_CHARS,
                max_words=acfg.GOOGLE_DOC_MAX_WORDS,
                on_doc_committed=_on_doc_committed,
            )
            if last_committed_id > 0:
                await asyncio.to_thread(prune_chat_archive, archive_path, last_committed_id)
            first_day = entries[0].date_str.split(" ", 1)[0]
            last_day = entries[-1].date_str.split(" ", 1)[0]
            return ChatSyncOutcome(
                ok=True,
                username=username,
                title=title,
                new_messages=len(entries),
                total_messages=total_text_msgs,
                total_words=entries_words,
                period=f"{first_day} — {last_day}",
                live_result=live_res,
                live_sync_mode=True,
                live_doc_url=live_res.active_doc_url,
                live_doc_name=live_res.active_doc_name,
            )

        # Первичная синхронизация: стартовые .md файлы + стартовый live Google Документ.
        if stage_callback is not None:
            await stage_callback("export", 0, 0)

        export_res = await asyncio.to_thread(
            export_notebooklm_markdown,
            archive_path=archive_path,
            export_dir=acfg.EXPORTS_DIR,
            username=username,
            chat_title=title,
            max_words_per_file=acfg.NOTEBOOKLM_MAX_WORDS,
            max_bytes_per_file=acfg.NOTEBOOKLM_MAX_BYTES,
            preloaded_archive=(archive_data, raw_messages),
        )
        # Освобождаем разобранный архив до загрузки файлов на Google Диск
        del archive_data, raw_messages
        export_files = list(export_res.files)
        title = str(sync_res.get("title") or export_res.chat_title or f"@{username}")

        if export_res.total_messages == 0 or not export_files:
            return ChatSyncOutcome(
                ok=True,
                username=username,
                title=title,
                new_messages=new_msgs,
                total_messages=0,
                total_words=0,
            )

        if stage_callback is not None:
            await stage_callback("upload", len(export_files), export_res.total_words)

        drive_res = await gm.sync_chat_markdown_files(username=username, files=export_files)
        max_msg_id = max(
            archive_last_id,
            int(sync_res.get("last_message_id") or 0),
        )
        if stage_callback is not None:
            await stage_callback("live_init", 1, 0)

        live_res = await gm.create_initial_live_doc(
            username=username,
            title=title,
            baseline_msg_id=max_msg_id,
        )
        cs.update_live_doc_state(
            username,
            archive_exported_last_id=max_msg_id,
            live_doc_id=live_res.active_doc_id,
            live_doc_url=live_res.active_doc_url,
            live_doc_name=live_res.active_doc_name,
            live_doc_part=live_res.active_doc_part,
            live_doc_last_id=max_msg_id,
        )
        if max_msg_id > 0:
            await asyncio.to_thread(prune_chat_archive, archive_path, max_msg_id)

        first_period = str(export_res.part_stats[0]["period"]).split(" — ", 1)[0]
        last_period = str(export_res.part_stats[-1]["period"]).split(" — ", 1)[-1]
        full_period = f"{first_period} — {last_period}"
        return ChatSyncOutcome(
            ok=True,
            username=username,
            title=title,
            new_messages=new_msgs,
            total_messages=export_res.total_messages,
            total_words=export_res.total_words,
            period=full_period,
            drive_result=drive_res,
            live_result=live_res,
            initial_setup_done=True,
            live_sync_mode=True,
            live_doc_url=live_res.active_doc_url,
            live_doc_name=live_res.active_doc_name,
        )
    except TelethonNotAuthorizedError as e:
        return ChatSyncOutcome(
            ok=False,
            username=username,
            title=pre_title,
            error=format_telethon_error(e),
            fatal_auth=True,
            error_type="telethon_auth",
        )
    except GDriveNotAuthorizedError as e:
        return ChatSyncOutcome(
            ok=False,
            username=username,
            title=pre_title,
            error=format_telethon_error(e),
            fatal_auth=True,
            error_type="gdrive_auth",
        )
    except GDocsApiDisabledError as e:
        return ChatSyncOutcome(
            ok=False,
            username=username,
            title=pre_title,
            error=format_telethon_error(e),
            fatal_auth=True,
            error_type="gdocs_enable",
        )
    except Exception as e:
        return ChatSyncOutcome(
            ok=False,
            username=username,
            title=pre_title,
            error=format_telethon_error(e),
            fatal_auth=False,
        )
    finally:
        _cleanup_export_files(export_files)
        release_unused_memory()


async def perform_single_download(
    bot: Bot,
    tg_chat_id: int,
    username: str,
    status_message: Optional[Message] = None,
    *,
    active_telethon: Optional[TelethonManager] = None,
    active_gdrive: Optional[GoogleDriveManager] = None,
    active_chat_store: Optional[ChatListStore] = None,
    active_cfg: Optional[BotConfig] = None,
) -> bool:
    """Синхронизирует один чат через Telethon, сохраняет .md на Google Диск и шлёт отчёт в Telegram."""
    gm = active_gdrive or gdrive_mgr
    cs = active_chat_store or chat_store
    chat_entry = cs.get_chat(username) or {}
    label_safe = html.escape(_format_chat_label(username, chat_entry.get("title")))

    if not gm.has_credentials():
        await send_safe_message(
            bot,
            tg_chat_id,
            "🔴 Google Диск не настроен (нет <code>GOOGLE_CLIENT_ID</code> / <code>GOOGLE_CLIENT_SECRET</code>).\n"
            "Откройте /gdrive или нажмите кнопку ниже — внутри есть пошаговая инструкция.",
            reply_markup=_build_error_action_keyboard("gdrive_setup"),
        )
        return False
    if not gm.has_authorized_token():
        await send_safe_message(
            bot,
            tg_chat_id,
            "🟡 Сначала подключите Google Диск — файлы выгружаются только туда.",
            reply_markup=_build_error_action_keyboard("gdrive_auth"),
        )
        return False

    if status_message is None:
        status_message = await send_safe_message(
            bot,
            tg_chat_id,
            f"⏳ Синхронизирую <b>{label_safe}</b> (только текст, без медиа)...",
        )

    last_edit_ts = 0.0

    async def on_progress(scanned: int, new_msgs: int) -> None:
        nonlocal last_edit_ts
        now = time.monotonic()
        if status_message is None or (now - last_edit_ts) < 3.0:
            return
        last_edit_ts = now
        await _safe_edit_text(
            status_message,
            f"⏳ Загрузка <b>{label_safe}</b>...\n"
            f"Просмотрено: {scanned:,} | Новых текстовых: {new_msgs:,}".replace(",", " "),
        )

    async def on_stage(stage: str, file_count: int, total_words: int) -> None:
        if status_message is None:
            return
        if stage == "export":
            await _safe_edit_text(
                status_message,
                f"📝 Формирую стартовые <code>.md</code> для Google NotebookLM (<b>{label_safe}</b>)...",
            )
        elif stage == "upload":
            await _safe_edit_text(
                status_message,
                f"☁️ Загружаю на Google Диск (<b>{label_safe}</b>: "
                f"{file_count} .md файл., {total_words:,} слов)...".replace(",", " "),
            )
        elif stage == "live_init":
            await _safe_edit_text(
                status_message,
                f"📄 Создаю live Google Документ для автообновлений (<b>{label_safe}</b>)...",
            )
        elif stage == "live_append":
            await _safe_edit_text(
                status_message,
                f"📄 Дописываю в Google Документ (<b>{label_safe}</b>: "
                f"+{file_count} сообщ., {total_words:,} слов)...".replace(",", " "),
            )

    async with _sync_pipeline_lock:
        outcome = await _sync_one_chat_pipeline(
            username,
            progress_callback=on_progress,
            stage_callback=on_stage,
            active_telethon=active_telethon,
            active_gdrive=active_gdrive,
            active_chat_store=active_chat_store,
            active_cfg=active_cfg,
        )

    report = format_chat_sync_report(outcome)
    markup = _build_error_action_keyboard(outcome.error_type) if not outcome.ok else None
    if status_message is not None and len(report) <= 3900:
        await _safe_edit_text(status_message, report, reply_markup=markup)
    else:
        if status_message is not None:
            try:
                await status_message.delete()
            except Exception:
                pass
        await _send_long_safe_message(bot, tg_chat_id, report, reply_markup=markup)
    return outcome.ok


async def perform_batch_sync(
    bot: Bot,
    notify_chat_ids: List[int],
    trigger_label: str,
    *,
    interactive_chat_id: Optional[int] = None,
    only_usernames: Optional[List[str]] = None,
    active_telethon: Optional[TelethonManager] = None,
    active_gdrive: Optional[GoogleDriveManager] = None,
    active_chat_store: Optional[ChatListStore] = None,
    active_cfg: Optional[BotConfig] = None,
) -> tuple[str, str]:
    """Последовательно выгружает все (или выбранные) чаты в подпапки Google Диска и рассылает отчёт в Telegram."""
    tm = active_telethon or telethon_mgr
    gm = active_gdrive or gdrive_mgr
    cs = active_chat_store or chat_store
    targets = sorted(set(notify_chat_ids))

    async def _broadcast_error(msg: str, err_type: str = "") -> None:
        kb = _build_error_action_keyboard(err_type)
        for cid in targets:
            await send_safe_message(bot, cid, msg, reply_markup=kb)

    async with _sync_pipeline_lock:
        chats = cs.list_chats()
        if only_usernames is not None:
            allowed_set = {u.lstrip("@").strip().lower() for u in only_usernames if u}
            chats = [c for c in chats if str(c.get("username", "")).lower() in allowed_set]
        if not chats:
            note = f"ℹ️ <b>{html.escape(trigger_label)}</b>: список отслеживаемых чатов пуст."
            for cid in targets:
                await send_safe_message(bot, cid, note)
            return "skipped", "список чатов пуст"

        if not gm.has_credentials():
            await _broadcast_error(
                f"❌ <b>{html.escape(trigger_label)}</b>: Google Диск не настроен "
                "(нет <code>GOOGLE_CLIENT_ID</code> / <code>GOOGLE_CLIENT_SECRET</code>).\n"
                "Откройте /gdrive или нажмите кнопку ниже для пошаговой настройки.",
                err_type="gdrive_setup",
            )
            return "error", "Google Диск не настроен"

        if not gm.has_authorized_token():
            await _broadcast_error(
                f"⚠️ <b>{html.escape(trigger_label)}</b>: Google Диск не подключён. "
                "Откройте /gdrive и авторизуйтесь.",
                err_type="gdrive_auth",
            )
            return "error", "Google Диск не авторизован"

        if not tm.has_credentials() or not tm.has_saved_session():
            await _broadcast_error(
                f"⚠️ <b>{html.escape(trigger_label)}</b>: Telegram-сессия не подключена. Откройте /auth.",
                err_type="telethon_auth",
            )
            return "error", "Telegram-сессия не авторизована"

        status_message: Optional[Message] = None
        if interactive_chat_id is not None:
            status_message = await send_safe_message(
                bot,
                interactive_chat_id,
                f"⏳ <b>{html.escape(trigger_label)}</b>: запускаю выгрузку {len(chats)} чат(ов)...",
            )

        outcomes: List[ChatSyncOutcome] = []
        total = len(chats)

        async def _run_batch_loop() -> None:
            for idx, item in enumerate(chats, start=1):
                uname = item["username"]
                label_safe = html.escape(_format_chat_label_from_entry(item))
                prefix_label = f"⏳ <b>{html.escape(trigger_label)}</b> [{idx}/{total}]"
                if status_message is not None:
                    await _safe_edit_text(
                        status_message,
                        f"{prefix_label}: обрабатываю <b>{label_safe}</b>...",
                    )

                last_batch_edit_ts = 0.0

                async def _batch_on_progress(scanned: int, new_msgs: int) -> None:
                    nonlocal last_batch_edit_ts
                    now = time.monotonic()
                    if status_message is None or (now - last_batch_edit_ts) < 3.0:
                        return
                    last_batch_edit_ts = now
                    await _safe_edit_text(
                        status_message,
                        f"{prefix_label}: загрузка <b>{label_safe}</b>...\n"
                        f"Просмотрено: {scanned:,} | Новых текстовых: {new_msgs:,}".replace(",", " "),
                    )

                async def _batch_on_stage(stage: str, file_count: int, total_words: int) -> None:
                    if status_message is None:
                        return
                    if stage == "export":
                        await _safe_edit_text(
                            status_message,
                            f"{prefix_label}: формирую стартовые <code>.md</code> (<b>{label_safe}</b>)...",
                        )
                    elif stage == "upload":
                        await _safe_edit_text(
                            status_message,
                            f"{prefix_label}: загружаю на Google Диск (<b>{label_safe}</b>: "
                            f"{file_count} .md файл., {total_words:,} слов)...".replace(",", " "),
                        )
                    elif stage == "live_init":
                        await _safe_edit_text(
                            status_message,
                            f"{prefix_label}: создаю live Google Документ (<b>{label_safe}</b>)...",
                        )
                    elif stage == "live_append":
                        await _safe_edit_text(
                            status_message,
                            f"{prefix_label}: дописываю в Google Документ (<b>{label_safe}</b>: "
                            f"+{file_count} сообщ., {total_words:,} слов)...".replace(",", " "),
                        )

                outcome = await _sync_one_chat_pipeline(
                    uname,
                    progress_callback=_batch_on_progress,
                    stage_callback=_batch_on_stage,
                    active_telethon=tm,
                    active_gdrive=gm,
                    active_chat_store=cs,
                    active_cfg=active_cfg,
                )
                outcomes.append(outcome)
                if not outcome.ok and outcome.fatal_auth:
                    if outcome.error_type == "gdocs_enable":
                        kb = _build_error_action_keyboard("gdocs_enable")
                        for cid in targets:
                            await send_safe_message(bot, cid, f"❌ {html.escape(outcome.error)}", reply_markup=kb)
                    break

        try:
            batch_ctx = getattr(tm, "batch_session", None)
            if callable(batch_ctx):
                try:
                    async with batch_ctx():
                        await _run_batch_loop()
                except TelethonNotAuthorizedError as e:
                    await _broadcast_error(
                        f"⚠️ <b>{html.escape(trigger_label)}</b>: {html.escape(format_telethon_error(e))}",
                        err_type="telethon_auth",
                    )
                    return "error", "Telegram-сессия не авторизована"
            else:
                await _run_batch_loop()
        finally:
            if status_message is not None:
                try:
                    await status_message.delete()
                except Exception:
                    pass
            close_gm = getattr(gm, "close", None)
            if callable(close_gm):
                try:
                    await close_gm()
                except Exception:
                    pass
            release_unused_memory()

    status, short_summary, summary_html, new_files_html = build_batch_sync_report_parts(
        trigger_label, outcomes
    )
    full_report = f"{summary_html}\n\n{new_files_html}" if new_files_html else summary_html
    for cid in targets:
        if new_files_html and len(full_report) > 3900:
            await _send_long_safe_message(bot, cid, summary_html)
            await _send_long_safe_message(bot, cid, new_files_html)
        else:
            await _send_long_safe_message(bot, cid, full_report)
    return status, short_summary


# ==========================================
# Команды
# ==========================================

@router.message(Command("start", "help", "menu"))
async def cmd_start(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    await state.clear()
    await _cleanup_all_pending_auth(message.from_user.id)
    chats = chat_store.list_chats()
    await send_safe_message(
        message.bot,
        message.chat.id,
        build_main_menu_text(chats, telethon_mgr),
        reply_markup=build_main_menu_keyboard(chats),
    )


@router.message(Command("cancel"))
async def cmd_cancel(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    await state.clear()
    await _cleanup_all_pending_auth(message.from_user.id)
    chats = chat_store.list_chats()
    await send_safe_message(
        message.bot,
        message.chat.id,
        "Действие отменено.\n\n" + build_main_menu_text(chats, telethon_mgr),
        reply_markup=build_main_menu_keyboard(chats),
    )


async def _finish_add_chat(
    bot: Bot,
    tg_chat_id: int,
    raw_input: str,
    state: FSMContext,
    *,
    retry_prompt: bool = False,
    background_sync: bool = False,
    active_telethon: Optional[TelethonManager] = None,
    active_gdrive: Optional[GoogleDriveManager] = None,
    active_chat_store: Optional[ChatListStore] = None,
    active_cfg: Optional[BotConfig] = None,
) -> bool:
    """Добавляет один или несколько чатов и при готовности Telegram + Google Диска запускает первичную выгрузку."""
    tm = active_telethon or telethon_mgr
    gm = active_gdrive or gdrive_mgr
    cs = active_chat_store or chat_store

    tokens = split_chat_references(raw_input)
    if not tokens:
        suffix = "\nПопробуйте снова или отправьте /cancel." if retry_prompt else ""
        await send_safe_message(
            bot,
            tg_chat_id,
            f"⚠️ Пустой ввод. Укажите один или несколько <code>@username</code> / ссылок <code>https://t.me/...</code>.{suffix}",
        )
        return False

    added, already, errors = cs.add_chats(tokens)
    if not added and not already:
        err_lines = [f"• <code>{html.escape(raw)}</code>: {html.escape(reason)}" for raw, reason in errors[:10]]
        suffix = "\n\nПопробуйте снова или отправьте /cancel." if retry_prompt else ""
        await send_safe_message(
            bot,
            tg_chat_id,
            "⚠️ Не удалось распознать ни одного чата:\n" + "\n".join(err_lines) + suffix,
        )
        return False

    await state.clear()
    chats = cs.list_chats()

    summary_parts: List[str] = []
    if len(added) == 1:
        summary_parts.append(f"✅ Чат <b>@{html.escape(added[0])}</b> добавлен в список.")
    elif len(added) > 1:
        joined = ", ".join(f"<b>@{html.escape(u)}</b>" for u in added)
        summary_parts.append(f"✅ Добавлены чаты ({len(added)}): {joined}.")

    if len(already) == 1 and not added:
        summary_parts.append(f"ℹ️ Чат <b>@{html.escape(already[0])}</b> уже есть в списке.")
    elif already:
        joined_old = ", ".join(f"@{html.escape(u)}" for u in already)
        summary_parts.append(f"ℹ️ Уже были в списке ({len(already)}): {html.escape(joined_old)}.")

    if errors:
        err_items = ", ".join(f"<code>{html.escape(raw)}</code>" for raw, _ in errors[:5])
        summary_parts.append(f"⚠️ Пропущены некорректные ({len(errors)}): {err_items}.")

    prefix = "\n".join(summary_parts)
    await send_safe_message(
        bot,
        tg_chat_id,
        f"{prefix}\n\n{build_main_menu_text(chats, tm, gdrive=gm)}",
        reply_markup=build_main_menu_keyboard(chats),
    )

    if added:
        if (
            tm.has_credentials()
            and tm.has_saved_session()
            and gm.has_credentials()
            and gm.has_authorized_token()
            and not is_sync_busy()
        ):
            if len(added) == 1:
                coro = perform_single_download(
                    bot,
                    tg_chat_id,
                    added[0],
                    active_telethon=tm,
                    active_gdrive=gm,
                    active_chat_store=cs,
                    active_cfg=active_cfg,
                )
                task_label = f"первичная выгрузка @{added[0]}"
            else:
                coro = perform_batch_sync(
                    bot,
                    notify_chat_ids=[tg_chat_id],
                    trigger_label=f"📥 Первичная выгрузка ({len(added)} новых чатов)",
                    interactive_chat_id=tg_chat_id,
                    only_usernames=added,
                    active_telethon=tm,
                    active_gdrive=gm,
                    active_chat_store=cs,
                    active_cfg=active_cfg,
                )
                task_label = f"первичная выгрузка ({len(added)} чатов)"
            if background_sync:
                _launch_background_sync(coro, task_label)
            else:
                await coro
        elif is_sync_busy():
            targets_label = ", ".join(f"@{html.escape(u)}" for u in added)
            await send_safe_message(
                bot,
                tg_chat_id,
                f"⏳ Сейчас идёт другая синхронизация — после её завершения запустите выгрузку для "
                f"{targets_label}, чтобы создать стартовые <code>.md</code> и live-документы для NotebookLM.",
            )
        else:
            targets_label = ", ".join(f"@{html.escape(u)}" for u in added)
            await send_safe_message(
                bot,
                tg_chat_id,
                f"ℹ️ Подключите Telegram (/auth) и Google Диск (/gdrive), затем запустите выгрузку для "
                f"{targets_label}, чтобы создать стартовые <code>.md</code> и live-документы для NotebookLM.",
            )
    return True


@router.message(Command("add"))
async def cmd_add(message: Message, command: CommandObject, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    arg = (command.args or "").strip()
    if not arg:
        await state.set_state(BotStates.waiting_add_chat)
        await send_safe_message(
            message.bot,
            message.chat.id,
            "➕ Пришлите один или несколько публичных <code>@username</code> либо ссылок <code>https://t.me/username</code> "
            "(через пробел, запятую или с новой строки).\n"
            "Для приватных чатов нажмите кнопку ниже — бот покажет список ваших диалогов.\n"
            "Для отмены отправьте /cancel.",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text="🔒 Выбрать приватный чат из списка", callback_data="menu:add_private")],
                    [InlineKeyboardButton(text="⬅️ В меню", callback_data="menu:refresh")],
                ]
            ),
        )
        return

    await _finish_add_chat(message.bot, message.chat.id, arg, state, background_sync=True)


@router.message(Command("add_private"))
async def cmd_add_private(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    await state.clear()
    await _open_private_chat_picker(message.bot, message.chat.id, state)


@router.message(Command("remove"))
async def cmd_remove(message: Message, command: CommandObject, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    await state.clear()
    arg = (command.args or "").strip()
    if arg:
        tokens = split_chat_references(arg)
        existing_map = {c["username"]: _format_chat_label_from_entry(c) for c in chat_store.list_chats()}
        removed, not_found, errors = chat_store.remove_chats(tokens, delete_archive=True)
        parts: List[str] = []
        if len(removed) == 1:
            lbl = html.escape(existing_map.get(removed[0]) or _format_chat_label(removed[0]))
            parts.append(f"🗑 Чат <b>{lbl}</b> удалён из списка.")
        elif len(removed) > 1:
            joined = ", ".join(
                f"<b>{html.escape(existing_map.get(u) or _format_chat_label(u))}</b>" for u in removed
            )
            parts.append(f"🗑 Удалены чаты ({len(removed)}): {joined}.")
        if not_found:
            joined_nf = ", ".join(_format_chat_label(u) for u in not_found)
            parts.append(f"ℹ️ Не найдены в списке: {html.escape(joined_nf)}.")
        if errors:
            joined_err = ", ".join(f"<code>{html.escape(raw)}</code>" for raw, _ in errors[:5])
            parts.append(f"⚠️ Некорректный формат: {joined_err}.")
        chats = chat_store.list_chats()
        msg = "\n".join(parts) if parts else "ℹ️ Нечего удалять."
        await send_safe_message(
            message.bot,
            message.chat.id,
            f"{msg}\n\n{build_main_menu_text(chats, telethon_mgr)}",
            reply_markup=build_main_menu_keyboard(chats),
        )
        return

    chats = chat_store.list_chats()
    if not chats:
        await send_safe_message(message.bot, message.chat.id, "Список чатов пуст.")
        return
    priv_cnt = sum(1 for c in chats if is_private_chat_entry(c))
    await state.update_data(rm_selected=[], rm_filter="all", rm_page=0)
    await send_safe_message(
        message.bot,
        message.chat.id,
        _format_remove_prompt(len(chats), set(), chat_filter="all", private_count=priv_cnt),
        reply_markup=build_remove_keyboard(chats, chat_filter="all", page=0),
    )


@router.message(Command("download"))
async def cmd_download(message: Message, command: CommandObject, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    await state.clear()
    chats = chat_store.list_chats()
    arg = (command.args or "").strip()
    if not arg:
        if not chats:
            await send_safe_message(
                message.bot,
                message.chat.id,
                "Список чатов пуст. Сначала добавьте чат через /add.",
            )
            return
        await send_safe_message(
            message.bot,
            message.chat.id,
            "🔄 Нажмите кнопку ниже, чтобы синхронизировать все чаты с Google Диском "
            "(или укажите конкретный чат: <code>/download @username</code>):",
            reply_markup=build_download_keyboard(chats),
        )
        return

    if is_sync_busy():
        await send_safe_message(
            message.bot,
            message.chat.id,
            "⏳ Сейчас уже выполняется другая выгрузка. Подождите её завершения.",
        )
        return

    try:
        target = clean_chat_reference(arg)
    except ValueError as e:
        await send_safe_message(message.bot, message.chat.id, f"⚠️ {html.escape(str(e))}")
        return

    _launch_background_sync(
        perform_single_download(message.bot, message.chat.id, target),
        f"синхронизация @{target}",
    )


async def _show_gdrive_panel(
    bot: Bot,
    chat_id: int,
    edit_target: Optional[Message] = None,
) -> None:
    status = await gdrive_mgr.check_status()
    text, markup = build_gdrive_panel_view(status)
    if edit_target is not None:
        await _safe_edit_text(edit_target, text, reply_markup=markup)
    else:
        await send_safe_message(bot, chat_id, text, reply_markup=markup)


async def _show_schedule_panel(
    bot: Bot,
    chat_id: int,
    edit_target: Optional[Message] = None,
) -> None:
    settings = schedule_store.load()
    text, markup = build_schedule_panel_view(settings)
    if edit_target is not None:
        await _safe_edit_text(edit_target, text, reply_markup=markup)
    else:
        await send_safe_message(bot, chat_id, text, reply_markup=markup)


async def _show_settings_panel(
    bot: Bot,
    chat_id: int,
    edit_target: Optional[Message] = None,
) -> None:
    text, markup = build_settings_view(telethon_mgr, gdrive_mgr, schedule_store)
    if edit_target is not None:
        await _safe_edit_text(edit_target, text, reply_markup=markup)
    else:
        await send_safe_message(bot, chat_id, text, reply_markup=markup)


@router.message(Command("settings"))
async def cmd_settings(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    await state.clear()
    await _cleanup_all_pending_auth(message.from_user.id)
    await _show_settings_panel(message.bot, message.chat.id)


@router.message(Command("gdrive"))
async def cmd_gdrive(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    await state.clear()
    await _cleanup_all_pending_auth(message.from_user.id)
    await _show_gdrive_panel(message.bot, message.chat.id)


@router.message(Command("schedule"))
async def cmd_schedule(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    await state.clear()
    await _cleanup_all_pending_auth(message.from_user.id)
    await _show_schedule_panel(message.bot, message.chat.id)


async def _show_auth_panel(
    bot: Bot,
    chat_id: int,
    edit_target: Optional[Message] = None,
) -> None:
    status = await telethon_mgr.check_status()
    if not status.configured_creds:
        text = (
            "🔴 <b>Telegram API не настроен</b>\n\n"
            "Задайте переменные окружения <code>TG_API_ID</code> и <code>TG_API_HASH</code>."
        )
        markup = InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(text="⬅️ В настройки", callback_data="menu:settings"),
                    InlineKeyboardButton(text="🏠 В меню", callback_data="menu:refresh"),
                ]
            ]
        )
    elif status.authorized:
        uname = f"@{html.escape(status.username)}" if status.username else "без username"
        name = html.escape(status.full_name or "Пользователь")
        text = (
            "🟢 <b>Telegram-аккаунт подключён</b>\n\n"
            f"• Профиль: <b>{name}</b> ({uname})\n"
            f"• Источник сессии: <code>{html.escape(status.source)}</code>"
        )
        markup = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🔄 Перепривязать аккаунт", callback_data="auth:choose")],
                [InlineKeyboardButton(text="🚪 Выйти из сессии", callback_data="auth:logout")],
                [
                    InlineKeyboardButton(text="⬅️ В настройки", callback_data="menu:settings"),
                    InlineKeyboardButton(text="🏠 В меню", callback_data="menu:refresh"),
                ],
            ]
        )
    else:
        err_hint = f"\n<i>Причина: {html.escape(status.error)}</i>\n" if status.error else ""
        text = (
            "🔑 <b>Авторизация Telegram-аккаунта (Telethon)</b>\n"
            f"{err_hint}\n"
            "Bot API не позволяет скачивать историю чужих чатов/каналов, поэтому "
            "для выгрузки нужна одна пользовательская сессия Telegram.\n\n"
            "Выберите удобный способ входа:"
        )
        markup = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="📱 По номеру телефона", callback_data="auth:phone")],
                [InlineKeyboardButton(text="📷 По QR-коду (с другого устройства)", callback_data="auth:qr")],
                [
                    InlineKeyboardButton(text="⬅️ В настройки", callback_data="menu:settings"),
                    InlineKeyboardButton(text="🏠 В меню", callback_data="menu:refresh"),
                ],
            ]
        )

    if edit_target is not None:
        await _safe_edit_text(edit_target, text, reply_markup=markup)
    else:
        await send_safe_message(bot, chat_id, text, reply_markup=markup)


@router.message(Command("auth"))
async def cmd_auth(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    await state.clear()
    await _cleanup_all_pending_auth(message.from_user.id)
    await _show_auth_panel(message.bot, message.chat.id)


# ==========================================
# Callbacks
# ==========================================

@router.callback_query(F.data == "menu:refresh")
async def cb_menu_refresh(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    chats = chat_store.list_chats()
    if callback.message:
        await _safe_edit_text(
            callback.message,
            build_main_menu_text(chats, telethon_mgr),
            reply_markup=build_main_menu_keyboard(chats),
        )
    await callback.answer()


@router.callback_query(F.data == "menu:settings")
async def cb_menu_settings(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    if callback.message:
        await _show_settings_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer()


@router.callback_query(F.data == "menu:download")
async def cb_menu_download(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    chats = chat_store.list_chats()
    if callback.message:
        await _safe_edit_text(
            callback.message,
            build_main_menu_text(chats, telethon_mgr),
            reply_markup=build_main_menu_keyboard(chats),
        )
    await callback.answer()


@router.callback_query(F.data == "menu:add")
async def cb_menu_add(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.set_state(BotStates.waiting_add_chat)
    if callback.message:
        await send_safe_message(
            callback.message.bot,
            callback.message.chat.id,
            "➕ Отправьте один или несколько публичных <code>@username</code> или ссылок <code>https://t.me/username</code> "
            "(через пробел, запятую или с новой строки).\n"
            "Для приватных чатов нажмите кнопку ниже — бот покажет список ваших диалогов.\n"
            "Для отмены: /cancel",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text="🔒 Выбрать приватный чат из списка", callback_data="menu:add_private")],
                    [InlineKeyboardButton(text="⬅️ В меню", callback_data="menu:refresh")],
                ]
            ),
        )
    await callback.answer()


async def _open_private_chat_picker(
    bot: Bot,
    tg_chat_id: int,
    state: FSMContext,
    *,
    edit_target: Optional[Message] = None,
    active_telethon: Optional[TelethonManager] = None,
    active_chat_store: Optional[ChatListStore] = None,
) -> None:
    tm = active_telethon or telethon_mgr
    cs = active_chat_store or chat_store

    if not tm.has_credentials() or not tm.has_saved_session():
        text = (
            "🟡 Для выбора приватных чатов сначала подключите Telegram-аккаунт (<b>/auth</b>).\n"
            "Бот не добавляется в приватные чаты — история читается через вашу личную сессию Telethon."
        )
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🔑 Подключить Telegram-аккаунт", callback_data="menu:auth")],
                [InlineKeyboardButton(text="⬅️ В меню", callback_data="menu:refresh")],
            ]
        )
        if edit_target is not None:
            await _safe_edit_text(edit_target, text, reply_markup=kb)
        else:
            await send_safe_message(bot, tg_chat_id, text, reply_markup=kb)
        return

    if is_sync_busy() or tm.is_locked():
        text = "⏳ Сейчас выполняется другая операция с Telegram-сессией. Подождите её завершения и попробуйте снова."
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🔄 Попробовать снова", callback_data="menu:add_private")],
                [InlineKeyboardButton(text="⬅️ В меню", callback_data="menu:refresh")],
            ]
        )
        if edit_target is not None:
            await _safe_edit_text(edit_target, text, reply_markup=kb)
        else:
            await send_safe_message(bot, tg_chat_id, text, reply_markup=kb)
        return

    loading_msg = edit_target
    if loading_msg is not None:
        await _safe_edit_text(loading_msg, "⏳ Загружаю список приватных чатов из вашего Telegram-аккаунта...")
    else:
        loading_msg = await send_safe_message(
            bot, tg_chat_id, "⏳ Загружаю список приватных чатов из вашего Telegram-аккаунта..."
        )

    try:
        all_private_dialogs = await tm.list_private_dialogs()
    except TelethonNotAuthorizedError as e:
        text = f"🟡 {html.escape(str(e))}"
        kb = _build_error_action_keyboard("telethon_auth")
        if loading_msg is not None:
            await _safe_edit_text(loading_msg, text, reply_markup=kb)
        else:
            await send_safe_message(bot, tg_chat_id, text, reply_markup=kb)
        return
    except Exception as e:
        text = f"❌ Не удалось получить список приватных чатов:\n{html.escape(format_telethon_error(e))}"
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🔄 Попробовать снова", callback_data="menu:add_private")],
                [InlineKeyboardButton(text="⬅️ В меню", callback_data="menu:refresh")],
            ]
        )
        if loading_msg is not None:
            await _safe_edit_text(loading_msg, text, reply_markup=kb)
        else:
            await send_safe_message(bot, tg_chat_id, text, reply_markup=kb)
        return

    unadded = cs.filter_unadded_private_dialogs(all_private_dialogs)
    await state.update_data(
        pa_dialogs=unadded,
        pa_selected=[],
        pa_category="all",
        pa_page=0,
    )

    if not unadded:
        text = (
            "ℹ️ <b>Новых приватных чатов не найдено.</b>\n"
            "Все приватные чаты из вашего аккаунта уже добавлены в список (или их нет в диалогах)."
        )
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🔄 Обновить список", callback_data="pa_reload")],
                [InlineKeyboardButton(text="⬅️ В меню", callback_data="menu:refresh")],
            ]
        )
        if loading_msg is not None:
            await _safe_edit_text(loading_msg, text, reply_markup=kb)
        else:
            await send_safe_message(bot, tg_chat_id, text, reply_markup=kb)
        return

    prompt = _format_private_add_prompt(len(unadded), set(), category="all")
    kb = build_private_add_keyboard(unadded, set(), category="all", page=0)
    if loading_msg is not None:
        await _safe_edit_text(loading_msg, prompt, reply_markup=kb)
    else:
        await send_safe_message(bot, tg_chat_id, prompt, reply_markup=kb)


async def _render_private_add_selection(
    callback: CallbackQuery,
    state: FSMContext,
    *,
    selected: Optional[Set[str]] = None,
    category: Optional[str] = None,
    page: Optional[int] = None,
    note: str = "",
) -> None:
    data = await state.get_data()
    raw_dialogs = list(data.get("pa_dialogs") or [])
    dialogs = chat_store.filter_unadded_private_dialogs(raw_dialogs)
    valid_keys = {str(d.get("key") or "").lower() for d in dialogs}

    cur_selected = set(data.get("pa_selected") or []) if selected is None else set(selected)
    clean_selected = {k.lower() for k in cur_selected if k.lower() in valid_keys}
    cur_category = str(data.get("pa_category") or "all") if category is None else str(category)
    cur_page = int(data.get("pa_page") or 0) if page is None else int(page)

    filtered = _filter_private_dialogs_by_category(dialogs, cur_category)
    if not filtered and dialogs and cur_category != "all":
        cur_category = "all"
        filtered = dialogs
    total_pages = max(1, (len(filtered) + PRIVATE_PICKER_PAGE_SIZE - 1) // PRIVATE_PICKER_PAGE_SIZE)
    cur_page = max(0, min(cur_page, total_pages - 1))

    await state.update_data(
        pa_dialogs=dialogs,
        pa_selected=sorted(clean_selected),
        pa_category=cur_category,
        pa_page=cur_page,
    )
    if not callback.message:
        return
    if not dialogs:
        chats = chat_store.list_chats()
        prefix = f"{note}\n\n" if note else ""
        await _safe_edit_text(
            callback.message,
            f"{prefix}{build_main_menu_text(chats, telethon_mgr)}",
            reply_markup=build_main_menu_keyboard(chats),
        )
        return
    await _safe_edit_text(
        callback.message,
        _format_private_add_prompt(len(dialogs), clean_selected, category=cur_category, note=note),
        reply_markup=build_private_add_keyboard(
            dialogs,
            clean_selected,
            category=cur_category,
            page=cur_page,
        ),
    )


@router.callback_query(F.data == "menu:add_private")
async def cb_menu_add_private(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await callback.answer()
    if callback.message:
        await _open_private_chat_picker(
            callback.message.bot,
            callback.message.chat.id,
            state,
            edit_target=callback.message,
        )


@router.callback_query(F.data == "pa_reload")
async def cb_private_add_reload(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await callback.answer("Обновляю список...")
    if callback.message:
        await _open_private_chat_picker(
            callback.message.bot,
            callback.message.chat.id,
            state,
            edit_target=callback.message,
        )


@router.callback_query(F.data == "pa_noop")
async def cb_private_add_noop(callback: CallbackQuery) -> None:
    await callback.answer()


@router.callback_query(F.data.startswith("pa_tog:"))
async def cb_private_add_toggle(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    target = (callback.data or "").split(":", 1)[1].strip().lower()
    data = await state.get_data()
    selected = set(data.get("pa_selected") or [])
    if target in selected:
        selected.remove(target)
    else:
        selected.add(target)
    await _render_private_add_selection(callback, state, selected=selected)
    await callback.answer()


@router.callback_query(F.data.startswith("pa_flt:"))
async def cb_private_add_filter(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    cat = (callback.data or "").split(":", 1)[1].strip().lower()
    await _render_private_add_selection(callback, state, category=cat, page=0)
    await callback.answer()


@router.callback_query(F.data.startswith("pa_page:"))
async def cb_private_add_page(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    raw_page = (callback.data or "").split(":", 1)[1].strip()
    try:
        page = int(raw_page)
    except ValueError:
        page = 0
    await _render_private_add_selection(callback, state, page=page)
    await callback.answer()


@router.callback_query(F.data == "pa_sel_page")
async def cb_private_add_select_page(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    data = await state.get_data()
    dialogs = chat_store.filter_unadded_private_dialogs(list(data.get("pa_dialogs") or []))
    cat = str(data.get("pa_category") or "all")
    page = int(data.get("pa_page") or 0)
    filtered = _filter_private_dialogs_by_category(dialogs, cat)
    start = page * PRIVATE_PICKER_PAGE_SIZE
    page_keys = {str(d.get("key") or "").lower() for d in filtered[start : start + PRIVATE_PICKER_PAGE_SIZE]}
    selected = set(data.get("pa_selected") or []) | page_keys
    await _render_private_add_selection(callback, state, selected=selected)
    await callback.answer()


@router.callback_query(F.data == "pa_clear")
async def cb_private_add_clear(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await _render_private_add_selection(callback, state, selected=set())
    await callback.answer()


@router.callback_query(F.data == "pa_apply")
async def cb_private_add_apply(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    data = await state.get_data()
    selected_keys = {str(k).lower() for k in (data.get("pa_selected") or [])}
    dialogs = list(data.get("pa_dialogs") or [])
    if not selected_keys:
        await callback.answer("Сначала выберите хотя бы один приватный чат.", show_alert=True)
        return

    chosen = [d for d in dialogs if str(d.get("key") or "").lower() in selected_keys]
    added_entries, already_entries = chat_store.add_private_chats(chosen)
    await state.clear()

    chats = chat_store.list_chats()
    summary_parts: List[str] = []
    if len(added_entries) == 1:
        lbl = html.escape(_format_chat_label_from_entry(added_entries[0]))
        summary_parts.append(f"✅ Приватный чат <b>{lbl}</b> добавлен в список.")
    elif len(added_entries) > 1:
        joined = ", ".join(f"<b>{html.escape(_format_chat_label_from_entry(e))}</b>" for e in added_entries)
        summary_parts.append(f"✅ Добавлены приватные чаты ({len(added_entries)}): {joined}.")
    if already_entries and not added_entries:
        summary_parts.append("ℹ️ Выбранные чаты уже были в списке.")

    prefix = "\n".join(summary_parts) if summary_parts else "ℹ️ Ничего не добавлено."
    await callback.answer(f"Добавлено: {len(added_entries)}" if added_entries else "Уже в списке")

    if not callback.message:
        return

    await _safe_edit_text(
        callback.message,
        f"{prefix}\n\n{build_main_menu_text(chats, telethon_mgr)}",
        reply_markup=build_main_menu_keyboard(chats),
    )

    added_keys = [e["username"] for e in added_entries]
    if added_keys:
        if (
            telethon_mgr.has_credentials()
            and telethon_mgr.has_saved_session()
            and gdrive_mgr.has_credentials()
            and gdrive_mgr.has_authorized_token()
            and not is_sync_busy()
        ):
            if len(added_keys) == 1:
                coro = perform_single_download(
                    callback.message.bot,
                    callback.message.chat.id,
                    added_keys[0],
                )
                task_label = f"первичная выгрузка {_format_chat_label_from_entry(added_entries[0])}"
            else:
                coro = perform_batch_sync(
                    callback.message.bot,
                    notify_chat_ids=[callback.message.chat.id],
                    trigger_label=f"📥 Первичная выгрузка ({len(added_keys)} приватных чатов)",
                    interactive_chat_id=callback.message.chat.id,
                    only_usernames=added_keys,
                )
                task_label = f"первичная выгрузка ({len(added_keys)} приватных чатов)"
            _launch_background_sync(coro, task_label)
        elif is_sync_busy():
            targets_label = ", ".join(html.escape(_format_chat_label_from_entry(e)) for e in added_entries)
            await send_safe_message(
                callback.message.bot,
                callback.message.chat.id,
                f"⏳ Сейчас идёт другая синхронизация — после её завершения запустите выгрузку для {targets_label}.",
            )
        else:
            targets_label = ", ".join(html.escape(_format_chat_label_from_entry(e)) for e in added_entries)
            await send_safe_message(
                callback.message.bot,
                callback.message.chat.id,
                f"ℹ️ Подключите Google Диск (/gdrive), затем запустите выгрузку для {targets_label}.",
            )


@router.callback_query(F.data == "menu:remove")
async def cb_menu_remove(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    chats = chat_store.list_chats()
    if callback.message:
        if not chats:
            await callback.answer("Список чатов уже пуст.", show_alert=True)
            return
        priv_cnt = sum(1 for c in chats if is_private_chat_entry(c))
        await state.update_data(rm_selected=[], rm_filter="all", rm_page=0)
        await _safe_edit_text(
            callback.message,
            _format_remove_prompt(len(chats), set(), chat_filter="all", private_count=priv_cnt),
            reply_markup=build_remove_keyboard(chats, chat_filter="all", page=0),
        )
    await callback.answer()


async def _render_remove_selection(
    callback: CallbackQuery,
    state: FSMContext,
    selected: Set[str],
    note: str = "",
    *,
    chat_filter: Optional[str] = None,
    page: Optional[int] = None,
) -> None:
    data = await state.get_data()
    chats = chat_store.list_chats()
    valid_names = {c["username"] for c in chats}
    clean_selected = {u for u in selected if u in valid_names}
    priv_cnt = sum(1 for c in chats if is_private_chat_entry(c))
    pub_cnt = len(chats) - priv_cnt

    cur_filter = str(data.get("rm_filter") or "all") if chat_filter is None else str(chat_filter)
    if (cur_filter == "private" and priv_cnt == 0) or (cur_filter == "public" and pub_cnt == 0):
        cur_filter = "all"
    cur_page = int(data.get("rm_page") or 0) if page is None else int(page)
    filtered = _filter_chats_for_remove(chats, cur_filter)
    total_pages = max(1, (len(filtered) + REMOVE_PAGE_SIZE - 1) // REMOVE_PAGE_SIZE)
    cur_page = max(0, min(cur_page, total_pages - 1))

    await state.update_data(rm_selected=sorted(clean_selected), rm_filter=cur_filter, rm_page=cur_page)
    if not callback.message:
        return
    if not chats:
        prefix = f"{note}\n\n" if note else ""
        await _safe_edit_text(
            callback.message,
            f"{prefix}{build_main_menu_text(chats, telethon_mgr)}",
            reply_markup=build_main_menu_keyboard(chats),
        )
        return
    await _safe_edit_text(
        callback.message,
        _format_remove_prompt(
            len(chats),
            clean_selected,
            note=note,
            chat_filter=cur_filter,
            private_count=priv_cnt,
        ),
        reply_markup=build_remove_keyboard(
            chats,
            selected=clean_selected,
            chat_filter=cur_filter,
            page=cur_page,
        ),
    )


@router.callback_query(F.data == "rm_noop")
async def cb_remove_noop(callback: CallbackQuery) -> None:
    await callback.answer()


@router.callback_query(F.data.startswith("rm_flt:"))
async def cb_remove_filter(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    flt = (callback.data or "").split(":", 1)[1].strip().lower()
    data = await state.get_data()
    selected = set(data.get("rm_selected") or [])
    await _render_remove_selection(callback, state, selected, chat_filter=flt, page=0)
    await callback.answer()


@router.callback_query(F.data.startswith("rm_page:"))
async def cb_remove_page(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    raw_page = (callback.data or "").split(":", 1)[1].strip()
    try:
        page = int(raw_page)
    except ValueError:
        page = 0
    data = await state.get_data()
    selected = set(data.get("rm_selected") or [])
    await _render_remove_selection(callback, state, selected, page=page)
    await callback.answer()


@router.callback_query(F.data.startswith("rm_tog:"))
async def cb_remove_toggle(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    target = (callback.data or "").split(":", 1)[1].strip().lstrip("@").lower()
    data = await state.get_data()
    selected = set(data.get("rm_selected") or [])
    if target in selected:
        selected.remove(target)
    else:
        selected.add(target)
    await _render_remove_selection(callback, state, selected)
    await callback.answer()


@router.callback_query(F.data == "rm_all")
async def cb_remove_select_all(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    data = await state.get_data()
    cur_filter = str(data.get("rm_filter") or "all")
    chats = chat_store.list_chats()
    filtered = _filter_chats_for_remove(chats, cur_filter)
    selected = set(data.get("rm_selected") or []) | {c["username"] for c in filtered}
    await _render_remove_selection(callback, state, selected)
    await callback.answer()


@router.callback_query(F.data == "rm_none")
async def cb_remove_clear(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await _render_remove_selection(callback, state, set())
    await callback.answer()


@router.callback_query(F.data == "rm_apply")
async def cb_remove_apply(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    data = await state.get_data()
    selected = list(data.get("rm_selected") or [])
    if not selected:
        await callback.answer("Сначала выберите хотя бы один чат.", show_alert=True)
        return
    existing_map = {c["username"]: _format_chat_label_from_entry(c) for c in chat_store.list_chats()}
    removed, _not_found, _errors = chat_store.remove_chats(selected, delete_archive=True)
    if removed:
        removed_str = ", ".join(
            f"<b>{html.escape(existing_map.get(u) or _format_chat_label(u))}</b>" for u in removed
        )
        note = f"🗑 Удалено ({len(removed)}): {removed_str}"
        answer_text = f"Удалено чатов: {len(removed)}"
    else:
        note = "⚠️ Выбранные чаты уже отсутствуют в списке."
        answer_text = "Чаты не найдены"
    await _render_remove_selection(callback, state, set(), note=note)
    await callback.answer(answer_text)


@router.callback_query(F.data.startswith("rm:"))
async def cb_remove_chat(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    target = (callback.data or "").split(":", 1)[1]
    existing_entry = None
    try:
        existing_entry = chat_store.get_chat(target)
        username, removed = chat_store.remove_chat(target, delete_archive=True)
    except ValueError as e:
        await callback.answer(str(e), show_alert=True)
        return

    lbl = _format_chat_label(username, existing_entry.get("title") if existing_entry else None)
    note = f"🗑 Удалено: <b>{html.escape(lbl)}</b>" if removed else ""
    data = await state.get_data()
    selected = set(data.get("rm_selected") or [])
    selected.discard(username)
    await _render_remove_selection(callback, state, selected, note=note)
    await callback.answer(f"Удалён {lbl}" if removed else "Чат не найден")


@router.callback_query(F.data.startswith("dl:"))
async def cb_download_chat(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    if not callback.message:
        await callback.answer()
        return

    if is_sync_busy():
        await callback.answer("Другая выгрузка уже выполняется, подождите.", show_alert=True)
        return

    target = (callback.data or "").split(":", 1)[1]
    await callback.answer("Запускаю синхронизацию...")

    if target == "__all__":
        _launch_background_sync(
            perform_batch_sync(
                callback.message.bot,
                notify_chat_ids=[callback.message.chat.id],
                trigger_label="🔄 Ручная синхронизация всех чатов",
                interactive_chat_id=callback.message.chat.id,
            ),
            "ручная синхронизация всех чатов",
        )
        return

    _launch_background_sync(
        perform_single_download(callback.message.bot, callback.message.chat.id, target),
        f"синхронизация @{target}",
    )


@router.callback_query(F.data == "menu:gdrive")
async def cb_menu_gdrive(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    if callback.message:
        await _show_gdrive_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer()


@router.callback_query(F.data.startswith("gd:guide:"))
async def cb_gdrive_guide(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    raw_step = (callback.data or "").removeprefix("gd:guide:")
    try:
        step = int(raw_step)
    except ValueError:
        step = 1
    if callback.message:
        text, markup = build_gdrive_guide_view(step)
        await _safe_edit_text(callback.message, text, reply_markup=markup)
    await callback.answer()


@router.callback_query(F.data == "gd:connect")
async def cb_gdrive_connect(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await _cleanup_all_pending_auth(callback.from_user.id)
    try:
        auth_url = gdrive_mgr.start_oauth(callback.from_user.id)
    except Exception as e:
        await callback.answer(format_telethon_error(e), show_alert=True)
        return

    await state.set_state(BotStates.waiting_gdrive_oauth_code)
    if callback.message:
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🔗 Открыть вход Google", url=auth_url)],
                [InlineKeyboardButton(text="❌ Отмена", callback_data="gd:cancel")],
            ]
        )
        await send_safe_message(
            callback.message.bot,
            callback.message.chat.id,
            "🔐 <b>Подключение Google Диска — пошагово</b>\n\n"
            "1. Нажмите <b>🔗 Открыть вход Google</b> и выберите ваш личный Google-аккаунт.\n"
            "2. Если появится экран <i>«Google hasn't verified this app / Приложение не проверено»</i>:\n"
            "   нажмите <b>Advanced</b> (Дополнительно) → <b>Go to ... (unsafe)</b>.\n"
            "3. На экране разрешений обязательно <b>поставьте галочку</b> доступа к файлам приложения "
            "(<code>drive.file</code>) и нажмите <b>Continue</b>.\n"
            "4. Браузер перейдёт на <code>http://localhost/?code=...</code> и покажет ошибку подключения "
            "(<code>ERR_CONNECTION_REFUSED</code> / «Не удаётся получить доступ к сайту») — <b>это нормально!</b>\n"
            "5. Нажмите на адресную строку браузера, скопируйте <b>всю ссылку целиком</b> "
            "(на телефоне нажмите «Копировать», даже если видно только <code>localhost</code>) "
            "и отправьте её ответным сообщением сюда — сообщение с кодом сразу удалится.",
            reply_markup=kb,
        )
    await callback.answer()


@router.callback_query(F.data == "gd:check_folder")
async def cb_gdrive_check_folder(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    try:
        await gdrive_mgr.ensure_root_folder()
        await callback.answer("Папка проверена и готова!")
    except Exception as e:
        await callback.answer(format_telethon_error(e)[:180], show_alert=True)
    if callback.message:
        await _show_gdrive_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)


@router.callback_query(F.data == "gd:logout")
async def cb_gdrive_logout(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    await gdrive_mgr.disconnect(revoke_remote=True)
    await callback.answer("Google Диск отключён")
    if callback.message:
        await _show_gdrive_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)


@router.callback_query(F.data == "gd:cancel")
async def cb_gdrive_cancel(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    if callback.message:
        try:
            await callback.message.delete()
        except Exception:
            pass
        await _show_gdrive_panel(callback.message.bot, callback.message.chat.id)
    await callback.answer("Отменено")


@router.callback_query(F.data == "menu:schedule")
async def cb_menu_schedule(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    if callback.message:
        await _show_schedule_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer()


@router.callback_query(F.data == "sched:toggle")
async def cb_sched_toggle(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    current = schedule_store.load()
    updated = schedule_store.update(enabled=not current.enabled)
    if callback.message:
        text, kb = build_schedule_panel_view(updated)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer("Расписание включено" if updated.enabled else "Расписание выключено")


@router.callback_query(F.data.startswith("sched:wd:"))
async def cb_sched_weekday(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    raw_wd = (callback.data or "").split(":", 2)[2]
    try:
        wd = int(raw_wd)
        updated = schedule_store.update(weekday=wd)
    except ValueError as e:
        await callback.answer(str(e), show_alert=True)
        return
    if callback.message:
        text, kb = build_schedule_panel_view(updated)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer(f"Выбран день: {WEEKDAY_SHORT_RU[updated.weekday]}")


@router.callback_query(F.data == "sched:time_custom")
async def cb_sched_time_custom(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.set_state(BotStates.waiting_schedule_time)
    if callback.message:
        await send_safe_message(
            callback.message.bot,
            callback.message.chat.id,
            "🕒 Введите время запуска в формате <b>ЧЧ:ММ</b> (например <code>09:30</code> или <code>21:00</code>).\n"
            "Для отмены отправьте /cancel.",
        )
    await callback.answer()


@router.callback_query(F.data.startswith("sched:time:"))
async def cb_sched_time_preset(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    raw_hhmm = (callback.data or "").split(":", 2)[2]
    try:
        hour, minute = parse_time_hhmm(raw_hhmm)
        updated = schedule_store.update(hour=hour, minute=minute)
    except ValueError as e:
        await callback.answer(str(e), show_alert=True)
        return
    if callback.message:
        text, kb = build_schedule_panel_view(updated)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer(f"Время: {updated.hour:02d}:{updated.minute:02d}")


@router.callback_query(F.data == "sched:tz_menu")
async def cb_sched_tz_menu(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    current = schedule_store.load()
    if callback.message:
        await _safe_edit_text(
            callback.message,
            f"🌍 Выберите часовой пояс для расписания\n"
            f"Сейчас: <code>{html.escape(current.timezone)}</code>",
            reply_markup=build_schedule_timezone_keyboard(current.timezone),
        )
    await callback.answer()


@router.callback_query(F.data == "sched:tz_custom")
async def cb_sched_tz_custom(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.set_state(BotStates.waiting_schedule_tz)
    if callback.message:
        await send_safe_message(
            callback.message.bot,
            callback.message.chat.id,
            "🌍 Отправьте IANA-название часового пояса (например <code>America/Montevideo</code> или <code>Europe/Madrid</code>).\n"
            "Для отмены отправьте /cancel.",
        )
    await callback.answer()


@router.callback_query(F.data.startswith("sched:tz:"))
async def cb_sched_tz_select(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    tz_id = (callback.data or "").split(":", 2)[2]
    try:
        updated = schedule_store.update(timezone_name=tz_id)
    except ValueError as e:
        await callback.answer(str(e), show_alert=True)
        return
    if callback.message:
        text, kb = build_schedule_panel_view(updated)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer(f"Пояс: {updated.timezone}")


@router.callback_query(F.data == "sched:run_now")
async def cb_sched_run_now(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    if not callback.message:
        await callback.answer()
        return
    if is_sync_busy():
        await callback.answer("Другая выгрузка уже выполняется, подождите.", show_alert=True)
        return
    await callback.answer("Запускаю массовую выгрузку...")
    _launch_background_sync(
        perform_batch_sync(
            callback.message.bot,
            notify_chat_ids=[callback.message.chat.id],
            trigger_label="🚀 Внеплановая выгрузка всех чатов",
            interactive_chat_id=callback.message.chat.id,
        ),
        "внеплановая выгрузка всех чатов",
    )


@router.callback_query(F.data == "menu:auth")
async def cb_menu_auth(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    if callback.message:
        await _show_auth_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer()


@router.callback_query(F.data == "auth:choose")
async def cb_auth_choose(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    if callback.message:
        markup = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="📱 По номеру телефона", callback_data="auth:phone")],
                [InlineKeyboardButton(text="📷 По QR-коду", callback_data="auth:qr")],
                [InlineKeyboardButton(text="⬅️ Назад", callback_data="menu:auth")],
            ]
        )
        await _safe_edit_text(
            callback.message,
            "Выберите способ авторизации нового Telegram-аккаунта:",
            reply_markup=markup,
        )
    await callback.answer()


@router.callback_query(F.data == "auth:logout")
async def cb_auth_logout(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await telethon_mgr.logout(revoke_remote=False)
    await callback.answer("Сессия удалена", show_alert=False)
    if callback.message:
        await _show_auth_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)


@router.callback_query(F.data == "auth:phone")
async def cb_auth_phone(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await _cleanup_all_pending_auth(callback.from_user.id)
    await state.set_state(BotStates.waiting_auth_phone)
    if callback.message:
        await send_safe_message(
            callback.message.bot,
            callback.message.chat.id,
            "📱 Введите номер телефона в международном формате (например: <code>+59899123456</code>).\n"
            "Для отмены: /cancel",
        )
    await callback.answer()


@router.callback_query(F.data == "auth:qr")
async def cb_auth_qr(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    if not callback.message:
        await callback.answer()
        return

    user_id = callback.from_user.id
    chat_id = callback.message.chat.id
    bot = callback.message.bot
    await state.clear()
    await _cleanup_all_pending_auth(user_id)
    await callback.answer("Генерирую QR-код...")

    try:
        png_bytes, _ = await telethon_mgr.start_qr_auth(user_id)
    except Exception as e:
        await send_safe_message(
            bot, chat_id, f"❌ Ошибка генерации QR-кода: {html.escape(format_telethon_error(e))}"
        )
        return

    qr_markup = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🔄 Обновить QR", callback_data="auth:qr")],
            [InlineKeyboardButton(text="📱 Войти по телефону", callback_data="auth:phone")],
            [InlineKeyboardButton(text="❌ Отмена", callback_data="auth:cancel")],
        ]
    )
    qr_msg = await bot.send_photo(
        chat_id=chat_id,
        photo=BufferedInputFile(png_bytes, filename="tg_login_qr.png"),
        caption=(
            "📷 Откройте <b>Настройки → Устройства → Подключить устройство</b> в Telegram "
            "и отсканируйте этот QR-код (~28 сек)."
        ),
        parse_mode=ParseMode.HTML,
        reply_markup=qr_markup,
    )

    async def _wait_qr() -> None:
        try:
            outcome, info = await telethon_mgr.wait_qr_auth(user_id, timeout=28.0)
            if outcome == "ok" and info is not None:
                chats = chat_store.list_chats()
                name = html.escape(info.get("full_name") or "")
                try:
                    await qr_msg.edit_caption(caption="✅ QR-код подтверждён!", reply_markup=None)
                except Exception:
                    pass
                await send_safe_message(
                    bot,
                    chat_id,
                    f"✅ Аккаунт <b>{name}</b> подключён!\n\n{build_main_menu_text(chats, telethon_mgr)}",
                    reply_markup=build_main_menu_keyboard(chats),
                )
            elif outcome == "2fa_required":
                await state.set_state(BotStates.waiting_auth_2fa)
                await send_safe_message(
                    bot,
                    chat_id,
                    "🔐 На аккаунте включена двухфакторная аутентификация.\n"
                    "Отправьте облачный пароль (сообщение с паролем будет удалено после ввода).\n"
                    "Для отмены: /cancel",
                )
            elif outcome == "timeout":
                try:
                    await qr_msg.edit_caption(
                        caption="⏳ QR-код истёк. Нажмите <b>🔄 Обновить QR</b> или выберите вход по телефону.",
                        parse_mode=ParseMode.HTML,
                        reply_markup=qr_markup,
                    )
                except Exception:
                    pass
        except asyncio.CancelledError:
            raise
        except PendingAuthNotFoundError:
            pass
        except Exception as e:
            await send_safe_message(
                bot, chat_id, f"❌ Ошибка QR-авторизации: {html.escape(format_telethon_error(e))}"
            )
        finally:
            _qr_wait_tasks.pop(user_id, None)

    _qr_wait_tasks[user_id] = asyncio.create_task(_wait_qr())


@router.callback_query(F.data == "auth:cancel")
async def cb_auth_cancel(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    if callback.message:
        try:
            await callback.message.delete()
        except Exception:
            pass
        chats = chat_store.list_chats()
        await send_safe_message(
            callback.message.bot,
            callback.message.chat.id,
            build_main_menu_text(chats, telethon_mgr),
            reply_markup=build_main_menu_keyboard(chats),
        )
    await callback.answer("Отменено")


# ==========================================
# FSM шаги ввода текста
# ==========================================

@router.message(BotStates.waiting_add_chat)
async def fsm_add_chat(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    text = (message.text or "").strip()
    await _finish_add_chat(
        message.bot,
        message.chat.id,
        text,
        state,
        retry_prompt=True,
        background_sync=True,
    )


async def _begin_phone_challenge_ui(
    bot: Bot,
    chat_id: int,
    user_id: int,
    raw_phone: str,
    state: FSMContext,
) -> bool:
    _cancel_qr_task(user_id)
    try:
        challenge = await telethon_mgr.start_phone_auth(user_id, raw_phone)
    except Exception as e:
        await send_safe_message(
            bot,
            chat_id,
            f"❌ {html.escape(format_telethon_error(e))}\nПопробуйте ещё раз или отправьте /cancel.",
        )
        return False

    _last_auth_phones[user_id] = challenge.phone
    await state.set_state(BotStates.waiting_auth_code)
    await send_safe_message(
        bot,
        chat_id,
        build_code_keypad_text(challenge.delivery, 0, challenge.code_length),
        reply_markup=build_code_keypad_keyboard(0, challenge.code_length),
    )
    return True


async def _handle_code_result(
    bot: Bot,
    chat_id: int,
    user_id: int,
    state: FSMContext,
    outcome: str,
    info: Optional[Dict],
    keypad_message: Optional[Message] = None,
) -> None:
    if outcome == "2fa_required":
        await state.set_state(BotStates.waiting_auth_2fa)
        if keypad_message is not None:
            await _safe_edit_text(
                keypad_message,
                "✅ Код подтверждён. Теперь требуется облачный пароль 2FA.",
                reply_markup=None,
            )
        await send_safe_message(
            bot,
            chat_id,
            "🔐 Включена двухфакторная аутентификация (2FA).\n"
            "Введите ваш облачный пароль (после ввода сообщение с паролем будет удалено):",
        )
        return

    _last_auth_phones.pop(user_id, None)
    await state.clear()
    if keypad_message is not None:
        await _safe_edit_text(keypad_message, "✅ Код подтверждён!", reply_markup=None)
    chats = chat_store.list_chats()
    name = html.escape((info or {}).get("full_name") or "Пользователь")
    await send_safe_message(
        bot,
        chat_id,
        f"✅ Telegram-аккаунт <b>{name}</b> успешно подключён!\n\n"
        + build_main_menu_text(chats, telethon_mgr),
        reply_markup=build_main_menu_keyboard(chats),
    )


@router.callback_query(F.data == "auth:resend")
async def cb_auth_resend(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    user_id = callback.from_user.id
    saved_phone = _last_auth_phones.get(user_id)
    if not saved_phone:
        await state.set_state(BotStates.waiting_auth_phone)
        if callback.message:
            await send_safe_message(
                callback.message.bot,
                callback.message.chat.id,
                "📱 Введите номер телефона в международном формате (например: <code>+59899123456</code>):",
            )
        await callback.answer()
        return

    await callback.answer("Отправляю новый код...")
    if callback.message:
        async with _get_auth_ui_lock(user_id):
            try:
                await callback.message.edit_reply_markup(reply_markup=None)
            except Exception:
                pass
            await _begin_phone_challenge_ui(
                callback.message.bot,
                callback.message.chat.id,
                user_id,
                saved_phone,
                state,
            )


@router.callback_query(F.data.startswith("kp:"))
async def cb_keypad_press(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    if not callback.message:
        await callback.answer()
        return

    user_id = callback.from_user.id
    action = (callback.data or "").split(":", 1)[1]

    async with _get_auth_ui_lock(user_id):
        if action == "submit":
            try:
                entered_len, code_len, delivery, _ = telethon_mgr.get_phone_pad_state(user_id)
            except PendingAuthNotFoundError as e:
                await state.clear()
                await _safe_edit_text(
                    callback.message,
                    f"⚠️ {html.escape(str(e))}",
                    reply_markup=_build_code_retry_keyboard(user_id in _last_auth_phones),
                )
                await callback.answer()
                return

            if entered_len == 0:
                await callback.answer("Сначала наберите цифры кода кнопками.", show_alert=True)
                return

            await callback.answer("Проверяю код...")
            try:
                outcome, info = await telethon_mgr.submit_entered_phone_code(user_id)
            except Exception as e:
                err_msg = format_telethon_error(e)
                if type(e).__name__ == "PhoneCodeInvalidError":
                    await _safe_edit_text(
                        callback.message,
                        build_code_keypad_text(delivery, 0, code_len, error_note=err_msg),
                        reply_markup=build_code_keypad_keyboard(0, code_len),
                    )
                    return

                await state.clear()
                await _cleanup_all_pending_auth(user_id)
                await _safe_edit_text(
                    callback.message,
                    f"❌ {html.escape(err_msg)}",
                    reply_markup=_build_code_retry_keyboard(user_id in _last_auth_phones),
                )
                return

            await _handle_code_result(
                callback.message.bot,
                callback.message.chat.id,
                user_id,
                state,
                outcome,
                info,
                keypad_message=callback.message,
            )
            return

        try:
            if action == "bksp":
                entered_len, code_len, delivery = telethon_mgr.backspace_code_digit(user_id)
            elif action == "clear":
                entered_len, code_len, delivery = telethon_mgr.clear_code_digits(user_id)
            else:
                entered_len, code_len, delivery = telethon_mgr.press_code_digit(user_id, action)
        except PendingAuthNotFoundError as e:
            await state.clear()
            await _safe_edit_text(
                callback.message,
                f"⚠️ {html.escape(str(e))}",
                reply_markup=_build_code_retry_keyboard(user_id in _last_auth_phones),
            )
            await callback.answer()
            return

        await _safe_edit_text(
            callback.message,
            build_code_keypad_text(delivery, entered_len, code_len),
            reply_markup=build_code_keypad_keyboard(entered_len, code_len),
        )
        await callback.answer()


@router.message(BotStates.waiting_auth_phone)
async def fsm_auth_phone(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    phone_input = (message.text or "").strip()
    async with _get_auth_ui_lock(message.from_user.id):
        await _begin_phone_challenge_ui(
            message.bot,
            message.chat.id,
            message.from_user.id,
            phone_input,
            state,
        )


@router.message(BotStates.waiting_auth_code)
async def fsm_auth_code(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    user_id = message.from_user.id
    code_input = (message.text or "").strip()
    async with _get_auth_ui_lock(user_id):
        try:
            outcome, info = await telethon_mgr.submit_phone_code(user_id, code_input)
        except Exception as e:
            err_msg = format_telethon_error(e)
            if type(e).__name__ == "PhoneCodeInvalidError" or isinstance(e, ValueError):
                try:
                    entered_len, code_len, delivery, _ = telethon_mgr.get_phone_pad_state(user_id)
                    await send_safe_message(
                        message.bot,
                        message.chat.id,
                        build_code_keypad_text(delivery, entered_len, code_len, error_note=err_msg),
                        reply_markup=build_code_keypad_keyboard(entered_len, code_len),
                    )
                    return
                except PendingAuthNotFoundError:
                    pass
            await state.clear()
            await _cleanup_all_pending_auth(user_id)
            await send_safe_message(
                message.bot,
                message.chat.id,
                f"❌ {html.escape(err_msg)}",
                reply_markup=_build_code_retry_keyboard(user_id in _last_auth_phones),
            )
            return

        await _handle_code_result(message.bot, message.chat.id, user_id, state, outcome, info)


@router.message(BotStates.waiting_auth_2fa)
async def fsm_auth_2fa(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    password = message.text or ""
    try:
        await message.delete()
    except Exception:
        pass

    try:
        info = await telethon_mgr.submit_2fa_password(message.from_user.id, password)
    except Exception as e:
        await send_safe_message(
            message.bot,
            message.chat.id,
            f"❌ {html.escape(format_telethon_error(e))}\nПопробуйте снова или отправьте /cancel.",
        )
        return

    await state.clear()
    chats = chat_store.list_chats()
    name = html.escape(info.get("full_name") or "Пользователь")
    await send_safe_message(
        message.bot,
        message.chat.id,
        f"✅ Вход с 2FA выполнен (<b>{name}</b>)!\n\n" + build_main_menu_text(chats, telethon_mgr),
        reply_markup=build_main_menu_keyboard(chats),
    )


@router.message(BotStates.waiting_gdrive_oauth_code)
async def fsm_gdrive_oauth_code(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    raw_input = (message.text or "").strip()
    try:
        await message.delete()
    except Exception:
        pass

    wait_msg = await send_safe_message(
        message.bot,
        message.chat.id,
        "⏳ Проверяю код Google OAuth и создаю папку на Google Диске...",
    )
    try:
        status = await gdrive_mgr.complete_oauth(message.from_user.id, raw_input)
    except Exception as e:
        err = html.escape(format_telethon_error(e))
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🔄 Запросить новую ссылку", callback_data="gd:connect")],
                [InlineKeyboardButton(text="📖 Подробная инструкция", callback_data="gd:guide:4")],
                [InlineKeyboardButton(text="⬅️ В меню", callback_data="menu:refresh")],
            ]
        )
        msg_text = (
            f"❌ Не удалось подключить Google Диск:\n{err}\n\n"
            "💡 Убедитесь, что:\n"
            "• вставили <b>всю ссылку целиком</b> (<code>http://localhost/?code=...</code>), а не слово <code>localhost</code>;\n"
            "• в Google Cloud тип клиента — <b>Desktop app</b>, а статус Audience — <b>In production</b>.\n\n"
            "Попробуйте вставить ссылку ещё раз, запросите новую или отправьте /cancel."
        )
        if wait_msg is not None:
            await _safe_edit_text(wait_msg, msg_text, reply_markup=kb)
        else:
            await send_safe_message(message.bot, message.chat.id, msg_text, reply_markup=kb)
        return

    await state.clear()
    panel_text, panel_kb = build_gdrive_panel_view(status)
    full_text = f"✅ Google Диск успешно подключён!\n\n{panel_text}"
    if wait_msg is not None:
        await _safe_edit_text(wait_msg, full_text, reply_markup=panel_kb)
    else:
        await send_safe_message(message.bot, message.chat.id, full_text, reply_markup=panel_kb)


@router.message(BotStates.waiting_schedule_time)
async def fsm_schedule_time(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    try:
        hour, minute = parse_time_hhmm(message.text or "")
        updated = schedule_store.update(hour=hour, minute=minute)
    except ValueError as e:
        await send_safe_message(
            message.bot,
            message.chat.id,
            f"⚠️ {html.escape(str(e))}\nПопробуйте снова (например <code>09:30</code>) или отправьте /cancel.",
        )
        return

    await state.clear()
    panel_text, panel_kb = build_schedule_panel_view(updated)
    await send_safe_message(
        message.bot,
        message.chat.id,
        f"✅ Время запуска обновлено на <b>{updated.hour:02d}:{updated.minute:02d}</b>.\n\n{panel_text}",
        reply_markup=panel_kb,
    )


@router.message(BotStates.waiting_schedule_tz)
async def fsm_schedule_tz(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    try:
        tz_name = validate_timezone_name(message.text or "")
        updated = schedule_store.update(timezone_name=tz_name)
    except ValueError as e:
        await send_safe_message(
            message.bot,
            message.chat.id,
            f"⚠️ {html.escape(str(e))}\nПопробуйте снова или отправьте /cancel.",
        )
        return

    await state.clear()
    panel_text, panel_kb = build_schedule_panel_view(updated)
    await send_safe_message(
        message.bot,
        message.chat.id,
        f"✅ Часовой пояс обновлён на <code>{html.escape(updated.timezone)}</code>.\n\n{panel_text}",
        reply_markup=panel_kb,
    )


@router.message()
async def fallback_message(message: Message) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    chats = chat_store.list_chats()
    await send_safe_message(
        message.bot,
        message.chat.id,
        build_main_menu_text(chats, telethon_mgr),
        reply_markup=build_main_menu_keyboard(chats),
    )


# ==========================================
# Жизненный цикл и запуск (Polling / Webhook)
# ==========================================

async def configure_bot_commands(bot: Bot) -> None:
    commands = [
        BotCommand(command="start", description="Главное меню и список чатов"),
        BotCommand(command="download", description="Синхронизировать все чаты с Google Диском"),
        BotCommand(command="add", description="Добавить публичный чат в список"),
        BotCommand(command="add_private", description="Выбрать приватный чат из списка"),
        BotCommand(command="remove", description="Удалить чат из списка"),
        BotCommand(command="settings", description="Настройки (Telegram, Диск, расписание)"),
        BotCommand(command="gdrive", description="Настройки Google Диска"),
        BotCommand(command="schedule", description="Расписание автовыгрузки"),
        BotCommand(command="auth", description="Войти в Telegram-аккаунт"),
        BotCommand(command="cancel", description="Отменить текущее действие"),
    ]
    for scope in (BotCommandScopeDefault(), BotCommandScopeAllGroupChats()):
        try:
            await bot.delete_my_commands(scope=scope)
        except Exception:
            pass

    for uid in sorted(cfg.get_allowed_user_ids()):
        try:
            await bot.set_my_commands(commands, scope=BotCommandScopeChat(chat_id=uid))
        except Exception as e:
            logger.warning(f"Не удалось назначить команды для user_id={uid}: {e}")


async def notify_users_on_startup(bot: Bot) -> None:
    if not cfg.NOTIFY_ON_STARTUP:
        return
    targets = cfg.get_allowed_user_ids()
    if not targets:
        return

    chats = chat_store.list_chats()
    text = f"🚀 Бот перезапущен.\n\n{build_main_menu_text(chats, telethon_mgr)}"
    markup = build_main_menu_keyboard(chats)
    for uid in sorted(targets):
        await send_safe_message(bot, uid, text, reply_markup=markup)


async def run_webhook_server(bot: Bot, dp: Dispatcher, webhook_base_url: str) -> None:
    webhook_url = f"{webhook_base_url}{cfg.WEBHOOK_PATH}"
    webhook_secret = cfg.WEBHOOK_SECRET or secrets.token_urlsafe(32)
    app = web.Application()

    register_public_routes(
        app,
        site_verification=cfg.GOOGLE_SITE_VERIFICATION,
        contact_email=cfg.PRIVACY_CONTACT_EMAIL,
        base_url=webhook_base_url,
    )

    SimpleRequestHandler(
        dispatcher=dp,
        bot=bot,
        secret_token=webhook_secret,
    ).register(app, path=cfg.WEBHOOK_PATH)
    setup_application(app, dp, bot=bot)

    await configure_bot_commands(bot)
    await bot.set_webhook(
        url=webhook_url,
        secret_token=webhook_secret,
        allowed_updates=["message", "callback_query"],
        drop_pending_updates=False,
    )
    logger.info(f"🚀 Webhook установлен: {webhook_url} (слушаю порт {cfg.PORT})")
    await notify_users_on_startup(bot)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=cfg.PORT)
    await site.start()
    try:
        await asyncio.Event().wait()
    finally:
        await runner.cleanup()


def _purge_stale_exports() -> None:
    if not cfg.EXPORTS_DIR.exists():
        return
    for md_file in cfg.EXPORTS_DIR.glob("*.md"):
        try:
            md_file.unlink(missing_ok=True)
        except OSError:
            pass


async def _prune_exported_archives_on_startup(
    active_chat_store: Optional[ChatListStore] = None,
    active_cfg: Optional[BotConfig] = None,
) -> int:
    """
    При старте сжимает старые многомегабайтные JSON-архивы для чатов, которые уже перешли
    в режим live Google Doc, освобождая место на Railway Volume и RAM.
    Возвращает суммарный объём освобождённых байт.
    """
    cs = active_chat_store or chat_store
    acfg = active_cfg or cfg
    reclaimed_bytes = 0
    pruned_chats = 0

    for item in cs.list_chats():
        live_doc_id = str(item.get("live_doc_id") or "").strip()
        committed_id = max(
            int(item.get("live_doc_last_id") or 0),
            int(item.get("archive_exported_last_id") or 0),
        )
        if not live_doc_id or committed_id <= 0:
            continue
        uname = str(item.get("username") or "").strip().lower()
        if not uname:
            continue
        archive_path = acfg.CHATS_ARCHIVE_DIR / f"{uname}.json"
        if not archive_path.exists():
            continue
        try:
            before_size = archive_path.stat().st_size
        except OSError:
            continue
        if before_size <= 8 * 1024:
            continue
        try:
            changed = await asyncio.to_thread(prune_chat_archive, archive_path, committed_id)
            if changed:
                after_size = archive_path.stat().st_size if archive_path.exists() else 0
                reclaimed_bytes += max(0, before_size - after_size)
                pruned_chats += 1
        except Exception as exc:
            logger.warning("Не удалось сжать архив @%s при старте: %s", uname, exc)

    if pruned_chats > 0:
        release_unused_memory()
        logger.info(
            "🧹 Оптимизация диска при старте: сжато архивов=%d, освобождено %s.",
            pruned_chats,
            _format_bytes_human(reclaimed_bytes),
        )
    return reclaimed_bytes


async def main() -> None:
    cfg.validate()
    cfg.ensure_dirs()
    _purge_stale_exports()
    await _prune_exported_archives_on_startup()

    allowed_ids = cfg.get_allowed_user_ids()
    if not allowed_ids:
        logger.critical(
            "⚠️ ALLOWED_USER_IDS и ADMIN_USER_ID не заданы — доступ к боту полностью заблокирован (fail-closed)!"
        )
    else:
        logger.info(f"🔒 Режим личного бота: доступ разрешён только user_id={sorted(allowed_ids)}")

    chats = chat_store.list_chats()
    logger.info(
        f"🚀 Запуск бота. Отслеживаемых чатов: {len(chats)} "
        f"({', '.join('@' + c['username'] for c in chats) or 'пусто'})"
    )

    bot = Bot(
        token=cfg.TELEGRAM_BOT_TOKEN,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(router)

    async def _scheduled_run_callback(_slot_key: str) -> tuple[str, str]:
        return await perform_batch_sync(
            bot,
            notify_chat_ids=sorted(cfg.get_allowed_user_ids()),
            trigger_label="⏰ Автовыгрузка по расписанию",
        )

    webhook_base_url = resolve_webhook_url(cfg)
    use_webhook = cfg.BOT_MODE == "webhook" or (cfg.BOT_MODE != "polling" and bool(webhook_base_url))
    scheduler_task: Optional[asyncio.Task] = None
    public_web_runner: Optional[web.AppRunner] = None

    try:
        scheduler_task = asyncio.create_task(
            scheduler_loop(schedule_store, _scheduled_run_callback, poll_interval_seconds=20.0)
        )
        if use_webhook and webhook_base_url:
            await run_webhook_server(bot, dp, webhook_base_url)
        else:
            should_run_public_http = bool(
                os.getenv("RAILWAY_ENVIRONMENT")
                or os.getenv("RAILWAY_PUBLIC_DOMAIN")
                or os.getenv("PORT")
                or cfg.GOOGLE_SITE_VERIFICATION
            )
            if should_run_public_http:
                public_web_runner = await start_public_web_server(
                    host="0.0.0.0",
                    port=cfg.PORT,
                    site_verification=cfg.GOOGLE_SITE_VERIFICATION,
                    contact_email=cfg.PRIVACY_CONTACT_EMAIL,
                    base_url=webhook_base_url,
                )
                logger.info(
                    f"🌐 Публичная страница и Privacy Policy доступны на порту {cfg.PORT}"
                    + (f" ({webhook_base_url}/privacy)" if webhook_base_url else "")
                )

            await configure_bot_commands(bot)
            await bot.delete_webhook(drop_pending_updates=False)
            await notify_users_on_startup(bot)
            logger.info(
                f"🚀 Бот запущен (режим long-polling, polling_timeout={cfg.POLLING_TIMEOUT}s)!"
            )
            await dp.start_polling(
                bot,
                polling_timeout=cfg.POLLING_TIMEOUT,
                allowed_updates=["message", "callback_query"],
            )
    finally:
        if _active_sync_task is not None and not _active_sync_task.done():
            _active_sync_task.cancel()
            try:
                await _active_sync_task
            except asyncio.CancelledError:
                pass
        if public_web_runner is not None:
            await public_web_runner.cleanup()
        if scheduler_task is not None and not scheduler_task.done():
            scheduler_task.cancel()
            try:
                await scheduler_task
            except asyncio.CancelledError:
                pass
        await gdrive_mgr.close()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
