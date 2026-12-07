import asyncio
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
import html
import io
import logging
import os
from pathlib import Path
import re
import secrets
import signal
import sys
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Set, Tuple, Union
from zoneinfo import ZoneInfo

from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ChatType, ParseMode
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest, TelegramRetryAfter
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
    LinkPreviewOptions,
    Message,
    ReactionTypeEmoji,
    TelegramObject,
    Update,
)
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application
from aiohttp import web

from src.atomic_io import atomic_write_text
from src.bot_views import (
    REMOVE_PAGE_SIZE,
    ChatSyncOutcome,
    _build_code_retry_keyboard,
    _build_error_action_keyboard,
    _format_batch_new_files_section,
    _format_bytes_human,
    _format_chat_label,
    _format_chat_label_from_entry,
    _format_chat_list_entry_line,
    _format_digest_status_short as _views_format_digest_status_short,
    _format_events_status_short as _views_format_events_status_short,
    _format_passport_status_short as _views_format_passport_status_short,
    _format_target_channel_line as _views_format_target_channel_line,
    _format_last_general_sync_line,
    _format_remove_prompt,
    _is_channel_entry,
    _parse_digest_channel_input,
    _parse_iso_datetime_utc,
    _sort_gemini_models,
    _truncate_btn_text,
    build_batch_sync_report_parts as _views_build_batch_sync_report_parts,
    build_chat_list_view,
    build_chats_menu_view,
    build_code_keypad_keyboard,
    build_code_keypad_text,
    build_digest_models_view as _views_build_digest_models_view,
    build_digest_panel_view as _views_build_digest_panel_view,
    build_digest_test_choice_view,
    build_download_keyboard,
    build_events_categories_view,
    build_events_panel_view as _views_build_events_panel_view,
    build_events_sources_view,
    build_gdrive_guide_view as _views_build_gdrive_guide_view,
    build_gdrive_panel_view as _views_build_gdrive_panel_view,
    build_passport_news_panel_view as _views_build_passport_news_panel_view,
    build_chat_added_keyboard,
    build_main_menu_keyboard,
    build_remove_keyboard,
    build_schedule_panel_view,
    build_schedule_times_view,
    build_schedule_timezone_keyboard,
    format_chat_sync_report,
)
from src.cerca_events import CercaEventsProvider
from src.chat_downloader import is_private_chat_key, load_chat_archive, prune_chat_archive
from src.chat_store import (
    ChatListStore,
    clean_chat_reference,
    is_private_chat_entry,
    split_chat_references,
)
from src.community_events import CommunityEventsProvider
from src.config import BotConfig, config as default_config
from src.digest_llm import DigestApiError, DigestNotConfiguredError, GeminiDigestClient
from src.digest_prep import prepare_public_digest_input
from src.digest_render import build_dedup_prompt_items, render_digest_messages, verify_digest_sources
from src.digest_store import (
    DIGEST_AUTO_REACTIONS,
    DIGEST_MAX_MESSAGES_PRESETS,
    DigestSettings,
    DigestStore,
)
from src.events_llm import generate_events_digest
from src.events_prep import prepare_events_batch
from src.events_render import render_events_messages, verify_events_items
from src.events_scheduler import events_scheduler_loop
from src.events_store import (
    ALL_EVENT_SOURCES,
    ALL_MONTEVIDEO_CATEGORIES,
    DEFAULT_EVENT_CATEGORIES,
    EVENTS_MAX_MESSAGES_PRESETS,
    EVENT_SOURCE_LABELS,
    EventsSettings,
    EventsStore,
    MONTEVIDEO_CATEGORY_LABELS_RU,
    WEEKEND_FRIDAY_START_TIME,
    WEEKLY_SUNDAY_START_TIME,
)
from src.uruguay_api import UruguayApiClient, build_uruguay_source_registry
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
from src.passport_news import (
    PASSPORT_TIMEZONE,
    PassportNewsReadError,
    format_passport_news_message,
    load_passport_news_settings,
    mark_passport_news_published,
    parse_passport_doc_id,
    parse_passport_schedule,
    passport_document_title,
    PassportNewsSettings,
    passport_news_scheduler_loop,
    read_latest_passport_report,
    render_passport_news_html,
    update_passport_news_settings,
)
from src.public_web import register_public_routes, start_public_web_server
from src.scheduler import (
    FIXED_TIME_PRESETS,
    INTERVAL_PRESETS_HOURS,
    MAX_INTERVAL_HOURS,
    MIN_INTERVAL_HOURS,
    ScheduleSettings,
    ScheduleStore,
    compute_next_run,
    format_every_hours_phrase,
    format_hours_unit,
    format_schedule_line,
    parse_fixed_times,
    parse_interval_hours,
    run_scheduler_tick,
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
    stream=sys.stdout,
)
logging.getLogger("telethon").setLevel(logging.WARNING)
logging.getLogger("aiohttp.access").setLevel(logging.WARNING)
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
digest_store = DigestStore(cfg.DIGEST_CONFIG_PATH)
events_store = EventsStore(cfg.EVENTS_CONFIG_PATH, default_timezone=cfg.BOT_TIMEZONE)
_qr_wait_tasks: Dict[int, asyncio.Task] = {}
_auth_ui_locks: Dict[int, asyncio.Lock] = {}
_last_auth_phones: Dict[int, str] = {}
_sync_pipeline_lock = asyncio.Lock()
_active_sync_task: Optional[asyncio.Task] = None
_active_sync_label: str = ""
_active_sync_usernames: Set[str] = set()
_sync_status_messages: Dict[str, Message] = {}
_events_pipeline_lock = asyncio.Lock()
_active_events_task: Optional[asyncio.Task] = None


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
    waiting_schedule_hours = State()
    waiting_schedule_times = State()
    waiting_schedule_tz = State()
    waiting_digest_channel = State()
    waiting_digest_instructions = State()
    waiting_digest_models = State()
    waiting_passport_doc = State()
    waiting_passport_schedule = State()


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
        inner = event
        if isinstance(event, Update):
            inner = (
                event.message
                or event.callback_query
                or event.edited_message
                or event.channel_post
                or event.edited_channel_post
                or event.my_chat_member
                or event.chat_member
                or event
            )
        from_user = getattr(inner, "from_user", None)
        chat = getattr(inner, "chat", None)
        if chat is None and isinstance(inner, CallbackQuery) and inner.message is not None:
            chat = inner.message.chat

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
            if isinstance(inner, CallbackQuery):
                try:
                    await inner.answer("⛔ Доступ запрещён", show_alert=True)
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
            DigestNotConfiguredError,
            DigestApiError,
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


async def _safe_callback_answer(
    callback: CallbackQuery,
    text: Optional[str] = None,
    *,
    show_alert: bool = False,
) -> None:
    try:
        await callback.answer(text=text, show_alert=show_alert)
    except TelegramBadRequest as exc:
        if "query is too old" not in str(exc).lower() and "query_id_invalid" not in str(exc).lower():
            logger.warning("Ошибка callback.answer: %s", exc)
    except Exception as exc:
        logger.warning("Ошибка callback.answer: %s", exc)


_HTML_TRACKED_TAGS = {
    "b",
    "i",
    "u",
    "s",
    "code",
    "pre",
    "blockquote",
    "strong",
    "em",
    "ins",
    "strike",
    "del",
    "a",
    "tg-spoiler",
}
_HTML_TAG_RE = re.compile(r"<(/?)([a-zA-Z][a-zA-Z0-9-]*)(?:\s[^>]*)?>")


def _update_html_tag_stack(text: str, stack: List[Tuple[str, str]]) -> None:
    """Обновляет стек открытых HTML-тегов Telegram по фрагменту текста."""
    for match in _HTML_TAG_RE.finditer(text):
        full = match.group(0)
        if full.endswith("/>"):
            continue
        is_close = bool(match.group(1))
        tag = match.group(2).lower()
        if tag not in _HTML_TRACKED_TAGS:
            continue
        if not is_close:
            stack.append((tag, full))
        else:
            for idx in range(len(stack) - 1, -1, -1):
                if stack[idx][0] == tag:
                    del stack[idx]
                    break


def _close_html_tags(stack: List[Tuple[str, str]]) -> str:
    return "".join(f"</{tag}>" for tag, _ in reversed(stack))


def _reopen_html_tags(stack: List[Tuple[str, str]]) -> str:
    return "".join(full_open for _, full_open in stack)


def _safe_html_cut_index(raw_line: str, start: int, max_cut: int) -> int:
    """Выбирает границу разреза строки не больше max_cut, не разрывая HTML-теги и &-сущности."""
    cut = min(len(raw_line), max_cut)
    if cut >= len(raw_line) or cut <= start:
        return cut
    last_lt = raw_line.rfind("<", start, cut)
    last_gt = raw_line.rfind(">", start, cut)
    if last_lt > last_gt and last_lt > start:
        return last_lt
    if last_lt <= last_gt:
        last_amp = raw_line.rfind("&", start, cut)
        last_semi = raw_line.rfind(";", start, cut)
        if last_amp > last_semi and last_amp > start and cut - last_amp <= 12:
            return last_amp
    return cut


def _split_text_for_telegram(
    text: str,
    max_len: int = 3900,
    *,
    html_safe: bool = False,
) -> List[str]:
    """Разбивает длинный текст на чанки <= max_len по границам строк (с закрытием/переоткрытием HTML-тегов при html_safe=True)."""
    if len(text) <= max_len:
        return [text]

    if not html_safe:
        chunks: List[str] = []
        current_lines: List[str] = []
        cur_len = 0

        for raw_line in text.splitlines():
            if len(raw_line) > max_len:
                if current_lines:
                    chunks.append("\n".join(current_lines))
                    current_lines = []
                    cur_len = 0
                start = 0
                while start < len(raw_line):
                    chunks.append(raw_line[start : start + max_len])
                    start += max_len
                continue

            line_len = len(raw_line) + (1 if current_lines else 0)
            if current_lines and cur_len + line_len > max_len:
                chunks.append("\n".join(current_lines))
                current_lines = [raw_line]
                cur_len = len(raw_line)
            else:
                current_lines.append(raw_line)
                cur_len += line_len

        if current_lines:
            chunks.append("\n".join(current_lines))
        return chunks or [text[:max_len]]

    chunks = []
    current_lines = []
    cur_len = 0
    open_stack: List[Tuple[str, str]] = []
    working_stack: List[Tuple[str, str]] = []
    tag_reserve = 64 if max_len >= 256 else max(16, max_len // 4)

    def _flush_current() -> None:
        nonlocal current_lines, cur_len, open_stack
        if not current_lines:
            return
        prefix = _reopen_html_tags(open_stack)
        suffix = _close_html_tags(working_stack)
        chunks.append(f"{prefix}{chr(10).join(current_lines)}{suffix}")
        open_stack = list(working_stack)
        current_lines = []
        cur_len = 0

    def _emit_long_html_line(raw_line: str) -> None:
        nonlocal open_stack, working_stack
        start = 0
        while start < len(raw_line):
            prefix = _reopen_html_tags(open_stack)
            budget = max(1, max_len - len(prefix) - min(tag_reserve, max(0, max_len - len(prefix) - 1)))
            cut = _safe_html_cut_index(raw_line, start, start + budget)
            if cut <= start:
                cut = min(len(raw_line), start + budget)
            piece = raw_line[start:cut]
            next_stack = list(working_stack)
            _update_html_tag_stack(piece, next_stack)
            suffix = _close_html_tags(next_stack)
            # Если закрывающие теги превысили резерв — аккуратно поджимаем срез под точный max_len
            while len(prefix) + len(piece) + len(suffix) > max_len and cut > start + 1:
                overflow = len(prefix) + len(piece) + len(suffix) - max_len
                target_cut = max(start + 1, cut - overflow)
                cut = _safe_html_cut_index(raw_line, start, target_cut)
                if cut >= len(piece) + start:
                    cut = target_cut
                piece = raw_line[start:cut]
                next_stack = list(working_stack)
                _update_html_tag_stack(piece, next_stack)
                suffix = _close_html_tags(next_stack)
            working_stack = next_stack
            chunks.append(f"{prefix}{piece}{suffix}")
            open_stack = list(working_stack)
            start = cut

    for raw_line in text.splitlines():
        prefix_len = len(_reopen_html_tags(open_stack))
        next_stack = list(working_stack)
        _update_html_tag_stack(raw_line, next_stack)
        close_len = len(_close_html_tags(next_stack))

        if prefix_len + len(raw_line) + close_len > max_len and not current_lines:
            _emit_long_html_line(raw_line)
            continue

        line_len = len(raw_line) + (1 if current_lines else 0)
        projected_len = prefix_len + cur_len + line_len + close_len
        if current_lines and projected_len > max_len:
            _flush_current()
            prefix_len = len(_reopen_html_tags(open_stack))
            next_stack = list(working_stack)
            _update_html_tag_stack(raw_line, next_stack)
            close_len = len(_close_html_tags(next_stack))
            if prefix_len + len(raw_line) + close_len > max_len:
                _emit_long_html_line(raw_line)
                continue
            current_lines = [raw_line]
            cur_len = len(raw_line)
            working_stack = next_stack
        else:
            current_lines.append(raw_line)
            cur_len += line_len
            working_stack = next_stack

    _flush_current()
    return chunks or [text[:max_len]]


def _strip_html_tags(text: str) -> str:
    return html.unescape(re.sub(r"<[^>]+>", "", text or ""))


async def send_safe_message(
    bot: Bot,
    chat_id: int,
    text: str,
    parse_mode: Optional[str] = ParseMode.HTML,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> Optional[Message]:
    if len(text) > 4096:
        chunks = _split_text_for_telegram(
            text,
            max_len=3900,
            html_safe=(parse_mode == ParseMode.HTML),
        )
        last_msg: Optional[Message] = None
        for idx, chunk in enumerate(chunks):
            is_last = idx == len(chunks) - 1
            last_msg = await send_safe_message(
                bot,
                chat_id,
                chunk,
                parse_mode=parse_mode,
                reply_markup=reply_markup if is_last else None,
            )
        return last_msg

    try:
        return await bot.send_message(
            chat_id=chat_id,
            text=text,
            parse_mode=parse_mode,
            reply_markup=reply_markup,
            disable_web_page_preview=True,
        )
    except Exception as e:
        logger.warning("Не удалось отправить HTML-сообщение (%s), пробую plain text", e)
        plain = _strip_html_tags(text) if parse_mode == ParseMode.HTML else text
        plain_chunks = _split_text_for_telegram(plain, max_len=3900)
        last_plain: Optional[Message] = None
        for idx, chunk in enumerate(plain_chunks):
            is_last = idx == len(plain_chunks) - 1
            try:
                last_plain = await bot.send_message(
                    chat_id=chat_id,
                    text=chunk,
                    parse_mode=None,
                    reply_markup=reply_markup if is_last else None,
                    disable_web_page_preview=True,
                )
            except Exception as err:
                logger.error("Ошибка отправки сообщения в chat_id=%s: %s", chat_id, err)
                return None
        return last_plain


async def _safe_edit_text(
    message: Message,
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    parse_mode: Optional[str] = ParseMode.HTML,
) -> None:
    payload = text
    if len(payload) > 4096:
        payload = _strip_html_tags(payload)[:4090].rstrip() + "…"
        parse_mode = None
    try:
        await message.edit_text(
            text=payload,
            parse_mode=parse_mode,
            reply_markup=reply_markup,
            disable_web_page_preview=True,
        )
    except TelegramBadRequest as e:
        if "message is not modified" in str(e).lower():
            return
        try:
            plain = _strip_html_tags(payload)[:4090]
            await message.edit_text(
                text=plain,
                parse_mode=None,
                reply_markup=reply_markup,
                disable_web_page_preview=True,
            )
        except Exception as err:
            logger.warning("Не удалось отредактировать сообщение (fallback): %s", err)
    except Exception as exc:
        logger.warning("Не удалось отредактировать сообщение: %s", exc)


def _format_digest_status_short(
    dcfg: DigestSettings,
    bot_cfg: Optional[BotConfig] = None,
) -> str:
    return _views_format_digest_status_short(dcfg, bot_cfg or cfg)


def _format_events_status_short(
    ecfg: EventsSettings,
    dcfg: DigestSettings,
    bot_cfg: Optional[BotConfig] = None,
) -> str:
    return _views_format_events_status_short(ecfg, dcfg, bot_cfg or cfg)


def _format_passport_status_short(
    settings: PassportNewsSettings,
    bot_cfg: Optional[BotConfig] = None,
    *,
    drive_authorized: Optional[bool] = None,
) -> str:
    resolved_auth = gdrive_mgr.has_authorized_token() if drive_authorized is None else drive_authorized
    return _views_format_passport_status_short(settings, bot_cfg or cfg, drive_authorized=resolved_auth)


def build_main_menu_text(
    chats: List[Dict],
    mgr: TelethonManager,
    gdrive: Optional[GoogleDriveManager] = None,
    sched_store: Optional[ScheduleStore] = None,
    dig_store: Optional[DigestStore] = None,
    ev_store: Optional[EventsStore] = None,
) -> str:
    active_gdrive = gdrive or gdrive_mgr
    active_sched = sched_store or schedule_store
    active_digest = dig_store or digest_store
    active_events = ev_store or events_store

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
    digest_cfg = active_digest.load()
    digest_line = f"📰 <b>Дайджест в канал:</b> {_format_digest_status_short(digest_cfg)}"
    events_cfg = active_events.load()
    events_line = f"🎭 <b>Афиша:</b> {_format_events_status_short(events_cfg, digest_cfg)}"
    passport_settings = load_passport_news_settings(cfg)
    passport_status = _format_passport_status_short(passport_settings, drive_authorized=gd_status.authorized)
    last_sync_line = f"🕒 <b>Последняя общая синхронизация:</b> {_format_last_general_sync_line(chats, sched_cfg)}"

    lines = [
        "📚 <b>Telegram → Google Drive (NotebookLM) Экспортёр</b>",
        "",
        auth_line,
        gd_line,
        sched_line,
        digest_line,
        events_line,
        f"🛂 <b>Паспортные новости:</b> {passport_status}",
        last_sync_line,
        f"📋 <b>Отслеживаемые публичные источники:</b> {len(chats)}",
    ]
    if is_sync_busy():
        busy_desc = html.escape(_active_sync_label or "выгрузка чатов")
        lines.append(f"⏳ <b>Сейчас выполняется:</b> {busy_desc}")

    return "\n".join(lines)


def build_settings_view(
    mgr: TelethonManager,
    gdrive: Optional[GoogleDriveManager] = None,
    sched_store: Optional[ScheduleStore] = None,
    dig_store: Optional[DigestStore] = None,
    ev_store: Optional[EventsStore] = None,
) -> tuple[str, InlineKeyboardMarkup]:
    """Строит экран настроек: Telegram-аккаунт, Google Диск, расписание, дайджест и афиша."""
    active_gdrive = gdrive or gdrive_mgr
    active_sched = sched_store or schedule_store
    active_digest = dig_store or digest_store
    active_events = ev_store or events_store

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
    digest_cfg = active_digest.load()
    channel_line = _views_format_target_channel_line(digest_cfg, not_connected_hint="🟡 не подключён")
    digest_line = _format_digest_status_short(digest_cfg)
    events_line = _format_events_status_short(active_events.load(), digest_cfg)
    passport_line = _format_passport_status_short(
        load_passport_news_settings(cfg),
        drive_authorized=gd_status.authorized,
    )
    text = (
        "⚙️ <b>Настройки бота</b>\n\n"
        f"• 🔑 Telegram-аккаунт: {tg_status}\n"
        f"• ☁️ Google Диск: {gd_line}\n"
        f"• ⏰ Автовыгрузка: {sched_line}\n"
        f"• 📢 Канал публикаций: {channel_line}\n"
        f"• 📰 Дайджест в канал: {digest_line}\n"
        f"• 🎭 Афиша мероприятий: {events_line}\n"
        f"• 🛂 Паспортные новости: {passport_line}\n\n"
        "Выберите раздел:"
    )
    channel_btn_text = "📢 Сменить канал" if digest_cfg.target_channel_id is not None else "📢 Подключить канал"
    channel_row = [InlineKeyboardButton(text=channel_btn_text, callback_data="settings:channel")]
    if digest_cfg.target_channel_id is not None:
        channel_row.append(InlineKeyboardButton(text="🔌 Отключить канал", callback_data="settings:clear_channel"))

    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🔑 Telegram-аккаунт", callback_data="menu:auth")],
            [InlineKeyboardButton(text="☁️ Google Диск", callback_data="menu:gdrive")],
            [InlineKeyboardButton(text="⏰ Расписание", callback_data="menu:schedule")],
            channel_row,
            [InlineKeyboardButton(text="📰 Дайджест в канал", callback_data="menu:digest")],
            [InlineKeyboardButton(text="🎭 Афиша мероприятий", callback_data="menu:events")],
            [InlineKeyboardButton(text="🛂 Паспортные новости", callback_data="menu:passport_news")],
            [InlineKeyboardButton(text="⬅️ В главное меню", callback_data="menu:refresh")],
        ]
    )
    return text, kb


def build_gdrive_panel_view(status: GDriveStatus) -> tuple[str, InlineKeyboardMarkup]:
    return _views_build_gdrive_panel_view(status, default_folder_name=cfg.GOOGLE_DRIVE_FOLDER_NAME)


def build_gdrive_guide_view(
    step: int = 1,
    folder_name: Optional[str] = None,
    public_base_url: Optional[str] = None,
) -> tuple[str, InlineKeyboardMarkup]:
    resolved_base = public_base_url if public_base_url is not None else resolve_webhook_url(cfg)
    return _views_build_gdrive_guide_view(
        step=step,
        folder_name=folder_name,
        public_base_url=resolved_base,
        default_folder_name=cfg.GOOGLE_DRIVE_FOLDER_NAME,
    )


def build_digest_panel_view(
    digest_cfg: DigestSettings,
    sched_cfg: ScheduleSettings,
    chats: List[Dict[str, Any]],
    *,
    bot_cfg: Optional[BotConfig] = None,
) -> tuple[str, InlineKeyboardMarkup]:
    return _views_build_digest_panel_view(digest_cfg, sched_cfg, chats, bot_cfg=bot_cfg or cfg)


def build_digest_models_view(
    digest_cfg: DigestSettings,
    bot_cfg: Optional[BotConfig] = None,
    available_models: Optional[Sequence[Dict[str, str]]] = None,
    fetch_error: str = "",
) -> tuple[str, InlineKeyboardMarkup]:
    return _views_build_digest_models_view(
        digest_cfg,
        bot_cfg=bot_cfg or cfg,
        available_models=available_models,
        fetch_error=fetch_error,
    )


def build_batch_sync_report_parts(
    trigger_label: str,
    outcomes: List[ChatSyncOutcome],
) -> tuple[str, str, str, str]:
    return _views_build_batch_sync_report_parts(
        trigger_label,
        outcomes,
        default_folder_name=cfg.GOOGLE_DRIVE_FOLDER_NAME,
    )


def _cancel_qr_task(user_id: int) -> None:
    task = _qr_wait_tasks.pop(user_id, None)
    if task is not None and not task.done():
        task.cancel()


async def _cleanup_all_pending_auth(user_id: int) -> None:
    _cancel_qr_task(user_id)
    _last_auth_phones.pop(user_id, None)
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


def _launch_background_sync(
    coro: Awaitable[Any],
    label: str,
    *,
    notify_bot: Optional[Bot] = None,
    notify_chat_id: Optional[int] = None,
) -> asyncio.Task:
    """Запускает долгую синхронизацию в фоновом Task, не блокируя обработчик апдейтов aiogram."""
    global _active_sync_task, _active_sync_label
    _active_sync_label = label

    async def _runner() -> None:
        global _active_sync_label, _active_sync_task
        current = asyncio.current_task()
        try:
            await coro
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("Ошибка фоновой синхронизации (%s): %s", label, exc)
            if notify_bot is not None and notify_chat_id is not None:
                await send_safe_message(
                    notify_bot,
                    notify_chat_id,
                    f"❌ Ошибка при выполнении задачи «{html.escape(label)}»: {html.escape(format_telethon_error(exc))}",
                )
        finally:
            if _active_sync_task is current:
                _active_sync_label = ""
                _active_sync_task = None

    task = asyncio.create_task(_runner())
    _active_sync_task = task
    return task


def _try_launch_background_sync(
    coro_factory: Callable[[], Awaitable[Any]],
    label: str,
    *,
    notify_bot: Optional[Bot] = None,
    notify_chat_id: Optional[int] = None,
) -> Optional[asyncio.Task]:
    """Атомарно (без await между проверкой и стартом) проверяет занятость и запускает фоновую задачу."""
    if is_sync_busy():
        return None
    return _launch_background_sync(
        coro_factory(),
        label,
        notify_bot=notify_bot,
        notify_chat_id=notify_chat_id,
    )


def is_events_busy() -> bool:
    return (
        _events_pipeline_lock.locked()
        or (_active_events_task is not None and not _active_events_task.done())
    )


def _launch_background_events(
    coro: Awaitable[Any],
    label: str,
    *,
    notify_bot: Optional[Bot] = None,
    notify_chat_id: Optional[int] = None,
) -> asyncio.Task:
    """Запускает публикацию/тест афиши в отдельном фоновом Task, не блокируя чатовые сводки."""
    global _active_events_task

    async def _runner() -> None:
        global _active_events_task
        current = asyncio.current_task()
        try:
            await coro
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("Ошибка фоновой задачи афиши (%s): %s", label, exc)
            if notify_bot is not None and notify_chat_id is not None:
                await send_safe_message(
                    notify_bot,
                    notify_chat_id,
                    f"❌ Ошибка при выполнении задачи «{html.escape(label)}»: {html.escape(str(exc))}",
                )
        finally:
            if _active_events_task is current:
                _active_events_task = None

    task = asyncio.create_task(_runner())
    _active_events_task = task
    return task


def _try_launch_background_events(
    coro_factory: Callable[[], Awaitable[Any]],
    label: str,
    *,
    notify_bot: Optional[Bot] = None,
    notify_chat_id: Optional[int] = None,
) -> Optional[asyncio.Task]:
    """Атомарно проверяет занятость пайплайна афиши и запускает фоновую задачу."""
    if is_events_busy():
        return None
    return _launch_background_events(
        coro_factory(),
        label,
        notify_bot=notify_bot,
        notify_chat_id=notify_chat_id,
    )


async def _send_long_safe_message(
    bot: Bot,
    chat_id: int,
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    max_len: int = 3900,
) -> None:
    chunks = _split_text_for_telegram(text, max_len=max_len, html_safe=True)
    for idx, chunk in enumerate(chunks):
        is_last = idx == len(chunks) - 1
        await send_safe_message(bot, chat_id, chunk, reply_markup=reply_markup if is_last else None)


def _make_sync_progress_callbacks(
    status_message: Optional[Union[Message, Sequence[Message]]],
    label_safe: str,
    prefix_label: str = "",
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> tuple[Callable[[int, int], Awaitable[None]], Callable[[str, int, int], Awaitable[None]]]:
    """Создаёт колбэки прогресса и этапов выгрузки для одиночной и пакетной синхронизации."""
    last_edit_ts = 0.0
    head = f"{prefix_label}: " if prefix_label else ""
    if status_message is None:
        target_messages: List[Message] = []
    elif isinstance(status_message, (list, tuple)):
        target_messages = [m for m in status_message if m is not None]
    else:
        target_messages = [status_message]

    async def _edit_all(text: str) -> None:
        for msg in target_messages:
            await _safe_edit_text(msg, text, reply_markup=reply_markup)

    async def on_progress(scanned: int, new_msgs: int) -> None:
        nonlocal last_edit_ts
        now = time.monotonic()
        if not target_messages or (now - last_edit_ts) < 3.0:
            return
        last_edit_ts = now
        lead = f"{head}загрузка" if head else "⏳ Загрузка"
        await _edit_all(
            f"{lead} <b>{label_safe}</b>...\n"
            f"Просмотрено: {scanned:,} | Новых текстовых: {new_msgs:,}".replace(",", " ")
        )

    async def on_stage(stage: str, file_count: int, total_words: int) -> None:
        if not target_messages:
            return
        if stage == "export":
            text = (
                f"{head}формирую стартовые <code>.md</code> (<b>{label_safe}</b>)..."
                if head
                else f"📝 Формирую стартовые <code>.md</code> для Google NotebookLM (<b>{label_safe}</b>)..."
            )
            await _edit_all(text)
        elif stage == "upload":
            text = (
                f"{head}загружаю на Google Диск (<b>{label_safe}</b>: {file_count} .md файл., {total_words:,} слов)...".replace(",", " ")
                if head
                else f"☁️ Загружаю на Google Диск (<b>{label_safe}</b>: {file_count} .md файл., {total_words:,} слов)...".replace(",", " ")
            )
            await _edit_all(text)
        elif stage == "live_init":
            text = (
                f"{head}создаю live Google Документ (<b>{label_safe}</b>)..."
                if head
                else f"📄 Создаю live Google Документ для автообновлений (<b>{label_safe}</b>)..."
            )
            await _edit_all(text)
        elif stage == "live_append":
            text = (
                f"{head}дописываю в Google Документ (<b>{label_safe}</b>: +{file_count} сообщ., {total_words:,} слов)...".replace(",", " ")
                if head
                else f"📄 Дописываю в Google Документ (<b>{label_safe}</b>: +{file_count} сообщ., {total_words:,} слов)...".replace(",", " ")
            )
            await _edit_all(text)

    return on_progress, on_stage


@dataclass
class DigestRunOutcome:
    status: str  # "ok" | "skipped" | "error"
    summary: str
    published_messages: int = 0
    active_sources: int = 0
    total_public_sources: int = 0
    total_items: int = 0
    dropped_unverified: int = 0
    empty_window_sources: int = 0
    filtered_only_sources: int = 0
    llm_skipped_sources: int = 0
    skipped_ads_messages: int = 0
    model_used: str = ""
    input_tokens: int = 0
    output_tokens: int = 0
    api_tier_note: str = ""
    rendered_messages: List[str] = field(default_factory=list)
    error: str = ""


def _resolve_active_digest_store(
    active_digest_store: Optional[DigestStore] = None,
    active_cfg: Optional[BotConfig] = None,
) -> DigestStore:
    if active_digest_store is not None:
        return active_digest_store
    if active_cfg is not None:
        return DigestStore(active_cfg.DIGEST_CONFIG_PATH)
    return digest_store


def _resolve_active_schedule_store(
    active_schedule_store: Optional[ScheduleStore] = None,
    active_cfg: Optional[BotConfig] = None,
) -> ScheduleStore:
    if active_schedule_store is not None:
        return active_schedule_store
    if active_cfg is not None:
        return ScheduleStore(active_cfg.SCHEDULE_CONFIG_PATH, default_timezone=active_cfg.BOT_TIMEZONE)
    return schedule_store


def _prune_archive_safely(
    archive_path: Path,
    username: str,
    committed_id: int,
    *,
    active_digest_store: Optional[DigestStore] = None,
    active_events_store: Optional[EventsStore] = None,
    active_cfg: Optional[BotConfig] = None,
    now_ts: Optional[int] = None,
) -> bool:
    """
    Безопасно сжимает локальный архив после выгрузки на Google Диск.
    Для публичных чатов при подключённом дайджесте сохраняет сообщения, ещё не обработанные
    дайджестом (id > last_digested_msg_id), и контекстный хвост. При активном источнике
    комьюнити срок хранения покрывает и окно поиска анонсов.
    """
    if committed_id <= 0 or not archive_path.exists():
        return False
    ds = _resolve_active_digest_store(active_digest_store, active_cfg)
    acfg = active_cfg or cfg
    clean_uname = username.lstrip("@").strip().lower()
    dcfg = ds.load()
    if not dcfg.matches_target_channel(username=clean_uname):
        retain_digest = dcfg.should_retain_tail()
        es = active_events_store or (
            EventsStore(acfg.EVENTS_CONFIG_PATH, default_timezone=acfg.BOT_TIMEZONE)
            if acfg is not cfg else events_store
        )
        ecfg = es.load()
        retain_community = (
            "community" in ecfg.enabled_sources
            and not is_private_chat_key(clean_uname)
        )
        if not (retain_digest or retain_community):
            return prune_chat_archive(archive_path, committed_id)
        cursor_id = int(dcfg.cursors.get(clean_uname, 0)) if retain_digest else 0
        keep_after_id = cursor_id if cursor_id > 0 else None
        ref_ts = int(now_ts if now_ts is not None else time.time())
        effective_retention_hours = max(1, acfg.DIGEST_RETENTION_HOURS)
        if retain_community:
            effective_retention_hours = max(
                effective_retention_hours, acfg.COMMUNITY_EVENTS_LOOKBACK_DAYS * 24
            )
        keep_after_ts = ref_ts - effective_retention_hours * 3600
        return prune_chat_archive(
            archive_path,
            committed_id,
            keep_after_id=keep_after_id,
            keep_after_unixtime=keep_after_ts,
        )
    return prune_chat_archive(archive_path, committed_id)


def _format_digest_stats_lines(
    outcome: DigestRunOutcome,
    *,
    fallback_model: str = "",
) -> str:
    """Форматирует подробную статистику выпуска дайджеста (источники, тезисы, модель, токены)."""
    tok_total = outcome.input_tokens + outcome.output_tokens
    dropped_note = (
        f"\n• Отсеяно без валидных ссылок: <b>{outcome.dropped_unverified}</b>"
        if outcome.dropped_unverified
        else ""
    )
    model_name = outcome.model_used or fallback_model
    model_line = f"\n• Модель: <code>{html.escape(model_name)}</code>" if model_name else ""
    tok_line = (
        f"\n• Токенов: <b>{tok_total:,}</b> "
        f"(in {outcome.input_tokens:,} / out {outcome.output_tokens:,})".replace(",", " ")
        if tok_total > 0 or outcome.model_used or fallback_model
        else ""
    )
    tier_line = (
        f"\n• Проект API: <b>{html.escape(outcome.api_tier_note)}</b>"
        if outcome.api_tier_note
        else ""
    )
    quiet_count = max(0, int(outcome.total_public_sources) - int(outcome.active_sources))
    if quiet_count > 0:
        sources_line = (
            f"• В выпуске <b>{outcome.active_sources} из {outcome.total_public_sources}</b> источников "
            f"<i>(в остальных без значимых обновлений)</i>"
        )
        breakdown_parts: List[str] = []
        if outcome.empty_window_sources > 0:
            breakdown_parts.append(f"без новых постов: {outcome.empty_window_sources}")
        if outcome.filtered_only_sources > 0:
            breakdown_parts.append(f"шум/реклама: {outcome.filtered_only_sources}")
        if outcome.llm_skipped_sources > 0:
            breakdown_parts.append(f"отсеяно ИИ: {outcome.llm_skipped_sources}")
        if outcome.skipped_ads_messages > 0:
            breakdown_parts.append(f"рекламных постов скрыто: {outcome.skipped_ads_messages}")
        if breakdown_parts:
            sources_line += f"\n  ↳ <i>{', '.join(breakdown_parts)}</i>"
    else:
        sources_line = f"• Источников в выпуске: <b>{outcome.active_sources}/{outcome.total_public_sources}</b>"
    return (
        f"{sources_line}\n"
        f"• Тезисов: <b>{outcome.total_items}</b>{dropped_note}{model_line}{tok_line}{tier_line}"
    )


def _format_digest_outcome_report_line(
    outcome: DigestRunOutcome,
    target_label: str,
) -> str:
    if outcome.status == "ok":
        posts_note = f" ({outcome.published_messages} сообщ.)" if outcome.published_messages > 1 else ""
        stats = _format_digest_stats_lines(outcome)
        return f"📰 <b>Дайджест опубликован</b> в <b>{html.escape(target_label)}</b>{posts_note}\n{stats}"
    if outcome.status == "skipped":
        return f"📰 <b>Дайджест:</b> пропущен ({html.escape(outcome.summary)})"
    err_text = outcome.error or outcome.summary or "неизвестная ошибка"
    return f"⚠️ <b>Дайджест не опубликован:</b> {html.escape(err_text)}"


def _compute_fixed_times_lookback_hours(fixed_times: Sequence[str], default_hours: int) -> int:
    """Вычисляет максимальный интервал (в часах) между соседними слотами фиксированного расписания."""
    minutes: List[int] = []
    for item in fixed_times:
        try:
            hh, mm = str(item).split(":", 1)
            minutes.append(int(hh) * 60 + int(mm))
        except (TypeError, ValueError):
            continue
    if not minutes:
        return max(1, int(default_hours))
    minutes = sorted(set(minutes))
    if len(minutes) == 1:
        return 24
    gaps = [minutes[i] - minutes[i - 1] for i in range(1, len(minutes))]
    gaps.append((24 * 60 - minutes[-1]) + minutes[0])
    max_gap_min = max(gaps)
    return max(1, (max_gap_min + 59) // 60)


async def _send_digest_part_with_retry(
    bot: Bot,
    chat_id: int,
    part_html: str,
    *,
    disable_notification: bool,
) -> Any:
    """Отправляет часть дайджеста с ретраем при TelegramRetryAfter и кратковременных сбоях."""
    for attempt in range(3):
        try:
            return await bot.send_message(
                chat_id=chat_id,
                text=part_html,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
                disable_notification=disable_notification,
            )
        except TelegramRetryAfter as exc:
            wait_sec = min(60.0, float(getattr(exc, "retry_after", 3) or 3) + 0.5)
            if attempt < 2:
                await asyncio.sleep(wait_sec)
                continue
            raise
        except Exception:
            if attempt < 2:
                await asyncio.sleep(1.5 * (attempt + 1))
                continue
            raise
    return None


async def _set_digest_post_reaction(
    bot: Bot,
    chat_id: int,
    message_id: int,
    emoji: str,
) -> tuple[bool, bool]:
    """
    Ставит одну эмодзи-реакцию на опубликованный пост дайджеста.
    Возвращает (success, advance_cursor), не срывая публикацию при ошибке API.
    """
    set_reaction = getattr(bot, "set_message_reaction", None)
    if not callable(set_reaction):
        return False, False
    for attempt in range(2):
        try:
            await set_reaction(
                chat_id=chat_id,
                message_id=message_id,
                reaction=[ReactionTypeEmoji(emoji=emoji)],
            )
            return True, True
        except TelegramRetryAfter as exc:
            wait_sec = min(15.0, float(getattr(exc, "retry_after", 1) or 1) + 0.5)
            if attempt == 0:
                await asyncio.sleep(wait_sec)
                continue
            logger.warning(
                "Не удалось поставить реакцию %s на пост %s в %s (rate limit): %s",
                emoji,
                message_id,
                chat_id,
                exc,
            )
            return False, False
        except Exception as exc:
            err_low = str(exc).lower()
            if attempt == 0 and "not found" in err_low:
                await asyncio.sleep(0.4)
                continue
            logger.warning(
                "Не удалось поставить реакцию %s на пост %s в %s: %s",
                emoji,
                message_id,
                chat_id,
                exc,
            )
            # Если конкретный эмодзи запрещён в настройках канала, сдвигаем цикл, чтобы не застревать на нём
            return False, ("reaction_invalid" in err_low)
    return False, False


def _build_llm_client(
    acfg: BotConfig,
    *,
    dry_run: bool = False,
    model_chain: Optional[Sequence[str]] = None,
    max_retries: int = 2,
) -> GeminiDigestClient:
    chain = list(model_chain) if model_chain else acfg.get_digest_model_chain()
    active_api_key = acfg.get_llm_api_key(dry_run=dry_run)
    fallback_api_keys = acfg.get_llm_fallback_api_keys(dry_run=dry_run)
    return GeminiDigestClient(
        active_api_key,
        fallback_api_keys=fallback_api_keys,
        primary_model=chain[0],
        fallback_models=chain[1:],
        provider=acfg.LLM_PROVIDER,
        api_base=acfg.LLM_API_URL,
        auth_header=acfg.LLM_AUTH_HEADER,
        auth_prefix=acfg.LLM_AUTH_PREFIX,
        extra_headers=acfg.LLM_EXTRA_HEADERS,
        allow_empty_api_key=acfg.LLM_ALLOW_EMPTY_API_KEY,
        max_retries=max_retries,
    )


def _missing_llm_key_message(acfg: BotConfig, *, dry_run: bool = False) -> str:
    if acfg.is_gemini_provider():
        return (
            "Не задан GEMINI_DRY_RUN_API_KEY (или GEMINI_API_KEY). "
            "Добавьте ключ Google AI Studio в переменные окружения."
            if dry_run
            else (
                "Не задан GEMINI_API_KEY (или GOOGLE_API_KEY). "
                "Добавьте ключ Google AI Studio в переменные окружения."
            )
        )
    return (
        "Не задан LLM_DRY_RUN_API_KEY (или LLM_API_KEY). "
        "Добавьте URL и ключ API нейросети в переменные окружения."
        if dry_run
        else "Не задан LLM_API_KEY. Добавьте URL и ключ API нейросети в переменные окружения."
    )


async def perform_digest_generation(
    bot: Bot,
    *,
    dry_run: bool = False,
    ignore_cursors: bool = False,
    anchor_to_latest: Optional[bool] = None,
    preview_chat_id: Optional[int] = None,
    stage_callback: Optional[Callable[[str], Awaitable[None]]] = None,
    active_chat_store: Optional[ChatListStore] = None,
    active_digest_store: Optional[DigestStore] = None,
    active_schedule_store: Optional[ScheduleStore] = None,
    active_cfg: Optional[BotConfig] = None,
    active_llm_client: Optional[GeminiDigestClient] = None,
    now_utc: Optional[datetime] = None,
) -> DigestRunOutcome:
    """
    Собирает русскоязычный дайджест по публичным источникам из локальных архивов,
    проверяет все ссылки-цитаты и публикует в целевой канал (или в личку при dry_run=True).
    """
    cs = active_chat_store or chat_store
    acfg = active_cfg or cfg
    ds = _resolve_active_digest_store(active_digest_store, active_cfg)
    ss = _resolve_active_schedule_store(active_schedule_store, active_cfg)

    dcfg = ds.load()
    scfg = ss.load()

    if active_llm_client is None and not acfg.has_llm_credentials(dry_run=dry_run):
        err = _missing_llm_key_message(acfg, dry_run=dry_run)
        short_err = "нет GEMINI_API_KEY" if acfg.is_gemini_provider() else "нет LLM_API_KEY"
        if not dry_run:
            ds.record_run_result(status="error", summary=short_err, now_utc=now_utc)
        if dry_run and preview_chat_id is not None:
            await send_safe_message(bot, preview_chat_id, f"❌ {html.escape(err)}")
        return DigestRunOutcome(status="error", summary=short_err, error=err)

    if not dry_run and dcfg.target_channel_id is None:
        err = "Целевой канал для дайджеста не подключён. Настройте его через /digest."
        return DigestRunOutcome(status="error", summary="канал не подключён", error=err)

    if scfg.enabled and scfg.fixed_times:
        lookback_hours = _compute_fixed_times_lookback_hours(scfg.fixed_times, acfg.DIGEST_DEFAULT_HOURS)
    elif scfg.enabled:
        lookback_hours = scfg.interval_hours
    else:
        lookback_hours = acfg.DIGEST_DEFAULT_HOURS
    prepared = await asyncio.to_thread(
        prepare_public_digest_input,
        chat_store=cs,
        archive_dir=acfg.CHATS_ARCHIVE_DIR,
        digest_settings=dcfg,
        lookback_hours=lookback_hours,
        dry_run=dry_run,
        ignore_cursors=ignore_cursors,
        anchor_to_latest=anchor_to_latest,
        now_utc=now_utc,
    )

    if not prepared.sources:
        if not dry_run:
            if prepared.cursors_for_empty:
                cur = ds.load()
                for uname, mid in prepared.cursors_for_empty.items():
                    if mid > int(cur.cursors.get(uname, 0)):
                        cur.cursors[uname] = mid
                ds.save(cur)
            ds.record_run_result(status="skipped", summary="новых сообщений нет", now_utc=now_utc)
        if dry_run and preview_chat_id is not None:
            await send_safe_message(
                bot,
                preview_chat_id,
                f"ℹ️ <b>Тестовый дайджест:</b> за последние {lookback_hours} {format_hours_unit(lookback_hours)} "
                f"новых содержательных сообщений в публичных источниках не найдено "
                f"(публичных источников: {prepared.total_public_sources}).\n"
                "Если чаты ещё не синхронизированы, сначала нажмите <b>🔄 Синхронизировать все</b>.",
            )
        logger.info(
            "📰 Дайджест пропущен (%s): новых сообщений нет (источников: %d, пустых: %d, шум/реклама: %d)",
            "dry-run" if dry_run else "live",
            prepared.total_public_sources,
            prepared.empty_window_count,
            prepared.filtered_only_count,
        )
        return DigestRunOutcome(
            status="skipped",
            summary="новых сообщений нет",
            total_public_sources=prepared.total_public_sources,
            empty_window_sources=prepared.empty_window_count,
            filtered_only_sources=prepared.filtered_only_count,
            skipped_ads_messages=prepared.total_skipped_ads,
        )

    owns_client = active_llm_client is None
    model_chain = acfg.get_digest_model_chain(dcfg.model_chain)
    fallback_api_keys = acfg.get_llm_fallback_api_keys(dry_run=dry_run)
    client = active_llm_client or _build_llm_client(acfg, dry_run=dry_run, model_chain=model_chain)
    inter_delay = acfg.LLM_INTER_BATCH_DELAY if owns_client else 0.0
    dedup_clusters: Optional[List[Dict[str, Any]]] = None
    effective_global_recent = dcfg.global_recent_items
    if ignore_cursors:
        previous_items = {item for items in dcfg.recent_items.values() for item in items}
        effective_global_recent = [item for item in effective_global_recent if item not in previous_items]

    engine_stage_name = "Gemini" if acfg.is_gemini_provider() else acfg.get_llm_provider_label()

    async def _on_batch_stage(batch_num: int, total_batches: int) -> None:
        if stage_callback is not None:
            label = (
                f"анализ {engine_stage_name} (батч {batch_num}/{total_batches}, источников: {len(prepared.sources)})"
                if total_batches > 1
                else f"анализ {engine_stage_name} (источников: {len(prepared.sources)})"
            )
            await stage_callback(label)

    try:
        gen = await client.generate_digest(
            prepared.sources,
            custom_instructions=dcfg.custom_instructions,
            max_messages=dcfg.max_messages,
            global_recent_items=effective_global_recent,
            inter_batch_delay_seconds=inter_delay,
            stage_callback=_on_batch_stage,
        )
        verified = verify_digest_sources(gen.raw_sources, prepared.sources)
        dedup_input = build_dedup_prompt_items(verified)
        cat_sources: Dict[str, Set[str]] = {}
        for x in dedup_input:
            cat = str(x.get("category") or "general").strip()
            sk = str(x.get("source_key") or "").strip()
            if sk:
                cat_sources.setdefault(cat, set()).add(sk)
        has_cross_source_same_cat = any(len(srcs) >= 2 for srcs in cat_sources.values())
        raw_items_chars = sum(len(str(x.get("text") or "")) + 40 for x in dedup_input)
        safe_max_msgs = max(1, int(dcfg.max_messages))
        volume_overflow = (
            raw_items_chars > safe_max_msgs * 2800
            or len(dedup_input) > safe_max_msgs * 10
        )
        needs_second_pass = len(dedup_input) >= 2 and (
            has_cross_source_same_cat or volume_overflow or bool(effective_global_recent)
        )
        if needs_second_pass:
            if stage_callback is not None:
                await stage_callback("финальная склейка дублей и вёрстка под лимит")
            try:
                dedup_clusters, _dedup_model, d_in, d_out = await client.deduplicate_items(
                    dedup_input,
                    max_messages=dcfg.max_messages,
                    custom_instructions=dcfg.custom_instructions,
                    global_recent_items=effective_global_recent,
                    inter_batch_delay_seconds=inter_delay,
                )
                if _dedup_model:
                    gen.models_used.append(_dedup_model)
                gen.input_tokens += d_in
                gen.output_tokens += d_out
                gen.api_calls += 1
                if dedup_clusters:
                    cluster_count = sum(
                        1 for c in dedup_clusters if isinstance(c, dict) and not c.get("drop")
                    )
                    drop_count = sum(
                        len(c.get("item_ids") or [])
                        for c in dedup_clusters
                        if isinstance(c, dict) and c.get("drop") and isinstance(c.get("item_ids"), list)
                    )
                    if cluster_count or drop_count:
                        logger.info(
                            "2-й проход (%s): на входе %d тезисов, склеек/сжатий=%d, удалено drop_ids=%d.",
                            _dedup_model or "dedup",
                            len(dedup_input),
                            cluster_count,
                            drop_count,
                        )
            except Exception as dedup_exc:
                logger.warning("Умная склейка дублей пропущена (%s) — использую локальный фоллбэк.", dedup_exc)
                dedup_clusters = None
    except Exception as exc:
        err_msg = format_telethon_error(exc)
        logger.warning("Ошибка генерации дайджеста: %s", err_msg)
        if not dry_run:
            ds.record_run_result(status="error", summary=err_msg[:200], now_utc=now_utc)
        if dry_run and preview_chat_id is not None:
            await send_safe_message(
                bot,
                preview_chat_id,
                f"❌ <b>Ошибка тестового дайджеста:</b> {html.escape(err_msg)}",
            )
        return DigestRunOutcome(
            status="error",
            summary=err_msg[:200],
            total_public_sources=prepared.total_public_sources,
            error=err_msg,
        )
    finally:
        if owns_client:
            await client.close()

    dropped_unverified = sum(v.dropped_unverified_count for v in verified)
    active_verified = [v for v in verified if v.items]
    llm_skipped_count = max(0, len(verified) - len(active_verified))
    total_items = sum(len(v.items) for v in active_verified)
    used_primary_key = bool(getattr(client, "used_primary_key", False))
    used_fallback_key = bool(getattr(client, "used_fallback_key", False))
    if acfg.is_gemini_provider():
        if used_fallback_key and used_primary_key:
            api_tier_note = "🟡 бесплатный + платный резерв"
        elif used_fallback_key:
            api_tier_note = "💳 платный резерв (бесплатный был перегружен/лимит)"
        elif acfg.GEMINI_FREE_API_KEY or acfg.GEMINI_DRY_RUN_API_KEY or fallback_api_keys or dry_run:
            api_tier_note = "🟢 бесплатный проект ($0)"
        else:
            api_tier_note = ""
    else:
        if used_fallback_key and used_primary_key:
            api_tier_note = "🟡 основной + резервный ключ"
        elif used_fallback_key:
            api_tier_note = "🔄 резервный ключ"
        else:
            api_tier_note = ""

    rendered_parts = render_digest_messages(
        verified,
        total_public_sources=prepared.total_public_sources,
        window_start_ts=prepared.window_start_ts,
        window_end_ts=prepared.window_end_ts,
        timezone_name=scfg.timezone,
        channel_title=dcfg.target_channel_title or "Пульс Уругвая · Сводки",
        dry_run=dry_run,
        max_messages=dcfg.max_messages,
        dedup_clusters=dedup_clusters,
        show_source_names=dcfg.show_source_names,
    )

    if not rendered_parts:
        summary_note = "значимых обновлений нет (только шум/повторы)"
        if not dry_run:
            new_cursors = dict(prepared.cursors_for_empty)
            for s in prepared.sources:
                new_cursors[s.username] = s.max_msg_id
            cur = ds.load()
            for uname, mid in new_cursors.items():
                if mid > int(cur.cursors.get(uname, 0)):
                    cur.cursors[uname] = mid
            ds.save(cur)
            ds.record_run_result(
                status="skipped",
                summary=summary_note,
                model_used=gen.primary_model_label,
                input_tokens=gen.input_tokens,
                output_tokens=gen.output_tokens,
                now_utc=now_utc,
            )
        if dry_run and preview_chat_id is not None:
            await send_safe_message(
                bot,
                preview_chat_id,
                f"ℹ️ <b>Тестовый дайджест:</b> {html.escape(summary_note)} "
                f"(проанализировано источников: {len(prepared.sources)}, модель: <code>{html.escape(gen.primary_model_label)}</code>).",
            )
        logger.info(
            "📰 Дайджест пропущен (%s): %s | модель=%s | токены=in:%d/out:%d | проект=%s",
            "dry-run" if dry_run else "live",
            summary_note,
            gen.primary_model_label,
            gen.input_tokens,
            gen.output_tokens,
            api_tier_note or "default",
        )
        return DigestRunOutcome(
            status="skipped",
            summary=summary_note,
            total_public_sources=prepared.total_public_sources,
            dropped_unverified=dropped_unverified,
            model_used=gen.primary_model_label,
            input_tokens=gen.input_tokens,
            output_tokens=gen.output_tokens,
            api_tier_note=api_tier_note,
        )

    dest_chat_id = preview_chat_id if dry_run else dcfg.target_channel_id
    if dest_chat_id is None:
        return DigestRunOutcome(
            status="error",
            summary="не указан чат назначения",
            error="Не указан чат назначения для отправки дайджеста.",
        )

    published_count = 0
    publish_dcfg = dcfg if dry_run else ds.load()
    next_reaction_idx: Optional[int] = (
        publish_dcfg.reaction_cursor % len(DIGEST_AUTO_REACTIONS)
        if not dry_run
        else None
    )
    try:
        for idx, part_html in enumerate(rendered_parts):
            sent_msg = await _send_digest_part_with_retry(
                bot,
                dest_chat_id,
                part_html,
                disable_notification=(idx > 0),
            )
            published_count += 1
            if not dry_run and publish_dcfg.auto_react and next_reaction_idx is not None:
                msg_id = getattr(sent_msg, "message_id", None)
                if msg_id is not None:
                    emoji = DIGEST_AUTO_REACTIONS[next_reaction_idx % len(DIGEST_AUTO_REACTIONS)]
                    _, should_advance = await _set_digest_post_reaction(
                        bot,
                        dest_chat_id,
                        int(msg_id),
                        emoji,
                    )
                    if should_advance:
                        next_reaction_idx = (next_reaction_idx + 1) % len(DIGEST_AUTO_REACTIONS)
    except Exception as exc:
        err_msg = f"Не удалось отправить дайджест в канал: {exc}"
        logger.error(err_msg)
        if not dry_run:
            if published_count > 0:
                # Часть выпуска уже вышла в канал — сдвигаем курсоры, чтобы не дублировать посты при повторе
                new_cursors = dict(prepared.cursors_for_empty)
                for s in prepared.sources:
                    new_cursors[s.username] = s.max_msg_id
                new_recent = {v.username: [it.text for it in v.items] for v in active_verified}
                ds.commit_digest_run(
                    new_cursors=new_cursors,
                    new_recent_items=new_recent,
                    status="error",
                    summary=f"частично ({published_count}/{len(rendered_parts)}): {err_msg}"[:200],
                    model_used=gen.primary_model_label,
                    input_tokens=gen.input_tokens,
                    output_tokens=gen.output_tokens,
                    reaction_cursor=next_reaction_idx,
                    window_end_ts=prepared.window_end_ts,
                    now_utc=now_utc,
                )
            else:
                ds.record_run_result(
                    status="error",
                    summary=err_msg[:200],
                    model_used=gen.primary_model_label,
                    input_tokens=gen.input_tokens,
                    output_tokens=gen.output_tokens,
                    now_utc=now_utc,
                )
        return DigestRunOutcome(
            status="error",
            summary=err_msg[:200],
            published_messages=published_count,
            active_sources=len(active_verified),
            total_public_sources=prepared.total_public_sources,
            total_items=total_items,
            dropped_unverified=dropped_unverified,
            model_used=gen.primary_model_label,
            input_tokens=gen.input_tokens,
            output_tokens=gen.output_tokens,
            api_tier_note=api_tier_note,
            rendered_messages=rendered_parts,
            error=err_msg,
        )

    summary_short = (
        f"источников: {len(active_verified)}/{prepared.total_public_sources}, "
        f"тезисов: {total_items}, сообщений: {published_count}"
    )

    if not dry_run:
        new_cursors = dict(prepared.cursors_for_empty)
        for s in prepared.sources:
            new_cursors[s.username] = s.max_msg_id
        new_recent = {v.username: [it.text for it in v.items] for v in active_verified}
        ds.commit_digest_run(
            new_cursors=new_cursors,
            new_recent_items=new_recent,
            status="ok",
            summary=summary_short,
            model_used=gen.primary_model_label,
            input_tokens=gen.input_tokens,
            output_tokens=gen.output_tokens,
            reaction_cursor=next_reaction_idx,
            window_end_ts=prepared.window_end_ts,
            now_utc=now_utc,
        )
        # Подрезаем обработанные сообщения с учётом срока хранения дайджеста и афиши.
        # Если Google Диск подключён — режем не дальше выгруженного в Drive; в digest-only режиме — по курсору дайджеста.
        chats_by_name = {c["username"]: c for c in cs.list_chats()}
        has_gdrive = bool(acfg.GOOGLE_CLIENT_ID and acfg.GOOGLE_CLIENT_SECRET)
        for s in prepared.sources:
            entry = chats_by_name.get(s.username) or {}
            gdrive_committed = max(
                int(entry.get("live_doc_last_id") or 0),
                int(entry.get("archive_exported_last_id") or 0),
            )
            prune_limit = gdrive_committed if has_gdrive else s.max_msg_id
            if prune_limit > 0:
                arch_path = acfg.CHATS_ARCHIVE_DIR / f"{s.username}.json"
                await asyncio.to_thread(
                    _prune_archive_safely,
                    arch_path,
                    s.username,
                    prune_limit,
                    active_digest_store=ds,
                    active_cfg=acfg,
                )

    logger.info(
        "📰 Дайджест (%s): %s | модель=%s | токены=in:%d/out:%d | проект=%s",
        "dry-run" if dry_run else "live",
        summary_short,
        gen.primary_model_label,
        gen.input_tokens,
        gen.output_tokens,
        api_tier_note or "default",
    )
    return DigestRunOutcome(
        status="ok",
        summary=summary_short,
        published_messages=published_count,
        active_sources=len(active_verified),
        total_public_sources=prepared.total_public_sources,
        total_items=total_items,
        dropped_unverified=dropped_unverified,
        empty_window_sources=prepared.empty_window_count,
        filtered_only_sources=prepared.filtered_only_count,
        llm_skipped_sources=llm_skipped_count,
        skipped_ads_messages=prepared.total_skipped_ads,
        model_used=gen.primary_model_label,
        input_tokens=gen.input_tokens,
        output_tokens=gen.output_tokens,
        api_tier_note=api_tier_note,
        rendered_messages=rendered_parts,
    )


@dataclass
class EventsRunOutcome:
    status: str  # "ok" | "partial" | "skipped" | "error"
    summary: str
    published_messages: int = 0
    total_raw_events: int = 0
    prepared_events: int = 0
    rendered_cards: int = 0
    dropped_unverified: int = 0
    model_used: str = ""
    input_tokens: int = 0
    output_tokens: int = 0
    warnings: List[str] = field(default_factory=list)
    rendered_messages: List[str] = field(default_factory=list)
    error: str = ""


async def _notify_events_admins(
    bot: Bot,
    notify_chat_ids: Optional[Sequence[int]],
    text: str,
    *,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> None:
    for uid in notify_chat_ids or ():
        try:
            await send_safe_message(bot, int(uid), text, reply_markup=reply_markup)
        except Exception as exc:
            logger.warning("Не удалось отправить уведомление афиши user_id=%s: %s", uid, exc)


async def perform_events_digest_run(
    bot: Bot,
    *,
    mode: str = "weekly",
    dry_run: bool = False,
    preview_chat_id: Optional[int] = None,
    notify_chat_ids: Optional[Sequence[int]] = None,
    stage_callback: Optional[Callable[[str], Awaitable[None]]] = None,
    record_stats: bool = True,
    active_events_store: Optional[EventsStore] = None,
    active_digest_store: Optional[DigestStore] = None,
    active_chat_store: Optional[ChatListStore] = None,
    active_cfg: Optional[BotConfig] = None,
    active_llm_client: Optional[GeminiDigestClient] = None,
    active_api_client: Optional[UruguayApiClient] = None,
    active_registry: Optional[Any] = None,
    now_utc: Optional[datetime] = None,
) -> EventsRunOutcome:
    """Собирает события Уругвая/Монтевидео, курирует через LLM и публикует афишу."""
    es = active_events_store or events_store
    ds = active_digest_store or digest_store
    acfg = active_cfg or cfg
    mode_norm = "weekend" if mode == "weekend" else "weekly"
    is_weekend = mode_norm == "weekend"
    retry_cb = "ev:publish_weekend" if is_weekend else "ev:publish_now"

    async with _events_pipeline_lock:
        ecfg = es.load()
        dcfg = ds.load()
        effective_lookahead = (
            ecfg.weekend_lookahead_days if is_weekend else ecfg.lookahead_days
        )
        ref_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
        now_local = ref_utc.astimezone(ZoneInfo(ecfg.timezone))
        first_day_start_time = None
        if is_weekend:
            if now_local.weekday() == 5:
                window_start_override = now_local.date()
            else:
                days_to_friday = (ecfg.weekend_weekday - now_local.weekday()) % 7
                window_start_override = now_local.date() + timedelta(days=days_to_friday)
                first_day_start_time = WEEKEND_FRIDAY_START_TIME
                effective_lookahead += 1
            fetch_lookahead = max(
                effective_lookahead,
                (window_start_override - now_local.date()).days + effective_lookahead - 1,
            )
            window_end_override = window_start_override + timedelta(days=effective_lookahead - 1)
        elif now_local.weekday() == ecfg.weekday:
            window_start_override = now_local.date()
            first_day_start_time = WEEKLY_SUNDAY_START_TIME
            effective_lookahead += 1
            fetch_lookahead = effective_lookahead
            window_end_override = window_start_override + timedelta(days=effective_lookahead - 1)
        else:
            window_start_override = None
            window_end_override = None
            fetch_lookahead = effective_lookahead

        if active_llm_client is None and not acfg.has_llm_credentials(dry_run=dry_run):
            err = _missing_llm_key_message(acfg, dry_run=dry_run)
            short_err = "нет GEMINI_API_KEY" if acfg.is_gemini_provider() else "нет LLM_API_KEY"
            if not dry_run and record_stats:
                es.record_manual_run(
                    status="error",
                    summary=short_err,
                    count_run=False,
                    now_utc=ref_utc,
                    weekend=is_weekend,
                )
            if dry_run and preview_chat_id is not None:
                await send_safe_message(bot, preview_chat_id, f"❌ {html.escape(err)}")
            elif not dry_run:
                await _notify_events_admins(bot, notify_chat_ids, f"❌ <b>Афиша:</b> {html.escape(err)}")
            return EventsRunOutcome(status="error", summary=short_err, error=err)

        if not dry_run and dcfg.target_channel_id is None:
            err = "Целевой канал дайджеста не подключён. Подключите его в /digest."
            return EventsRunOutcome(status="error", summary="канал дайджеста не подключён", error=err)

        dest_chat_id = preview_chat_id if dry_run else dcfg.target_channel_id
        if dest_chat_id is None:
            return EventsRunOutcome(
                status="error",
                summary="не указан чат назначения",
                error="Не указан чат назначения для отправки афиши.",
            )

        if not ecfg.enabled_sources:
            skip_msg = "не выбраны источники мероприятий"
            if not dry_run and record_stats:
                es.record_manual_run(
                    status="skipped",
                    summary=skip_msg,
                    count_run=False,
                    now_utc=ref_utc,
                    weekend=is_weekend,
                )
            if dry_run and preview_chat_id is not None:
                await send_safe_message(
                    bot,
                    preview_chat_id,
                    "ℹ️ <b>Тест афиши:</b> не выбран ни один источник. Включите источники в /events.",
                )
            return EventsRunOutcome(status="skipped", summary=skip_msg)

        owns_api_client = active_api_client is None
        owns_llm_client = active_llm_client is None
        api_client = active_api_client or UruguayApiClient(
            base_url=acfg.URUGUAY_API_BASE_URL,
            timeout_seconds=acfg.URUGUAY_API_TIMEOUT,
            max_retries=acfg.URUGUAY_API_MAX_RETRIES,
        )
        model_chain = acfg.get_digest_model_chain(dcfg.model_chain)
        llm_client = active_llm_client or _build_llm_client(
            acfg,
            dry_run=dry_run,
            model_chain=model_chain,
        )
        registry = active_registry
        if registry is None:
            registry = build_uruguay_source_registry(
                api_client, redtickets_details=acfg.URUGUAY_API_REDTICKETS_DETAILS
            )
            registry.register(CercaEventsProvider(
                window=(window_start_override, window_end_override)
                if window_start_override is not None and window_end_override is not None else None,
            ))
            cs = active_chat_store or (
                ChatListStore(acfg.CHATS_LIST_PATH, acfg.CHATS_ARCHIVE_DIR, acfg.CHATS_SEED_PATH)
                if acfg is not cfg else chat_store
            )
            registry.register(CommunityEventsProvider(
                cs,
                acfg.CHATS_ARCHIVE_DIR,
                ds,
                llm_client,
                timezone_name=ecfg.timezone,
                lookback_days=acfg.COMMUNITY_EVENTS_LOOKBACK_DAYS,
                window_start_override=window_start_override,
                window_end_override=window_end_override,
            ))

        try:
            if stage_callback is not None:
                await stage_callback("собираю афишу из источников...")

            fetch_res = await registry.fetch_enabled(
                ecfg.enabled_sources,
                lookahead_days=fetch_lookahead,
                now_local=now_local,
                warmup_fn=api_client.fetch_holidays,
            )
            input_tokens = fetch_res.input_tokens
            output_tokens = fetch_res.output_tokens

            if fetch_res.all_sources_failed:
                err_summary = "все источники мероприятий недоступны"
                err_detail = "; ".join(fetch_res.errors) or err_summary
                logger.error("🎭 Ошибка сбора афиши: %s", err_detail)
                if not dry_run and record_stats:
                    es.record_manual_run(
                        status="error",
                        summary=err_summary,
                        input_tokens=input_tokens,
                        output_tokens=output_tokens,
                        count_run=False,
                        now_utc=ref_utc,
                        weekend=is_weekend,
                    )
                retry_kb = InlineKeyboardMarkup(
                    inline_keyboard=[[InlineKeyboardButton(text="🔄 Повторить сейчас", callback_data=retry_cb)]]
                )
                if dry_run and preview_chat_id is not None:
                    await send_safe_message(
                        bot,
                        preview_chat_id,
                        f"❌ <b>Тест афиши:</b> {html.escape(err_detail)}",
                    )
                else:
                    await _notify_events_admins(
                        bot,
                        notify_chat_ids,
                        f"❌ <b>Сбой афиши мероприятий:</b> {html.escape(err_detail)}",
                        reply_markup=retry_kb,
                    )
                return EventsRunOutcome(
                    status="error",
                    summary=err_summary,
                    input_tokens=input_tokens,
                    output_tokens=output_tokens,
                    warnings=list(fetch_res.warnings),
                    error=err_detail,
                )

            batch = prepare_events_batch(
                fetch_res.events,
                fetch_res.holidays_raw,
                lookahead_days=effective_lookahead,
                categories_filter=ecfg.categories_filter,
                timezone_name=ecfg.timezone,
                now_utc=ref_utc,
                window_start_override=window_start_override,
                first_day_start_time=first_day_start_time,
            )

            if not batch.events:
                skip_summary = "событий на период не найдено"
                if not dry_run and record_stats:
                    es.record_manual_run(
                        status="skipped",
                        summary=skip_summary,
                        input_tokens=input_tokens,
                        output_tokens=output_tokens,
                        count_run=False,
                        now_utc=ref_utc,
                        weekend=is_weekend,
                    )
                diag = (
                    f"всего сырых: {batch.total_raw}, без дат: {batch.dropped_undated}, "
                    f"вне окна: {batch.dropped_out_of_window}, по категориям: {batch.dropped_category}"
                )
                if input_tokens or output_tokens:
                    diag += f", токены: in {input_tokens} / out {output_tokens}"
                if dry_run and preview_chat_id is not None:
                    await send_safe_message(
                        bot,
                        preview_chat_id,
                        f"ℹ️ <b>Тест афиши ({batch.window_start_local:%d.%m}–{batch.window_end_local:%d.%m}):</b> "
                        f"событий в окне не найдено.\n<i>Диагностика: {html.escape(diag)}</i>",
                    )
                else:
                    await _notify_events_admins(
                        bot,
                        notify_chat_ids,
                        f"ℹ️ <b>Афиша ({batch.window_start_local:%d.%m}–{batch.window_end_local:%d.%m}):</b> "
                        f"событий на период не найдено, пост в канал пропущен.",
                    )
                return EventsRunOutcome(
                    status="skipped",
                    summary=skip_summary,
                    total_raw_events=batch.total_raw,
                    input_tokens=input_tokens,
                    output_tokens=output_tokens,
                    warnings=list(fetch_res.warnings),
                )

            if stage_callback is not None:
                await stage_callback(f"курирую события через LLM ({len(batch.events)} шт.)...")

            try:
                gen = await generate_events_digest(
                    llm_client,
                    batch,
                    custom_instructions=ecfg.custom_instructions,
                    max_messages=ecfg.max_messages,
                    mode=mode_norm,
                )
            except Exception as exc:
                err_msg = f"Ошибка LLM при генерации афиши: {exc}"
                logger.error("🎭 %s", err_msg)
                if not dry_run and record_stats:
                    es.record_manual_run(
                        status="error",
                        summary=err_msg[:200],
                        input_tokens=input_tokens,
                        output_tokens=output_tokens,
                        count_run=False,
                        now_utc=ref_utc,
                        weekend=is_weekend,
                    )
                if dry_run and preview_chat_id is not None:
                    await send_safe_message(bot, preview_chat_id, f"❌ {html.escape(err_msg)}")
                else:
                    retry_kb = InlineKeyboardMarkup(
                        inline_keyboard=[
                            [InlineKeyboardButton(text="🔄 Повторить сейчас", callback_data=retry_cb)]
                        ]
                    )
                    await _notify_events_admins(
                        bot,
                        notify_chat_ids,
                        f"❌ <b>Сбой LLM афиши:</b> {html.escape(err_msg)}",
                        reply_markup=retry_kb,
                    )
                return EventsRunOutcome(
                    status="error",
                    summary=err_msg[:200],
                    total_raw_events=batch.total_raw,
                    prepared_events=len(batch.events),
                    input_tokens=input_tokens,
                    output_tokens=output_tokens,
                    warnings=list(fetch_res.warnings),
                    error=err_msg,
                )

            input_tokens += gen.input_tokens
            output_tokens += gen.output_tokens
            verified_by_day, dropped_unverified = verify_events_items(gen.raw_items, batch)
            rendered_cards = sum(len(cards) for cards in verified_by_day.values())
            rendered_parts = render_events_messages(
                verified_by_day,
                window_start_local=batch.window_start_local,
                window_end_local=batch.window_end_local,
                holidays=batch.holidays,
                dry_run=dry_run,
                max_messages=ecfg.max_messages,
                mode=mode_norm,
            )

            if not rendered_parts:
                skip_summary = "LLM не вернула валидных карточек"
                if not dry_run and record_stats:
                    es.record_manual_run(
                        status="skipped",
                        summary=skip_summary,
                        model_used=gen.model_used,
                        input_tokens=input_tokens,
                        output_tokens=output_tokens,
                        count_run=False,
                        now_utc=ref_utc,
                        weekend=is_weekend,
                    )
                if dry_run and preview_chat_id is not None:
                    await send_safe_message(
                        bot,
                        preview_chat_id,
                        "ℹ️ <b>Тест афиши:</b> после проверки ссылок и дат не осталось карточек для публикации.",
                    )
                else:
                    await _notify_events_admins(
                        bot,
                        notify_chat_ids,
                        "ℹ️ <b>Афиша:</b> не осталось валидных карточек после проверки, публикация пропущена.",
                    )
                return EventsRunOutcome(
                    status="skipped",
                    summary=skip_summary,
                    total_raw_events=batch.total_raw,
                    prepared_events=len(batch.events),
                    dropped_unverified=dropped_unverified,
                    model_used=gen.model_used,
                    input_tokens=input_tokens,
                    output_tokens=output_tokens,
                    warnings=list(fetch_res.warnings),
                )

            published_count = 0
            try:
                for idx, part_html in enumerate(rendered_parts):
                    await _send_digest_part_with_retry(
                        bot,
                        dest_chat_id,
                        part_html,
                        disable_notification=(idx > 0),
                    )
                    published_count += 1
            except Exception as exc:
                err_msg = f"Не удалось отправить афишу в Telegram: {exc}"
                logger.error("🎭 %s", err_msg)
                if not dry_run and record_stats:
                    es.record_manual_run(
                        status="error",
                        summary=err_msg[:200],
                        model_used=gen.model_used,
                        input_tokens=input_tokens,
                        output_tokens=output_tokens,
                        count_run=False,
                        now_utc=ref_utc,
                        weekend=is_weekend,
                    )
                retry_kb = InlineKeyboardMarkup(
                    inline_keyboard=[[InlineKeyboardButton(text="🔄 Повторить сейчас", callback_data=retry_cb)]]
                )
                if dry_run and preview_chat_id is not None:
                    await send_safe_message(bot, preview_chat_id, f"❌ {html.escape(err_msg)}")
                else:
                    await _notify_events_admins(
                        bot,
                        notify_chat_ids,
                        f"❌ <b>Ошибка отправки афиши в канал:</b> {html.escape(err_msg)}",
                        reply_markup=retry_kb,
                    )
                return EventsRunOutcome(
                    status="error",
                    summary=err_msg[:200],
                    published_messages=published_count,
                    total_raw_events=batch.total_raw,
                    prepared_events=len(batch.events),
                    rendered_cards=rendered_cards,
                    dropped_unverified=dropped_unverified,
                    model_used=gen.model_used,
                    input_tokens=input_tokens,
                    output_tokens=output_tokens,
                    warnings=list(fetch_res.warnings),
                    rendered_messages=rendered_parts,
                    error=err_msg,
                )

            final_status = "partial" if fetch_res.warnings else "ok"
            summary_short = f"событий: {len(batch.events)}, карточек: {rendered_cards}, сообщ.: {published_count}"
            if not dry_run and record_stats:
                es.record_manual_run(
                    status=final_status,
                    summary=summary_short,
                    model_used=gen.model_used,
                    input_tokens=input_tokens,
                    output_tokens=output_tokens,
                    count_run=True,
                    now_utc=ref_utc,
                    weekend=is_weekend,
                )

            warn_block = ""
            if fetch_res.warnings:
                warn_block = "\n⚠️ " + "; ".join(html.escape(w) for w in fetch_res.warnings[:3])

            if dry_run and preview_chat_id is not None:
                await send_safe_message(
                    bot,
                    preview_chat_id,
                    f"🧪 <b>Тест афиши завершён</b> ({batch.window_start_local:%d.%m}–{batch.window_end_local:%d.%m})\n"
                    f"Событий: <b>{len(batch.events)}</b> (сырых: {batch.total_raw}), карточек: <b>{rendered_cards}</b>, сообщ.: <b>{published_count}</b>\n"
                    f"Модель: <code>{html.escape(gen.model_used or '—')}</code> · токены: in {input_tokens} / out {output_tokens}"
                    f"{warn_block}",
                )
            elif not dry_run and notify_chat_ids:
                await _notify_events_admins(
                    bot,
                    notify_chat_ids,
                    f"🎭 <b>Афиша опубликована</b> ({batch.window_start_local:%d.%m}–{batch.window_end_local:%d.%m})\n"
                    f"Событий: <b>{len(batch.events)}</b>, карточек: <b>{rendered_cards}</b>, сообщ.: <b>{published_count}</b> · "
                    f"<code>{html.escape(gen.model_used or '—')}</code> (in {input_tokens} / out {output_tokens})"
                    f"{warn_block}",
                )

            logger.info(
                "🎭 Афиша (%s): %s | модель=%s | токены=in:%d/out:%d",
                "dry-run" if dry_run else "live",
                summary_short,
                gen.model_used,
                input_tokens,
                output_tokens,
            )
            return EventsRunOutcome(
                status=final_status,
                summary=summary_short,
                published_messages=published_count,
                total_raw_events=batch.total_raw,
                prepared_events=len(batch.events),
                rendered_cards=rendered_cards,
                dropped_unverified=dropped_unverified,
                model_used=gen.model_used,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                warnings=list(fetch_res.warnings),
                rendered_messages=rendered_parts,
            )
        finally:
            if owns_api_client:
                await api_client.close()
            if owns_llm_client:
                await llm_client.close()


async def _sync_one_chat_pipeline(
    username: str,
    *,
    progress_callback: Optional[Callable[[int, int], Awaitable[None]]] = None,
    stage_callback: Optional[Callable[[str, int, int], Awaitable[None]]] = None,
    active_telethon: Optional[TelethonManager] = None,
    active_gdrive: Optional[GoogleDriveManager] = None,
    active_chat_store: Optional[ChatListStore] = None,
    active_digest_store: Optional[DigestStore] = None,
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
    pre_title = ""
    try:
        username = clean_chat_reference(username)
        pre_entry = cs.get_chat(username)
        existed_before = pre_entry is not None
        pre_title = str((pre_entry or {}).get("title") or "")
        pre_access_hash = (pre_entry or {}).get("access_hash")
        pre_chat_id = (pre_entry or {}).get("chat_id")

        sync_kwargs: Dict[str, Any] = {
            "username": username,
            "archive_dir": acfg.CHATS_ARCHIVE_DIR,
            "progress_callback": progress_callback,
        }
        is_real_tm = isinstance(tm, TelethonManager)
        if pre_access_hash is not None and is_real_tm:
            sync_kwargs["access_hash"] = int(pre_access_hash)
        if pre_chat_id is not None and is_real_tm:
            sync_kwargs["chat_id"] = int(pre_chat_id)
        sync_res = await tm.sync_chat(**sync_kwargs)
        cs.update_chat_stats(username, sync_res, create_if_missing=not existed_before)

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
        elif (
            new_msgs == 0
            and int(sync_res.get("total_messages") or 0) == 0
            and existed_before
            and pre_entry is not None
            and pre_entry.get("last_sync_at")
        ):
            fast_title = str(sync_res.get("title") or chat_entry.get("title") or f"@{username}")
            return ChatSyncOutcome(
                ok=True,
                username=username,
                title=fast_title,
                new_messages=0,
                total_messages=0,
                total_words=0,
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
            pruned_base_count = int(archive_data.get("pruned_messages_count") or 0)

            def _prepare_live_entries_and_total() -> tuple[List[Any], int]:
                built = render_live_doc_entries(
                    raw_messages,
                    username,
                    after_msg_id=since_id,
                    topics_map=topics_map,
                )
                total_txt = pruned_base_count + sum(
                    1
                    for m in raw_messages
                    if isinstance(m, dict) and str(m.get("text") or "").strip()
                )
                return built, total_txt

            entries, total_text_msgs = await asyncio.to_thread(_prepare_live_entries_and_total)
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
                await asyncio.to_thread(
                    _prune_archive_safely,
                    archive_path,
                    username,
                    last_committed_id,
                    active_digest_store=active_digest_store,
                    active_cfg=acfg,
                )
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
            await asyncio.to_thread(
                _prune_archive_safely,
                archive_path,
                username,
                max_msg_id,
                active_digest_store=active_digest_store,
                active_cfg=acfg,
            )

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
    try:
        username = clean_chat_reference(username)
        chat_entry = cs.get_chat(username) or {}
    except ValueError as exc:
        err_html = f"⚠️ {html.escape(str(exc))}"
        if status_message is not None:
            await _safe_edit_text(status_message, err_html)
        else:
            await send_safe_message(bot, tg_chat_id, err_html)
        return False

    label_safe = html.escape(_format_chat_label(username, chat_entry.get("title")))

    if not gm.has_credentials():
        err_text = (
            "🔴 Google Диск не настроен (нет <code>GOOGLE_CLIENT_ID</code> / <code>GOOGLE_CLIENT_SECRET</code>).\n"
            "Откройте /gdrive или нажмите кнопку ниже — внутри есть пошаговая инструкция."
        )
        kb = _build_error_action_keyboard("gdrive_setup")
        if status_message is not None:
            await _safe_edit_text(status_message, err_text, reply_markup=kb)
        else:
            await send_safe_message(bot, tg_chat_id, err_text, reply_markup=kb)
        return False
    if not gm.has_authorized_token():
        err_text = "🟡 Сначала подключите Google Диск — файлы выгружаются только туда."
        kb = _build_error_action_keyboard("gdrive_auth")
        if status_message is not None:
            await _safe_edit_text(status_message, err_text, reply_markup=kb)
        else:
            await send_safe_message(bot, tg_chat_id, err_text, reply_markup=kb)
        return False

    clean_target = username.lstrip("@").strip().lower()
    _active_sync_usernames.add(clean_target)

    stop_kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="🛑 Остановить синхронизацию",
                    callback_data=f"sync_stop:{clean_target}",
                )
            ]
        ]
    )

    if status_message is None:
        status_message = await send_safe_message(
            bot,
            tg_chat_id,
            f"⏳ Синхронизирую <b>{label_safe}</b> (только текст, без медиа)...",
            reply_markup=stop_kb,
        )

    if status_message is not None:
        _sync_status_messages[clean_target] = status_message

    on_progress, on_stage = _make_sync_progress_callbacks(
        status_message,
        label_safe,
        reply_markup=stop_kb,
    )

    try:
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
    except asyncio.CancelledError:
        logger.info("Синхронизация @%s была отменена.", clean_target)
        if status_message is not None:
            try:
                await status_message.delete()
            except Exception:
                pass
        raise
    finally:
        _active_sync_usernames.discard(clean_target)
        _sync_status_messages.pop(clean_target, None)
        close_gm = getattr(gm, "close", None)
        if callable(close_gm):
            try:
                await close_gm()
            except Exception:
                pass
        release_unused_memory()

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
    interactive_chat_ids: Optional[Sequence[int]] = None,
    only_usernames: Optional[List[str]] = None,
    run_digest: Optional[bool] = None,
    active_telethon: Optional[TelethonManager] = None,
    active_gdrive: Optional[GoogleDriveManager] = None,
    active_chat_store: Optional[ChatListStore] = None,
    active_digest_store: Optional[DigestStore] = None,
    active_schedule_store: Optional[ScheduleStore] = None,
    active_llm_client: Optional[GeminiDigestClient] = None,
    active_cfg: Optional[BotConfig] = None,
) -> tuple[str, str]:
    """Последовательно выгружает все (или выбранные) чаты в Google Диск и (при включённом дайджесте) публикует сводку в канал."""
    tm = active_telethon or telethon_mgr
    gm = active_gdrive or gdrive_mgr
    cs = active_chat_store or chat_store
    acfg = active_cfg or cfg
    ds = _resolve_active_digest_store(active_digest_store, active_cfg)
    ss = _resolve_active_schedule_store(active_schedule_store, active_cfg)
    targets = sorted(set(notify_chat_ids))
    should_run_digest = (only_usernames is None) if run_digest is None else bool(run_digest)
    digest_outcome: Optional[DigestRunOutcome] = None
    digest_target_label: str = ""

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

        progress_chat_ids: List[int] = []
        seen_progress_ids: Set[int] = set()
        for raw_cid in ([interactive_chat_id] if interactive_chat_id is not None else []) + list(
            interactive_chat_ids or ()
        ):
            if raw_cid is not None and raw_cid not in seen_progress_ids:
                seen_progress_ids.add(raw_cid)
                progress_chat_ids.append(raw_cid)

        status_messages: List[Message] = []
        start_progress_text = f"⏳ <b>{html.escape(trigger_label)}</b>: запускаю выгрузку {len(chats)} чат(ов)..."
        for cid in progress_chat_ids:
            msg = await send_safe_message(bot, cid, start_progress_text)
            if msg is not None:
                status_messages.append(msg)

        async def _update_status_messages(text: str) -> None:
            for msg in status_messages:
                await _safe_edit_text(msg, text)

        outcomes: List[ChatSyncOutcome] = []
        total = len(chats)
        last_chat_edit_ts = 0.0

        async def _run_batch_loop() -> None:
            nonlocal last_chat_edit_ts
            for idx, item in enumerate(chats, start=1):
                uname = item["username"]
                label_safe = html.escape(_format_chat_label_from_entry(item))
                prefix_label = f"⏳ <b>{html.escape(trigger_label)}</b> [{idx}/{total}]"
                now_mono = time.monotonic()
                if status_messages and (
                    total <= 10 or idx in (1, total) or (now_mono - last_chat_edit_ts) >= 2.0
                ):
                    last_chat_edit_ts = now_mono
                    await _update_status_messages(
                        f"{prefix_label}: обрабатываю <b>{label_safe}</b>..."
                    )

                _batch_on_progress, _batch_on_stage = _make_sync_progress_callbacks(
                    status_messages, label_safe, prefix_label=prefix_label
                )

                outcome = await _sync_one_chat_pipeline(
                    uname,
                    progress_callback=_batch_on_progress,
                    stage_callback=_batch_on_stage,
                    active_telethon=tm,
                    active_gdrive=gm,
                    active_chat_store=cs,
                    active_digest_store=ds,
                    active_cfg=acfg,
                )
                outcomes.append(outcome)
                if not outcome.ok and outcome.fatal_auth:
                    kb = _build_error_action_keyboard(outcome.error_type)
                    if kb is not None:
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

            # Вариант 2 (единый проход): сразу после синхронизации публикуем дайджест по свежим публичным сообщениям
            dcfg_now = ds.load()
            if should_run_digest and dcfg_now.is_ready_to_publish() and any(o.ok for o in outcomes):
                digest_target_label = dcfg_now.target_channel_label()
                if status_messages:
                    await _update_status_messages(
                        f"⏳ <b>{html.escape(trigger_label)}</b>: формирую дайджест в "
                        f"<b>{html.escape(digest_target_label)}</b>..."
                    )

                async def _on_batch_digest_stage(stage_label: str) -> None:
                    if status_messages:
                        await _update_status_messages(
                            f"⏳ <b>{html.escape(trigger_label)}</b>: {html.escape(stage_label)}..."
                        )

                digest_outcome = await perform_digest_generation(
                    bot,
                    dry_run=False,
                    stage_callback=_on_batch_digest_stage if status_messages else None,
                    active_chat_store=cs,
                    active_digest_store=ds,
                    active_schedule_store=ss,
                    active_cfg=acfg,
                    active_llm_client=active_llm_client,
                )
        finally:
            for msg in status_messages:
                try:
                    await msg.delete()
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
    if digest_outcome is not None:
        digest_line = _format_digest_outcome_report_line(digest_outcome, digest_target_label)
        summary_html = f"{summary_html}\n\n{digest_line}"
        short_summary = f"{short_summary}; дайджест: {digest_outcome.status}"
    logger.info("✅ %s завершена: status=%s | %s", trigger_label, status, short_summary)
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
            f"⚠️ Пустой ввод. Укажите один или несколько публичных <code>@username</code> / ссылок <code>https://t.me/...</code>.{suffix}",
        )
        return False

    existing_set = {str(c.get("username") or "").lower() for c in cs.list_chats() if c.get("username")}
    candidate_tokens: List[str] = []
    already: List[str] = []
    errors: List[tuple[str, str]] = []
    seen_in_batch: Set[str] = set()
    for raw_tok in tokens:
        try:
            norm = clean_chat_reference(raw_tok)
        except ValueError as exc:
            errors.append((raw_tok, str(exc)))
            continue
        if norm in seen_in_batch:
            continue
        seen_in_batch.add(norm)
        if norm in existing_set:
            already.append(norm)
            continue
        candidate_tokens.append(norm)

    verified_tokens = list(candidate_tokens)
    if candidate_tokens:
        verifier = getattr(tm, "verify_public_chats", None)
        is_tm_busy = is_sync_busy() or (callable(getattr(tm, "is_locked", None)) and tm.is_locked())
        if callable(verifier) and tm.has_credentials() and tm.has_saved_session():
            if is_tm_busy:
                verified_tokens = []
                for uname in candidate_tokens:
                    errors.append(
                        (
                            f"@{uname}",
                            "сейчас идёт синхронизация Telegram — повторите добавление после её завершения для проверки публичности",
                        )
                    )
            else:
                try:
                    verified_tokens, rejected = await verifier(candidate_tokens)
                    for bad_uname, reason in rejected:
                        errors.append((f"@{bad_uname}", reason))
                except TelethonNotAuthorizedError:
                    await send_safe_message(
                        bot,
                        tg_chat_id,
                        "🟡 Чтобы проверить публичность чата и добавить его, сначала подключите Telegram-аккаунт (/auth).",
                        reply_markup=_build_error_action_keyboard("telethon_auth"),
                    )
                    return False

    added, add_already, add_errors = cs.add_chats(verified_tokens) if verified_tokens else ([], [], [])
    for old_u in add_already:
        if old_u not in already:
            already.append(old_u)
    errors.extend(add_errors)

    if not added and not already:
        err_lines = [f"• <code>{html.escape(raw)}</code>: {html.escape(reason)}" for raw, reason in errors[:10]]
        suffix = "\n\nПопробуйте снова или отправьте /cancel." if retry_prompt else ""
        await send_safe_message(
            bot,
            tg_chat_id,
            "⚠️ Не удалось добавить ни одного публичного чата:\n" + "\n".join(err_lines) + suffix,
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
        summary_parts.append(f"ℹ️ Уже были в списке ({len(already)}): {joined_old}.")

    if errors:
        err_items = ", ".join(
            f"<code>{html.escape(raw)}</code> ({html.escape(reason)})"
            for raw, reason in errors[:3]
        )
        summary_parts.append(f"⚠️ Пропущены ({len(errors)}): {err_items}.")

    prefix = "\n".join(summary_parts)
    added_target = added[0] if len(added) == 1 else None
    await send_safe_message(
        bot,
        tg_chat_id,
        f"{prefix}\n\n{build_main_menu_text(chats, tm, gdrive=gm)}",
        reply_markup=build_chat_added_keyboard(chats, added_username=added_target),
    )

    if added:
        ready_for_sync = (
            tm.has_credentials()
            and tm.has_saved_session()
            and gm.has_credentials()
            and gm.has_authorized_token()
        )
        if ready_for_sync:
            if len(added) == 1:
                def _coro_factory():
                    return perform_single_download(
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
                def _coro_factory():
                    return perform_batch_sync(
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
            launched = False
            if background_sync:
                launched = (
                    _try_launch_background_sync(
                        _coro_factory,
                        task_label,
                        notify_bot=bot,
                        notify_chat_id=tg_chat_id,
                    )
                    is not None
                )
            elif not is_sync_busy():
                launched = True
                await _coro_factory()
            if not launched:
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
            "Приватные чаты не поддерживаются.\n"
            "Для отмены отправьте /cancel.",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text="⬅️ В меню", callback_data="menu:refresh")],
                ]
            ),
        )
        return

    await _finish_add_chat(message.bot, message.chat.id, arg, state, background_sync=True)


async def _cleanup_removed_chat_artifacts(
    username: str,
    *,
    live_doc_id: Optional[str] = None,
    active_gdrive: Optional[GoogleDriveManager] = None,
    active_cfg: Optional[BotConfig] = None,
) -> None:
    """Удаляет локальные .md файлы экспорта и артефакты на Google Диске (папку чата и live Google Doc)."""
    clean_u = username.lstrip("@").strip().lower()
    c = active_cfg or cfg
    gm = active_gdrive or gdrive_mgr
    for md_file in c.EXPORTS_DIR.glob(f"{clean_u}*.md"):
        try:
            md_file.unlink(missing_ok=True)
        except OSError:
            pass
    try:
        await gm.delete_chat_artifacts(clean_u, live_doc_id=live_doc_id)
    except Exception as drive_err:
        logger.warning("Ошибка удаления артефактов @%s на Google Диске: %s", clean_u, drive_err)


@router.message(Command("remove"))
async def cmd_remove(message: Message, command: CommandObject, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    await state.clear()
    arg = (command.args or "").strip()
    if arg:
        tokens = split_chat_references(arg)
        chats_before = {c["username"]: c for c in chat_store.list_chats()}
        existing_map = {c["username"]: _format_chat_label_from_entry(c) for c in chats_before.values()}
        removed, not_found, errors = chat_store.remove_chats(tokens, delete_archive=True)
        chats = chat_store.list_chats()
        if removed:
            digest_store.prune_removed_sources(c["username"] for c in chats)
            for u in removed:
                entry = chats_before.get(u)
                live_id = str(entry.get("live_doc_id") or "") if entry else None
                await _cleanup_removed_chat_artifacts(u, live_doc_id=live_id)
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
    await state.update_data(rm_selected=[], rm_page=0)
    await send_safe_message(
        message.bot,
        message.chat.id,
        _format_remove_prompt(len(chats), set()),
        reply_markup=build_remove_keyboard(chats, page=0),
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

    try:
        target = clean_chat_reference(arg)
    except ValueError as e:
        await send_safe_message(message.bot, message.chat.id, f"⚠️ {html.escape(str(e))}")
        return

    task = _try_launch_background_sync(
        lambda: perform_single_download(message.bot, message.chat.id, target),
        f"синхронизация @{target}",
        notify_bot=message.bot,
        notify_chat_id=message.chat.id,
    )
    if task is None:
        await send_safe_message(
            message.bot,
            message.chat.id,
            "⏳ Сейчас уже выполняется другая выгрузка. Подождите её завершения.",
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
    text, markup = build_settings_view(telethon_mgr, gdrive_mgr, schedule_store, digest_store)
    if edit_target is not None:
        await _safe_edit_text(edit_target, text, reply_markup=markup)
    else:
        await send_safe_message(bot, chat_id, text, reply_markup=markup)


async def _show_digest_panel(
    bot: Bot,
    chat_id: int,
    edit_target: Optional[Message] = None,
) -> None:
    dcfg = digest_store.load()
    scfg = schedule_store.load()
    chats = chat_store.list_chats()
    text, markup = build_digest_panel_view(dcfg, scfg, chats, bot_cfg=cfg)
    if edit_target is not None:
        await _safe_edit_text(edit_target, text, reply_markup=markup)
    else:
        await send_safe_message(bot, chat_id, text, reply_markup=markup)


@router.message(Command("digest"))
async def cmd_digest(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    await state.clear()
    await _cleanup_all_pending_auth(message.from_user.id)
    await _show_digest_panel(message.bot, message.chat.id)


async def _show_events_panel(
    bot: Bot,
    chat_id: int,
    edit_target: Optional[Message] = None,
) -> None:
    ecfg = events_store.load()
    dcfg = digest_store.load()
    text, markup = _views_build_events_panel_view(ecfg, dcfg, bot_cfg=cfg)
    if edit_target is not None:
        await _safe_edit_text(edit_target, text, reply_markup=markup)
    else:
        await send_safe_message(bot, chat_id, text, reply_markup=markup)


@router.message(Command("events"))
async def cmd_events(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    await state.clear()
    await _cleanup_all_pending_auth(message.from_user.id)
    await _show_events_panel(message.bot, message.chat.id)


async def _send_passport_news(bot: Bot, chat_id: int, text: str) -> None:
    formatted = render_passport_news_html(text)
    for part in _split_text_for_telegram(formatted, html_safe=True):
        if part.strip():
            await bot.send_message(
                chat_id,
                part,
                parse_mode=ParseMode.HTML,
                link_preview_options=LinkPreviewOptions(is_disabled=True),
            )


def build_passport_news_panel(settings: PassportNewsSettings | None = None, title: str = "") -> tuple[str, InlineKeyboardMarkup]:
    resolved_settings = settings or load_passport_news_settings(cfg)
    return _views_build_passport_news_panel_view(
        resolved_settings,
        bot_cfg=cfg,
        drive_authorized=gdrive_mgr.has_authorized_token(),
        doc_title=title,
        digest_cfg=digest_store.load(),
    )


async def _show_passport_news_panel(
    bot: Bot, chat_id: int, edit_target: Message | None = None
) -> None:
    settings = load_passport_news_settings(cfg)
    title = ""
    if settings.doc_id:
        try:
            title = await passport_document_title(cfg, settings.doc_id, gdrive_mgr)
        except (PassportNewsReadError, RuntimeError, ValueError, OSError):
            logger.info("Название паспортного документа недоступно.")
    text, markup = build_passport_news_panel(settings, title)
    if edit_target is not None:
        await _safe_edit_text(edit_target, text, reply_markup=markup)
    else:
        await send_safe_message(bot, chat_id, text, reply_markup=markup)


@router.message(Command("passport_news"))
async def cmd_passport_news(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    await state.clear()
    await _cleanup_all_pending_auth(message.from_user.id)
    await _show_passport_news_panel(message.bot, message.chat.id)


async def _preview_passport_news(bot: Bot, chat_id: int) -> None:
    settings = load_passport_news_settings(cfg)
    try:
        report_date, report = await read_latest_passport_report(
            replace(cfg, PASSPORT_NEWS_DOC_ID=settings.doc_id), gdrive_mgr
        )
    except PassportNewsReadError as exc:
        await send_safe_message(
            bot, chat_id, f"⚠️ <b>Не удалось прочитать Google Документ:</b> {html.escape(str(exc))}"
        )
        return
    today = datetime.now(PASSPORT_TIMEZONE).date()
    if report_date is None:
        await send_safe_message(
            bot, chat_id, "⚠️ Google Документ прочитан, но дату выпуска под заголовком распознать не удалось."
        )
        return
    if report_date != today or not report:
        await send_safe_message(
            bot, chat_id, f"ℹ️ В Google Документе нет готового отчёта за <b>{today:%d.%m.%Y}</b> (Монтевидео)."
        )
        return
    await _send_passport_news(bot, chat_id, format_passport_news_message(report_date, report))


@router.message(Command("passport_news_test"))
async def cmd_passport_news_test(message: Message) -> None:
    if message.chat.type != ChatType.PRIVATE or not message.from_user:
        return
    if not is_user_allowed(message.from_user.id):
        return
    await _preview_passport_news(message.bot, message.chat.id)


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


@router.callback_query(F.data == "menu:chats")
async def cb_menu_chats(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    chats = chat_store.list_chats()
    text, kb = build_chats_menu_view(chats)
    if callback.message:
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await _safe_callback_answer(callback)


@router.callback_query(F.data.startswith("menu:list:"))
async def cb_menu_chat_list(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    parts = (callback.data or "").split(":")
    try:
        page = int(parts[3]) if len(parts) >= 4 else 0
    except ValueError:
        page = 0

    chats = chat_store.list_chats()
    text, kb = build_chat_list_view(chats, "public", page=page)
    if callback.message:
        await _safe_edit_text(callback.message, text, reply_markup=kb)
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
            "Приватные чаты не поддерживаются.\n"
            "Для отмены: /cancel",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text="⬅️ В меню", callback_data="menu:refresh")],
                ]
            ),
        )
    await callback.answer()


@router.callback_query(F.data == "menu:remove")
async def cb_menu_remove(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    chats = chat_store.list_chats()
    if callback.message:
        if not chats:
            await callback.answer("Список чатов уже пуст.", show_alert=True)
            return
        await state.update_data(rm_selected=[], rm_page=0)
        await _safe_edit_text(
            callback.message,
            _format_remove_prompt(len(chats), set()),
            reply_markup=build_remove_keyboard(chats, page=0),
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
    del chat_filter
    data = await state.get_data()
    chats = chat_store.list_chats()
    valid_names = {c["username"] for c in chats}
    clean_selected = {u for u in selected if u in valid_names}

    cur_page = int(data.get("rm_page") or 0) if page is None else int(page)
    total_pages = max(1, (len(chats) + REMOVE_PAGE_SIZE - 1) // REMOVE_PAGE_SIZE)
    cur_page = max(0, min(cur_page, total_pages - 1))

    await state.update_data(rm_selected=sorted(clean_selected), rm_page=cur_page)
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
        _format_remove_prompt(len(chats), clean_selected, note=note),
        reply_markup=build_remove_keyboard(chats, selected=clean_selected, page=cur_page),
    )


@router.callback_query(F.data == "rm_noop")
async def cb_remove_noop(callback: CallbackQuery) -> None:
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
    chats = chat_store.list_chats()
    selected = set(data.get("rm_selected") or []) | {c["username"] for c in chats}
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
    chats_before = {c["username"]: c for c in chat_store.list_chats()}
    existing_map = {c["username"]: _format_chat_label_from_entry(c) for c in chats_before.values()}
    removed, _not_found, _errors = chat_store.remove_chats(selected, delete_archive=True)
    if removed:
        digest_store.prune_removed_sources(c["username"] for c in chat_store.list_chats())
        for u in removed:
            entry = chats_before.get(u)
            live_id = str(entry.get("live_doc_id") or "") if entry else None
            await _cleanup_removed_chat_artifacts(u, live_doc_id=live_id)
        removed_str = ", ".join(
            f"<b>{html.escape(existing_map.get(u) or _format_chat_label(u))}</b>" for u in removed
        )
        note = f"🗑 Удалено ({len(removed)}): {removed_str} (файлы на Google Диске очищены)"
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
        live_id = str(existing_entry.get("live_doc_id") or "") if existing_entry else None
        username, removed = chat_store.remove_chat(target, delete_archive=True)
    except ValueError as e:
        await callback.answer(str(e), show_alert=True)
        return

    if removed:
        digest_store.prune_removed_sources(c["username"] for c in chat_store.list_chats())
        await _cleanup_removed_chat_artifacts(username, live_doc_id=live_id)
    lbl = _format_chat_label(username, existing_entry.get("title") if existing_entry else None)
    note = f"🗑 Удалено: <b>{html.escape(lbl)}</b> (файлы на Диске очищены)" if removed else ""
    data = await state.get_data()
    selected = set(data.get("rm_selected") or [])
    selected.discard(username)
    await _render_remove_selection(callback, state, selected, note=note)
    await callback.answer(f"Удалён {lbl}" if removed else "Чат не найден")


@router.callback_query(F.data.startswith("dl:"))
async def cb_download_chat(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    if not callback.message:
        await _safe_callback_answer(callback)
        return

    raw_target = (callback.data or "").split(":", 1)[1].strip()
    if raw_target == "__all__":
        task = _try_launch_background_sync(
            lambda: perform_batch_sync(
                callback.message.bot,
                notify_chat_ids=[callback.message.chat.id],
                trigger_label="🔄 Ручная синхронизация всех чатов",
                interactive_chat_id=callback.message.chat.id,
                run_digest=False,
            ),
            "ручная синхронизация всех чатов",
            notify_bot=callback.message.bot,
            notify_chat_id=callback.message.chat.id,
        )
    else:
        try:
            clean_target = clean_chat_reference(raw_target)
        except ValueError as exc:
            await _safe_callback_answer(callback, f"Некорректный чат: {exc}"[:180], show_alert=True)
            return
        task = _try_launch_background_sync(
            lambda: perform_single_download(callback.message.bot, callback.message.chat.id, clean_target),
            f"синхронизация @{clean_target}",
            notify_bot=callback.message.bot,
            notify_chat_id=callback.message.chat.id,
        )

    if task is None:
        await _safe_callback_answer(callback, "Другая выгрузка уже выполняется, подождите.", show_alert=True)
        return
    await _safe_callback_answer(callback, "Запускаю синхронизацию...")


@router.callback_query(F.data.startswith("sync_stop:"))
async def cb_sync_stop(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return

    raw_target = (callback.data or "").split("sync_stop:", 1)[1].strip()
    try:
        target = clean_chat_reference(raw_target) if raw_target else ""
    except ValueError:
        target = raw_target.lstrip("@").strip().lower()

    if not target:
        await callback.answer("Некорректный идентификатор чата.", show_alert=True)
        return

    # 1. Если активна фоновая задача синхронизации этого чата — отменяем её
    global _active_sync_task
    if target in _active_sync_usernames:
        if _active_sync_task is not None and not _active_sync_task.done():
            _active_sync_task.cancel()
            try:
                await asyncio.wait_for(asyncio.shield(_active_sync_task), timeout=2.0)
            except (asyncio.CancelledError, asyncio.TimeoutError, Exception):
                pass
        _active_sync_usernames.discard(target)

    # 2. Получаем метаданные до удаления
    existing_entry = chat_store.get_chat(target)
    label = (
        _format_chat_label(target, existing_entry.get("title") if existing_entry else None)
        if existing_entry
        else f"@{target}"
    )
    live_doc_id = str(existing_entry.get("live_doc_id") or "") if existing_entry else None

    # 3. Удаляем чат из списка и локальный json-архив
    username, removed = chat_store.remove_chat(target, delete_archive=True)

    # 4. Удаляем локальные .md и артефакты на Google Диске (папку чата и live Google Doc)
    await _cleanup_removed_chat_artifacts(target, live_doc_id=live_doc_id)

    # 5. Очищаем курсоры дайджеста
    try:
        digest_store.prune_removed_sources(c["username"] for c in chat_store.list_chats())
    except Exception:
        pass

    # 7. Если было отдельное status_message — удаляем его
    status_msg = _sync_status_messages.pop(target, None)
    if status_msg is not None and callback.message and status_msg.message_id != callback.message.message_id:
        try:
            await status_msg.delete()
        except Exception:
            pass

    chats = chat_store.list_chats()
    notice = (
        f"🛑 <b>Синхронизация остановлена.</b>\n"
        f"Чат <b>{html.escape(label)}</b> удалён из списка, все связанные файлы полностью очищены.\n\n"
        f"{build_main_menu_text(chats, telethon_mgr, gdrive=gdrive_mgr)}"
    )
    if callback.message:
        await _safe_edit_text(callback.message, notice, reply_markup=build_main_menu_keyboard(chats))
    else:
        await send_safe_message(callback.bot, callback.from_user.id, notice, reply_markup=build_main_menu_keyboard(chats))
    await callback.answer("Синхронизация остановлена, чат и файлы удалены", show_alert=True)


@router.callback_query(F.data == "menu:gdrive")
async def cb_menu_gdrive(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    if callback.message:
        await _show_gdrive_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await _safe_callback_answer(callback)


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
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    try:
        await gdrive_mgr.ensure_root_folder()
        await _safe_callback_answer(callback, "Папка проверена и готова!")
    except Exception as e:
        await _safe_callback_answer(callback, format_telethon_error(e)[:180], show_alert=True)
    if callback.message:
        await _show_gdrive_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)


@router.callback_query(F.data == "gd:logout")
async def cb_gdrive_logout(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    await gdrive_mgr.disconnect(revoke_remote=True)
    await _safe_callback_answer(callback, "Google Диск отключён")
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


@router.callback_query(F.data == "sched:hours_custom")
async def cb_sched_hours_custom(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.set_state(BotStates.waiting_schedule_hours)
    if callback.message:
        await send_safe_message(
            callback.message.bot,
            callback.message.chat.id,
            f"⏱ Введите интервал автозапуска в часах — целое число от <b>{MIN_INTERVAL_HOURS}</b> до <b>{MAX_INTERVAL_HOURS}</b> "
            "(например <code>3</code>, <code>6</code> или <code>24</code>).\n"
            "Для отмены отправьте /cancel.",
        )
    await callback.answer()


@router.callback_query(F.data.startswith("sched:hours:"))
async def cb_sched_hours_preset(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    raw_hours = (callback.data or "").split(":", 2)[2]
    try:
        hours = parse_interval_hours(raw_hours)
        updated = schedule_store.update(interval_hours=hours, fixed_times=[])
    except ValueError as e:
        await callback.answer(str(e), show_alert=True)
        return
    if callback.message:
        text, kb = build_schedule_panel_view(updated)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer(format_every_hours_phrase(updated.interval_hours))


@router.callback_query(F.data == "sched:times_menu")
async def cb_sched_times_menu(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    current = schedule_store.load()
    if callback.message:
        text, kb = build_schedule_times_view(current)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer()


@router.callback_query(F.data.startswith("sched:times_preset:"))
async def cb_sched_times_preset(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    raw_idx = (callback.data or "").split("sched:times_preset:", 1)[1]
    try:
        idx = int(raw_idx)
        _, times = FIXED_TIME_PRESETS[idx]
    except (ValueError, IndexError):
        await callback.answer("Неверный пресет времени", show_alert=True)
        return
    updated = schedule_store.update(fixed_times=times, enabled=True)
    if callback.message:
        text, kb = build_schedule_panel_view(updated)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer(f"Время старта: {', '.join(updated.fixed_times)}")


@router.callback_query(F.data == "sched:times_clear")
async def cb_sched_times_clear(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    updated = schedule_store.update(fixed_times=[])
    if callback.message:
        text, kb = build_schedule_panel_view(updated)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer("Возвращено интервальное расписание")


@router.callback_query(F.data == "sched:times_custom")
async def cb_sched_times_custom(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.set_state(BotStates.waiting_schedule_times)
    if callback.message:
        await send_safe_message(
            callback.message.bot,
            callback.message.chat.id,
            "🕒 Отправьте одно или несколько времён старта в формате <code>ЧЧ:ММ</code> или <code>Ч</code> "
            "(через запятую или пробел).\n\n"
            "Примеры:\n"
            "• <code>06:00, 12:00, 18:00, 00:00</code>\n"
            "• <code>6 12 18 0</code>\n"
            "• <code>09:30</code>\n\n"
            "Для отмены отправьте /cancel.",
        )
    await callback.answer()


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
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    if not callback.message:
        await _safe_callback_answer(callback)
        return
    task = _try_launch_background_sync(
        lambda: perform_batch_sync(
            callback.message.bot,
            notify_chat_ids=[callback.message.chat.id],
            trigger_label="🚀 Внеплановая выгрузка всех чатов",
            interactive_chat_id=callback.message.chat.id,
            run_digest=False,
        ),
        "внеплановая выгрузка всех чатов",
        notify_bot=callback.message.bot,
        notify_chat_id=callback.message.chat.id,
    )
    if task is None:
        await _safe_callback_answer(callback, "Другая выгрузка уже выполняется, подождите.", show_alert=True)
        return
    await _safe_callback_answer(callback, "Запускаю массовую выгрузку...")


@router.callback_query(F.data == "menu:auth")
async def cb_menu_auth(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    if callback.message:
        await _show_auth_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await _safe_callback_answer(callback)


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
async def cb_auth_logout(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    _last_auth_phones.pop(callback.from_user.id, None)
    await telethon_mgr.logout(revoke_remote=False)
    await _safe_callback_answer(callback, "Сессия удалена", show_alert=False)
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
    await _safe_callback_answer(callback, "Генерирую QR-код...")

    async with _get_auth_ui_lock(user_id):
        await state.clear()
        await _cleanup_all_pending_auth(user_id)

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
            current_task = asyncio.current_task()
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
                if _qr_wait_tasks.get(user_id) is current_task:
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
    try:
        await message.delete()
    except Exception:
        pass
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
    user_id = message.from_user.id
    password = message.text or ""
    try:
        await message.delete()
    except Exception:
        pass

    async with _get_auth_ui_lock(user_id):
        try:
            info = await telethon_mgr.submit_2fa_password(user_id, password)
        except Exception as e:
            await send_safe_message(
                message.bot,
                message.chat.id,
                f"❌ {html.escape(format_telethon_error(e))}\nПопробуйте снова или отправьте /cancel.",
            )
            return

        _last_auth_phones.pop(user_id, None)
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


@router.message(BotStates.waiting_schedule_hours)
async def fsm_schedule_hours(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    try:
        hours = parse_interval_hours(message.text or "")
        updated = schedule_store.update(interval_hours=hours, fixed_times=[])
    except ValueError as e:
        await send_safe_message(
            message.bot,
            message.chat.id,
            f"⚠️ {html.escape(str(e))}\nПопробуйте снова (например <code>6</code>) или отправьте /cancel.",
        )
        return

    await state.clear()
    panel_text, panel_kb = build_schedule_panel_view(updated)
    phrase = format_every_hours_phrase(updated.interval_hours)
    await send_safe_message(
        message.bot,
        message.chat.id,
        f"✅ Периодичность обновлена: <b>{html.escape(phrase)}</b> ({updated.interval_hours} {format_hours_unit(updated.interval_hours)}).\n\n{panel_text}",
        reply_markup=panel_kb,
    )


@router.message(BotStates.waiting_schedule_times)
async def fsm_schedule_times(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    try:
        times = parse_fixed_times(message.text or "")
        updated = schedule_store.update(fixed_times=times, enabled=True)
    except ValueError as e:
        await send_safe_message(
            message.bot,
            message.chat.id,
            f"⚠️ {html.escape(str(e))}\nПопробуйте снова (например <code>06:00, 12:00, 18:00, 00:00</code>) или отправьте /cancel.",
        )
        return

    await state.clear()
    panel_text, panel_kb = build_schedule_panel_view(updated)
    await send_safe_message(
        message.bot,
        message.chat.id,
        f"✅ Точное время старта установлено: <b>{html.escape(', '.join(updated.fixed_times))}</b> "
        f"(<code>{html.escape(updated.timezone)}</code>).\n\n{panel_text}",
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


async def _sync_public_chats_local_only(
    *,
    progress_callback: Optional[Callable[[int, int, str], Awaitable[None]]] = None,
    active_telethon: Optional[TelethonManager] = None,
    active_chat_store: Optional[ChatListStore] = None,
    active_digest_store: Optional[DigestStore] = None,
    active_cfg: Optional[BotConfig] = None,
) -> int:
    """Докачивает свежие сообщения только в локальные JSON для публичных чатов (без Google Диска)."""
    tm = active_telethon or telethon_mgr
    cs = active_chat_store or chat_store
    acfg = active_cfg or cfg
    ds = _resolve_active_digest_store(active_digest_store, active_cfg)
    dcfg = ds.load()

    if not tm.has_credentials() or not tm.has_saved_session():
        return 0

    public_chats = [
        c
        for c in cs.list_chats()
        if not is_private_chat_entry(c)
        and not dcfg.matches_target_channel(username=c.get("username"), chat_id=c.get("chat_id"))
    ]
    if not public_chats:
        return 0

    synced = 0
    total_pub = len(public_chats)

    async def _loop() -> None:
        nonlocal synced
        for idx, item in enumerate(public_chats, start=1):
            uname = str(item.get("username") or "").strip().lower()
            if not uname:
                continue
            if progress_callback is not None:
                try:
                    await progress_callback(idx, total_pub, uname)
                except Exception:
                    pass
            try:
                sync_kwargs_pub: Dict[str, Any] = {
                    "username": uname,
                    "archive_dir": acfg.CHATS_ARCHIVE_DIR,
                }
                if isinstance(tm, TelethonManager):
                    if item.get("access_hash") is not None:
                        sync_kwargs_pub["access_hash"] = int(item["access_hash"])
                    if item.get("chat_id") is not None:
                        sync_kwargs_pub["chat_id"] = int(item["chat_id"])
                sync_res = await tm.sync_chat(**sync_kwargs_pub)
                cs.update_chat_stats(uname, sync_res)
                synced += 1
            except Exception as exc:
                logger.warning("Не удалось локально докачать @%s перед дайджестом: %s", uname, exc)

    batch_ctx = getattr(tm, "batch_session", None)
    if callable(batch_ctx):
        async with batch_ctx():
            await _loop()
    else:
        await _loop()
    return synced


async def _run_digest_test_task(
    bot: Bot,
    chat_id: int,
    *,
    sync_chats: bool = True,
) -> None:
    start_text = (
        "⏳ <b>Тестовый дайджест:</b> обновляю публичные чаты и готовлю сводку в личку..."
        if sync_chats
        else "⏳ <b>Тестовый дайджест:</b> формирую сводку по уже скачанным архивам (без синхронизации)..."
    )
    status_msg = await send_safe_message(bot, chat_id, start_text)
    last_edit_ts = 0.0

    async def _on_sync_progress(idx: int, total: int, uname: str) -> None:
        nonlocal last_edit_ts
        now = time.monotonic()
        if status_msg is None or (idx not in (1, total) and (now - last_edit_ts) < 2.5):
            return
        last_edit_ts = now
        await _safe_edit_text(
            status_msg,
            f"⏳ <b>Тестовый дайджест:</b> докачка чатов [{idx}/{total}] — <code>@{html.escape(uname)}</code>...",
        )

    async def _on_digest_stage(stage_label: str) -> None:
        if status_msg is not None:
            await _safe_edit_text(
                status_msg,
                f"⏳ <b>Тестовый дайджест:</b> {html.escape(stage_label)}...",
            )

    async with _sync_pipeline_lock:
        try:
            if sync_chats:
                try:
                    await _sync_public_chats_local_only(progress_callback=_on_sync_progress)
                except Exception as exc:
                    logger.warning("Пропускаю Telethon-докачку перед тестом дайджеста: %s", exc)
            outcome = await perform_digest_generation(
                bot,
                dry_run=True,
                anchor_to_latest=not sync_chats,
                preview_chat_id=chat_id,
                stage_callback=_on_digest_stage,
            )
            if outcome.status == "ok":
                stats = _format_digest_stats_lines(outcome, fallback_model=cfg.DIGEST_MODEL)
                await send_safe_message(
                    bot,
                    chat_id,
                    "✅ <b>Тестовый прогон завершён</b> <i>(в канал не публиковалось, курсоры не сдвинуты)</i>\n"
                    f"{stats}",
                )
        finally:
            if status_msg is not None:
                try:
                    await status_msg.delete()
                except Exception:
                    pass
            release_unused_memory()


async def _run_digest_publish_now_task(bot: Bot, chat_id: int) -> None:
    if gdrive_mgr.has_credentials() and gdrive_mgr.has_authorized_token():
        await perform_batch_sync(
            bot,
            notify_chat_ids=[chat_id],
            trigger_label="📰 Синхронизация и публикация дайджеста",
            interactive_chat_id=chat_id,
            run_digest=True,
        )
        return

    status_msg = await send_safe_message(
        bot,
        chat_id,
        "⏳ <b>Публикация дайджеста:</b> обновляю публичные чаты и формирую выпуск...",
    )
    last_edit_ts = 0.0

    async def _on_sync_progress(idx: int, total: int, uname: str) -> None:
        nonlocal last_edit_ts
        now = time.monotonic()
        if status_msg is None or (idx not in (1, total) and (now - last_edit_ts) < 2.5):
            return
        last_edit_ts = now
        await _safe_edit_text(
            status_msg,
            f"⏳ <b>Публикация дайджеста:</b> докачка чатов [{idx}/{total}] — <code>@{html.escape(uname)}</code>...",
        )

    async def _on_digest_stage(stage_label: str) -> None:
        if status_msg is not None:
            await _safe_edit_text(
                status_msg,
                f"⏳ <b>Публикация дайджеста:</b> {html.escape(stage_label)}...",
            )

    async with _sync_pipeline_lock:
        try:
            await _sync_public_chats_local_only(progress_callback=_on_sync_progress)
            dcfg = digest_store.load()
            outcome = await perform_digest_generation(
                bot,
                dry_run=False,
                stage_callback=_on_digest_stage,
            )
            report_line = _format_digest_outcome_report_line(outcome, dcfg.target_channel_label())
            await send_safe_message(bot, chat_id, report_line)
        except Exception as exc:
            logger.exception("Ошибка публикации дайджеста (без Google Диска): %s", exc)
            await send_safe_message(
                bot,
                chat_id,
                f"❌ Не удалось опубликовать дайджест: {html.escape(format_telethon_error(exc))}",
            )
        finally:
            if status_msg is not None:
                try:
                    await status_msg.delete()
                except Exception:
                    pass
            release_unused_memory()


async def _run_digest_republish_task(bot: Bot, chat_id: int) -> None:
    status_msg = await send_safe_message(
        bot,
        chat_id,
        "⏳ <b>Перевыпуск дайджеста:</b> формирую выпуск по локальным архивам...",
    )

    async def _on_digest_stage(stage_label: str) -> None:
        if status_msg is not None:
            await _safe_edit_text(
                status_msg,
                f"⏳ <b>Перевыпуск дайджеста:</b> {html.escape(stage_label)}...",
            )

    async with _sync_pipeline_lock:
        try:
            dcfg = digest_store.load()
            outcome = await perform_digest_generation(
                bot,
                dry_run=False,
                ignore_cursors=True,
                stage_callback=_on_digest_stage,
            )
            report_line = _format_digest_outcome_report_line(outcome, dcfg.target_channel_label())
            await send_safe_message(bot, chat_id, report_line)
        finally:
            if status_msg is not None:
                try:
                    await status_msg.delete()
                except Exception:
                    pass
            release_unused_memory()


@router.callback_query(F.data == "menu:digest")
async def cb_menu_digest(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    if callback.message:
        await _show_digest_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer()


@router.callback_query(F.data == "digest:toggle")
async def cb_digest_toggle(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    current = digest_store.load()
    try:
        updated = digest_store.update(enabled=not current.enabled)
    except ValueError as exc:
        await callback.answer(str(exc), show_alert=True)
        return
    if callback.message:
        await _show_digest_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer("Автопубликация включена" if updated.enabled else "Автопубликация выключена")


@router.callback_query(F.data == "digest:toggle_ads")
async def cb_digest_toggle_ads(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    current = digest_store.load()
    updated = digest_store.update(filter_ads=not current.filter_ads)
    if callback.message:
        await _show_digest_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer("Фильтр рекламы включён" if updated.filter_ads else "Фильтр рекламы выключен")


@router.callback_query(F.data == "digest:toggle_reactions")
async def cb_digest_toggle_reactions(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    current = digest_store.load()
    updated = digest_store.update(auto_react=not current.auto_react)
    if callback.message:
        await _show_digest_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer("Автореакции на посты включены" if updated.auto_react else "Автореакции на посты выключены")


@router.callback_query(F.data == "digest:toggle_source_names")
async def cb_digest_toggle_source_names(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    current = digest_store.load()
    updated = digest_store.update(show_source_names=not current.show_source_names)
    if callback.message:
        await _show_digest_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await _safe_callback_answer(
        callback,
        "Названия чатов в ссылках включены" if updated.show_source_names else "Названия чатов в ссылках скрыты",
    )


@router.callback_query(F.data == "digest:cycle_max_msg")
async def cb_digest_cycle_max_messages(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    current = digest_store.load()
    presets = list(DIGEST_MAX_MESSAGES_PRESETS)
    try:
        idx = presets.index(current.max_messages)
        next_val = presets[(idx + 1) % len(presets)]
    except ValueError:
        next_val = presets[0]
    updated = digest_store.update(max_messages=next_val)
    if callback.message:
        await _show_digest_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer(f"Лимит объёма сводки: до {updated.max_messages} сообщ.")


@router.callback_query(F.data.startswith("digest:set_sched:"))
async def cb_digest_set_sched(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    raw_hours = (callback.data or "").split("digest:set_sched:", 1)[1]
    try:
        hours = parse_interval_hours(raw_hours)
        schedule_store.update(enabled=True, interval_hours=hours, fixed_times=[])
    except ValueError as exc:
        await callback.answer(str(exc), show_alert=True)
        return
    if callback.message:
        await _show_digest_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer(f"Расписание включено: раз в {hours} {format_hours_unit(hours)}")


@router.callback_query(F.data == "settings:channel")
@router.callback_query(F.data == "digest:set_channel")
async def cb_digest_set_channel(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.set_state(BotStates.waiting_digest_channel)
    await state.update_data(channel_return_to="digest" if callback.data == "digest:set_channel" else "settings")
    if callback.message:
        back_cb = "menu:digest" if callback.data == "digest:set_channel" else "menu:settings"
        back_label = "⬅️ К дайджесту" if callback.data == "digest:set_channel" else "⬅️ В настройки"
        await send_safe_message(
            callback.message.bot,
            callback.message.chat.id,
            "📢 <b>Подключение канала публикаций</b>\n\n"
            "Этот канал используется для автопубликации дайджеста, афиши и паспортных новостей.\n"
            "Убедитесь, что этот бот добавлен в администраторы вашего канала "
            "с правом <b>«Публикация сообщений»</b>, и затем:\n"
            "• отправьте <code>@username</code> канала (или ссылку <code>https://t.me/...</code>), <b>либо</b>\n"
            "• просто <b>перешлите сюда любой пост</b> из этого канала.\n\n"
            "Для отмены: /cancel",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text=back_label, callback_data=back_cb)]]
            ),
        )
    await callback.answer()


@router.callback_query(F.data == "settings:clear_channel")
@router.callback_query(F.data == "digest:clear_channel")
async def cb_digest_clear_channel(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    digest_store.clear_target_channel()
    update_passport_news_settings(cfg, channel_id=None)
    if callback.message:
        if callback.data == "digest:clear_channel":
            await _show_digest_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
        else:
            await _show_settings_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer("Канал отключён")


@router.callback_query(F.data == "digest:set_instructions")
async def cb_digest_set_instructions(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    await state.set_state(BotStates.waiting_digest_instructions)
    current = digest_store.load().custom_instructions
    cur_block = (
        f"\n\nТекущие инструкции:\n<i>{html.escape(current)}</i>"
        if current
        else "\n\n<i>Текущие инструкции не заданы.</i>"
    )
    if callback.message:
        await send_safe_message(
            callback.message.bot,
            callback.message.chat.id,
            "✏️ <b>Дополнительные инструкции для редактора дайджеста</b>\n\n"
            "Отправьте текст инструкций ответным сообщением или прикрепите <code>.txt</code> файл (до 20 000 символов).\n"
            "Чтобы очистить инструкции, отправьте <code>-</code>.\n"
            f"Для отмены: /cancel{cur_block}",
        )
    await _safe_callback_answer(callback)


@router.callback_query(F.data == "digest:test")
async def cb_digest_test(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    if not callback.message:
        await _safe_callback_answer(callback)
        return
    if not cfg.has_llm_credentials(dry_run=True):
        await _safe_callback_answer(
            callback,
            _missing_llm_key_message(cfg, dry_run=True),
            show_alert=True,
        )
        return
    text, kb = build_digest_test_choice_view()
    await _safe_edit_text(callback.message, text, reply_markup=kb)
    await _safe_callback_answer(callback)


@router.callback_query(F.data.in_(("digest:test:sync", "digest:test:nosync")))
async def cb_digest_test_run(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    if not callback.message:
        await _safe_callback_answer(callback)
        return
    if not cfg.has_llm_credentials(dry_run=True):
        await _safe_callback_answer(
            callback,
            _missing_llm_key_message(cfg, dry_run=True),
            show_alert=True,
        )
        return
    sync_chats = callback.data == "digest:test:sync"
    task = _try_launch_background_sync(
        lambda: _run_digest_test_task(callback.message.bot, callback.message.chat.id, sync_chats=sync_chats),
        "тестовый дайджест" if sync_chats else "тестовый дайджест (без sync)",
        notify_bot=callback.message.bot,
        notify_chat_id=callback.message.chat.id,
    )
    if task is None:
        await _safe_callback_answer(callback, "Сейчас выполняется другая синхронизация, подождите.", show_alert=True)
        return
    await _safe_callback_answer(
        callback,
        "Синхронизирую чаты и готовлю тест..." if sync_chats else "Готовлю тест без синхронизации...",
    )


@router.callback_query(F.data == "digest:publish_now")
async def cb_digest_publish_now(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    if not callback.message:
        await _safe_callback_answer(callback)
        return
    dcfg = digest_store.load()
    if dcfg.target_channel_id is None:
        await _safe_callback_answer(callback, "Сначала подключите целевой канал.", show_alert=True)
        return
    if not cfg.has_llm_credentials(dry_run=False):
        await _safe_callback_answer(callback, _missing_llm_key_message(cfg, dry_run=False), show_alert=True)
        return
    task = _try_launch_background_sync(
        lambda: _run_digest_publish_now_task(callback.message.bot, callback.message.chat.id),
        "публикация дайджеста",
        notify_bot=callback.message.bot,
        notify_chat_id=callback.message.chat.id,
    )
    if task is None:
        await _safe_callback_answer(callback, "Сейчас выполняется другая синхронизация, подождите.", show_alert=True)
        return
    await _safe_callback_answer(callback, "Запускаю синхронизацию и публикацию дайджеста...")


@router.callback_query(F.data == "digest:republish")
async def cb_digest_republish(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    if not callback.message:
        await _safe_callback_answer(callback)
        return
    dcfg = digest_store.load()
    if dcfg.target_channel_id is None:
        await _safe_callback_answer(callback, "Сначала подключите целевой канал.", show_alert=True)
        return
    if not cfg.has_llm_credentials(dry_run=False):
        await _safe_callback_answer(callback, _missing_llm_key_message(cfg, dry_run=False), show_alert=True)
        return
    task = _try_launch_background_sync(
        lambda: _run_digest_republish_task(callback.message.bot, callback.message.chat.id),
        "перевыпуск дайджеста",
        notify_bot=callback.message.bot,
        notify_chat_id=callback.message.chat.id,
    )
    if task is None:
        await _safe_callback_answer(callback, "Сейчас выполняется другая синхронизация, подождите.", show_alert=True)
        return
    await _safe_callback_answer(callback, "Готовлю перевыпуск дайджеста за текущее окно...")


@router.message(BotStates.waiting_digest_channel)
async def fsm_digest_channel(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    chat_ref, err = _parse_digest_channel_input(message)
    if err or chat_ref is None:
        await send_safe_message(
            message.bot,
            message.chat.id,
            f"⚠️ {html.escape(err)}\nПопробуйте снова или отправьте /cancel.",
        )
        return

    try:
        target_chat = await message.bot.get_chat(chat_ref)
    except Exception as exc:
        await send_safe_message(
            message.bot,
            message.chat.id,
            f"⚠️ Не удалось найти канал <code>{html.escape(str(chat_ref))}</code>: "
            f"{html.escape(str(exc))}\n\n"
            "Убедитесь, что бот добавлен в администраторы этого канала, и попробуйте ещё раз (или /cancel).",
        )
        return

    if str(getattr(target_chat, "type", "")).lower() != ChatType.CHANNEL:
        await send_safe_message(
            message.bot,
            message.chat.id,
            "⚠️ Указанный чат не является Telegram-каналом. Укажите канал или перешлите пост из канала (/cancel для отмены).",
        )
        return

    try:
        me = await message.bot.get_me()
        member = await message.bot.get_chat_member(target_chat.id, me.id)
        status = str(getattr(member, "status", "")).lower()
        can_post = getattr(member, "can_post_messages", True)
        if status not in ("administrator", "creator") or can_post is False:
            await send_safe_message(
                message.bot,
                message.chat.id,
                "⚠️ Бот должен быть администратором канала с правом <b>«Публикация сообщений»</b>.\n"
                "Выдайте это право в настройках канала и отправьте канал ещё раз (или /cancel).",
            )
            return
    except Exception as exc:
        await send_safe_message(
            message.bot,
            message.chat.id,
            f"⚠️ Не удалось проверить права бота в канале: {html.escape(str(exc))}\n"
            "Убедитесь, что бот добавлен администратором, и попробуйте снова (или /cancel).",
        )
        return

    fsm_data = await state.get_data()
    return_to = fsm_data.get("channel_return_to", "settings")
    updated = digest_store.set_target_channel(
        chat_id=target_chat.id,
        title=getattr(target_chat, "title", None),
        username=getattr(target_chat, "username", None),
        auto_enable=True,
    )
    update_passport_news_settings(cfg, channel_id=None)
    await state.clear()
    if return_to == "digest":
        text, kb = build_digest_panel_view(updated, schedule_store.load(), chat_store.list_chats(), bot_cfg=cfg)
    else:
        text, kb = build_settings_view(telethon_mgr, gdrive_mgr, schedule_store, digest_store, events_store)
    await send_safe_message(
        message.bot,
        message.chat.id,
        f"✅ Канал <b>{html.escape(updated.target_channel_label())}</b> подключён, права проверены!\n\n{text}",
        reply_markup=kb,
    )


@router.message(BotStates.waiting_digest_instructions)
async def fsm_digest_instructions(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    if message.document is not None:
        doc = message.document
        max_doc_bytes = 200 * 1024
        file_size = getattr(doc, "file_size", 0) or 0
        if file_size > max_doc_bytes:
            await send_safe_message(
                message.bot,
                message.chat.id,
                "⚠️ Файл слишком большой (максимум 200 КБ). Отправьте компактный <code>.txt</code> файл или текст.",
            )
            return
        file_name = (getattr(doc, "file_name", None) or "").lower()
        mime_type = (getattr(doc, "mime_type", None) or "").lower()
        is_text_ext = file_name.endswith((".txt", ".md"))
        is_text_mime = mime_type.startswith("text/")
        if (file_name and not is_text_ext and not is_text_mime) or (
            not file_name and mime_type and not is_text_mime
        ):
            await send_safe_message(
                message.bot,
                message.chat.id,
                "⚠️ Поддерживаются только текстовые файлы (<code>.txt</code>, <code>.md</code>) или обычное сообщение.",
            )
            return
        buf = io.BytesIO()
        try:
            if hasattr(message.bot, "download"):
                await message.bot.download(doc, destination=buf)
            else:
                file_info = await message.bot.get_file(doc.file_id)
                await message.bot.download_file(file_info.file_path, destination=buf)
        except Exception as exc:
            logger.warning("Не удалось скачать файл инструкций: %s", exc)
            await send_safe_message(
                message.bot,
                message.chat.id,
                f"❌ Не удалось прочитать файл: {html.escape(str(exc))}",
            )
            return
        data = buf.getvalue()
        if len(data) > max_doc_bytes:
            await send_safe_message(
                message.bot,
                message.chat.id,
                "⚠️ Файл слишком большой (максимум 200 КБ).",
            )
            return
        try:
            raw = data.decode("utf-8-sig").strip()
        except UnicodeDecodeError:
            await send_safe_message(
                message.bot,
                message.chat.id,
                "⚠️ Файл должен быть в кодировке UTF-8.",
            )
            return
    elif message.text is not None:
        raw = (message.text or "").strip()
    else:
        await send_safe_message(
            message.bot,
            message.chat.id,
            "Отправьте текст инструкций, <code>.txt</code> файл или <code>-</code> для очистки (отмена: /cancel).",
        )
        return

    new_instr = "" if raw in ("-", "—", "очистить", "сброс") else raw
    updated = digest_store.update(custom_instructions=new_instr)
    await state.clear()
    text, kb = build_digest_panel_view(updated, schedule_store.load(), chat_store.list_chats(), bot_cfg=cfg)
    if not new_instr:
        note = "✅ Дополнительные инструкции очищены."
    elif len(new_instr) > len(updated.custom_instructions):
        note = (
            f"⚠️ Инструкции сохранены, но сокращены до лимита "
            f"<b>{len(updated.custom_instructions)}</b> символов (было {len(new_instr)})."
        )
    else:
        note = "✅ Дополнительные инструкции сохранены."
    await send_safe_message(
        message.bot,
        message.chat.id,
        f"{note}\n\n{text}",
        reply_markup=kb,
    )


@router.callback_query(F.data == "digest:models")
async def cb_digest_models(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    available: Optional[List[Dict[str, str]]] = None
    fetch_err = ""
    if cfg.has_llm_credentials(dry_run=False) or cfg.has_llm_credentials(dry_run=True):
        use_dry = not cfg.has_llm_credentials(dry_run=False)
        client = _build_llm_client(cfg, dry_run=use_dry, max_retries=0)
        try:
            raw_models = await client.list_available_models()
            available = _sort_gemini_models(raw_models) if cfg.is_gemini_provider() else raw_models
            await state.update_data(digest_available_models=[m["id"] for m in available[:10]])
        except Exception as exc:
            fetch_err = str(exc)
        finally:
            await client.close()
    else:
        fetch_err = "GEMINI_API_KEY не задан" if cfg.is_gemini_provider() else "LLM_API_KEY не задан"

    if callback.message:
        text, kb = build_digest_models_view(
            digest_store.load(),
            bot_cfg=cfg,
            available_models=available,
            fetch_error=fetch_err,
        )
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await _safe_callback_answer(callback)


@router.callback_query(F.data.startswith("digest:mp:"))
async def cb_digest_model_pick(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    raw_idx = (callback.data or "").split("digest:mp:", 1)[1]
    data = await state.get_data()
    model_ids = data.get("digest_available_models") or []
    try:
        picked = str(model_ids[int(raw_idx)]).strip()
    except (ValueError, IndexError):
        await callback.answer("Список моделей устарел, обновите экран.", show_alert=True)
        return

    current_chain = cfg.get_digest_model_chain(digest_store.load().model_chain)
    new_chain = [picked] + [m for m in current_chain if m != picked]
    updated = digest_store.set_model_chain(new_chain)
    if callback.message:
        available_objs = [{"id": m, "display_name": m} for m in model_ids]
        text, kb = build_digest_models_view(updated, bot_cfg=cfg, available_models=available_objs)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer(f"Основная модель: {picked}")


@router.callback_query(F.data == "digest:model_reset")
async def cb_digest_model_reset(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    updated = digest_store.set_model_chain([])
    data = await state.get_data()
    model_ids = data.get("digest_available_models")
    available_objs = [{"id": m, "display_name": m} for m in model_ids] if model_ids else None
    if callback.message:
        text, kb = build_digest_models_view(updated, bot_cfg=cfg, available_models=available_objs)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer("Сброшено на авто-цепочку")


@router.callback_query(F.data == "digest:model_custom")
async def cb_digest_model_custom(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.set_state(BotStates.waiting_digest_models)
    if callback.message:
        if cfg.is_gemini_provider():
            prompt_msg = (
                "🤖 Отправьте название модели Gemini или цепочку резервирования через запятую.\n\n"
                "Примеры:\n"
                "• <code>gemini-3.7-flash, gemini-3.5-flash-lite</code>\n"
                "• <code>gemini-flash-latest</code>\n\n"
                "Для возврата к стандартной цепочке отправьте <code>auto</code>.\n"
                "Для отмены: /cancel"
            )
        else:
            prompt_msg = (
                f"🤖 Отправьте название модели ({html.escape(cfg.get_llm_provider_label())}) "
                "или цепочку резервирования через запятую.\n\n"
                "Примеры:\n"
                "• <code>gpt-4o-mini, gpt-4o</code>\n"
                "• <code>openai/gpt-4o-mini, anthropic/claude-3.5-sonnet</code>\n\n"
                "Для возврата к стандартной цепочке отправьте <code>auto</code>.\n"
                "Для отмены: /cancel"
            )
        await send_safe_message(
            callback.message.bot,
            callback.message.chat.id,
            prompt_msg,
        )
    await callback.answer()


@router.message(BotStates.waiting_digest_models)
async def fsm_digest_models(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    raw = (message.text or "").strip()
    if not raw:
        await send_safe_message(
            message.bot,
            message.chat.id,
            "⚠️ Укажите хотя бы одно имя модели или отправьте /cancel.",
        )
        return
    if raw.lower() in ("auto", "авто", "reset", "сброс", "-"):
        updated = digest_store.set_model_chain([])
        note = "✅ Цепочка моделей сброшена на автоматическую."
    else:
        parsed_models = [p.strip() for p in re.split(r"[\s,;]+", raw) if p.strip()]
        if not parsed_models:
            await send_safe_message(
                message.bot,
                message.chat.id,
                "⚠️ Не удалось распознать имена моделей. Попробуйте снова или отправьте /cancel.",
            )
            return
        try:
            updated = digest_store.set_model_chain(parsed_models)
        except ValueError as exc:
            await send_safe_message(
                message.bot,
                message.chat.id,
                f"⚠️ {html.escape(str(exc))}\nПопробуйте снова или отправьте /cancel.",
            )
            return
        note = f"✅ Цепочка моделей обновлена: <code>{html.escape(' → '.join(updated.model_chain))}</code>"

    await state.clear()
    text, kb = build_digest_models_view(updated, bot_cfg=cfg)
    await send_safe_message(message.bot, message.chat.id, f"{note}\n\n{text}", reply_markup=kb)


@router.callback_query(F.data == "menu:passport_news")
async def cb_menu_passport_news(callback: CallbackQuery, state: FSMContext) -> None:
    if not is_user_allowed(callback.from_user.id) or not isinstance(callback.message, Message):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    await _show_passport_news_panel(callback.bot, callback.message.chat.id, edit_target=callback.message)
    await _safe_callback_answer(callback)


@router.callback_query(F.data.startswith("pn:"))
async def cb_passport_news_action(callback: CallbackQuery, state: FSMContext) -> None:
    message = callback.message
    if not is_user_allowed(callback.from_user.id) or not isinstance(message, Message):
        await _safe_callback_answer(callback, "Нет доступа", show_alert=True)
        return
    settings = load_passport_news_settings(cfg)
    if callback.data == "pn:toggle":
        drive_authorized = gdrive_mgr.has_authorized_token()
        if not settings.enabled and not settings.is_ready(cfg, drive_authorized=drive_authorized):
            await _safe_callback_answer(
                callback, "Укажите документ, канал и подключите Google Диск через /gdrive.", show_alert=True
            )
            return
        await state.clear()
        new_enabled = not settings.enabled
        update_passport_news_settings(cfg, enabled=new_enabled)
        await _show_passport_news_panel(callback.bot, message.chat.id, edit_target=message)
        await _safe_callback_answer(
            callback, "Автопубликация включена" if new_enabled else "Автопубликация выключена"
        )
        return
    if callback.data == "pn:test":
        await state.clear()
        await _safe_callback_answer(callback, "Проверяю Google Документ…")
        await _preview_passport_news(callback.bot, message.chat.id)
        return
    if callback.data == "pn:publish_now":
        drive_authorized = gdrive_mgr.has_authorized_token()
        if not settings.is_ready(cfg, drive_authorized=drive_authorized) or settings.channel_id is None:
            await _safe_callback_answer(
                callback, "Укажите документ, канал и подключите Google Диск через /gdrive.", show_alert=True
            )
            return
        await state.clear()
        await _safe_callback_answer(callback, "Публикую в канал…")
        try:
            report_date, report = await read_latest_passport_report(
                replace(cfg, PASSPORT_NEWS_DOC_ID=settings.doc_id), gdrive_mgr
            )
        except PassportNewsReadError as exc:
            await send_safe_message(
                callback.bot, message.chat.id, f"⚠️ <b>Не удалось прочитать Google Документ:</b> {html.escape(str(exc))}"
            )
            return
        today = datetime.now(PASSPORT_TIMEZONE).date()
        if report_date is None or not report:
            await send_safe_message(
                callback.bot, message.chat.id, "⚠️ Google Документ прочитан, но готовый отчёт распознать не удалось."
            )
            return
        if report_date != today:
            await send_safe_message(
                callback.bot,
                message.chat.id,
                f"ℹ️ В Google Документе нет готового отчёта за <b>{today:%d.%m.%Y}</b> (Монтевидео).",
            )
            return
        try:
            await _send_passport_news(callback.bot, settings.channel_id, format_passport_news_message(report_date, report))
        except TelegramAPIError as exc:
            await send_safe_message(
                callback.bot,
                message.chat.id,
                f"⚠️ <b>Не удалось опубликовать паспортные новости:</b> {html.escape(str(exc))}",
            )
            return
        mark_passport_news_published(cfg, today)
        await send_safe_message(
            callback.bot,
            message.chat.id,
            f"✅ <b>Паспортные новости опубликованы в канал</b> за {today:%d.%m.%Y}.",
        )
        return

    prompts = {
        "pn:doc": (
            BotStates.waiting_passport_doc,
            "📄 <b>Google Документ для паспортных новостей</b>\n\nПришлите ссылку на Google Документ или его ID.",
        ),
        "pn:schedule": (
            BotStates.waiting_passport_schedule,
            "🗓 <b>Расписание паспортных новостей</b>\n\n"
            "Укажите дату начала 14-дневного цикла и время по Монтевидео в формате "
            "<code>YYYY-MM-DD HH:MM</code>.\n"
            f"Текущее значение: <code>{settings.first_date:%Y-%m-%d} {settings.run_time:%H:%M}</code>.",
        ),
    }
    selection = prompts.get(callback.data)
    await _safe_callback_answer(callback)
    if selection is not None:
        pending_state, prompt = selection
        await state.set_state(pending_state)
        back = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="⬅️ К паспортным новостям", callback_data="menu:passport_news")
        ]])
        await send_safe_message(callback.bot, message.chat.id, prompt, reply_markup=back)


@router.message(BotStates.waiting_passport_doc)
@router.message(BotStates.waiting_passport_schedule)
async def fsm_passport_news_settings(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    current = await state.get_state()
    raw_text = (message.text or "").strip()
    try:
        if current == BotStates.waiting_passport_doc.state:
            update_passport_news_settings(cfg, doc_id=parse_passport_doc_id(raw_text))
        elif current == BotStates.waiting_passport_schedule.state:
            first_date, run_time = parse_passport_schedule(raw_text)
            update_passport_news_settings(cfg, first_date=first_date, run_time=run_time)
    except ValueError as exc:
        await send_safe_message(message.bot, message.chat.id, f"⚠️ {html.escape(str(exc))}")
        return

    await state.clear()
    await _show_passport_news_panel(message.bot, message.chat.id)


@router.callback_query(F.data == "menu:events")
async def cb_menu_events(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await _cleanup_all_pending_auth(callback.from_user.id)
    if callback.message:
        await _show_events_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer()


@router.callback_query(F.data == "ev:toggle")
async def cb_events_toggle(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    current = events_store.load()
    updated = events_store.update(enabled=not current.enabled)
    if callback.message:
        await _show_events_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer("Недельная афиша включена" if updated.enabled else "Недельная афиша выключена")


@router.callback_query(F.data == "ev:weekend_toggle")
async def cb_events_weekend_toggle(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    current = events_store.load()
    updated = events_store.update(weekend_enabled=not current.weekend_enabled)
    if callback.message:
        await _show_events_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer("Афиша выходных включена" if updated.weekend_enabled else "Афиша выходных выключена")


@router.callback_query(F.data == "ev:cycle_max_msg")
async def cb_events_cycle_max_msg(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    current = events_store.load()
    presets = list(EVENTS_MAX_MESSAGES_PRESETS)
    try:
        idx = presets.index(current.max_messages)
        nxt = presets[(idx + 1) % len(presets)]
    except ValueError:
        nxt = presets[0]
    updated = events_store.update(max_messages=nxt)
    if callback.message:
        await _show_events_panel(callback.message.bot, callback.message.chat.id, edit_target=callback.message)
    await callback.answer(f"Лимит: до {updated.max_messages} сообщ.")


@router.callback_query(F.data == "ev:cats_menu")
async def cb_events_cats_menu(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    text, kb = build_events_categories_view(events_store.load())
    if callback.message:
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer()


@router.callback_query(F.data.startswith("ev:cat:"))
async def cb_events_cat_toggle(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    slug = (callback.data or "").split(":", 2)[-1]
    if slug not in ALL_MONTEVIDEO_CATEGORIES:
        await callback.answer("Неизвестная категория", show_alert=True)
        return
    current = events_store.load()
    active = set(current.categories_filter)
    if slug in active:
        active.remove(slug)
    else:
        active.add(slug)
    ordered = [c for c in ALL_MONTEVIDEO_CATEGORIES if c in active]
    updated = events_store.update(categories_filter=ordered)
    if callback.message:
        text, kb = build_events_categories_view(updated)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer(f"{MONTEVIDEO_CATEGORY_LABELS_RU.get(slug, slug)}: {'вкл' if slug in active else 'выкл'}")


@router.callback_query(F.data == "ev:cats_all")
async def cb_events_cats_all(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    updated = events_store.update(categories_filter=list(ALL_MONTEVIDEO_CATEGORIES))
    if callback.message:
        text, kb = build_events_categories_view(updated)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer("Выбраны все 11 категорий")


@router.callback_query(F.data == "ev:cats_default")
async def cb_events_cats_default(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    updated = events_store.update(categories_filter=list(DEFAULT_EVENT_CATEGORIES))
    if callback.message:
        text, kb = build_events_categories_view(updated)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer("Восстановлены 10 категорий по умолчанию")


@router.callback_query(F.data == "ev:sources_menu")
async def cb_events_sources_menu(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    text, kb = build_events_sources_view(events_store.load())
    if callback.message:
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer()


@router.callback_query(F.data.startswith("ev:src:"))
async def cb_events_src_toggle(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    src_id = (callback.data or "").split(":", 2)[-1]
    if src_id not in ALL_EVENT_SOURCES:
        await callback.answer("Неизвестный источник", show_alert=True)
        return
    current = events_store.load()
    active = set(current.enabled_sources)
    if src_id in active:
        active.remove(src_id)
    else:
        active.add(src_id)
    ordered = [s for s in ALL_EVENT_SOURCES if s in active]
    updated = events_store.update(enabled_sources=ordered)
    if callback.message:
        text, kb = build_events_sources_view(updated)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer(f"{EVENT_SOURCE_LABELS.get(src_id, src_id)}: {'вкл' if src_id in active else 'выкл'}")


@router.callback_query(F.data == "ev:srcs_all")
async def cb_events_srcs_all(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    updated = events_store.update(enabled_sources=list(ALL_EVENT_SOURCES))
    if callback.message:
        text, kb = build_events_sources_view(updated)
        await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer(f"Включены все {len(ALL_EVENT_SOURCES)} источников")


async def _launch_events_test_callback(callback: CallbackQuery, *, mode: str) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    if not callback.message:
        await callback.answer()
        return
    if is_events_busy():
        await callback.answer("⏳ Афиша уже формируется. Подождите завершения.", show_alert=True)
        return
    chat_id = callback.message.chat.id
    bot = callback.message.bot
    label = "афишу выходных" if mode == "weekend" else "афишу"
    status_msg = await send_safe_message(bot, chat_id, f"🧪 Собираю тестовую {label} в личку...")

    async def _stage(stage_lbl: str) -> None:
        if status_msg is not None:
            await _safe_edit_text(status_msg, f"🧪 <b>Тест ({mode}):</b> {html.escape(stage_lbl)}")

    async def _run_test() -> None:
        await perform_events_digest_run(
            bot,
            mode=mode,
            dry_run=True,
            preview_chat_id=chat_id,
            stage_callback=_stage,
        )

    task = _try_launch_background_events(
        _run_test,
        f"Тест {label}",
        notify_bot=bot,
        notify_chat_id=chat_id,
    )
    if task is None:
        await callback.answer("⏳ Афиша уже формируется.", show_alert=True)
        return
    await callback.answer(f"Запущен тестовый сбор ({mode})")


async def _launch_events_publish_callback(callback: CallbackQuery, *, mode: str) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    if not callback.message:
        await callback.answer()
        return
    if digest_store.load().target_channel_id is None:
        await callback.answer("Сначала подключите канал в /digest", show_alert=True)
        return
    if is_events_busy():
        await callback.answer("⏳ Афиша уже формируется. Подождите завершения.", show_alert=True)
        return
    chat_id = callback.message.chat.id
    bot = callback.message.bot
    label = "афишу выходных" if mode == "weekend" else "афишу"
    status_msg = await send_safe_message(bot, chat_id, f"🚀 Собираю и публикую {label} в канал...")

    async def _stage(stage_lbl: str) -> None:
        if status_msg is not None:
            await _safe_edit_text(status_msg, f"🚀 <b>Афиша ({mode}):</b> {html.escape(stage_lbl)}")

    async def _run_live() -> None:
        await perform_events_digest_run(
            bot,
            mode=mode,
            dry_run=False,
            notify_chat_ids=[chat_id],
            stage_callback=_stage,
        )

    task = _try_launch_background_events(
        _run_live,
        f"Публикация {label}",
        notify_bot=bot,
        notify_chat_id=chat_id,
    )
    if task is None:
        await callback.answer("⏳ Афиша уже формируется.", show_alert=True)
        return
    await callback.answer(f"Запущена публикация ({mode})")


@router.callback_query(F.data == "ev:test")
async def cb_events_test(callback: CallbackQuery) -> None:
    await _launch_events_test_callback(callback, mode="weekly")


@router.callback_query(F.data == "ev:test_weekend")
async def cb_events_test_weekend(callback: CallbackQuery) -> None:
    await _launch_events_test_callback(callback, mode="weekend")


@router.callback_query(F.data == "ev:publish_now")
async def cb_events_publish_now(callback: CallbackQuery) -> None:
    await _launch_events_publish_callback(callback, mode="weekly")


@router.callback_query(F.data == "ev:publish_weekend")
async def cb_events_publish_weekend(callback: CallbackQuery) -> None:
    await _launch_events_publish_callback(callback, mode="weekend")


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
        BotCommand(command="remove", description="Удалить чат из списка"),
        BotCommand(command="settings", description="Настройки (Telegram, Диск, расписание, дайджест)"),
        BotCommand(command="digest", description="Публичный канал-дайджест (сводки)"),
        BotCommand(command="events", description="Афиша мероприятий Уругвая"),
        BotCommand(command="passport_news", description="Настройки паспортных новостей"),
        BotCommand(command="passport_news_test", description="Проверить отчёт о паспортах в личке"),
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


def _load_or_create_webhook_secret(bot_cfg: Optional[BotConfig] = None) -> str:
    """Возвращает WEBHOOK_SECRET из конфига или устойчивый токен на диске (0600) для rolling deploy."""
    active_cfg = bot_cfg or cfg
    if active_cfg.WEBHOOK_SECRET:
        return active_cfg.WEBHOOK_SECRET
    secret_path = active_cfg.STORAGE_DIR / ".webhook_secret"
    try:
        if secret_path.exists():
            saved = secret_path.read_text(encoding="utf-8").strip()
            if len(saved) >= 24:
                return saved
    except OSError:
        pass
    generated = secrets.token_urlsafe(32)
    try:
        atomic_write_text(secret_path, generated + "\n", mode=0o600)
    except OSError as exc:
        logger.warning("Не удалось сохранить автогенерированный webhook secret: %s", exc)
    return generated


async def run_webhook_server(
    bot: Bot,
    dp: Dispatcher,
    webhook_base_url: str,
    *,
    stop_event: Optional[asyncio.Event] = None,
) -> None:
    webhook_url = f"{webhook_base_url}{cfg.WEBHOOK_PATH}"
    webhook_secret = _load_or_create_webhook_secret(cfg)
    app = web.Application()

    register_public_routes(
        app,
        site_verification=cfg.GOOGLE_SITE_VERIFICATION,
        contact_email=cfg.PRIVACY_CONTACT_EMAIL,
        base_url=webhook_base_url,
        cron_secret=getattr(cfg, "CRON_SECRET", ""),
        on_cron_trigger=_build_cron_trigger_callback(bot, active_cfg=cfg),
    )

    SimpleRequestHandler(
        dispatcher=dp,
        bot=bot,
        secret_token=webhook_secret,
    ).register(app, path=cfg.WEBHOOK_PATH)
    setup_application(app, dp, bot=bot)

    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=cfg.PORT, shutdown_timeout=5.0)
    await site.start()
    try:
        await configure_bot_commands(bot)
        await bot.set_webhook(
            url=webhook_url,
            secret_token=webhook_secret,
            allowed_updates=["message", "callback_query"],
            drop_pending_updates=False,
        )
        logger.info("🚀 Webhook установлен: %s (слушаю порт %d)", webhook_url, cfg.PORT)
        await notify_users_on_startup(bot)
        wait_event = stop_event or asyncio.Event()
        await wait_event.wait()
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
    active_digest_store: Optional[DigestStore] = None,
    active_cfg: Optional[BotConfig] = None,
) -> int:
    """
    При старте сжимает старые многомегабайтные JSON-архивы для чатов, которые уже перешли
    в режим live Google Doc, освобождая место на Railway Volume и RAM.
    Возвращает суммарный объём освобождённых байт.
    """
    cs = active_chat_store or chat_store
    acfg = active_cfg or cfg
    ds = _resolve_active_digest_store(active_digest_store, active_cfg)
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
            changed = await asyncio.to_thread(
                _prune_archive_safely,
                archive_path,
                uname,
                committed_id,
                active_digest_store=ds,
                active_cfg=acfg,
            )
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


def _build_scheduled_run_callback(
    bot: Bot,
    *,
    active_cfg: Optional[BotConfig] = None,
    batch_sync_fn: Optional[Callable[..., Awaitable[tuple[str, str]]]] = None,
) -> Callable[[str], Awaitable[tuple[str, str]]]:
    acfg = active_cfg or cfg
    sync_fn = batch_sync_fn or perform_batch_sync

    async def _scheduled_run_callback(_slot_key: str) -> tuple[str, str]:
        target_ids = sorted(acfg.get_allowed_user_ids())
        return await sync_fn(
            bot,
            notify_chat_ids=target_ids,
            trigger_label="⏰ Автовыгрузка по расписанию",
            interactive_chat_ids=target_ids,
        )

    return _scheduled_run_callback


def _build_scheduled_events_callback(
    bot: Bot,
    *,
    active_cfg: Optional[BotConfig] = None,
) -> Callable[[str], Awaitable[tuple[str, str]]]:
    acfg = active_cfg or cfg

    async def _scheduled_events_callback(slot_key: str) -> tuple[str, str]:
        target_ids = sorted(acfg.get_allowed_user_ids())
        outcome = await perform_events_digest_run(
            bot,
            mode="weekly",
            dry_run=False,
            notify_chat_ids=target_ids,
            record_stats=False,
            active_cfg=acfg,
        )
        events_store.mark_slot_finished(
            slot_key,
            outcome.status,
            outcome.summary,
            model_used=outcome.model_used,
            input_tokens=outcome.input_tokens,
            output_tokens=outcome.output_tokens,
            count_run=(outcome.status in ("ok", "partial")),
        )
        return outcome.status, outcome.summary

    return _scheduled_events_callback


def _build_scheduled_weekend_events_callback(
    bot: Bot,
    *,
    active_cfg: Optional[BotConfig] = None,
) -> Callable[[str], Awaitable[tuple[str, str]]]:
    acfg = active_cfg or cfg

    async def _scheduled_weekend_events_callback(slot_key: str) -> tuple[str, str]:
        target_ids = sorted(acfg.get_allowed_user_ids())
        outcome = await perform_events_digest_run(
            bot,
            mode="weekend",
            dry_run=False,
            notify_chat_ids=target_ids,
            record_stats=False,
            active_cfg=acfg,
        )
        events_store.mark_weekend_slot_finished(
            slot_key,
            outcome.status,
            outcome.summary,
            model_used=outcome.model_used,
            input_tokens=outcome.input_tokens,
            output_tokens=outcome.output_tokens,
            count_run=(outcome.status in ("ok", "partial")),
        )
        return outcome.status, outcome.summary

    return _scheduled_weekend_events_callback


def _build_cron_trigger_callback(
    bot: Bot,
    *,
    active_cfg: Optional[BotConfig] = None,
    active_schedule_store: Optional[ScheduleStore] = None,
) -> Callable[[], Awaitable[bool]]:
    acfg = active_cfg or cfg
    ss = _resolve_active_schedule_store(active_schedule_store, acfg)
    run_cb = _build_scheduled_run_callback(bot, active_cfg=acfg)

    async def _on_cron_trigger() -> bool:
        task = _try_launch_background_sync(
            lambda: run_scheduler_tick(ss, run_cb),
            "Внешний cron-триггер расписания",
        )
        return task is not None

    return _on_cron_trigger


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
    logger.info("🚀 Запуск бота. Отслеживаемых публичных чатов: %d", len(chats))

    bot = Bot(
        token=cfg.TELEGRAM_BOT_TOKEN,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    dp = Dispatcher(storage=MemoryStorage())
    dp.update.outer_middleware(_access_middleware)
    dp.include_router(router)

    _scheduled_run_callback = _build_scheduled_run_callback(bot, active_cfg=cfg)
    _scheduled_events_callback = _build_scheduled_events_callback(bot, active_cfg=cfg)
    _scheduled_weekend_events_callback = _build_scheduled_weekend_events_callback(
        bot, active_cfg=cfg
    )

    webhook_base_url = resolve_webhook_url(cfg)
    use_webhook = cfg.BOT_MODE == "webhook" or (cfg.BOT_MODE != "polling" and bool(webhook_base_url))
    scheduler_task: Optional[asyncio.Task] = None
    events_scheduler_task: Optional[asyncio.Task] = None
    passport_news_task: Optional[asyncio.Task] = None
    public_web_runner: Optional[web.AppRunner] = None
    stop_event = asyncio.Event()
    installed_signals: List[signal.Signals] = []
    loop = asyncio.get_running_loop()

    async def publish_passport_news(channel_id: int, text: str) -> None:
        await _send_passport_news(bot, channel_id, text)

    async def notify_passport_admins(text: str) -> None:
        await _notify_events_admins(bot, sorted(cfg.get_allowed_user_ids()), text)

    try:
        scheduler_task = asyncio.create_task(
            scheduler_loop(
                schedule_store,
                _scheduled_run_callback,
                poll_interval_seconds=20.0,
                max_idle_interval_seconds=1800.0,
            )
        )
        events_scheduler_task = asyncio.create_task(
            events_scheduler_loop(
                events_store,
                _scheduled_events_callback,
                weekend_run_callback=_scheduled_weekend_events_callback,
                can_run=lambda: (
                    digest_store.load().target_channel_id is not None
                    and cfg.has_llm_credentials(dry_run=False)
                ),
                poll_interval_seconds=20.0,
                max_idle_interval_seconds=1800.0,
            )
        )
        passport_news_task = asyncio.create_task(
            passport_news_scheduler_loop(cfg, publish_passport_news, gdrive_mgr, notify=notify_passport_admins)
        )
        if use_webhook and webhook_base_url:
            for sig in (signal.SIGTERM, signal.SIGINT):
                try:
                    loop.add_signal_handler(sig, stop_event.set)
                    installed_signals.append(sig)
                except (NotImplementedError, RuntimeError):
                    pass
            await run_webhook_server(bot, dp, webhook_base_url, stop_event=stop_event)
        else:
            should_run_public_http = bool(
                os.getenv("RAILWAY_ENVIRONMENT")
                or os.getenv("RAILWAY_PUBLIC_DOMAIN")
                or os.getenv("PORT")
                or cfg.GOOGLE_SITE_VERIFICATION
                or getattr(cfg, "CRON_SECRET", "")
            )
            if should_run_public_http:
                public_web_runner = await start_public_web_server(
                    host="0.0.0.0",
                    port=cfg.PORT,
                    site_verification=cfg.GOOGLE_SITE_VERIFICATION,
                    contact_email=cfg.PRIVACY_CONTACT_EMAIL,
                    base_url=webhook_base_url,
                    cron_secret=getattr(cfg, "CRON_SECRET", ""),
                    on_cron_trigger=_build_cron_trigger_callback(bot, active_cfg=cfg),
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
        for sig in installed_signals:
            try:
                loop.remove_signal_handler(sig)
            except (NotImplementedError, RuntimeError):
                pass
        qr_tasks = list(_qr_wait_tasks.values())
        _qr_wait_tasks.clear()
        for t in qr_tasks:
            if not t.done():
                t.cancel()
        if qr_tasks:
            await asyncio.gather(*qr_tasks, return_exceptions=True)
        await telethon_mgr.close_all_pending_auth()
        if _active_sync_task is not None and not _active_sync_task.done():
            _active_sync_task.cancel()
            try:
                await _active_sync_task
            except asyncio.CancelledError:
                pass
        if _active_events_task is not None and not _active_events_task.done():
            _active_events_task.cancel()
            try:
                await _active_events_task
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
        if events_scheduler_task is not None and not events_scheduler_task.done():
            events_scheduler_task.cancel()
            try:
                await events_scheduler_task
            except asyncio.CancelledError:
                pass
        if passport_news_task is not None and not passport_news_task.done():
            passport_news_task.cancel()
            try:
                await passport_news_task
            except asyncio.CancelledError:
                pass
        await gdrive_mgr.close()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
