import asyncio
import html
import logging
import os
from pathlib import Path
import secrets
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional

from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ChatAction, ChatType, ParseMode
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
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    TelegramObject,
)
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application
from aiohttp import web

from src.chat_store import ChatListStore
from src.config import BotConfig, config as default_config
from src.notebook_export import NotebookExportResult, export_notebooklm_markdown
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

# Runtime singletons initialized in create_runtime() / main()
cfg: BotConfig = default_config
chat_store = ChatListStore(
    list_path=cfg.CHATS_LIST_PATH,
    archive_dir=cfg.CHATS_ARCHIVE_DIR,
    seed_path=cfg.CHATS_SEED_PATH,
)
telethon_mgr = TelethonManager(cfg)
_qr_wait_tasks: Dict[int, asyncio.Task] = {}
_auth_ui_locks: Dict[int, asyncio.Lock] = {}
_last_auth_phones: Dict[int, str] = {}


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
    """Преобразует исключения Telethon и хранилища в понятные сообщения на русском."""
    if isinstance(exc, (TelethonNotConfiguredError, TelethonNotAuthorizedError, PendingAuthNotFoundError, ValueError)):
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


def build_main_menu_text(chats: List[Dict], mgr: TelethonManager) -> str:
    if not mgr.has_credentials():
        auth_line = "🔴 Telegram API не настроен (нет <code>TG_API_ID</code> / <code>TG_API_HASH</code>)"
    elif mgr.has_saved_session():
        auth_line = "🟢 Telegram-сессия подключена (готова к выгрузке)"
    else:
        auth_line = "🟡 Требуется вход в Telegram-аккаунт (нажмите <b>🔑 Telegram-аккаунт</b>)"

    lines = [
        "📚 <b>Telegram → Google NotebookLM Экспортёр</b>",
        "",
        auth_line,
        "",
        f"📋 <b>Отслеживаемые чаты ({len(chats)}):</b>",
    ]
    if not chats:
        lines.append("<i>Список пуст. Добавьте публичный @username кнопкой ниже.</i>")
    else:
        for idx, item in enumerate(chats, start=1):
            uname = html.escape(item["username"])
            title = html.escape(str(item.get("title") or ""))
            total = item.get("total_messages")
            last_sync = item.get("last_sync_at")
            title_part = f" — {title}" if title else ""
            if total is not None:
                sync_day = str(last_sync)[:10] if last_sync else ""
                date_note = f", обн. {sync_day}" if sync_day else ""
                stats_part = f" ({total:,} сообщ.{date_note})".replace(",", " ")
            else:
                stats_part = " (ещё не выгружен)"
            lines.append(f"{idx}. @{uname}{title_part}{stats_part}")

    lines.extend(
        [
            "",
            "💡 Выгружается только текст (без медиа) с инкрементальной докачкой и сохранением в <code>.md</code> для Google NotebookLM.",
        ]
    )
    return "\n".join(lines)


def build_main_menu_keyboard(chats: List[Dict]) -> InlineKeyboardMarkup:
    rows: List[List[InlineKeyboardButton]] = []
    if 1 <= len(chats) <= 5:
        for item in chats:
            uname = item["username"]
            total = item.get("total_messages")
            badge = f" ({total})" if total is not None else ""
            rows.append(
                [
                    InlineKeyboardButton(
                        text=f"📥 Скачать @{uname}{badge}",
                        callback_data=f"dl:{uname}",
                    )
                ]
            )
    elif len(chats) > 5:
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"📥 Выбрать чат для скачивания ({len(chats)})",
                    callback_data="menu:download",
                )
            ]
        )

    if len(chats) > 1:
        rows.append([InlineKeyboardButton(text="📦 Скачать все чаты", callback_data="dl:__all__")])

    rows.append(
        [
            InlineKeyboardButton(text="➕ Добавить чат", callback_data="menu:add"),
            InlineKeyboardButton(text="🗑 Удалить чат", callback_data="menu:remove"),
        ]
    )
    rows.append(
        [
            InlineKeyboardButton(text="🔑 Telegram-аккаунт", callback_data="menu:auth"),
            InlineKeyboardButton(text="🔄 Обновить", callback_data="menu:refresh"),
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def build_download_keyboard(chats: List[Dict]) -> InlineKeyboardMarkup:
    rows: List[List[InlineKeyboardButton]] = []
    for item in chats:
        uname = item["username"]
        total = item.get("total_messages")
        badge = f" ({total} сообщ.)" if total is not None else ""
        rows.append(
            [InlineKeyboardButton(text=f"📥 @{uname}{badge}", callback_data=f"dl:{uname}")]
        )
    if len(chats) > 1:
        rows.append([InlineKeyboardButton(text="📦 Скачать все чаты", callback_data="dl:__all__")])
    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="menu:refresh")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def build_remove_keyboard(chats: List[Dict]) -> InlineKeyboardMarkup:
    rows: List[List[InlineKeyboardButton]] = []
    for item in chats:
        uname = item["username"]
        rows.append(
            [InlineKeyboardButton(text=f"❌ Удалить @{uname}", callback_data=f"rm:{uname}")]
        )
    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="menu:refresh")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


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
    await telethon_mgr.cancel_pending_auth(user_id)


def _cleanup_export_files(files: List[Path]) -> None:
    for path in files:
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass


async def _send_notebooklm_files(
    bot: Bot,
    chat_id: int,
    sync_result: Dict,
    export_res: NotebookExportResult,
) -> None:
    new_count = sync_result.get("new_messages", 0)
    total_parts = len(export_res.files)
    for idx, file_path in enumerate(export_res.files, start=1):
        stat = export_res.part_stats[idx - 1]
        await bot.send_chat_action(chat_id=chat_id, action=ChatAction.UPLOAD_DOCUMENT)
        caption: Optional[str] = None
        if idx == total_parts:
            part_note = f"\n• Частей: {total_parts}" if total_parts > 1 else ""
            caption = (
                f"✅ @{export_res.username} ({export_res.chat_title})\n"
                f"• Новых сообщений: +{new_count}\n"
                f"• Всего в архиве: {export_res.total_messages}\n"
                f"• Слов в экспорте: {export_res.total_words}{part_note}\n"
                f"• Период файла: {stat['period']}\n\n"
                "📘 Загрузите .md файл(ы) в Google NotebookLM (Add sources → Upload)."
            )
            if len(caption) > 1000:
                caption = caption[:997] + "..."
        await bot.send_document(
            chat_id=chat_id,
            document=FSInputFile(file_path),
            caption=caption,
        )


async def perform_single_download(
    bot: Bot,
    tg_chat_id: int,
    username: str,
    status_message: Optional[Message] = None,
) -> bool:
    """Синхронизирует один чат через Telethon, собирает .md и отправляет в Telegram."""
    uname_safe = html.escape(username)
    if status_message is None:
        status_message = await send_safe_message(
            bot,
            tg_chat_id,
            f"⏳ Синхронизирую <b>@{uname_safe}</b> (только текст, без медиа)...",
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
            f"⏳ Загрузка <b>@{uname_safe}</b>...\n"
            f"Просмотрено: {scanned:,} | Новых текстовых: {new_msgs:,}".replace(",", " "),
        )

    export_files: List[Path] = []
    try:
        sync_res = await telethon_mgr.sync_chat(
            username=username,
            archive_dir=cfg.CHATS_ARCHIVE_DIR,
            progress_callback=on_progress,
        )
        chat_store.update_chat_stats(username, sync_res)

        if status_message is not None:
            await _safe_edit_text(
                status_message,
                f"📝 Формирую <code>.md</code> для Google NotebookLM (<b>@{uname_safe}</b>)...",
            )

        archive_path = Path(sync_res["file"])
        export_res = await asyncio.to_thread(
            export_notebooklm_markdown,
            archive_path=archive_path,
            export_dir=cfg.EXPORTS_DIR,
            username=username,
            chat_title=sync_res.get("title"),
            max_words_per_file=cfg.NOTEBOOKLM_MAX_WORDS,
            max_bytes_per_file=cfg.NOTEBOOKLM_MAX_BYTES,
        )
        export_files = list(export_res.files)

        if export_res.total_messages == 0 or not export_files:
            msg_text = f"ℹ️ В чате <b>@{uname_safe}</b> пока нет текстовых сообщений."
            if status_message is not None:
                await _safe_edit_text(status_message, msg_text)
            else:
                await send_safe_message(bot, tg_chat_id, msg_text)
            return True

        if status_message is not None:
            await _safe_edit_text(
                status_message,
                f"📤 Отправляю <code>.md</code> для <b>@{uname_safe}</b> "
                f"({len(export_files)} файл., {export_res.total_words:,} слов)...".replace(",", " "),
            )

        await _send_notebooklm_files(bot, tg_chat_id, sync_res, export_res)
        if status_message is not None:
            try:
                await status_message.delete()
            except Exception:
                pass
        return True
    except Exception as e:
        err_text = html.escape(format_telethon_error(e))
        fail_msg = f"❌ Не удалось выгрузить <b>@{uname_safe}</b>:\n{err_text}"
        markup = None
        if isinstance(e, TelethonNotAuthorizedError):
            markup = InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text="🔑 Войти в Telegram", callback_data="menu:auth")]
                ]
            )
        if status_message is not None:
            await _safe_edit_text(status_message, fail_msg, reply_markup=markup)
        else:
            await send_safe_message(bot, tg_chat_id, fail_msg, reply_markup=markup)
        return False
    finally:
        _cleanup_export_files(export_files)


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
            "➕ Пришлите публичный <code>@username</code> или ссылку <code>https://t.me/username</code>.\n"
            "Для отмены отправьте /cancel.",
        )
        return

    try:
        username, created = chat_store.add_chat(arg)
    except ValueError as e:
        await send_safe_message(message.bot, message.chat.id, f"⚠️ {html.escape(str(e))}")
        return

    await state.clear()
    chats = chat_store.list_chats()
    prefix = (
        f"✅ Чат <b>@{html.escape(username)}</b> добавлен в список."
        if created
        else f"ℹ️ Чат <b>@{html.escape(username)}</b> уже есть в списке."
    )
    await send_safe_message(
        message.bot,
        message.chat.id,
        f"{prefix}\n\n{build_main_menu_text(chats, telethon_mgr)}",
        reply_markup=build_main_menu_keyboard(chats),
    )


@router.message(Command("remove"))
async def cmd_remove(message: Message, command: CommandObject, state: FSMContext) -> None:
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    await state.clear()
    arg = (command.args or "").strip()
    if arg:
        try:
            username, removed = chat_store.remove_chat(arg)
        except ValueError as e:
            await send_safe_message(message.bot, message.chat.id, f"⚠️ {html.escape(str(e))}")
            return
        chats = chat_store.list_chats()
        msg = (
            f"🗑 Чат <b>@{html.escape(username)}</b> удалён из списка."
            if removed
            else f"ℹ️ Чат <b>@{html.escape(username)}</b> не найден в списке."
        )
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
    await send_safe_message(
        message.bot,
        message.chat.id,
        "🗑 Выберите чат, который нужно удалить из списка:",
        reply_markup=build_remove_keyboard(chats),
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
            "📥 Выберите чат для выгрузки в <code>.md</code> для Google NotebookLM:",
            reply_markup=build_download_keyboard(chats),
        )
        return

    if telethon_mgr.is_locked():
        await send_safe_message(
            message.bot,
            message.chat.id,
            "⏳ Сейчас уже выполняется другая выгрузка. Подождите её завершения.",
        )
        return

    try:
        from src.chat_store import clean_chat_reference

        target = clean_chat_reference(arg)
    except ValueError as e:
        await send_safe_message(message.bot, message.chat.id, f"⚠️ {html.escape(str(e))}")
        return

    await perform_single_download(message.bot, message.chat.id, target)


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
            inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад", callback_data="menu:refresh")]]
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
                [InlineKeyboardButton(text="⬅️ Назад", callback_data="menu:refresh")],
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
                [InlineKeyboardButton(text="⬅️ Назад", callback_data="menu:refresh")],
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


@router.callback_query(F.data == "menu:download")
async def cb_menu_download(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    chats = chat_store.list_chats()
    if callback.message:
        if not chats:
            await _safe_edit_text(
                callback.message,
                "Список чатов пуст. Сначала добавьте чат.",
                reply_markup=build_main_menu_keyboard(chats),
            )
        else:
            await _safe_edit_text(
                callback.message,
                "📥 Выберите чат для скачивания и конвертации в <code>.md</code> (NotebookLM):",
                reply_markup=build_download_keyboard(chats),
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
            "➕ Отправьте публичный <code>@username</code> или ссылку <code>https://t.me/username</code>.\n"
            "Для отмены: /cancel",
        )
    await callback.answer()


@router.callback_query(F.data == "menu:remove")
async def cb_menu_remove(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    chats = chat_store.list_chats()
    if callback.message:
        if not chats:
            await callback.answer("Список чатов уже пуст.", show_alert=True)
            return
        await _safe_edit_text(
            callback.message,
            "🗑 Нажмите на чат, который хотите удалить из списка:",
            reply_markup=build_remove_keyboard(chats),
        )
    await callback.answer()


@router.callback_query(F.data.startswith("rm:"))
async def cb_remove_chat(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    target = (callback.data or "").split(":", 1)[1]
    try:
        username, removed = chat_store.remove_chat(target)
    except ValueError as e:
        await callback.answer(str(e), show_alert=True)
        return

    chats = chat_store.list_chats()
    if callback.message:
        if chats:
            await _safe_edit_text(
                callback.message,
                f"🗑 Удалено: <b>@{html.escape(username)}</b>\n\n"
                "Выберите ещё чат для удаления или вернитесь назад:",
                reply_markup=build_remove_keyboard(chats),
            )
        else:
            await _safe_edit_text(
                callback.message,
                build_main_menu_text(chats, telethon_mgr),
                reply_markup=build_main_menu_keyboard(chats),
            )
    await callback.answer(f"Удалён @{username}" if removed else "Чат не найден")


@router.callback_query(F.data.startswith("dl:"))
async def cb_download_chat(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_user_allowed(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    if not callback.message:
        await callback.answer()
        return

    if telethon_mgr.is_locked():
        await callback.answer("Другая выгрузка уже выполняется, подождите.", show_alert=True)
        return

    target = (callback.data or "").split(":", 1)[1]
    await callback.answer("Запускаю выгрузку...")

    if target == "__all__":
        chats = chat_store.list_chats()
        if not chats:
            await send_safe_message(callback.message.bot, callback.message.chat.id, "Список чатов пуст.")
            return
        for item in chats:
            ok = await perform_single_download(
                callback.message.bot,
                callback.message.chat.id,
                item["username"],
            )
            if not ok and not telethon_mgr.has_saved_session():
                break
        return

    await perform_single_download(callback.message.bot, callback.message.chat.id, target)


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
    try:
        username, created = chat_store.add_chat(text)
    except ValueError as e:
        await send_safe_message(
            message.bot,
            message.chat.id,
            f"⚠️ {html.escape(str(e))}\nПопробуйте снова или отправьте /cancel.",
        )
        return

    await state.clear()
    chats = chat_store.list_chats()
    prefix = (
        f"✅ Чат <b>@{html.escape(username)}</b> добавлен в список."
        if created
        else f"ℹ️ Чат <b>@{html.escape(username)}</b> уже есть в списке."
    )
    await send_safe_message(
        message.bot,
        message.chat.id,
        f"{prefix}\n\n{build_main_menu_text(chats, telethon_mgr)}",
        reply_markup=build_main_menu_keyboard(chats),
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
        BotCommand(command="download", description="Скачать чат в .md для NotebookLM"),
        BotCommand(command="add", description="Добавить чат в список"),
        BotCommand(command="remove", description="Удалить чат из списка"),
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

    async def health(_request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    app.router.add_get("/", health)
    app.router.add_get("/health", health)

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


async def main() -> None:
    cfg.validate()
    cfg.ensure_dirs()
    _purge_stale_exports()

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

    webhook_base_url = resolve_webhook_url(cfg)
    use_webhook = cfg.BOT_MODE == "webhook" or (cfg.BOT_MODE != "polling" and bool(webhook_base_url))

    try:
        if use_webhook and webhook_base_url:
            await run_webhook_server(bot, dp, webhook_base_url)
        else:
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
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
