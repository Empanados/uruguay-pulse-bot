import asyncio
import logging
import os
from pathlib import Path
import signal

from aiogram import Bot, Dispatcher, F, Router
from aiogram.enums import ChatAction, ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)

import src.config as cfg
from src.rag_integration import TelegramRAG

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("tg-sum-bot")

router = Router()
rag: TelegramRAG | None = None


def is_user_allowed(user_id: int) -> bool:
    if not cfg.ALLOWED_USER_IDS:
        return True
    return user_id in cfg.ALLOWED_USER_IDS


def get_main_menu_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="📊 Статус базы", callback_data="cmd_stats"),
                InlineKeyboardButton(text="🔄 Новый диалог", callback_data="reset_dialog"),
            ],
            [
                InlineKeyboardButton(text="📥 Загрузить новый файл", callback_data="cmd_reindex"),
            ],
        ]
    )


def get_dialog_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="🔄 Новый диалог", callback_data="reset_dialog"),
                InlineKeyboardButton(text="📊 Статус базы", callback_data="cmd_stats"),
            ],
            [
                InlineKeyboardButton(text="📥 Загрузить новый файл", callback_data="cmd_reindex"),
            ],
        ]
    )


def get_reindex_keyboard() -> InlineKeyboardMarkup:
    buttons = [
        [
            InlineKeyboardButton(text="📊 Статус базы", callback_data="cmd_stats"),
            InlineKeyboardButton(text="🔄 Новый диалог", callback_data="reset_dialog"),
        ]
    ]
    dump_path = Path(cfg.messages_dump_path)
    if dump_path.exists():
        buttons.append([
            InlineKeyboardButton(text=f"🔁 Переиндексировать {dump_path.name} с диска", callback_data="reindex_disk")
        ])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def format_reindex_prompt(stats: dict) -> str:
    file_name = stats.get("file_name") or "result.json"
    total_posts = stats.get("total_posts", 0)
    ch_name = stats.get("channel_name") or "Telegram-канал"

    if total_posts > 0:
        current_status = (
            f"📁 **Текущий активный файл:** `{file_name}`\n"
            f"• **Канал:** {ch_name}\n"
            f"• **Постов в базе:** {total_posts}\n\n"
        )
    else:
        current_status = "📭 **База знаний сейчас пуста.**\n\n"

    return (
        "📤 **Загрузка нового архива канала**\n\n"
        f"{current_status}"
        "**Как загрузить новый файл:**\n"
        "1️⃣ **Просто отправьте файл прямо в этот чат:** `.json`, `.csv` или `.zip`\n"
        "2️⃣ Если файл больше 20 МБ, сожмите его в `.zip` перед отправкой (текстовый дамп сожмётся в 5–7 раз)\n\n"
        "🔒 **Гарантия сохранности:** текущая база знаний продолжает работать прямо сейчас. "
        "Предыдущие данные НЕ сбрасываются до тех пор, пока новый файл не будет полностью скачан, проверен и успешно проиндексирован."
    )


def format_stats_text(stats: dict) -> str:
    if stats["total_posts"] == 0:
        return (
            "📭 **База знаний сейчас пуста (рабочий файл не найден).**\n\n"
            "Как загрузить архив канала:\n"
            "1️⃣ **Отправьте файл прямо в чат:** `.json`, `.csv` или `.zip` (если файл больше 20 МБ, сожмите его в `.zip`!)\n"
            "2️⃣ **Или положите файл на диск** в `data/result.json` и отправьте команду /reindex."
        )
    min_d = (stats.get("min_date") or "")[:10]
    max_d = (stats.get("max_date") or "")[:10]
    ch_name = stats.get("channel_name") or "Telegram-канал"
    file_name = stats.get("file_name") or "result.json"
    file_size_str = f" ({stats['file_size']})" if stats.get("file_size") else ""
    indexed_at_str = f"\n• **Дата индексации:** `{stats['indexed_at']}`" if stats.get("indexed_at") else ""
    provider_label = (
        f"Google Gemini ({cfg.GEMINI_MODEL})"
        if cfg.LLM_PROVIDER == "gemini"
        else f"Ollama ({cfg.OLLAMA_MODEL})"
    )
    return (
        f"📊 **Текущий рабочий файл и база знаний:**\n"
        f"• **Файл:** `{file_name}`{file_size_str}{indexed_at_str}\n"
        f"• **Канал:** {ch_name}\n"
        f"• **Постов в индексе:** {stats['total_posts']}\n"
        f"• **Векторов в базе:** {stats['vectors_count']}\n"
        f"• **Период постов:** `{min_d}` — `{max_d}`\n"
        f"• **LLM-провайдер:** `{provider_label}`"
    )


format_file_info_text = format_stats_text


def format_startup_message(stats: dict) -> str:
    if stats["total_posts"] == 0:
        return (
            "🚀 **Бот успешно перезапущен после обновления / передеплоя!**\n\n"
            "📭 **Рабочий файл не найден, база знаний сейчас пуста.**\n\n"
            "Чтобы начать работу, отправьте файл экспорта канала прямо в этот чат:\n"
            "• Поддерживаются `.json`, `.csv`, `.zip`, `.gz`\n"
            "• _Если размер файла больше 20 МБ, сожмите его в `.zip` перед отправкой._"
        )
    return (
        "🚀 **Бот успешно перезапущен после обновления / передеплоя!**\n\n"
        f"{format_stats_text(stats)}\n\n"
        "✅ **База готова к работе.** Вы можете сразу продолжать диалог и задавать вопросы в чат!\n"
        "_(Чтобы обновить базу или заменить канал, просто отправьте новый файл в чат)_"
    )


async def send_safe_message(
    bot: Bot,
    chat_id: int,
    text: str,
    reply_markup: InlineKeyboardMarkup | None = None,
):
    """Sends message with Markdown links, falling back to plain text if Telegram rejects unescaped chars."""
    max_len = 4000
    chunks = [text[i : i + max_len] for i in range(0, len(text), max_len)] or [text]
    for idx, chunk in enumerate(chunks):
        kb = reply_markup if idx == len(chunks) - 1 else None
        try:
            await bot.send_message(
                chat_id=chat_id,
                text=chunk,
                parse_mode=ParseMode.MARKDOWN,
                disable_web_page_preview=True,
                reply_markup=kb,
            )
        except Exception:
            await bot.send_message(
                chat_id=chat_id,
                text=chunk,
                disable_web_page_preview=True,
                reply_markup=kb,
            )


async def send_safe_markdown(message: Message, text: str, reply_markup: InlineKeyboardMarkup | None = None):
    if message.bot:
        await send_safe_message(message.bot, message.chat.id, text, reply_markup=reply_markup)


async def notify_users_on_startup(bot: Bot, rag_instance: TelegramRAG):
    """Notifies allowed/active users about the bot status and working file after redeploy."""
    target_chats: set[int] = set()
    if cfg.ALLOWED_USER_IDS:
        target_chats.update(cfg.ALLOWED_USER_IDS)
    if cfg.ADMIN_USER_ID:
        target_chats.add(cfg.ADMIN_USER_ID)

    active_chats = rag_instance.store.get_active_chats()
    if not cfg.ALLOWED_USER_IDS:
        target_chats.update(active_chats)
    else:
        target_chats.update(c for c in active_chats if c in cfg.ALLOWED_USER_IDS)

    if not target_chats:
        logger.info("Нет сохраненных чатов для отправки оповещения о перезапуске.")
        return

    stats = rag_instance.store.get_stats()
    text = format_startup_message(stats)
    for cid in target_chats:
        try:
            await send_safe_message(bot, cid, text)
            logger.info(f"Оповещение о запуске отправлено в чат {cid}")
        except Exception as e:
            logger.warning(f"Не удалось отправить оповещение о запуске в чат {cid}: {e}")


@router.message(CommandStart())
@router.message(Command("help"))
async def cmd_start(message: Message):
    if not message.from_user or not is_user_allowed(message.from_user.id):
        await message.answer("⛔ У вас нет доступа к этому боту.")
        return

    rag.store.register_active_chat(message.chat.id)
    stats = rag.store.get_stats()
    welcome = (
        "👋 **Привет! Я бот для ответов на вопросы по архиву Telegram-канала.**\n\n"
        "**Команды:**\n"
        "• Просто напишите свой вопрос в чат\n"
        "• /stats — информация о текущем файле и статусе базы\n"
        "• /reindex — загрузить новый архив канала\n"
        "• /reset — сбросить контекст текущего диалога\n\n"
        f"{format_stats_text(stats)}"
    )
    await send_safe_markdown(message, welcome, reply_markup=get_main_menu_keyboard())


@router.message(Command("stats"))
async def cmd_stats(message: Message):
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    rag.store.register_active_chat(message.chat.id)
    stats = rag.store.get_stats()
    await send_safe_markdown(message, format_stats_text(stats), reply_markup=get_main_menu_keyboard())


@router.callback_query(F.data == "cmd_stats")
async def cb_stats(callback: CallbackQuery):
    if callback.from_user and is_user_allowed(callback.from_user.id):
        if callback.message:
            rag.store.register_active_chat(callback.message.chat.id)
        stats = rag.store.get_stats()
        await callback.answer()
        if callback.message:
            await send_safe_message(
                callback.bot,
                callback.message.chat.id,
                format_stats_text(stats),
                reply_markup=get_main_menu_keyboard(),
            )


@router.message(Command("reset"))
async def cmd_reset(message: Message):
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    rag.store.register_active_chat(message.chat.id)
    rag.reset_dialog(message.from_user.id)
    await message.answer(
        "🔄 Контекст диалога сброшен! Можете задавать вопрос по новой теме.",
        reply_markup=get_main_menu_keyboard(),
    )


@router.callback_query(F.data == "reset_dialog")
async def cb_reset_dialog(callback: CallbackQuery):
    if callback.from_user and is_user_allowed(callback.from_user.id):
        if callback.message:
            rag.store.register_active_chat(callback.message.chat.id)
        rag.reset_dialog(callback.from_user.id)
        await callback.answer("Контекст диалога очищен!")
        if callback.message:
            await callback.message.answer(
                "🔄 Контекст диалога сброшен! Задавайте новый вопрос.",
                reply_markup=get_main_menu_keyboard(),
            )


@router.message(Command("reindex"))
async def cmd_reindex(message: Message):
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return

    rag.store.register_active_chat(message.chat.id)
    stats = rag.store.get_stats()
    prompt_text = format_reindex_prompt(stats)
    await send_safe_markdown(message, prompt_text, reply_markup=get_reindex_keyboard())


@router.callback_query(F.data == "cmd_reindex")
async def cb_reindex(callback: CallbackQuery):
    if callback.from_user and is_user_allowed(callback.from_user.id):
        if callback.message:
            rag.store.register_active_chat(callback.message.chat.id)
        await callback.answer()
        if callback.message:
            stats = rag.store.get_stats()
            prompt_text = format_reindex_prompt(stats)
            await send_safe_message(
                callback.bot,
                callback.message.chat.id,
                prompt_text,
                reply_markup=get_reindex_keyboard(),
            )


@router.callback_query(F.data == "reindex_disk")
async def cb_reindex_disk(callback: CallbackQuery):
    if not callback.from_user or not is_user_allowed(callback.from_user.id) or not callback.message:
        return

    rag.store.register_active_chat(callback.message.chat.id)
    dump_path = Path(cfg.messages_dump_path)
    if not dump_path.exists():
        await callback.answer("Файл на диске не найден!", show_alert=True)
        return

    await callback.answer("Запускаю переиндексацию с диска...")
    status_msg = await callback.message.answer(
        f"⏳ Начинаю индексацию файла `{dump_path.name}` с диска...\n"
        "Склеиваю короткие посты, строю полнотекстовый индекс и локальные векторы. Пожалуйста, подождите."
    )
    try:
        stats = await asyncio.to_thread(
            rag.ingest_dump_file,
            str(dump_path),
            True,
            True,
            False,
            True,
        )
        try:
            await status_msg.delete()
        except Exception:
            pass
        await send_safe_message(
            callback.bot,
            callback.message.chat.id,
            f"✅ **Индексация успешно завершена!**\n\n{format_stats_text(stats)}",
            reply_markup=get_main_menu_keyboard(),
        )
    except Exception as e:
        logger.exception("Ошибка при индексации с диска:")
        err_msg = (
            f"❌ **Ошибка при индексации файла `{dump_path.name}`:**\n`{e}`\n\n"
            "💡 Предыдущая база осталась нетронутой."
        )
        try:
            await status_msg.edit_text(err_msg, parse_mode=ParseMode.MARKDOWN, reply_markup=get_main_menu_keyboard())
        except Exception:
            await callback.message.answer(err_msg, reply_markup=get_main_menu_keyboard())


@router.message(F.document)
async def handle_document_upload(message: Message, bot: Bot):
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return

    rag.store.register_active_chat(message.chat.id)
    doc = message.document
    valid_exts = (".json", ".csv", ".zip", ".gz")
    fname = (doc.file_name or "").lower() if doc else ""
    if not doc or not any(fname.endswith(ext) for ext in valid_exts):
        await message.answer(
            "⚠️ **Поддерживаемые форматы:**\n"
            "• `.json` (экспорт из Telegram Desktop)\n"
            "• `.csv` (таблица с постами канала)\n"
            "• `.zip` / `.gz` (сжатый файл `.json` или `.csv`, если размер превышает 20 МБ)"
        )
        return

    if doc.file_size and doc.file_size > 20 * 1024 * 1024:
        mb_size = doc.file_size / (1024 * 1024)
        await send_safe_markdown(
            message,
            f"⚠️ Размер файла ({mb_size:.1f} МБ) превышает лимит Telegram Bot API (20 МБ для скачивания ботами).\n\n"
            "💡 **Как легко загрузить этот файл:**\n"
            "1️⃣ Нажмите правой кнопкой мыши по файлу на компьютере $\\rightarrow$ **Сжать / Compress** (создастся `.zip`).\n"
            "2️⃣ Текстовый файл 65 МБ сожмётся примерно до **8–12 МБ**.\n"
            "3️⃣ Отправьте полученный `.zip` сюда — бот автоматически его распакует и проиндексирует!",
        )
        return

    target_dir = cfg.DATA_DIR
    target_dir.mkdir(parents=True, exist_ok=True)
    target_path = target_dir / (doc.file_name or "uploaded_dump.json")

    status_msg = await message.answer(f"📥 Скачиваю `{doc.file_name}` и запускаю гибридную индексацию...")
    try:
        file_info = await bot.get_file(doc.file_id)
        await bot.download_file(file_info.file_path, destination=target_path)

        stats = await asyncio.to_thread(
            rag.ingest_dump_file,
            str(target_path),
            True,
            True,
            False,
            True,
        )
        try:
            await status_msg.delete()
        except Exception:
            pass
        await send_safe_markdown(
            message,
            f"✅ **Файл `{doc.file_name}` успешно загружен и проиндексирован!**\n\n{format_stats_text(stats)}",
            reply_markup=get_main_menu_keyboard(),
        )
    except Exception as e:
        logger.exception("Ошибка при обработке загруженного файла:")
        err_msg = (
            f"❌ **Произошла ошибка при обработке файла `{doc.file_name}`:**\n`{e}`\n\n"
            "💡 **Предыдущая база знаний осталась нетронутой и работает в обычном режиме.**\n"
            "• Проверьте, что внутри ZIP-архива лежит файл `.json` или `.csv`.\n"
            "• Попробуйте повторить загрузку."
        )
        try:
            await status_msg.edit_text(err_msg, parse_mode=ParseMode.MARKDOWN, reply_markup=get_main_menu_keyboard())
        except Exception:
            await message.answer(err_msg, reply_markup=get_main_menu_keyboard())


@router.message(F.text)
async def handle_question(message: Message, bot: Bot):
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return

    rag.store.register_active_chat(message.chat.id)
    question = (message.text or "").strip()
    if not question:
        return

    # Быстрый визуальный ответ, чтобы пользователю сразу было видно, что запрос взят в работу
    status_msg = await message.answer("🔍 Ищу посты в архиве канала и формирую ответ...")

    stop_typing = asyncio.Event()

    async def keep_typing():
        while not stop_typing.is_set():
            try:
                await bot.send_chat_action(chat_id=message.chat.id, action=ChatAction.TYPING)
            except Exception:
                pass
            try:
                await asyncio.wait_for(stop_typing.wait(), timeout=4.0)
            except asyncio.TimeoutError:
                pass

    typing_task = asyncio.create_task(keep_typing())

    try:
        result = await asyncio.to_thread(
            rag.answer_question,
            question=question,
            user_id=message.from_user.id,
            top_k=8,
            use_memory=True,
        )
        answer_text = result["answer"]
        sources = result.get("sources") or []

        # Ссылки на первоисточники
        if sources:
            links_lines = []
            for m in sources[:5]:
                date_s = m.msg_date.strftime("%d.%m.%Y")
                url = m.build_post_link(fallback_username=cfg.channel_username)
                if url:
                    links_lines.append(f"• [Пост #{m.msg_id} от {date_s}]({url})")
                else:
                    links_lines.append(f"• Пост #{m.msg_id} от {date_s}")
            footer = "\n\n📌 **Основные найденные посты:**\n" + "\n".join(links_lines)
            answer_text = f"{answer_text}{footer}"

        # Удаляем временное сообщение статуса перед выводом ответа
        try:
            await status_msg.delete()
        except Exception:
            pass

        await send_safe_markdown(
            message,
            answer_text,
            reply_markup=get_dialog_keyboard(),
        )
    except Exception as e:
        logger.exception("Ошибка при генерации ответа:")
        err_str = str(e)
        if any(s in err_str.lower() for s in ("503", "high demand", "service_unavailable")):
            user_err = (
                "⚠️ **Сервер ИИ временно перегружен (ошибка 503).**\n\n"
                "Google Gemini сейчас испытывает пиковую нагрузку. "
                "Пожалуйста, повторите вопрос через 10–20 секунд!"
            )
        elif any(s in err_str.lower() for s in ("429", "resource_exhausted")):
            user_err = (
                "⚠️ **Превышен лимит запросов к ИИ (ошибка 429).**\n\n"
                "Пожалуйста, подождите полминуты перед следующим вопросом."
            )
        else:
            user_err = (
                f"❌ **Произошла ошибка при составлении ответа:**\n`{err_str}`\n\n"
                "💡 Попробуйте переформулировать вопрос или начать новую тему кнопкой ниже."
            )
        try:
            await status_msg.edit_text(user_err, parse_mode=ParseMode.MARKDOWN, reply_markup=get_dialog_keyboard())
        except Exception:
            await message.answer(user_err, reply_markup=get_dialog_keyboard())
    finally:
        stop_typing.set()
        await typing_task


def resolve_webhook_url() -> str | None:
    """Determines whether the bot should run in webhook mode and returns the base HTTPS URL."""
    if cfg.BOT_MODE == "polling":
        return None
    if cfg.WEBHOOK_URL:
        return cfg.WEBHOOK_URL
    if cfg.BOT_MODE == "webhook":
        domain = os.getenv("RAILWAY_PUBLIC_DOMAIN", "").strip()
        if domain:
            return domain if domain.startswith("https://") else f"https://{domain}"
    return None


async def embedder_idle_gc_loop(rag_instance: TelegramRAG, stop_event: asyncio.Event):
    """Periodically unloads idle local ONNX embedder to keep idle RAM low."""
    interval = min(60, max(15, cfg.EMBEDDER_IDLE_TTL_SECONDS))
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
            break
        except asyncio.TimeoutError:
            try:
                rag_instance.store.unload_embedder()
            except Exception as e:
                logger.debug(f"Ошибка при фоновой выгрузке embedder: {e}")


async def run_webhook_server(bot: Bot, dp: Dispatcher, webhook_base: str):
    """Runs aiogram via aiohttp webhook server (supports Railway Serverless / App Sleeping)."""
    from aiohttp import web
    from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application

    full_webhook_url = f"{webhook_base.rstrip('/')}{cfg.WEBHOOK_PATH}"

    async def on_startup(app: web.Application):
        await bot.set_webhook(
            url=full_webhook_url,
            secret_token=cfg.WEBHOOK_SECRET or None,
            drop_pending_updates=False,
        )
        logger.info(f"Webhook установлен: {full_webhook_url}")

    async def health_handler(_request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    app = web.Application()
    app.router.add_get("/health", health_handler)
    app.on_startup.append(on_startup)

    webhook_handler = SimpleRequestHandler(
        dispatcher=dp,
        bot=bot,
        secret_token=cfg.WEBHOOK_SECRET or None,
    )
    webhook_handler.register(app, path=cfg.WEBHOOK_PATH)
    setup_application(app, dp, bot=bot)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=cfg.PORT)
    await site.start()
    logger.info(f"Webhook-сервер слушает 0.0.0.0:{cfg.PORT}{cfg.WEBHOOK_PATH}")

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except (NotImplementedError, ValueError):
            pass

    try:
        await stop_event.wait()
    except (asyncio.CancelledError, KeyboardInterrupt):
        pass
    finally:
        # Intentionally do NOT delete webhook on shutdown so Railway Serverless wakes on next message
        await runner.cleanup()


async def main():
    global rag
    if not cfg.TELEGRAM_BOT_TOKEN or cfg.TELEGRAM_BOT_TOKEN == "your_telegram_bot_token_here":
        raise RuntimeError(
            "Не задан TELEGRAM_BOT_TOKEN в .env! Создайте бота через @BotFather и укажите токен в .env"
        )

    logger.info("Инициализация гибридной базы знаний (RaguDuDu)...")
    rag = TelegramRAG(auto_load=True)

    # Auto-ingest if DB is empty and default dump file exists on disk
    stats = rag.store.get_stats()
    dump_path = Path(cfg.messages_dump_path)
    if stats["total_posts"] == 0 and dump_path.exists():
        logger.info(f"Найден файл {dump_path}, выполняю первичную индексацию...")
        rag.ingest_dump_file(str(dump_path), show_progress=True, clear_existing=False)
        rag.store.unload_embedder(force=True)

    bot = Bot(token=cfg.TELEGRAM_BOT_TOKEN)
    dp = Dispatcher()
    dp.include_router(router)

    stop_gc = asyncio.Event()
    gc_task: asyncio.Task | None = None
    if cfg.EMBEDDER_IDLE_TTL_SECONDS > 0:
        gc_task = asyncio.create_task(embedder_idle_gc_loop(rag, stop_gc))

    webhook_base = resolve_webhook_url()
    try:
        if webhook_base:
            logger.info("Бот запускается в режиме Webhook (оптимизировано для Railway Serverless)!")
            await run_webhook_server(bot, dp, webhook_base)
        else:
            if cfg.NOTIFY_ON_STARTUP:
                try:
                    await notify_users_on_startup(bot, rag)
                except Exception as e:
                    logger.warning(f"Ошибка при стартовом оповещении: {e}")

            logger.info(f"Бот запущен в режиме Polling (timeout={cfg.POLLING_TIMEOUT}s) и готов к вопросам!")
            await bot.delete_webhook(drop_pending_updates=False)
            await dp.start_polling(bot, polling_timeout=cfg.POLLING_TIMEOUT)
    finally:
        stop_gc.set()
        if gc_task is not None:
            await gc_task
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
