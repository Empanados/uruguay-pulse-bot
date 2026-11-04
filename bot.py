import asyncio
import logging
from pathlib import Path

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


def get_dialog_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="🔄 Новый диалог (сбросить контекст)",
                    callback_data="reset_dialog",
                )
            ]
        ]
    )


def format_stats_text(stats: dict) -> str:
    if stats["total_posts"] == 0:
        return (
            "📭 **База знаний сейчас пуста.**\n\n"
            "Как загрузить архив канала (`result.json` из Telegram Desktop):\n"
            "1️⃣ **Для больших каналов (>20 МБ):** положите файл в `data/result.json` и отправьте команду /reindex\n"
            "2️⃣ **Для небольших выгрузок (<20 МБ):** просто перетащите файл `.json` прямо в этот чат!"
        )
    min_d = (stats.get("min_date") or "")[:10]
    max_d = (stats.get("max_date") or "")[:10]
    ch_name = stats.get("channel_name") or "Telegram-канал"
    provider_label = (
        f"Google Gemini ({cfg.GEMINI_MODEL})"
        if cfg.LLM_PROVIDER == "gemini"
        else f"Ollama ({cfg.OLLAMA_MODEL})"
    )
    return (
        f"📊 **Статус базы знаний**\n"
        f"• **Канал:** {ch_name}\n"
        f"• **Постов в индексе (после склейки):** {stats['total_posts']}\n"
        f"• **Векторов в базе:** {stats['vectors_count']}\n"
        f"• **Период постов:** `{min_d}` — `{max_d}`\n"
        f"• **LLM-провайдер:** `{provider_label}`"
    )


async def send_safe_markdown(message: Message, text: str, reply_markup=None):
    """Sends response with Markdown links, falling back to plain text if Telegram rejects unescaped chars."""
    max_len = 4000
    chunks = [text[i : i + max_len] for i in range(0, len(text), max_len)] or [text]
    for idx, chunk in enumerate(chunks):
        kb = reply_markup if idx == len(chunks) - 1 else None
        try:
            await message.answer(
                chunk,
                parse_mode=ParseMode.MARKDOWN,
                disable_web_page_preview=True,
                reply_markup=kb,
            )
        except Exception:
            await message.answer(
                chunk,
                disable_web_page_preview=True,
                reply_markup=kb,
            )


@router.message(CommandStart())
@router.message(Command("help"))
async def cmd_start(message: Message):
    if not message.from_user or not is_user_allowed(message.from_user.id):
        await message.answer("⛔ У вас нет доступа к этому боту.")
        return

    stats = rag.store.get_stats()
    welcome = (
        "👋 **Привет! Я гибридный Q&A-бот по архиву Telegram-канала.**\n\n"
        "Я использую:\n"
        "• **SQLite FTS5 (BM25)** + **локальные мультиязычные эмбеддинги** для точного гибридного поиска\n"
        "• **Деревья ответов (`reply_to`) и склейку соседних постов** (на базе `DmitriiK/telegram_rag_search`)\n"
        "• **Память диалога** — можно задавать уточняющие вопросы вдогонку!\n\n"
        "**Команды:**\n"
        "• Просто напишите свой вопрос в чат\n"
        "• /stats — статистика проиндексированного канала\n"
        "• /reindex — проиндексировать файл `data/result.json` с диска\n"
        "• /reset — сбросить историю текущего диалога\n\n"
        f"{format_stats_text(stats)}"
    )
    await send_safe_markdown(message, welcome)


@router.message(Command("stats"))
async def cmd_stats(message: Message):
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    stats = rag.store.get_stats()
    await send_safe_markdown(message, format_stats_text(stats))


@router.message(Command("reset"))
async def cmd_reset(message: Message):
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return
    rag.reset_dialog(message.from_user.id)
    await message.answer("🔄 Контекст диалога сброшен! Можете задавать вопрос по новой теме.")


@router.callback_query(F.data == "reset_dialog")
async def cb_reset_dialog(callback: CallbackQuery):
    if callback.from_user and is_user_allowed(callback.from_user.id):
        rag.reset_dialog(callback.from_user.id)
        await callback.answer("Контекст диалога очищен!")
        if callback.message:
            await callback.message.answer("🔄 Контекст диалога сброшен! Задавайте новый вопрос.")


@router.message(Command("reindex"))
async def cmd_reindex(message: Message):
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return

    dump_path = Path(cfg.messages_dump_path)
    if not dump_path.exists():
        await send_safe_markdown(
            message,
            f"⚠️ Файл `{dump_path}` не найден на диске.\n"
            "Положите экспорт из Telegram Desktop по этому пути или отправьте `.json` файл прямо в чат.",
        )
        return

    status_msg = await message.answer(
        f"⏳ Начинаю индексацию файла `{dump_path.name}`...\n"
        "Склеиваю короткие посты, строю полнотекстовый индекс и локальные векторы. Пожалуйста, подождите."
    )
    try:
        stats = await asyncio.to_thread(
            rag.ingest_dump_file,
            str(dump_path),
            True,
            True,
            False,
        )
        await status_msg.delete()
        await send_safe_markdown(
            message,
            f"✅ **Индексация успешно завершена!**\n\n{format_stats_text(stats)}",
        )
    except Exception as e:
        logger.exception("Ошибка при индексации:")
        await status_msg.edit_text(f"❌ Ошибка при индексации: {e}")


@router.message(F.document)
async def handle_document_upload(message: Message, bot: Bot):
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return

    doc = message.document
    if not doc or not (doc.file_name or "").lower().endswith(".json"):
        await message.answer("⚠️ Пожалуйста, отправьте файл экспорта в формате `.json` (например, `result.json`).")
        return

    if doc.file_size and doc.file_size > 20 * 1024 * 1024:
        await send_safe_markdown(
            message,
            "⚠️ Размер файла превышает лимит Telegram Bot API (20 МБ для скачивания ботом).\n\n"
            f"Пожалуйста, скопируйте этот файл вручную в папку проекта: `{cfg.messages_dump_path}` "
            "и отправьте команду /reindex.",
        )
        return

    target_path = Path(cfg.messages_dump_path)
    target_path.parent.mkdir(parents=True, exist_ok=True)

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
        )
        await status_msg.delete()
        await send_safe_markdown(
            message,
            f"✅ **Файл `{doc.file_name}` загружен и проиндексирован!**\n\n{format_stats_text(stats)}",
        )
    except Exception as e:
        logger.exception("Ошибка при обработке загруженного файла:")
        await status_msg.edit_text(f"❌ Ошибка при обработке файла: {e}")


@router.message(F.text)
async def handle_question(message: Message, bot: Bot):
    if not message.from_user or not is_user_allowed(message.from_user.id):
        return

    question = (message.text or "").strip()
    if not question:
        return

    await bot.send_chat_action(chat_id=message.chat.id, action=ChatAction.TYPING)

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

        # Append quick reference footer with clickable links to top matched posts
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

        await send_safe_markdown(
            message,
            answer_text,
            reply_markup=get_dialog_keyboard(),
        )
    except Exception as e:
        logger.exception("Ошибка при ответе на вопрос:")
        await message.answer(f"❌ Произошла ошибка при генерации ответа:\n{e}")


async def main():
    global rag
    if not cfg.TELEGRAM_BOT_TOKEN or cfg.TELEGRAM_BOT_TOKEN == "your_telegram_bot_token_here":
        raise RuntimeError(
            "Не задан TELEGRAM_BOT_TOKEN в .env! Создайте бота через @BotFather и укажите токен в .env"
        )

    logger.info("Инициализация гибридной базы знаний (RaguDuDu)...")
    rag = TelegramRAG(auto_load=True)

    # Auto-ingest if DB is empty and data/result.json already exists on disk
    stats = rag.store.get_stats()
    dump_path = Path(cfg.messages_dump_path)
    if stats["total_posts"] == 0 and dump_path.exists():
        logger.info(f"Найден файл {dump_path}, выполняю первичную индексацию...")
        rag.ingest_dump_file(str(dump_path), show_progress=True)

    bot = Bot(token=cfg.TELEGRAM_BOT_TOKEN)
    dp = Dispatcher()
    dp.include_router(router)

    logger.info("Бот запущен и готов к вопросам!")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
