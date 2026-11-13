import argparse
import asyncio
import logging
import os
from pathlib import Path
import sys

from dotenv import load_dotenv

from src.chat_downloader import resolve_telegram_credentials, sync_all_chats
from src.notebook_export import export_notebooklm_markdown


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )
    logging.getLogger("telethon").setLevel(logging.WARNING)


def parse_args() -> argparse.Namespace:
    load_dotenv(override=False)
    parser = argparse.ArgumentParser(
        description=(
            "CLI для инкрементальной выгрузки текстовой истории Telegram-чатов "
            "и генерации Markdown для Google NotebookLM."
        )
    )
    parser.add_argument(
        "--config",
        "-c",
        default=os.getenv("TG_CHATS_CONFIG", "chats.txt"),
        help="Путь к файлу со списком @username (по умолчанию: chats.txt)",
    )
    parser.add_argument(
        "--out-dir",
        "-o",
        default=os.getenv("TG_CHATS_OUTPUT_DIR", "storage/chats"),
        help="Папка для сохранения JSON-архивов (по умолчанию: storage/chats)",
    )
    parser.add_argument(
        "--session",
        default=os.getenv("TG_SESSION_PATH", "storage/tg_downloader.session"),
        help="Путь к файлу сессии Telethon (по умолчанию: storage/tg_downloader.session)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Необязательно: ограничить число новых сообщений на один чат (для теста)",
    )
    parser.add_argument(
        "--notebook-dir",
        default=None,
        help="Если указано, сохранить .md файлы для Google NotebookLM в эту папку",
    )
    parser.add_argument(
        "--login",
        action="store_true",
        help="Выполнить интерактивный вход и вывести строку TG_SESSION_STRING",
    )
    return parser.parse_args()


async def _interactive_string_login(api_id: int, api_hash: str) -> None:
    from telethon import TelegramClient
    from telethon.sessions import StringSession

    client = TelegramClient(StringSession(), api_id, api_hash)
    await client.start()
    try:
        session_str = client.session.save()
        print("\n=== TG_SESSION_STRING (сохраните в секрете!) ===")
        print(session_str)
    finally:
        await client.disconnect()


def main() -> None:
    setup_logging()
    args = parse_args()
    logger = logging.getLogger("download_chats")

    try:
        api_id, api_hash = resolve_telegram_credentials(Path(".env"))
    except Exception as e:
        logger.error(f"❌ {e}")
        sys.exit(1)

    if args.login:
        asyncio.run(_interactive_string_login(api_id, api_hash))
        return

    results = asyncio.run(
        sync_all_chats(
            config_path=Path(args.config),
            out_dir=Path(args.out_dir),
            session_path=Path(args.session),
            api_id=api_id,
            api_hash=api_hash,
            limit=args.limit,
            also_md=False,
        )
    )

    print("\n=== Итоги выгрузки ===")
    has_errors = False
    for r in results:
        if "error" in r:
            has_errors = True
            print(f"❌ @{r['username']}: {r['error']}")
        else:
            print(
                f"✅ @{r['username']} ({r['title']}): "
                f"+{r['new_messages']} новых | всего {r['total_messages']} | {r['file']}"
            )
            if args.notebook_dir:
                export_res = export_notebooklm_markdown(
                    archive_path=Path(r["file"]),
                    export_dir=Path(args.notebook_dir),
                    username=r["username"],
                    chat_title=r["title"],
                )
                print(
                    f"   ↳ NotebookLM .md: {len(export_res.files)} файл(ов), "
                    f"{export_res.total_words} слов"
                )
    if has_errors:
        sys.exit(2)


if __name__ == "__main__":
    main()
