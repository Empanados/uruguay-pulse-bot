import argparse
import sys
from pathlib import Path

import src.config as cfg
from src.rag_integration import TelegramRAG


def main():
    parser = argparse.ArgumentParser(
        description="CLI для гибридной индексации и поиска по экспорту Telegram-канала (result.json)"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # index command
    p_index = sub.add_parser("index", help="Проиндексировать result.json (SQLite FTS5 + локальные эмбеддинги)")
    p_index.add_argument(
        "--file",
        "-f",
        default=cfg.messages_dump_path,
        help=f"Путь к result.json (по умолчанию: {cfg.messages_dump_path})",
    )
    p_index.add_argument(
        "--no-merge",
        action="store_true",
        help="Не склеивать короткие посты подряд (< 3 мин)",
    )

    # stats command
    sub.add_parser("stats", help="Показать статистику локальной базы знаний")

    # search command (retrieval only, without LLM call)
    p_search = sub.add_parser("search", help="Проверить гибридный поиск (BM25 + Векторы + Дерево ответов) без вызова LLM")
    p_search.add_argument("query", help="Поисковый запрос")
    p_search.add_argument("--top-k", type=int, default=5, help="Количество основных хитов")

    # ask command (full RAG with LLM)
    p_ask = sub.add_parser("ask", help="Задать вопрос по базе знаний через LLM (Gemini / Ollama)")
    p_ask.add_argument("question", help="Вопрос к каналу")

    args = parser.parse_args()
    rag = TelegramRAG(auto_load=True)

    if args.command == "index":
        path = Path(args.file)
        if not path.exists():
            print(f"❌ Файл не найден: {path}", file=sys.stderr)
            sys.exit(1)
        print(f"🚀 Начинаю индексацию файла: {path} ...")
        stats = rag.ingest_dump_file(
            dump_path=str(path),
            merge_consecutive=not args.no_merge,
            compute_embeddings=True,
            show_progress=True,
        )
        print("\n✅ Индексация завершена!")
        print(f"• Канал: {stats.get('channel_name')}")
        print(f"• Всего постов (после склейки): {stats['total_posts']}")
        print(f"• Векторов в базе: {stats['vectors_count']}")
        print(f"• Период: {stats.get('min_date')} — {stats.get('max_date')}")

    elif args.command == "stats":
        stats = rag.store.get_stats()
        print("📊 Статистика базы знаний:")
        for k, v in stats.items():
            print(f"  {k}: {v}")

    elif args.command == "search":
        msgs = rag.retrieve_context_messages(args.query, top_k=args.top_k)
        print(f"🔍 Найдено релевантных сообщений (с учетом веток reply_to и соседних постов): {len(msgs)}\n")
        for m in msgs:
            role = "[ХИТ/ВЕТКА]" if m.is_in_family else "[СОСЕДНИЙ]"
            link = m.build_post_link(fallback_username=cfg.channel_username) or ""
            print(f"--- #{m.msg_id} | {m.msg_date} | {role} {link} ---")
            print(m.msg_text)
            print()

    elif args.command == "ask":
        res = rag.answer_question(args.question, user_id=0, use_memory=False)
        print("\n🤖 Ответ:\n")
        print(res["answer"])
        if res.get("sources"):
            print("\n📌 Основные источники:")
            for m in res["sources"]:
                print(f"  - Пост #{m.msg_id} ({m.msg_date.strftime('%Y-%m-%d')}): {m.build_post_link(cfg.channel_username)}")


if __name__ == "__main__":
    main()
