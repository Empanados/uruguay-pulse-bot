import logging
from pathlib import Path
from typing import Dict, List, Optional

import src.config as cfg
from src.data_classes import TelegaMessage
from src.hybrid_store import HybridStore
from src.llm import HybridLLMClient
from src.read_telega_dump import telega_dump_parse_essential
from src.telegram_messages_index import TelegaMessageIndex

logger = logging.getLogger(__name__)


class RaguDuDu:
    """
    Main RAG orchestrator for Telegram Channel Q&A (adapted from DmitriiK/telegram_rag_search):
    - Parses Telegram Desktop result.json (merging short consecutive posts < 3 min)
    - Indexes posts into local HybridStore (SQLite FTS5 BM25 + local multilingual embeddings)
    - Builds in-memory TelegaMessageIndex for reply_to trees and temporal neighbor expansion
    - Answers questions via HybridLLMClient (Gemini API or local Ollama) with dialog memory
    """

    def __init__(
        self,
        store: Optional[HybridStore] = None,
        llm_client: Optional[HybridLLMClient] = None,
        auto_load: bool = True,
    ):
        self.store = store or HybridStore()
        self.llm_client = llm_client or HybridLLMClient()
        self.telegram_index = TelegaMessageIndex()

        if auto_load:
            self.reload_in_memory_index()

    def reload_in_memory_index(self) -> int:
        """Loads messages from local SQLite database into TelegaMessageIndex."""
        self.telegram_index.clear()
        msgs = self.store.load_all_messages()
        for msg in msgs:
            self.telegram_index.add_item(msg)
        return len(msgs)

    def ingest_dump_file(
        self,
        dump_path: Optional[str] = None,
        merge_consecutive: bool = True,
        compute_embeddings: bool = True,
        show_progress: bool = True,
    ) -> Dict:
        """
        Reads Telegram Desktop result.json, indexes messages into SQLite FTS5 + local embeddings,
        and rebuilds the in-memory reply/topic tree.
        """
        target_path = Path(dump_path or cfg.messages_dump_path)
        if not target_path.exists():
            raise FileNotFoundError(f"Файл выгрузки не найден: {target_path}")

        msgs_iter = telega_dump_parse_essential(
            dump_path=str(target_path),
            merge_consecutive=merge_consecutive,
            show_progress=show_progress,
        )
        indexed_count = self.store.index_messages(
            msgs_iter,
            compute_embeddings=compute_embeddings,
            show_progress=show_progress,
        )
        self.reload_in_memory_index()
        stats = self.store.get_stats()
        stats["newly_processed"] = indexed_count
        return stats

    def retrieve_context_messages(
        self,
        query: str,
        top_k: int = 8,
        expand_tree: bool = True,
        max_context_messages: int = 30,
    ) -> List[TelegaMessage]:
        """
        Runs hybrid search (BM25 + dense vectors) and expands each hit with its
        reply tree (ancestors/descendants) and nearby temporal posts via TelegaMessageIndex.
        """
        hits = self.store.hybrid_search(query=query, top_k=top_k)
        if not hits:
            return []

        msg_ids = [mid for mid, _ in hits]
        if not expand_tree:
            result = [self.telegram_index.get_message(mid) for mid in msg_ids]
            return [m for m in result if m is not None]

        topic_msgs_all: List[TelegaMessage] = []
        seen_ids: set[int] = set()

        for msg_id in msg_ids:
            tms = self.telegram_index.get_potential_topic(
                msg_id,
                max_depth_down=2,
                max_steps_up=2,
                take_in_direct_relatives=False,
            )
            for m in tms:
                if m.msg_id not in seen_ids:
                    seen_ids.add(m.msg_id)
                    topic_msgs_all.append(m)
            if len(topic_msgs_all) >= max_context_messages:
                break

        topic_msgs_all = topic_msgs_all[:max_context_messages]
        topic_msgs_all.sort(key=lambda x: (x.msg_date, x.msg_id))
        return topic_msgs_all

    def answer_question(
        self,
        question: str,
        user_id: int = 0,
        top_k: int = 8,
        use_memory: bool = True,
    ) -> Dict:
        """
        Full RAG pipeline:
        1. Enriches query using dialog session memory (if follow-up question)
        2. Retrieves hybrid search hits + expands reply trees and adjacent messages
        3. Generates answer with citations via Gemini API or Ollama
        """
        stats = self.store.get_stats()
        if stats["total_posts"] == 0:
            return {
                "answer": (
                    "⚠️ База знаний пока пуста.\n\n"
                    "Положите файл `result.json` (экспорт из Telegram Desktop) в папку `data/result.json` "
                    "и вызовите команду `/reindex`, либо просто отправьте файл `.json` прямо в этот чат!"
                ),
                "sources": [],
                "context_count": 0,
            }

        search_query = self.llm_client.build_search_query(user_id=user_id, question=question)
        context_msgs = self.retrieve_context_messages(query=search_query, top_k=top_k)

        if not context_msgs:
            return {
                "answer": "По вашему запросу в архиве канала не найдено релевантных сообщений.",
                "sources": [],
                "context_count": 0,
            }

        answer_text = self.llm_client.ask(
            question=question,
            messages=context_msgs,
            user_id=user_id,
            use_memory=use_memory,
        )

        # Collect primary matched posts for quick source links
        primary_sources = [m for m in context_msgs if m.is_in_family][:6]
        return {
            "answer": answer_text,
            "sources": primary_sources,
            "context_count": len(context_msgs),
        }

    def reset_dialog(self, user_id: int):
        self.llm_client.reset_session(user_id)


TelegramRAG = RaguDuDu
