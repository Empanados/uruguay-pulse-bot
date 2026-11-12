import gzip
import logging
from pathlib import Path
import shutil
import tempfile
from typing import Dict, Iterable, List, Optional
import zipfile

import src.config as cfg
from src.data_classes import TelegaMessage
from src.hybrid_store import HybridStore
from src.llm import HybridLLMClient
from src.read_csv_dump import telega_csv_parse_essential
from src.read_telega_dump import telega_dump_parse_essential
from src.telegram_messages_index import TelegaMessageIndex

logger = logging.getLogger(__name__)


def unpack_if_archive(file_path: Path, temp_dir: Path) -> Path:
    """Unpacks .zip or .gz archives if needed, returning path to the extracted .json or .csv."""
    suffix = file_path.suffix.lower()
    if suffix == ".zip":
        with zipfile.ZipFile(file_path, "r") as zf:
            # Look for json or csv files inside
            candidates = [name for name in zf.namelist() if name.lower().endswith((".json", ".csv")) and not name.startswith("__MACOSX")]
            if not candidates:
                raise ValueError("Внутри ZIP-архива не найден файл .json или .csv!")
            target_name = sorted(candidates, key=lambda n: 0 if "result" in n.lower() else 1)[0]
            extracted_path = zf.extract(target_name, path=temp_dir)
            return Path(extracted_path)

    if suffix == ".gz":
        out_name = file_path.stem
        if not out_name.lower().endswith((".json", ".csv")):
            out_name = f"{out_name}.json"
        extracted_path = temp_dir / out_name
        with gzip.open(file_path, "rb") as f_in, open(extracted_path, "wb") as f_out:
            shutil.copyfileobj(f_in, f_out)
        return extracted_path

    return file_path


class RaguDuDu:
    """
    Main RAG orchestrator for Telegram Channel Q&A (adapted from DmitriiK/telegram_rag_search):
    - Parses Telegram Desktop result.json, .csv tables, or .zip archives
    - Merges short consecutive posts (< 3 min)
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
            self.reload_in_memory_index(load_in_memory=False)

    def reload_in_memory_index(self, load_in_memory: bool = False) -> int:
        """
        Ensures in-memory index stays light (SQLite serves topic trees & neighbors on demand).
        Pass load_in_memory=True only if legacy in-memory TelegaMessageIndex population is explicitly required.
        """
        self.telegram_index.clear()
        if not load_in_memory:
            return self.store.get_stats()["total_posts"]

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
        clear_existing: bool = False,
    ) -> Dict:
        """
        Reads Telegram Desktop result.json, .csv, or .zip archives,
        indexes messages into SQLite FTS5 + local embeddings,
        saves metadata about the active file, and rebuilds the in-memory reply/topic tree.
        """
        raw_path = Path(dump_path or cfg.messages_dump_path)
        if not raw_path.exists():
            raise FileNotFoundError(f"Файл выгрузки не найден: {raw_path}")

        with tempfile.TemporaryDirectory() as tmp_dir:
            target_path = unpack_if_archive(raw_path, Path(tmp_dir))
            suffix = target_path.suffix.lower()

            if suffix == ".csv":
                msgs_iter = telega_csv_parse_essential(
                    csv_path=str(target_path),
                    merge_consecutive=merge_consecutive,
                    show_progress=show_progress,
                )
            else:
                msgs_iter = telega_dump_parse_essential(
                    dump_path=str(target_path),
                    merge_consecutive=merge_consecutive,
                    show_progress=show_progress,
                )

            # Materialize and validate messages BEFORE modifying or clearing current database
            msg_list = list(msgs_iter)
            if not msg_list:
                raise ValueError("В файле не найдено валидных сообщений для индексации!")

            # Only clear previous database after the new file is parsed and validated
            if clear_existing:
                self.store.clear(keep_meta=False)

            indexed_count = self.store.index_messages(
                msg_list,
                compute_embeddings=compute_embeddings,
                show_progress=show_progress,
            )

        # Save metadata about active working file
        from datetime import datetime
        from src.hybrid_store import format_size
        file_size_bytes = raw_path.stat().st_size if raw_path.exists() else 0
        self.store.set_meta("file_name", raw_path.name)
        self.store.set_meta("file_size", format_size(file_size_bytes))
        self.store.set_meta("indexed_at", datetime.now().strftime("%d.%m.%Y %H:%M"))
        self.store.set_meta("file_path", str(raw_path.resolve()))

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
        hits = self.store.hybrid_search(query=query, top_k=top_k)
        if not hits:
            return []

        msg_ids = [mid for mid, _ in hits]
        use_mem_index = bool(self.telegram_index.msdg_ids)

        if not expand_tree:
            if use_mem_index:
                result = [self.telegram_index.get_message(mid) for mid in msg_ids]
                return [m for m in result if m is not None]
            return self.store.get_messages_by_ids(msg_ids, is_in_family=True)

        topic_msgs_all: List[TelegaMessage] = []
        seen_ids: set[int] = set()

        for msg_id in msg_ids:
            if use_mem_index:
                tms = self.telegram_index.get_potential_topic(
                    msg_id,
                    max_depth_down=2,
                    max_steps_up=2,
                    take_in_direct_relatives=False,
                )
            else:
                tms = self.store.get_potential_topic(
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
        stats = self.store.get_stats()
        if stats["total_posts"] == 0:
            return {
                "answer": (
                    "⚠️ База знаний пока пуста.\n\n"
                    "Отправьте мне файл экспорта (.json, .csv или .zip) прямо в этот чат!"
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

        primary_sources = [m for m in context_msgs if m.is_in_family][:6]
        return {
            "answer": answer_text,
            "sources": primary_sources,
            "context_count": len(context_msgs),
        }

    def reset_dialog(self, user_id: int):
        self.llm_client.reset_session(user_id)


TelegramRAG = RaguDuDu
