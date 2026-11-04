import json
import logging
import re
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

import numpy as np
from tqdm import tqdm

import src.config as cfg
from src.data_classes import TelegaMessage

logger = logging.getLogger(__name__)


def format_size(bytes_cnt: int) -> str:
    """Formats bytes count into human-readable string (B, KB, MB, GB)."""
    if bytes_cnt < 1024:
        return f"{bytes_cnt} Б"
    elif bytes_cnt < 1024 * 1024:
        return f"{bytes_cnt / 1024:.1f} КБ"
    elif bytes_cnt < 1024 * 1024 * 1024:
        return f"{bytes_cnt / (1024 * 1024):.1f} МБ"
    else:
        return f"{bytes_cnt / (1024 * 1024 * 1024):.2f} ГБ"


class HybridStore:
    """
    Local Hybrid Search Engine (replaces Docker Elasticsearch in DmitriiK/telegram_rag_search):
    1. SQLite FTS5 (BM25) for exact keyword/phrase/name matching in Russian & English.
    2. Local multilingual dense embeddings (FastEmbed + NumPy) for semantic search without API rate limits.
    3. Reciprocal Rank Fusion (RRF) combining both rankings.
    """

    def __init__(
        self,
        db_path: Path = cfg.SQLITE_DB_PATH,
        vectors_path: Path = cfg.VECTORS_NPZ_PATH,
        embedding_model_name: str = cfg.EMBEDDING_MODEL,
    ):
        self.db_path = Path(db_path)
        self.vectors_path = Path(vectors_path)
        self.embedding_model_name = embedding_model_name
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self._embedder = None
        self._vec_msg_ids: Optional[np.ndarray] = None
        self._vec_matrix: Optional[np.ndarray] = None

        self._init_db()
        self._load_vectors_if_exist()

    def _get_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self):
        with self._get_conn() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS messages (
                    msg_id INTEGER PRIMARY KEY,
                    msg_date TEXT NOT NULL,
                    user_id TEXT,
                    user_name TEXT,
                    chat_id INTEGER,
                    channel_username TEXT,
                    reply_to_msg_id INTEGER,
                    msg_text TEXT NOT NULL,
                    merged_msg_ids TEXT NOT NULL
                );

                CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
                    msg_text,
                    content='messages',
                    content_rowid='msg_id',
                    tokenize='unicode61'
                );

                CREATE TRIGGER IF NOT EXISTS messages_ai AFTER INSERT ON messages BEGIN
                    INSERT INTO messages_fts(rowid, msg_text) VALUES (new.msg_id, new.msg_text);
                END;

                CREATE TRIGGER IF NOT EXISTS messages_ad AFTER DELETE ON messages BEGIN
                    INSERT INTO messages_fts(messages_fts, rowid, msg_text) VALUES('delete', old.msg_id, old.msg_text);
                END;

                CREATE TRIGGER IF NOT EXISTS messages_au AFTER UPDATE ON messages BEGIN
                    INSERT INTO messages_fts(messages_fts, rowid, msg_text) VALUES('delete', old.msg_id, old.msg_text);
                    INSERT INTO messages_fts(rowid, msg_text) VALUES (new.msg_id, new.msg_text);
                END;

                CREATE TABLE IF NOT EXISTS meta (
                    key TEXT PRIMARY KEY,
                    value TEXT
                );

                CREATE TABLE IF NOT EXISTS active_chats (
                    chat_id INTEGER PRIMARY KEY,
                    last_active TEXT NOT NULL
                );
                """
            )

    def set_meta(self, key: str, value: str):
        """Sets a key-value pair in the persistent SQLite meta table."""
        with self._get_conn() as conn:
            conn.execute("INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)", (key, str(value)))

    def get_meta(self, key: str, default: Optional[str] = None) -> Optional[str]:
        """Gets a value from the persistent SQLite meta table."""
        with self._get_conn() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
            return row["value"] if row else default

    def get_all_meta(self) -> Dict[str, str]:
        """Gets all key-value pairs from the persistent SQLite meta table."""
        with self._get_conn() as conn:
            rows = conn.execute("SELECT key, value FROM meta").fetchall()
            return {r["key"]: r["value"] for r in rows}

    def register_active_chat(self, chat_id: int):
        """Registers a user/chat ID as active to receive startup notifications after redeployment."""
        with self._get_conn() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO active_chats (chat_id, last_active) VALUES (?, ?)",
                (chat_id, datetime.now().isoformat()),
            )

    def get_active_chats(self) -> List[int]:
        """Returns list of registered chat IDs ordered by latest activity."""
        with self._get_conn() as conn:
            rows = conn.execute("SELECT chat_id FROM active_chats ORDER BY last_active DESC").fetchall()
            return [int(r["chat_id"]) for r in rows]

    def clear(self, keep_meta: bool = False):
        """Clears all indexed messages and vectors."""
        with self._get_conn() as conn:
            conn.execute("DELETE FROM messages")
            conn.execute("DELETE FROM messages_fts")
            if not keep_meta:
                conn.execute("DELETE FROM meta")
        self._vec_msg_ids = None
        self._vec_matrix = None
        if self.vectors_path.exists():
            try:
                self.vectors_path.unlink()
            except Exception as e:
                logger.warning(f"Не удалось удалить файл векторов {self.vectors_path}: {e}")

    def _get_embedder(self):
        if self._embedder is None:
            from fastembed import TextEmbedding

            logger.info(f"Загрузка локальной модели эмбеддингов: {self.embedding_model_name} ...")
            self._embedder = TextEmbedding(model_name=self.embedding_model_name)
        return self._embedder

    def _load_vectors_if_exist(self):
        if self.vectors_path.exists():
            try:
                data = np.load(str(self.vectors_path))
                self._vec_msg_ids = data["msg_ids"]
                self._vec_matrix = data["embeddings"]
            except Exception as e:
                logger.warning(f"Не удалось загрузить кэш векторов {self.vectors_path}: {e}")
                self._vec_msg_ids = None
                self._vec_matrix = None

    def load_all_messages(self) -> List[TelegaMessage]:
        """Loads all indexed messages from SQLite to populate TelegaMessageIndex."""
        msgs: List[TelegaMessage] = []
        with self._get_conn() as conn:
            rows = conn.execute("SELECT * FROM messages ORDER BY msg_id ASC").fetchall()
            for r in rows:
                merged_ids = json.loads(r["merged_msg_ids"]) if r["merged_msg_ids"] else [r["msg_id"]]
                msgs.append(
                    TelegaMessage(
                        msg_id=int(r["msg_id"]),
                        msg_date=datetime.fromisoformat(r["msg_date"]),
                        user_id=r["user_id"],
                        user_name=r["user_name"],
                        chat_id=r["chat_id"],
                        channel_username=r["channel_username"] or cfg.channel_username or None,
                        reply_to_msg_id=r["reply_to_msg_id"],
                        msg_text=r["msg_text"],
                        merged_msg_ids=merged_ids,
                    )
                )
        return msgs

    def get_stats(self) -> Dict:
        with self._get_conn() as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) as cnt,
                       MIN(msg_date) as min_date,
                       MAX(msg_date) as max_date,
                       MAX(user_name) as channel_name,
                       MAX(chat_id) as chat_id
                FROM messages
                """
            ).fetchone()
            meta = self.get_all_meta()
            total_posts = row["cnt"] if row else 0

            file_name = meta.get("file_name")
            if not file_name and total_posts > 0:
                p = Path(cfg.messages_dump_path)
                file_name = p.name if p.exists() else "result.json"

            return {
                "total_posts": total_posts,
                "min_date": row["min_date"] if row else None,
                "max_date": row["max_date"] if row else None,
                "channel_name": meta.get("channel_name") or (row["channel_name"] if row else None),
                "chat_id": row["chat_id"] if row else None,
                "vectors_count": len(self._vec_msg_ids) if self._vec_msg_ids is not None else 0,
                "file_name": file_name,
                "file_size": meta.get("file_size"),
                "indexed_at": meta.get("indexed_at"),
            }

    def index_messages(
        self,
        messages: Iterable[TelegaMessage],
        compute_embeddings: bool = True,
        batch_size: int = 256,
        show_progress: bool = True,
    ) -> int:
        """
        Saves messages into SQLite FTS5 and computes local dense embeddings (incrementally for new messages).
        Returns total number of indexed messages.
        """
        msg_list = list(messages)
        if not msg_list:
            return 0

        with self._get_conn() as conn:
            conn.executemany(
                """
                INSERT OR REPLACE INTO messages (
                    msg_id, msg_date, user_id, user_name, chat_id,
                    channel_username, reply_to_msg_id, msg_text, merged_msg_ids
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        m.msg_id,
                        m.msg_date.isoformat(),
                        m.user_id,
                        m.user_name,
                        m.chat_id,
                        m.channel_username,
                        m.reply_to_msg_id,
                        m.msg_text,
                        json.dumps(m.merged_msg_ids),
                    )
                    for m in msg_list
                ],
            )

        if compute_embeddings:
            self._update_embeddings(msg_list, batch_size=batch_size, show_progress=show_progress)

        return len(msg_list)

    def _update_embeddings(
        self,
        msg_list: List[TelegaMessage],
        batch_size: int = 256,
        show_progress: bool = True,
    ):
        existing_map: Dict[int, np.ndarray] = {}
        if self._vec_msg_ids is not None and self._vec_matrix is not None:
            for mid, vec in zip(self._vec_msg_ids.tolist(), self._vec_matrix):
                existing_map[int(mid)] = vec

        to_embed: List[TelegaMessage] = [m for m in msg_list if m.msg_id not in existing_map]

        if to_embed:
            embedder = self._get_embedder()
            texts = [m.msg_text for m in to_embed]
            new_vecs: List[np.ndarray] = []

            iterator = range(0, len(texts), batch_size)
            if show_progress:
                iterator = tqdm(iterator, desc="Векторизация постов (локально)", unit="batch")

            total_batches = (len(texts) + batch_size - 1) // batch_size
            for b_idx, start_i in enumerate(iterator, 1):
                batch_texts = texts[start_i : start_i + batch_size]
                batch_embs = list(embedder.embed(batch_texts, batch_size=batch_size))
                for emb in batch_embs:
                    norm = np.linalg.norm(emb)
                    new_vecs.append((emb / norm if norm > 0 else emb).astype(np.float32))

                if b_idx % 10 == 0 or b_idx == total_batches:
                    logger.info(
                        f"Векторизация постов: {len(new_vecs)}/{len(texts)} "
                        f"({(len(new_vecs)/len(texts))*100:.1f}%) [батч {b_idx}/{total_batches}]"
                    )

            for m, vec in zip(to_embed, new_vecs):
                existing_map[m.msg_id] = vec

        # Keep vectors ordered by msg_id for all messages currently in DB
        with self._get_conn() as conn:
            db_ids = [int(r[0]) for r in conn.execute("SELECT msg_id FROM messages ORDER BY msg_id ASC").fetchall()]

        final_ids: List[int] = []
        final_vecs: List[np.ndarray] = []
        for mid in db_ids:
            if mid in existing_map:
                final_ids.append(mid)
                final_vecs.append(existing_map[mid])

        if final_ids:
            self._vec_msg_ids = np.array(final_ids, dtype=np.int64)
            self._vec_matrix = np.vstack(final_vecs).astype(np.float32)
            np.savez_compressed(
                str(self.vectors_path),
                msg_ids=self._vec_msg_ids,
                embeddings=self._vec_matrix,
            )

    @staticmethod
    def _build_fts_query(query: str) -> str:
        """Extracts meaningful words (>= 2 chars) and builds an FTS5 OR query with prefix matching."""
        tokens = re.findall(r"[\w\d]{2,}", query.lower())
        stop_words = {
            "как", "что", "где", "когда", "почему", "зачем", "какой", "какая", "какие",
            "кто", "чем", "про", "для", "или", "это", "все", "еще", "уже", "был", "была",
            "были", "есть", "нет", "при", "над", "под", "без", "через", "после", "между",
        }
        filtered = [t for t in tokens if t not in stop_words]
        if not filtered:
            filtered = tokens
        if not filtered:
            return ""
        return " OR ".join(f'"{t}"*' for t in filtered[:15])

    def search_bm25(self, query: str, top_k: int = 20) -> List[Tuple[int, float]]:
        """Full-text BM25 search via SQLite FTS5. Returns list of (msg_id, score)."""
        fts_query = self._build_fts_query(query)
        if not fts_query:
            return []
        try:
            with self._get_conn() as conn:
                rows = conn.execute(
                    """
                    SELECT rowid as msg_id, -bm25(messages_fts) as score
                    FROM messages_fts
                    WHERE messages_fts MATCH ?
                    ORDER BY bm25(messages_fts) ASC
                    LIMIT ?
                    """,
                    (fts_query, top_k),
                ).fetchall()
                return [(int(r["msg_id"]), float(r["score"])) for r in rows]
        except Exception as e:
            logger.debug(f"FTS5 query warning ({fts_query}): {e}")
            return []

    def search_vector(self, query: str, top_k: int = 20) -> List[Tuple[int, float]]:
        """Dense semantic search via local embeddings + NumPy cosine similarity."""
        if self._vec_matrix is None or self._vec_msg_ids is None or len(self._vec_msg_ids) == 0:
            return []
        embedder = self._get_embedder()
        q_emb = list(embedder.embed([query]))[0].astype(np.float32)
        norm = np.linalg.norm(q_emb)
        if norm > 0:
            q_emb = q_emb / norm

        scores = np.dot(self._vec_matrix, q_emb)
        k = min(top_k, len(scores))
        if k <= 0:
            return []
        top_indices = np.argpartition(scores, -k)[-k:]
        top_indices = top_indices[np.argsort(scores[top_indices])[::-1]]
        return [(int(self._vec_msg_ids[idx]), float(scores[idx])) for idx in top_indices]

    def hybrid_search(self, query: str, top_k: int = 12, rrf_k: int = 60) -> List[Tuple[int, float]]:
        """
        Combines BM25 keyword search and Dense Vector search via Reciprocal Rank Fusion (RRF).
        Returns list of (msg_id, rrf_score) sorted by highest relevance.
        """
        bm25_hits = self.search_bm25(query, top_k=top_k * 2)
        vec_hits = self.search_vector(query, top_k=top_k * 2)

        rrf_scores: Dict[int, float] = {}
        for rank, (msg_id, _) in enumerate(bm25_hits, start=1):
            rrf_scores[msg_id] = rrf_scores.get(msg_id, 0.0) + 1.0 / (rrf_k + rank)

        for rank, (msg_id, _) in enumerate(vec_hits, start=1):
            # Slightly boost semantic match weight while preserving exact keyword matches
            rrf_scores[msg_id] = rrf_scores.get(msg_id, 0.0) + 1.15 / (rrf_k + rank)

        sorted_results = sorted(rrf_scores.items(), key=lambda item: item[1], reverse=True)
        return sorted_results[:top_k]
