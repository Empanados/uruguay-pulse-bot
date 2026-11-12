from contextlib import contextmanager
import ctypes
import gc
import json
import logging
import re
import sqlite3
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Optional, Set, Tuple

import numpy as np
from tqdm import tqdm

import src.config as cfg
from src.data_classes import TelegaMessage

logger = logging.getLogger(__name__)


def _trim_os_memory() -> None:
    """Ask glibc on Linux to return freed heap arenas back to the OS."""
    try:
        libc = ctypes.CDLL("libc.so.6")
        libc.malloc_trim(0)
    except Exception:
        pass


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
        self._vec_ids_mmap_path = self.vectors_path.with_suffix(".ids.npy")
        self._vec_mmap_path = self.vectors_path.with_suffix(".vecs.npy")
        self.embedding_model_name = embedding_model_name
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self._embedder = None
        self._embedder_lock = threading.Lock()
        self._embedder_last_used: float = 0.0
        self._vec_msg_ids: Optional[np.ndarray] = None
        self._vec_matrix: Optional[np.ndarray] = None

        self._init_db()
        self._ensure_merged_map_backfilled()
        self._load_vectors_if_exist()

    @contextmanager
    def _get_conn(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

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

                CREATE INDEX IF NOT EXISTS idx_messages_reply_to ON messages(reply_to_msg_id);
                CREATE INDEX IF NOT EXISTS idx_messages_date ON messages(msg_date);

                CREATE TABLE IF NOT EXISTS merged_msg_map (
                    sub_id INTEGER PRIMARY KEY,
                    msg_id INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_merged_msg_map_msg_id ON merged_msg_map(msg_id);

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

    def _ensure_merged_map_backfilled(self) -> None:
        """One-time streaming migration for existing DBs that predate merged_msg_map."""
        with self._get_conn() as conn:
            has_map = conn.execute("SELECT 1 FROM merged_msg_map LIMIT 1").fetchone()
            if has_map:
                return
            has_msgs = conn.execute("SELECT 1 FROM messages LIMIT 1").fetchone()
            if not has_msgs:
                return

            cursor = conn.execute("SELECT msg_id, merged_msg_ids FROM messages")
            while True:
                rows = cursor.fetchmany(1000)
                if not rows:
                    break
                pairs: List[Tuple[int, int]] = []
                for r in rows:
                    mid = int(r["msg_id"])
                    merged = json.loads(r["merged_msg_ids"]) if r["merged_msg_ids"] else [mid]
                    pairs.append((mid, mid))
                    for sub_id in merged:
                        pairs.append((int(sub_id), mid))
                conn.executemany(
                    "INSERT OR REPLACE INTO merged_msg_map (sub_id, msg_id) VALUES (?, ?)",
                    pairs,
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
            conn.execute("DELETE FROM merged_msg_map")
            if not keep_meta:
                conn.execute("DELETE FROM meta")
        self._vec_msg_ids = None
        self._vec_matrix = None
        gc.collect()
        for path in (self.vectors_path, self._vec_ids_mmap_path, self._vec_mmap_path):
            if path.exists():
                try:
                    path.unlink()
                except Exception as e:
                    logger.warning(f"Не удалось удалить файл векторов {path}: {e}")

    def _get_embedder(self):
        with self._embedder_lock:
            if self._embedder is None:
                from fastembed import TextEmbedding

                logger.info(f"Загрузка локальной модели эмбеддингов: {self.embedding_model_name} ...")
                self._embedder = TextEmbedding(model_name=self.embedding_model_name)
            self._embedder_last_used = time.monotonic()
            return self._embedder

    def unload_embedder(self, force: bool = False) -> bool:
        """Unloads the local ONNX embedding model from RAM if idle past EMBEDDER_IDLE_TTL_SECONDS."""
        with self._embedder_lock:
            if self._embedder is None:
                return False
            ttl = cfg.EMBEDDER_IDLE_TTL_SECONDS
            if not force:
                if ttl <= 0:
                    return False
                if time.monotonic() - self._embedder_last_used < ttl:
                    return False
            self._embedder = None
        gc.collect()
        _trim_os_memory()
        logger.info("Локальная модель эмбеддингов выгружена из памяти (idle cleanup).")
        return True

    def _open_mmap_vectors(self) -> None:
        self._vec_msg_ids = np.load(str(self._vec_ids_mmap_path), mmap_mode="r")
        self._vec_matrix = np.load(str(self._vec_mmap_path), mmap_mode="r")

    def _save_vectors(self, ids_arr: np.ndarray, vecs_arr: np.ndarray) -> None:
        vecs_f16 = vecs_arr.astype(np.float16, copy=False)
        self._vec_msg_ids = None
        self._vec_matrix = None
        gc.collect()

        np.savez_compressed(
            str(self.vectors_path),
            msg_ids=ids_arr,
            embeddings=vecs_f16,
        )
        np.save(str(self._vec_ids_mmap_path), ids_arr)
        np.save(str(self._vec_mmap_path), vecs_f16)
        del vecs_f16
        self._open_mmap_vectors()
        _trim_os_memory()

    def _load_vectors_if_exist(self):
        try:
            mmap_ready = self._vec_ids_mmap_path.exists() and self._vec_mmap_path.exists()
            npz_newer = (
                mmap_ready
                and self.vectors_path.exists()
                and self.vectors_path.stat().st_mtime > self._vec_mmap_path.stat().st_mtime
            )
            if mmap_ready and not npz_newer:
                self._open_mmap_vectors()
                return

            if self.vectors_path.exists():
                with np.load(str(self.vectors_path)) as data:
                    ids_arr = np.asarray(data["msg_ids"], dtype=np.int64)
                    vecs_f16 = np.asarray(data["embeddings"], dtype=np.float16)
                np.save(str(self._vec_ids_mmap_path), ids_arr)
                np.save(str(self._vec_mmap_path), vecs_f16)
                del ids_arr, vecs_f16
                gc.collect()
                self._open_mmap_vectors()
                _trim_os_memory()
        except Exception as e:
            logger.warning(f"Не удалось загрузить кэш векторов {self.vectors_path}: {e}")
            self._vec_msg_ids = None
            self._vec_matrix = None

    @staticmethod
    def _row_to_message(r: sqlite3.Row, is_in_family: bool = False) -> TelegaMessage:
        merged_ids = json.loads(r["merged_msg_ids"]) if r["merged_msg_ids"] else [int(r["msg_id"])]
        return TelegaMessage(
            msg_id=int(r["msg_id"]),
            msg_date=datetime.fromisoformat(r["msg_date"]),
            user_id=r["user_id"],
            user_name=r["user_name"],
            chat_id=r["chat_id"],
            channel_username=r["channel_username"] or cfg.channel_username or None,
            reply_to_msg_id=r["reply_to_msg_id"],
            msg_text=r["msg_text"],
            is_in_family=is_in_family,
            merged_msg_ids=merged_ids,
        )

    def load_all_messages(self) -> List[TelegaMessage]:
        """Loads all indexed messages from SQLite (for CLI/tests)."""
        msgs: List[TelegaMessage] = []
        with self._get_conn() as conn:
            rows = conn.execute("SELECT * FROM messages ORDER BY msg_id ASC").fetchall()
            for r in rows:
                msgs.append(self._row_to_message(r))
        return msgs

    @staticmethod
    def _resolve_id_conn(conn: sqlite3.Connection, msg_id: Optional[int]) -> Optional[int]:
        if msg_id is None:
            return None
        row = conn.execute(
            "SELECT msg_id FROM merged_msg_map WHERE sub_id = ?",
            (int(msg_id),),
        ).fetchone()
        return int(row["msg_id"]) if row else int(msg_id)

    def get_messages_by_ids(
        self,
        msg_ids: Iterable[int],
        is_in_family: bool = False,
    ) -> List[TelegaMessage]:
        """Fetches only the requested messages from SQLite, resolving merged sub-IDs."""
        raw_ids = [int(mid) for mid in msg_ids]
        if not raw_ids:
            return []
        with self._get_conn() as conn:
            resolved_ids = [self._resolve_id_conn(conn, mid) for mid in raw_ids]
            unique_ids = list(dict.fromkeys(mid for mid in resolved_ids if mid is not None))
            if not unique_ids:
                return []
            placeholders = ",".join("?" for _ in unique_ids)
            rows = conn.execute(
                f"SELECT * FROM messages WHERE msg_id IN ({placeholders})",
                unique_ids,
            ).fetchall()
            by_id = {int(r["msg_id"]): self._row_to_message(r, is_in_family=is_in_family) for r in rows}
            return [by_id[mid] for mid in unique_ids if mid in by_id]

    def get_potential_topic(
        self,
        msg_id: int,
        max_depth_down: int = 2,
        max_steps_up: int = 2,
        take_in_direct_relatives: bool = False,
    ) -> List[TelegaMessage]:
        """
        Queries SQLite directly for the reply_to tree + temporal neighbor candidates
        around msg_id, avoiding keeping all channel messages in RAM.
        """
        with self._get_conn() as conn:
            canonical_id = self._resolve_id_conn(conn, msg_id)
            if canonical_id is None:
                return []
            root_row = conn.execute(
                "SELECT * FROM messages WHERE msg_id = ?",
                (canonical_id,),
            ).fetchone()
            if not root_row:
                return []

            root_msg = self._row_to_message(root_row, is_in_family=True)

            # 1. Ancestors (walk up reply_to_msg_id)
            ancestors: List[TelegaMessage] = []
            visited_up: Set[int] = {root_msg.msg_id}
            curr_reply = self._resolve_id_conn(conn, root_msg.reply_to_msg_id)
            steps = 0
            while curr_reply is not None and steps < max_steps_up:
                steps += 1
                if curr_reply in visited_up:
                    break
                visited_up.add(curr_reply)
                p_row = conn.execute(
                    "SELECT * FROM messages WHERE msg_id = ?",
                    (curr_reply,),
                ).fetchone()
                if not p_row:
                    break
                p_msg = self._row_to_message(p_row, is_in_family=True)
                ancestors.append(p_msg)
                curr_reply = self._resolve_id_conn(conn, p_msg.reply_to_msg_id)
            ancestors.reverse()

            # 2. Descendants (DFS matching TelegaMessageIndex.get_children_messages)
            def fetch_descendants(start_id: int, depth_limit: Optional[int]) -> List[TelegaMessage]:
                desc: List[TelegaMessage] = []
                visited_down: Set[int] = set()

                def dfs(parent_id: int, tree_depth: int = 0) -> None:
                    child_rows = conn.execute(
                        """
                        SELECT * FROM messages
                        WHERE reply_to_msg_id = ?
                           OR reply_to_msg_id IN (SELECT sub_id FROM merged_msg_map WHERE msg_id = ?)
                        ORDER BY msg_id ASC
                        """,
                        (parent_id, parent_id),
                    ).fetchall()
                    for c_row in child_rows:
                        cid = int(c_row["msg_id"])
                        if cid in visited_down:
                            continue
                        visited_down.add(cid)
                        desc.append(self._row_to_message(c_row, is_in_family=True))
                        if depth_limit is None or tree_depth + 1 <= depth_limit:
                            dfs(cid, tree_depth + 1)

                dfs(start_id)
                return desc

            descendants = fetch_descendants(root_msg.msg_id, max_depth_down)

            seen_ids: Set[int] = set()
            family: List[TelegaMessage] = []
            for item in ancestors + [root_msg] + descendants:
                if item.msg_id not in seen_ids:
                    seen_ids.add(item.msg_id)
                    family.append(item)

            if take_in_direct_relatives:
                for anc in ancestors:
                    for rel in fetch_descendants(anc.msg_id, None):
                        if rel.msg_id not in seen_ids:
                            seen_ids.add(rel.msg_id)
                            family.append(rel)

            family.sort(key=lambda x: x.msg_id)

            # 3. Temporal neighbor candidates around family posts
            nm_td = cfg.near_messages_time_delta
            nm_nm = cfg.near_messages_number_of_messages_delta
            candidates: List[TelegaMessage] = []
            candidate_ids: Set[int] = set()

            if nm_nm > 0:
                for m in family:
                    dt_min, dt_max = m.msg_date - nm_td, m.msg_date + nm_td
                    prev_rows = conn.execute(
                        "SELECT * FROM messages WHERE msg_id < ? ORDER BY msg_id DESC LIMIT ?",
                        (m.msg_id, nm_nm),
                    ).fetchall()
                    next_rows = conn.execute(
                        "SELECT * FROM messages WHERE msg_id > ? ORDER BY msg_id ASC LIMIT ?",
                        (m.msg_id, nm_nm),
                    ).fetchall()
                    for cand_row in prev_rows + next_rows:
                        cid = int(cand_row["msg_id"])
                        if cid in seen_ids or cid in candidate_ids:
                            continue
                        cand_msg = self._row_to_message(cand_row, is_in_family=False)
                        if dt_min <= cand_msg.msg_date <= dt_max:
                            candidates.append(cand_msg)
                            candidate_ids.add(cid)

            combined = family + candidates
            combined.sort(key=lambda x: (x.msg_date, x.msg_id))
            return combined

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

        merged_pairs: List[Tuple[int, int]] = []
        for m in msg_list:
            merged_pairs.append((m.msg_id, m.msg_id))
            for sub_id in m.merged_msg_ids:
                merged_pairs.append((int(sub_id), m.msg_id))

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
            conn.executemany(
                "INSERT OR REPLACE INTO merged_msg_map (sub_id, msg_id) VALUES (?, ?)",
                merged_pairs,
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
                existing_map[int(mid)] = np.array(vec, dtype=np.float16)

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
                    new_vecs.append((emb / norm if norm > 0 else emb).astype(np.float16))

                if b_idx % 10 == 0 or b_idx == total_batches:
                    logger.info(
                        f"Векторизация постов: {len(new_vecs)}/{len(texts)} "
                        f"({(len(new_vecs)/len(texts))*100:.1f}%) [батч {b_idx}/{total_batches}]"
                    )

            with self._embedder_lock:
                self._embedder_last_used = time.monotonic()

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
            ids_arr = np.array(final_ids, dtype=np.int64)
            vecs_arr = np.vstack(final_vecs).astype(np.float16)
            existing_map.clear()
            del final_ids, final_vecs
            self._save_vectors(ids_arr, vecs_arr)
            del ids_arr, vecs_arr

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
        """Dense semantic search via local embeddings + chunked float16 mmap cosine similarity."""
        if self._vec_matrix is None or self._vec_msg_ids is None or len(self._vec_msg_ids) == 0:
            return []
        embedder = self._get_embedder()
        q_emb = list(embedder.embed([query]))[0].astype(np.float32)
        with self._embedder_lock:
            self._embedder_last_used = time.monotonic()
        norm = np.linalg.norm(q_emb)
        if norm > 0:
            q_emb = q_emb / norm

        n = len(self._vec_matrix)
        scores = np.empty(n, dtype=np.float32)
        chunk_size = 8192
        for start in range(0, n, chunk_size):
            end = min(start + chunk_size, n)
            scores[start:end] = self._vec_matrix[start:end].astype(np.float32) @ q_emb

        k = min(top_k, n)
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
