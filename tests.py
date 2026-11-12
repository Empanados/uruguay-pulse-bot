import csv
from datetime import datetime
import io
from pathlib import Path
import tempfile
from unittest import TestCase
import zipfile

from src.data_classes import TelegaMessage
from src.hybrid_store import HybridStore
from src.rag_integration import RaguDuDu
from src.read_csv_dump import telega_csv_parse_essential
from src.read_telega_dump import telega_dump_parse_essential
from src.telegram_messages_index import TelegaMessageIndex


class TestTelega(TestCase):
    """Unit tests adapted from DmitriiK/telegram_rag_search/tests.py + HybridStore tests."""

    def test_add_to_index(self):
        msgs = [
            TelegaMessage(msg_id=1, reply_to_msg_id=None, msg_date=datetime(2020, 1, 1), msg_text="text 1", user_name="xx", user_id="ss"),
            TelegaMessage(msg_id=2, reply_to_msg_id=1, msg_date=datetime(2020, 1, 2), msg_text="text 1", user_name="xx", user_id="ss"),
            TelegaMessage(msg_id=3, reply_to_msg_id=1, msg_date=datetime(2020, 1, 2), msg_text="text 1", user_name="xx", user_id="ss"),
            TelegaMessage(msg_id=2, reply_to_msg_id=1, msg_date=datetime(2020, 1, 2), msg_text="text new", user_name="xx", user_id="ss"),
        ]
        mi = TelegaMessageIndex()
        for msg in msgs:
            mi.add_item(msg)
        self.assertEqual(len(mi.msdg_ids), 3)

    def test_parent_child_chain(self):
        msgs = [
            TelegaMessage(msg_id=1, reply_to_msg_id=None, msg_date=datetime(2020, 1, 1), msg_text="text 1", user_name="xx", user_id="ss"),
            TelegaMessage(msg_id=2, reply_to_msg_id=None, msg_date=datetime(2020, 1, 2), msg_text="text 1", user_name="xx", user_id="ss"),
            TelegaMessage(msg_id=3, reply_to_msg_id=2, msg_date=datetime(2020, 1, 2), msg_text="text 1", user_name="xx", user_id="ss"),
            TelegaMessage(msg_id=4, reply_to_msg_id=2, msg_date=datetime(2020, 1, 2), msg_text="text new", user_name="xx", user_id="ss"),
            TelegaMessage(msg_id=5, reply_to_msg_id=4, msg_date=datetime(2020, 1, 2), msg_text="text new", user_name="xx", user_id="ss"),
            TelegaMessage(msg_id=6, reply_to_msg_id=None, msg_date=datetime(2020, 1, 2), msg_text="text new", user_name="xx", user_id="ss"),
            TelegaMessage(msg_id=7, reply_to_msg_id=4, msg_date=datetime(2020, 1, 2), msg_text="text new", user_name="xx", user_id="ss"),
        ]
        mi = TelegaMessageIndex()
        for msg in msgs:
            mi.add_item(msg)

        chain = mi.get_children_messages(2)
        self.assertEqual([x.msg_id for x in chain], [3, 4, 5, 7])

        chain = mi.get_parent_messages(5)
        self.assertEqual([x.msg_id for x in chain], [4, 2])

        chain = mi.get_messages_tree(4, take_in_direct_relatives=True)
        self.assertEqual([x.msg_id for x in chain], [2, 3, 4, 5, 7])

    def test_consecutive_merging_and_sample_dump(self):
        sample_path = Path(__file__).parent / "data" / "sample_result.json"
        msgs = list(telega_dump_parse_essential(str(sample_path), merge_consecutive=True, show_progress=False))
        self.assertEqual([m.msg_id for m in msgs], [10, 25, 26])
        self.assertEqual(msgs[0].merged_msg_ids, [10, 11])
        self.assertIn("SQLite FTS5", msgs[0].msg_text)
        self.assertEqual(msgs[0].build_post_link(), "https://t.me/c/1987654321/10")

    def test_csv_parsing_and_zip(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            csv_file = Path(tmpdir) / "channel_posts.csv"
            with open(csv_file, "w", encoding="utf-8", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(["message_id", "date", "text", "reply_to", "link"])
                writer.writerow(["101", "2026-04-01 10:00:00", "Первый пост про архитектуру", "", "https://t.me/tech_ch/101"])
                writer.writerow(["102", "2026-04-01 10:01:00", "Продолжение первого поста", "", "https://t.me/tech_ch/102"])
                writer.writerow(["105", "2026-04-01 14:00:00", "Ответный пост", "101", "https://t.me/tech_ch/105"])

            # Test direct CSV parsing
            msgs = list(telega_csv_parse_essential(str(csv_file), merge_consecutive=True, show_progress=False))
            self.assertEqual(len(msgs), 2)  # 101 and 102 merged
            self.assertEqual(msgs[0].msg_id, 101)
            self.assertEqual(msgs[0].merged_msg_ids, [101, 102])
            self.assertEqual(msgs[0].build_post_link(), "https://t.me/tech_ch/101")
            self.assertEqual(msgs[1].reply_to_msg_id, 101)

            # Test ZIP packaging and RaguDuDu ingestion
            zip_path = Path(tmpdir) / "posts.zip"
            with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
                zf.write(csv_file, arcname="channel_posts.csv")

            store = HybridStore(
                db_path=Path(tmpdir) / "test.db",
                vectors_path=Path(tmpdir) / "test.npz",
            )
            rag = RaguDuDu(store=store, auto_load=False)
            stats = rag.ingest_dump_file(str(zip_path), compute_embeddings=False, show_progress=False)
            self.assertEqual(stats["total_posts"], 2)
            self.assertEqual(stats["file_name"], "posts.zip")
            self.assertIsNotNone(stats["file_size"])
            self.assertIsNotNone(stats["indexed_at"])
            hits = store.search_bm25("архитектуру", top_k=5)
            self.assertEqual(hits[0][0], 101)

    def test_store_metadata_and_active_chats(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            store = HybridStore(
                db_path=Path(tmpdir) / "test.db",
                vectors_path=Path(tmpdir) / "test.npz",
            )
            store.set_meta("custom_key", "custom_value")
            self.assertEqual(store.get_meta("custom_key"), "custom_value")
            self.assertIsNone(store.get_meta("non_existent"))

            # Active chats registration
            store.register_active_chat(12345)
            store.register_active_chat(67890)
            chats = store.get_active_chats()
            self.assertIn(12345, chats)
            self.assertIn(67890, chats)

    def test_startup_message_formatting(self):
        from bot import format_file_info_text, format_startup_message

        # Empty store
        empty_stats = {"total_posts": 0, "vectors_count": 0}
        msg_empty = format_startup_message(empty_stats)
        self.assertIn("пуста", msg_empty)
        self.assertIn("отправьте файл", msg_empty.lower())

        # Populated store
        populated_stats = {
            "total_posts": 150,
            "vectors_count": 150,
            "min_date": "2024-01-01",
            "max_date": "2024-12-31",
            "channel_name": "Тестовый Канал",
            "file_name": "channel_export.zip",
            "file_size": "15.4 МБ",
            "indexed_at": "04.11.2026 09:00",
        }
        msg_pop = format_startup_message(populated_stats)
        self.assertIn("channel_export.zip", msg_pop)
        self.assertIn("15.4 МБ", msg_pop)
        self.assertIn("Тестовый Канал", msg_pop)
        self.assertIn("База готова к работе", msg_pop)

    def test_keyboards_and_reindex_prompt(self):
        from bot import format_reindex_prompt, get_dialog_keyboard, get_main_menu_keyboard, get_reindex_keyboard

        kb_main = get_main_menu_keyboard()
        button_callbacks = [btn.callback_data for row in kb_main.inline_keyboard for btn in row]
        self.assertIn("cmd_stats", button_callbacks)
        self.assertIn("reset_dialog", button_callbacks)
        self.assertIn("cmd_reindex", button_callbacks)

        kb_dialog = get_dialog_keyboard()
        dialog_callbacks = [btn.callback_data for row in kb_dialog.inline_keyboard for btn in row]
        self.assertIn("reset_dialog", dialog_callbacks)
        self.assertIn("cmd_stats", dialog_callbacks)
        self.assertIn("cmd_reindex", dialog_callbacks)

        prompt = format_reindex_prompt({"total_posts": 500, "file_name": "dump.zip", "channel_name": "Test"})
        self.assertIn("dump.zip", prompt)
        self.assertIn("500", prompt)
        self.assertIn("не сбрасываются", prompt)

    def test_safe_reindex_does_not_clear_on_failure(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            store = HybridStore(
                db_path=Path(tmpdir) / "test.db",
                vectors_path=Path(tmpdir) / "test.npz",
            )
            rag = RaguDuDu(store=store, auto_load=False)

            # 1. Ingest initial valid file
            valid_file = Path(tmpdir) / "valid.csv"
            with open(valid_file, "w", encoding="utf-8", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(["message_id", "date", "text"])
                writer.writerow(["1", "2026-01-01 12:00:00", "Старый рабочий пост"])
            rag.ingest_dump_file(str(valid_file), compute_embeddings=False, show_progress=False, clear_existing=True)
            self.assertEqual(store.get_stats()["total_posts"], 1)

            # 2. Attempt to ingest a broken zip (no valid json/csv inside) with clear_existing=True
            broken_zip = Path(tmpdir) / "broken.zip"
            with zipfile.ZipFile(broken_zip, "w") as zf:
                zf.writestr("something_else.txt", "not a dump")

            with self.assertRaises(Exception):
                rag.ingest_dump_file(str(broken_zip), compute_embeddings=False, show_progress=False, clear_existing=True)

            # 3. Verify that old posts are STILL intact!
            self.assertEqual(store.get_stats()["total_posts"], 1)
            msgs = store.load_all_messages()
            self.assertEqual(len(msgs), 1)
            self.assertEqual(msgs[0].msg_text, "Старый рабочий пост")

    def test_sqlite_topic_retrieval_and_low_ram_autoload(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            store = HybridStore(
                db_path=Path(tmpdir) / "test.db",
                vectors_path=Path(tmpdir) / "test.npz",
            )
            msgs = [
                TelegaMessage(
                    msg_id=10,
                    reply_to_msg_id=None,
                    msg_date=datetime(2026, 1, 1, 10, 0),
                    msg_text="Корневой пост про архитектуру",
                    merged_msg_ids=[10, 11],
                ),
                TelegaMessage(
                    msg_id=12,
                    reply_to_msg_id=None,
                    msg_date=datetime(2026, 1, 1, 10, 30),
                    msg_text="Соседний пост по времени",
                    merged_msg_ids=[12],
                ),
                TelegaMessage(
                    msg_id=15,
                    reply_to_msg_id=11,  # points to merged sub_id 11 -> canonical 10
                    msg_date=datetime(2026, 1, 2, 12, 0),
                    msg_text="Ответ на склеенный пост",
                    merged_msg_ids=[15],
                ),
                TelegaMessage(
                    msg_id=20,
                    reply_to_msg_id=None,
                    msg_date=datetime(2026, 1, 10, 12, 0),
                    msg_text="Далекий несвязанный пост",
                    merged_msg_ids=[20],
                ),
            ]
            store.index_messages(msgs, compute_embeddings=False, show_progress=False)

            rag = RaguDuDu(store=store, auto_load=True)
            # Low-RAM mode: messages should NOT be preloaded into TelegaMessageIndex
            self.assertEqual(len(rag.telegram_index.msdg_ids), 0)

            topic = store.get_potential_topic(15, max_depth_down=2, max_steps_up=2)
            topic_ids = [m.msg_id for m in topic]
            self.assertEqual(topic_ids, [10, 12, 15])
            family_map = {m.msg_id: m.is_in_family for m in topic}
            self.assertTrue(family_map[10])
            self.assertTrue(family_map[15])
            self.assertFalse(family_map[12])

            ctx = rag.retrieve_context_messages("склеенный", top_k=3, expand_tree=True)
            self.assertEqual([m.msg_id for m in ctx], [10, 12, 15])

    def test_float16_mmap_migration_and_vector_search(self):
        import numpy as np

        with tempfile.TemporaryDirectory() as tmpdir:
            npz_path = Path(tmpdir) / "embeddings.npz"
            ids = np.array([1, 2, 3], dtype=np.int64)
            vecs = np.array(
                [
                    [1.0, 0.0, 0.0, 0.0],
                    [0.0, 1.0, 0.0, 0.0],
                    [0.7071, 0.7071, 0.0, 0.0],
                ],
                dtype=np.float32,
            )
            np.savez_compressed(str(npz_path), msg_ids=ids, embeddings=vecs)

            store = HybridStore(
                db_path=Path(tmpdir) / "test.db",
                vectors_path=npz_path,
            )
            self.assertIsNotNone(store._vec_matrix)
            self.assertEqual(store._vec_matrix.dtype, np.float16)
            self.assertIsInstance(store._vec_matrix, np.memmap)
            self.assertTrue(store._vec_ids_mmap_path.exists())
            self.assertTrue(store._vec_mmap_path.exists())

            class DummyEmbedder:
                def embed(self, texts):
                    yield np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32)

            store._embedder = DummyEmbedder()
            hits = store.search_vector("query", top_k=2)
            self.assertEqual([h[0] for h in hits], [1, 3])
            self.assertGreater(hits[0][1], hits[1][1])

            store.clear()
            self.assertFalse(npz_path.exists())
            self.assertFalse(store._vec_ids_mmap_path.exists())
            self.assertFalse(store._vec_mmap_path.exists())

    def test_embedder_idle_unload(self):
        import time
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as tmpdir:
            store = HybridStore(
                db_path=Path(tmpdir) / "test.db",
                vectors_path=Path(tmpdir) / "test.npz",
            )
            store._embedder = object()
            store._embedder_last_used = time.monotonic()

            with patch("src.config.EMBEDDER_IDLE_TTL_SECONDS", 60):
                self.assertFalse(store.unload_embedder())
                self.assertIsNotNone(store._embedder)

                store._embedder_last_used = time.monotonic() - 120
                self.assertTrue(store.unload_embedder())
                self.assertIsNone(store._embedder)

    def test_resolve_webhook_url(self):
        import os
        from unittest.mock import patch
        import bot as bot_mod

        with patch("src.config.BOT_MODE", ""), patch("src.config.WEBHOOK_URL", ""):
            self.assertIsNone(bot_mod.resolve_webhook_url())

        with patch("src.config.BOT_MODE", "webhook"), patch("src.config.WEBHOOK_URL", ""), patch.dict(
            os.environ, {"RAILWAY_PUBLIC_DOMAIN": "tg-sum-bot-prod.up.railway.app"}
        ):
            self.assertEqual(bot_mod.resolve_webhook_url(), "https://tg-sum-bot-prod.up.railway.app")

        with patch("src.config.BOT_MODE", "polling"), patch("src.config.WEBHOOK_URL", "https://example.com"):
            self.assertIsNone(bot_mod.resolve_webhook_url())
