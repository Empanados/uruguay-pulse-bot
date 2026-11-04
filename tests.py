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
