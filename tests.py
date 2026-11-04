from datetime import datetime
from pathlib import Path
import tempfile
from unittest import TestCase

from src.data_classes import TelegaMessage
from src.hybrid_store import HybridStore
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
        # Messages 10 and 11 are 1.5 minutes apart -> merged into msg #10
        # Messages 25 and 26 are >3 hours apart -> remain separate, 26 replies to 25
        self.assertEqual([m.msg_id for m in msgs], [10, 25, 26])
        self.assertEqual(msgs[0].merged_msg_ids, [10, 11])
        self.assertIn("SQLite FTS5", msgs[0].msg_text)
        self.assertEqual(msgs[0].build_post_link(), "https://t.me/c/1987654321/10")

    def test_hybrid_store_bm25_and_reply_tree(self):
        sample_path = Path(__file__).parent / "data" / "sample_result.json"
        msgs = list(telega_dump_parse_essential(str(sample_path), merge_consecutive=True, show_progress=False))

        with tempfile.TemporaryDirectory() as tmpdir:
            store = HybridStore(
                db_path=Path(tmpdir) / "test.db",
                vectors_path=Path(tmpdir) / "test.npz",
            )
            store.index_messages(msgs, compute_embeddings=False, show_progress=False)
            hits = store.search_bm25("Клеппмана", top_k=5)
            self.assertTrue(len(hits) >= 1)
            self.assertEqual(hits[0][0], 26)
