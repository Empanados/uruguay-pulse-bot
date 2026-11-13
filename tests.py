import asyncio
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import bot
from src.chat_downloader import (
    extract_text_entities,
    normalize_username,
    parse_chats_config,
    serialize_message,
    sync_single_chat,
)
from src.chat_store import ChatListStore, clean_chat_reference
from src.config import BotConfig
from src.notebook_export import export_notebooklm_markdown, render_entities_markdown
from src.telethon_auth import TelethonManager, TelethonNotAuthorizedError


class MessageEntityTextUrl:
    def __init__(self, offset: int, length: int, url: str) -> None:
        self.offset = offset
        self.length = length
        self.url = url


class Channel:
    def __init__(self, id: int, username: str, title: str, broadcast: bool = False, megagroup: bool = True) -> None:
        self.id = id
        self.username = username
        self.title = title
        self.broadcast = broadcast
        self.megagroup = megagroup


class FakeTelethonMessage:
    def __init__(
        self,
        msg_id: int,
        text: str,
        unix_ts: int,
        entities=None,
        sender=None,
        post_author=None,
        reply_to_msg_id=None,
        action=None,
        media=None,
    ) -> None:
        from datetime import datetime, timezone

        self.id = msg_id
        self.raw_text = text
        self.message = text
        self.date = datetime.fromtimestamp(unix_ts, tz=timezone.utc)
        self.entities = entities or []
        self.sender = sender
        self.sender_id = getattr(sender, "id", None) if sender else None
        self.post_author = post_author
        self.reply_to_msg_id = reply_to_msg_id
        self.reply_to = SimpleNamespace(reply_to_msg_id=reply_to_msg_id) if reply_to_msg_id is not None else None
        self.action = action
        self.media = media


class FakeTelethonClient:
    def __init__(self, entity, messages):
        self.entity = entity
        self.messages = list(messages)
        self.download_media_called = False
        self.iter_calls = []

    async def get_entity(self, username: str):
        return self.entity

    async def download_media(self, *args, **kwargs):
        self.download_media_called = True
        raise AssertionError("Media download must never be invoked")

    async def iter_messages(self, entity, min_id=0, reverse=True, limit=None):
        self.iter_calls.append({"min_id": min_id, "reverse": reverse, "limit": limit})
        filtered = [m for m in self.messages if m.id > (min_id or 0)]
        filtered.sort(key=lambda m: m.id, reverse=not reverse)
        if limit is not None:
            filtered = filtered[:limit]
        for m in filtered:
            yield m


class FakeAuthSession:
    def __init__(self, token: str = "saved-session-token") -> None:
        self._token = token

    def save(self) -> str:
        return self._token


class FakeQrLogin:
    def __init__(self, url: str = "tg://login?token=fake_qr_token", outcome: str = "ok") -> None:
        self.url = url
        self.outcome = outcome

    async def wait(self, timeout: float = 30.0):
        if self.outcome == "timeout":
            raise asyncio.TimeoutError()
        if self.outcome == "2fa":
            from telethon.errors import SessionPasswordNeededError

            raise SessionPasswordNeededError(request=None)
        return True


class FakeAuthClient:
    def __init__(self, session_str: str = "", qr_outcome: str = "ok", need_2fa: bool = True) -> None:
        self.session = FakeAuthSession(session_str or "newly-generated-session")
        self.qr_outcome = qr_outcome
        self.need_2fa = need_2fa
        self.connected = False
        self.authorized = bool(session_str)
        self.signed_in_password = None
        self.logged_out = False

    async def connect(self) -> None:
        self.connected = True

    async def disconnect(self) -> None:
        self.connected = False

    async def is_user_authorized(self) -> bool:
        return self.authorized

    async def get_me(self):
        return SimpleNamespace(id=777, username="tester", first_name="Test", last_name="User", phone="59899111222")

    async def send_code_request(self, phone: str):
        from telethon.tl import types

        return SimpleNamespace(phone_code_hash="hash_abc_123", type=types.auth.SentCodeTypeApp(length=5))

    async def sign_in(self, phone=None, code=None, phone_code_hash=None, password=None):
        if password is not None:
            self.signed_in_password = password
            self.authorized = True
            return await self.get_me()
        if str(code) == "00000":
            from telethon.errors import PhoneCodeInvalidError

            raise PhoneCodeInvalidError(request=None)
        if self.need_2fa:
            from telethon.errors import SessionPasswordNeededError

            raise SessionPasswordNeededError(request=None)
        self.authorized = True
        return await self.get_me()

    async def qr_login(self):
        self.authorized = self.qr_outcome == "ok"
        return FakeQrLogin(outcome=self.qr_outcome)

    async def log_out(self):
        self.logged_out = True
        self.authorized = False


class TestChatDownloaderAndStore(unittest.TestCase):
    def test_chat_downloader_config_and_serialization(self):
        self.assertEqual(normalize_username("@durov"), "durov")
        self.assertEqual(normalize_username("https://t.me/s/telegram/123"), "telegram")
        self.assertEqual(normalize_username("uruguays"), "uruguays")
        with self.assertRaises(ValueError):
            normalize_username("invalid-chat!")

        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = Path(tmp) / "chats.txt"
            cfg_path.write_text(
                "# комментарий\n\n@durov\nhttps://t.me/uruguays\ndurov\n",
                encoding="utf-8",
            )
            self.assertEqual(parse_chats_config(cfg_path), ["durov", "uruguays"])

        msg = FakeTelethonMessage(
            msg_id=10,
            text="👋 Привет, ссылка тут!",
            unix_ts=1_700_000_000,
            entities=[MessageEntityTextUrl(offset=11, length=6, url="https://example.com")],
            sender=SimpleNamespace(id=42, first_name="Иван", last_name="Петров", username="ivan"),
            reply_to_msg_id=9,
            media=object(),
        )
        plain, entities = extract_text_entities(msg)
        self.assertEqual(plain, "👋 Привет, ссылка тут!")
        self.assertEqual(
            entities,
            [
                {"type": "plain", "text": "👋 Привет, "},
                {"type": "text_link", "text": "ссылка", "href": "https://example.com"},
                {"type": "plain", "text": " тут!"},
            ],
        )

        record = serialize_message(msg, username="test_chan", chat_title="Test Chan", chat_id=999)
        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual(record["id"], 10)
        self.assertEqual(record["from"], "Иван Петров")
        self.assertEqual(record["reply_to_message_id"], 9)

        service_msg = FakeTelethonMessage(msg_id=11, text="", unix_ts=1_700_000_010, action=object())
        self.assertIsNone(serialize_message(service_msg, "test_chan", "Test Chan", 999))

    def test_incremental_sync_and_progress_callback(self):
        entity = Channel(id=555001, username="uruguays", title="Уругвай Чат", broadcast=False, megagroup=True)
        sender = SimpleNamespace(id=101, first_name="Алиса", last_name="", username="alice")
        msg1 = FakeTelethonMessage(100, "Первое сообщение", 1_700_000_100, sender=sender, media=object())
        msg2 = FakeTelethonMessage(101, "", 1_700_000_150, media=object())
        msg3 = FakeTelethonMessage(102, "Второе сообщение", 1_700_000_200, sender=sender)

        progress_updates = []

        async def on_progress(scanned: int, new_count: int):
            progress_updates.append((scanned, new_count))

        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp)
            client = FakeTelethonClient(entity, [msg1, msg2, msg3])
            res1 = asyncio.run(
                sync_single_chat(
                    client,
                    "uruguays",
                    out_dir,
                    checkpoint_every=2,
                    progress_callback=on_progress,
                )
            )
            self.assertFalse(client.download_media_called)
            self.assertEqual(res1["new_messages"], 2)
            self.assertEqual(res1["total_messages"], 2)
            self.assertEqual(res1["last_message_id"], 102)
            self.assertEqual(res1["type"], "public_supergroup")
            self.assertEqual(progress_updates, [(2, 1)])

            msg4 = FakeTelethonMessage(103, "Новое сообщение после дозагрузки", 1_700_000_300, sender=sender)
            client2 = FakeTelethonClient(entity, [msg1, msg2, msg3, msg4])
            res2 = asyncio.run(sync_single_chat(client2, "uruguays", out_dir))
            self.assertEqual(client2.iter_calls[0]["min_id"], 102)
            self.assertEqual(res2["new_messages"], 1)
            self.assertEqual(res2["total_messages"], 3)
            self.assertEqual(res2["last_message_id"], 103)

    def test_chat_list_store_seed_add_remove(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            seed = tmp_path / "chats.txt"
            seed.write_text("# comment\n@Uruguays\n", encoding="utf-8")
            list_path = tmp_path / "storage" / "chats_list.json"
            archive_dir = tmp_path / "storage" / "chats"

            store = ChatListStore(list_path=list_path, archive_dir=archive_dir, seed_path=seed)
            self.assertEqual(store.get_usernames(), ["uruguays"])

            uname, created = store.add_chat("https://t.me/s/News_Channel/456?single")
            self.assertEqual(uname, "news_channel")
            self.assertTrue(created)

            uname_dup, created_dup = store.add_chat("@NEWS_CHANNEL")
            self.assertEqual(uname_dup, "news_channel")
            self.assertFalse(created_dup)

            with self.assertRaises(ValueError):
                clean_chat_reference("https://t.me/+PrivateInvite123")

            self.assertEqual(store.get_usernames(), ["uruguays", "news_channel"])

            store.update_chat_stats(
                "uruguays",
                {"title": "Уругвай", "type": "public_supergroup", "total_messages": 15, "last_message_id": 99},
            )
            info = store.get_chat("uruguays")
            assert info is not None
            self.assertEqual(info["title"], "Уругвай")
            self.assertEqual(info["total_messages"], 15)

            removed_name, removed = store.remove_chat("@uruguays")
            self.assertEqual(removed_name, "uruguays")
            self.assertTrue(removed)
            self.assertEqual(store.get_usernames(), ["news_channel"])


class TestNotebookExport(unittest.TestCase):
    def test_render_entities_markdown(self):
        msg = {
            "text_entities": [
                {"type": "bold", "text": "Заголовок "},
                {"type": "plain", "text": "смотрите на "},
                {"type": "text_link", "text": "сайте", "href": "https://uruguay.example"},
                {"type": "plain", "text": " команду "},
                {"type": "code", "text": "/start"},
            ]
        }
        rendered = render_entities_markdown(msg)
        self.assertEqual(rendered, "**Заголовок** смотрите на [сайте](https://uruguay.example) команду `/start`")

    def test_export_notebooklm_markdown_single_and_split(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            archive_path = tmp_path / "uruguays.json"
            export_dir = tmp_path / "exports"

            messages = []
            # 6 сообщений из двух разных месяцев для проверки сортировки, группировки и разбиения
            base_ts = 1_700_000_000  # 2023-11
            for i in range(1, 7):
                month_iso = "2023-11-14T10:00:00+00:00" if i <= 3 else "2023-12-01T12:00:00+00:00"
                ts = base_ts + i * 100
                body = " ".join(f"слово{k}" for k in range(35))
                messages.append(
                    {
                        "id": 100 + i,
                        "type": "message",
                        "date": month_iso,
                        "date_unixtime": str(ts),
                        "from": f"Автор {i}",
                        "reply_to_message_id": 100 if i == 2 else None,
                        "text": body,
                        "text_entities": [
                            {"type": "plain", "text": body + " "},
                            {"type": "text_url", "text": "источник", "href": "https://example.org"},
                        ],
                    }
                )

            payload = {
                "id": 42,
                "name": "Уругвай Чат",
                "type": "public_supergroup",
                "username": "uruguays",
                "last_message_id": 106,
                "messages": list(reversed(messages)),
            }
            archive_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")

            # 1) Один файл при стандартном лимите
            res_single = export_notebooklm_markdown(
                archive_path=archive_path,
                export_dir=export_dir,
                max_words_per_file=50_000,
                max_bytes_per_file=5_000_000,
            )
            self.assertEqual(len(res_single.files), 1)
            self.assertEqual(res_single.files[0].name, "uruguays.md")
            content = res_single.files[0].read_text(encoding="utf-8")
            self.assertIn("# Уругвай Чат (@uruguays)", content)
            self.assertIn("## 2023-11", content)
            self.assertIn("## 2023-12", content)
            self.assertIn("Ответ на #100", content)
            self.assertIn("[источник](https://example.org)", content)
            self.assertLess(content.index("### #101"), content.index("### #106"))

            # 2) Разбиение на части при низком лимите слов (старый одиночный файл должен очиститься)
            res_split = export_notebooklm_markdown(
                archive_path=archive_path,
                export_dir=export_dir,
                max_words_per_file=350,
                max_bytes_per_file=5_000_000,
            )
            self.assertGreater(len(res_split.files), 1)
            self.assertFalse((export_dir / "uruguays.md").exists())
            total_parts = len(res_split.files)
            for idx, part_file in enumerate(res_split.files, start=1):
                self.assertEqual(part_file.name, f"uruguays_part{idx}_of_{total_parts}.md")
                part_text = part_file.read_text(encoding="utf-8")
                self.assertIn(f"**Часть:** {idx} из {total_parts}", part_text)


class TestTelethonAuthAndBotHelpers(unittest.TestCase):
    def test_telethon_manager_phone_2fa_and_qr_auth(self):
        with tempfile.TemporaryDirectory() as tmp:
            storage = Path(tmp) / "storage"
            cfg = BotConfig(
                TELEGRAM_BOT_TOKEN="123:ABC",
                TG_API_ID=12345,
                TG_API_HASH="0123456789abcdef0123456789abcdef",
                STORAGE_DIR=storage,
                CHATS_LIST_PATH=storage / "chats_list.json",
                CHATS_ARCHIVE_DIR=storage / "chats",
                EXPORTS_DIR=storage / "exports",
                TELETHON_SESSION_FILE=storage / "telethon_session.txt",
            )

            created_clients = []

            def factory(session_str: str):
                c = FakeAuthClient(session_str=session_str, qr_outcome="ok", need_2fa=True)
                created_clients.append(c)
                return c

            mgr = TelethonManager(cfg, client_factory=factory)
            st0 = asyncio.run(mgr.check_status())
            self.assertTrue(st0.configured_creds)
            self.assertFalse(st0.has_session)

            # Телефон + кнопочный PIN-пад -> неверный код (буфер сбрасывается, сессия живёт) -> верный код -> 2FA -> сохранение сессии
            challenge = asyncio.run(mgr.start_phone_auth(user_id=1, raw_phone="598 99 123-456"))
            self.assertEqual(challenge.phone, "+59899123456")
            self.assertEqual(challenge.code_length, 5)
            self.assertIn("Telegram", challenge.delivery)

            # Набираем 00000 через кнопки и проверяем маскировку UI
            for d in "00009":
                mgr.press_code_digit(1, d)
            entered_len, code_len, _ = mgr.backspace_code_digit(1)
            self.assertEqual((entered_len, code_len), (4, 5))
            entered_len, _, _ = mgr.press_code_digit(1, "0")
            self.assertEqual(entered_len, 5)

            pad_text = bot.build_code_keypad_text(challenge.delivery, entered_len, code_len)
            self.assertIn("● ● ● ● ●", pad_text)
            self.assertNotIn("00000", pad_text)

            from telethon.errors import PhoneCodeInvalidError

            with self.assertRaises(PhoneCodeInvalidError):
                asyncio.run(mgr.submit_entered_phone_code(user_id=1))

            # После неверного кода буфер очищен, но сессия жива для повторного ввода
            entered_len_after, _, _, _ = mgr.get_phone_pad_state(1)
            self.assertEqual(entered_len_after, 0)

            for d in "12345":
                mgr.press_code_digit(1, d)
            outcome, info = asyncio.run(mgr.submit_entered_phone_code(user_id=1))
            self.assertEqual(outcome, "2fa_required")
            self.assertIsNone(info)

            me = asyncio.run(mgr.submit_2fa_password(user_id=1, password="secret_password"))
            self.assertEqual(me["username"], "tester")
            self.assertTrue(cfg.TELETHON_SESSION_FILE.exists())
            self.assertEqual(mgr.get_session_string()[1], "file")

            st1 = asyncio.run(mgr.check_status())
            self.assertTrue(st1.authorized)
            self.assertEqual(st1.username, "tester")

            # Logout
            asyncio.run(mgr.logout())
            self.assertFalse(mgr.has_saved_session())

            # QR flow
            png_bytes, url = asyncio.run(mgr.start_qr_auth(user_id=2))
            self.assertTrue(png_bytes.startswith(b"\x89PNG\r\n\x1a\n"))
            self.assertIn("tg://login", url)
            qr_outcome, qr_me = asyncio.run(mgr.wait_qr_auth(user_id=2, timeout=1.0))
            self.assertEqual(qr_outcome, "ok")
            assert qr_me is not None
            self.assertTrue(cfg.TELETHON_SESSION_FILE.exists())

            # Неавторизованный sync должен падать с понятным TelethonNotAuthorizedError
            mgr.clear_session()
            with self.assertRaises(TelethonNotAuthorizedError):
                asyncio.run(mgr.sync_chat("uruguays"))

    def test_config_and_bot_ui_helpers(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = {
                "TELEGRAM_BOT_TOKEN": "tok",
                "ALLOWED_USER_IDS": "111, 222",
                "ADMIN_USER_ID": "111",
                "STORAGE_DIR": tmp,
                "TG_API_ID": "12345",
                "TG_API_HASH": "0123456789abcdef0123456789abcdef",
                "RAILWAY_PUBLIC_DOMAIN": "example.up.railway.app",
            }
            with patch.dict(os.environ, env, clear=True):
                loaded = BotConfig.from_env(env_file=None)
                self.assertEqual(loaded.ALLOWED_USER_IDS, [111, 222])
                self.assertEqual(loaded.ADMIN_USER_ID, 111)
                self.assertEqual(loaded.TG_API_ID, 12345)
                self.assertEqual(bot.resolve_webhook_url(loaded), "https://example.up.railway.app")
                self.assertTrue(bot.is_user_allowed(111, loaded, chat_type="private"))
                self.assertFalse(bot.is_user_allowed(111, loaded, chat_type="group"))
                self.assertFalse(bot.is_user_allowed(999, loaded, chat_type="private"))

                # Fail-closed: пустой ALLOWED_USER_IDS + пустой ADMIN_USER_ID блокирует всех
                empty_cfg = BotConfig(TELEGRAM_BOT_TOKEN="tok")
                self.assertFalse(bot.is_user_allowed(111, empty_cfg, chat_type="private"))

                # Middleware отклоняет посторонних и групповые чаты до вызова handler
                called = []

                async def dummy_handler(ev, data):
                    called.append(ev)
                    return "ok"

                mw = bot.OwnerAccessMiddleware(cfg_provider=lambda: loaded)
                unauth_msg = SimpleNamespace(
                    from_user=SimpleNamespace(id=999, username="stranger"),
                    chat=SimpleNamespace(id=999, type="private"),
                )
                group_msg = SimpleNamespace(
                    from_user=SimpleNamespace(id=111, username="owner"),
                    chat=SimpleNamespace(id=-1001, type="supergroup"),
                )
                owner_msg = SimpleNamespace(
                    from_user=SimpleNamespace(id=111, username="owner"),
                    chat=SimpleNamespace(id=111, type="private"),
                )
                self.assertIsNone(asyncio.run(mw(dummy_handler, unauth_msg, {})))
                self.assertIsNone(asyncio.run(mw(dummy_handler, group_msg, {})))
                self.assertEqual(asyncio.run(mw(dummy_handler, owner_msg, {})), "ok")
                self.assertEqual(len(called), 1)

                mgr = TelethonManager(loaded)
                chats = [{"username": "uruguays", "title": "Уругвай", "total_messages": 120, "last_sync_at": "2026-11-13"}]
                text = bot.build_main_menu_text(chats, mgr)
                self.assertIn("@uruguays", text)
                self.assertIn("Уругвай", text)

                kb = bot.build_main_menu_keyboard(chats)
                flat_callbacks = [btn.callback_data for row in kb.inline_keyboard for btn in row]
                self.assertIn("dl:uruguays", flat_callbacks)
                self.assertIn("menu:add", flat_callbacks)
                self.assertIn("menu:remove", flat_callbacks)
                self.assertIn("menu:auth", flat_callbacks)

                kp_kb = bot.build_code_keypad_keyboard(3, 5)
                kp_cbs = [btn.callback_data for row in kp_kb.inline_keyboard for btn in row]
                self.assertIn("kp:1", kp_cbs)
                self.assertIn("kp:0", kp_cbs)
                self.assertIn("kp:bksp", kp_cbs)
                self.assertIn("kp:clear", kp_cbs)
                self.assertIn("kp:submit", kp_cbs)
                self.assertIn("auth:resend", kp_cbs)


if __name__ == "__main__":
    unittest.main()
