import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent))

import bot
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
import src.gdrive_client as gdrive_mod
from src.public_web import normalize_site_verification_token, register_public_routes
from src.chat_downloader import (
    extract_text_entities,
    normalize_username,
    parse_chats_config,
    serialize_message,
    sync_single_chat,
)
from src.chat_store import ChatListStore, clean_chat_reference
from src.config import BotConfig
from src.gdrive_client import (
    DRIVE_FOLDER_MIME,
    GDriveApiError,
    GDriveNotAuthorizedError,
    GoogleDriveManager,
    HttpResponse,
    parse_oauth_callback_input,
)
from src.notebook_export import export_notebooklm_markdown, render_entities_markdown
from src.scheduler import (
    ScheduleStore,
    compute_next_run,
    format_every_hours_phrase,
    format_schedule_line,
    get_due_slot,
    parse_interval_hours,
    run_scheduler_tick,
    validate_timezone_name,
)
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
                chats = [
                    {
                        "username": "uruguays",
                        "title": "Уругвай",
                        "chat_type": "public_channel",
                        "total_messages": 120,
                        "last_sync_at": "2026-11-13T15:00:00+00:00",
                    }
                ]
                text = bot.build_main_menu_text(chats, mgr)
                self.assertIn("Последняя общая синхронизация", text)
                self.assertIn("Отслеживаемые публичные источники:</b> 1", text)
                self.assertNotIn("@uruguays", text)

                pub_text, pub_kb = bot.build_chat_list_view(chats, "public")
                self.assertIn("Каналы (1)", pub_text)
                self.assertIn("Чаты (0)", pub_text)
                self.assertIn("@uruguays", pub_text)
                self.assertIn("Уругвай", pub_text)
                pub_cbs = [btn.callback_data for row in pub_kb.inline_keyboard for btn in row]
                self.assertIn("menu:refresh", pub_cbs)

                empty_kb = bot.build_main_menu_keyboard([])
                empty_cbs = [btn.callback_data for row in empty_kb.inline_keyboard for btn in row]
                self.assertNotIn("dl:__all__", empty_cbs)
                self.assertNotIn("menu:download", empty_cbs)

                kb = bot.build_main_menu_keyboard(chats)
                flat_callbacks = [btn.callback_data for row in kb.inline_keyboard for btn in row]
                flat_texts = [btn.text for row in kb.inline_keyboard for btn in row]
                self.assertEqual(
                    [(btn.text, btn.callback_data) for btn in kb.inline_keyboard[0]],
                    [("💬 Чаты (1)", "menu:chats"), ("⚙️ Настройки", "menu:settings")],
                )
                self.assertNotIn("dl:__all__", flat_callbacks)
                self.assertNotIn("dl:uruguays", flat_callbacks)
                self.assertNotIn("menu:download", flat_callbacks)
                self.assertFalse(any("Синхронизировать @uruguays" in t for t in flat_texts))
                self.assertFalse(any("Выбрать чат для синхронизации" in t for t in flat_texts))
                self.assertIn("menu:chats", flat_callbacks)
                self.assertIn("menu:digest", flat_callbacks)
                self.assertIn("menu:settings", flat_callbacks)
                self.assertNotIn("menu:refresh", flat_callbacks)
                self.assertNotIn("menu:add", flat_callbacks)
                self.assertNotIn("menu:add_private", flat_callbacks)
                self.assertNotIn("menu:list:public:0", flat_callbacks)
                self.assertNotIn("menu:list:private:0", flat_callbacks)
                self.assertNotIn("menu:remove", flat_callbacks)
                self.assertNotIn("menu:gdrive", flat_callbacks)
                self.assertNotIn("menu:schedule", flat_callbacks)
                self.assertNotIn("menu:auth", flat_callbacks)

                _, empty_chats_kb = bot.build_chats_menu_view([])
                empty_chats_cbs = [btn.callback_data for row in empty_chats_kb.inline_keyboard for btn in row]
                self.assertNotIn("dl:__all__", empty_chats_cbs)

                chats_text, chats_kb = bot.build_chats_menu_view(chats)
                chats_cbs = [btn.callback_data for row in chats_kb.inline_keyboard for btn in row]
                chats_btns = [(btn.text, btn.callback_data) for row in chats_kb.inline_keyboard for btn in row]
                self.assertIn("Управление чатами", chats_text)
                self.assertIn(("🔄 Синхронизировать все", "dl:__all__"), chats_btns)
                self.assertIn("menu:list:public:0", chats_cbs)
                self.assertNotIn("menu:list:private:0", chats_cbs)
                self.assertIn("menu:add", chats_cbs)
                self.assertNotIn("menu:add_private", chats_cbs)
                self.assertIn("menu:remove", chats_cbs)
                self.assertIn("menu:refresh", chats_cbs)

                settings_gdrive = GoogleDriveManager(loaded)
                settings_sched = ScheduleStore(loaded.SCHEDULE_CONFIG_PATH, loaded.BOT_TIMEZONE)
                settings_text, settings_kb = bot.build_settings_view(mgr, settings_gdrive, settings_sched)
                settings_cbs = [btn.callback_data for row in settings_kb.inline_keyboard for btn in row]
                self.assertIn("Настройки", settings_text)
                self.assertIn("menu:gdrive", settings_cbs)
                self.assertIn("menu:schedule", settings_cbs)
                self.assertIn("menu:auth", settings_cbs)
                self.assertIn("menu:refresh", settings_cbs)

                multi_chats = [
                    {"username": "uruguays", "title": "Уругвай"},
                    {"username": "chan2", "title": "Второй"},
                ]
                multi_kb = bot.build_main_menu_keyboard(multi_chats)
                multi_btns = [(btn.text, btn.callback_data) for row in multi_kb.inline_keyboard for btn in row]
                self.assertNotIn(("🔄 Синхронизировать все", "dl:__all__"), multi_btns)
                self.assertNotIn("dl:uruguays", [cb for _, cb in multi_btns])
                self.assertNotIn("menu:download", [cb for _, cb in multi_btns])

                many_chats = [{"username": f"chat{i}"} for i in range(6)]
                many_kb = bot.build_main_menu_keyboard(many_chats)
                many_cbs = [btn.callback_data for row in many_kb.inline_keyboard for btn in row]
                many_texts = [btn.text for row in many_kb.inline_keyboard for btn in row]
                self.assertNotIn("dl:__all__", many_cbs)
                self.assertNotIn("menu:download", many_cbs)
                self.assertFalse(any("Выбрать чат для синхронизации" in t for t in many_texts))

                single_dl_kb = bot.build_download_keyboard(chats)
                single_dl_btns = [(btn.text, btn.callback_data) for row in single_dl_kb.inline_keyboard for btn in row]
                self.assertEqual(
                    single_dl_btns,
                    [("🔄 Синхронизировать все", "dl:__all__"), ("⬅️ Назад", "menu:refresh")],
                )

                dl_kb = bot.build_download_keyboard(multi_chats)
                dl_btns = [(btn.text, btn.callback_data) for row in dl_kb.inline_keyboard for btn in row]
                self.assertEqual(
                    dl_btns,
                    [("🔄 Синхронизировать все", "dl:__all__"), ("⬅️ Назад", "menu:refresh")],
                )

                kp_kb = bot.build_code_keypad_keyboard(3, 5)
                kp_cbs = [btn.callback_data for row in kp_kb.inline_keyboard for btn in row]
                self.assertIn("kp:1", kp_cbs)
                self.assertIn("kp:0", kp_cbs)
                self.assertIn("kp:bksp", kp_cbs)
                self.assertIn("kp:clear", kp_cbs)
                self.assertIn("kp:submit", kp_cbs)
                self.assertIn("auth:resend", kp_cbs)


class FakeGoogleTransport:
    """In-memory имитация Google OAuth 2.0 + Google Drive API v3 (включая multipart и resumable)."""

    def __init__(self) -> None:
        self.files = {}  # id -> dict metadata (JSON-serializable)
        self.contents = {}  # id -> bytes
        self.docs = {}  # doc_id -> str body text (without mandatory trailing \n)
        self.docs_api_disabled = False
        self.next_id = 1
        self.access_token = "acc_1"
        self.refresh_token = "ref_1"
        self.revoke_invalid_grant = False
        self.fail_next_401 = False
        self.upload_sessions = {}
        self.calls = []

    def _new_id(self) -> str:
        fid = f"id_{self.next_id}"
        self.next_id += 1
        return fid

    @staticmethod
    def _json_resp(status: int, payload, headers=None) -> HttpResponse:
        return HttpResponse(
            status=status,
            headers=headers or {"content-type": "application/json"},
            body=json.dumps(payload).encode("utf-8"),
        )

    @staticmethod
    def _parse_multipart(content_type: str, body: bytes):
        match = re.search(r"boundary=([^\s;]+)", content_type)
        assert match is not None
        boundary = match.group(1).strip('"').encode("ascii")
        parts = body.split(b"--" + boundary)
        meta_part = None
        data_part = b""
        for part in parts:
            if b"\r\n\r\n" not in part:
                continue
            hdrs, payload = part.split(b"\r\n\r\n", 1)
            payload = payload.removesuffix(b"\r\n")
            if b"application/json" in hdrs:
                meta_part = json.loads(payload.decode("utf-8"))
            else:
                data_part = payload
        return meta_part or {}, data_part

    def _require_auth(self, headers):
        if self.fail_next_401:
            self.fail_next_401 = False
            return self._json_resp(401, {"error": {"message": "Invalid Credentials"}})
        auth = (headers or {}).get("Authorization", "")
        if auth != f"Bearer {self.access_token}":
            return self._json_resp(401, {"error": {"message": "Unauthorized"}})
        return None

    async def request(self, method, url, *, headers=None, params=None, data=None, json_data=None):
        self.calls.append((method, url, params))
        if url == gdrive_mod.GOOGLE_OAUTH_TOKEN_URL:
            qs = parse_qs((data or b"").decode("utf-8"))
            grant = qs.get("grant_type", [""])[0]
            if grant == "authorization_code":
                return self._json_resp(
                    200,
                    {
                        "access_token": self.access_token,
                        "refresh_token": self.refresh_token,
                        "expires_in": 3600,
                        "token_type": "Bearer",
                        "scope": "https://www.googleapis.com/auth/drive.file",
                    },
                )
            if grant == "refresh_token":
                if self.revoke_invalid_grant:
                    return self._json_resp(
                        400, {"error": "invalid_grant", "error_description": "Token has been revoked."}
                    )
                self.access_token = f"acc_{self.next_id}"
                self.next_id += 1
                return self._json_resp(
                    200,
                    {"access_token": self.access_token, "expires_in": 3600, "token_type": "Bearer"},
                )

        if url == gdrive_mod.GOOGLE_OAUTH_REVOKE_URL:
            return HttpResponse(status=200, headers={}, body=b"")

        if url.startswith("https://upload.session/"):
            sess = self.upload_sessions[url]
            sess["buf"].extend(data or b"")
            cr = (headers or {}).get("Content-Range", "")
            if cr:
                range_part, total_str = cr.replace("bytes ", "").split("/")
                _, end_str = range_part.split("-")
                if int(end_str) + 1 < int(total_str):
                    return HttpResponse(status=308, headers={}, body=b"")
            fid = sess["file_id"]
            if fid is None:
                fid = self._new_id()
                self.files[fid] = {
                    "id": fid,
                    "name": sess["meta"]["name"],
                    "mimeType": sess["meta"].get("mimeType", gdrive_mod.MARKDOWN_MIME),
                    "parents": list(sess["meta"].get("parents") or []),
                    "trashed": False,
                    "appProperties": sess["meta"].get("appProperties") or {},
                    "webViewLink": f"https://drive.google.com/file/d/{fid}/view",
                }
            rec = self.files[fid]
            rec["name"] = sess["meta"].get("name", rec["name"])
            raw_bytes = bytes(sess["buf"])
            self.contents[fid] = raw_bytes
            rec["size"] = str(len(raw_bytes))
            return self._json_resp(200, rec)

        auth_err = self._require_auth(headers)
        if auth_err is not None:
            return auth_err

        if url.startswith(f"{gdrive_mod.GOOGLE_DOCS_API_BASE}/documents/"):
            if self.docs_api_disabled:
                return self._json_resp(
                    403,
                    {
                        "error": {
                            "code": 403,
                            "message": (
                                "Google Docs API has not been used in project 123456 before or it is disabled. "
                                "Enable it by visiting https://console.developers.google.com/apis/api/docs.googleapis.com/overview?project=123456 then retry."
                            ),
                            "status": "PERMISSION_DENIED",
                            "errors": [{"reason": "accessNotConfigured"}],
                        }
                    },
                )
            doc_suffix = url.removeprefix(f"{gdrive_mod.GOOGLE_DOCS_API_BASE}/documents/")
            if method == "POST" and doc_suffix.endswith(":batchUpdate"):
                doc_id = doc_suffix.removesuffix(":batchUpdate")
                rec = self.files.get(doc_id)
                if not rec or rec.get("trashed") or rec.get("mimeType") != gdrive_mod.GOOGLE_DOC_MIME:
                    return self._json_resp(404, {"error": {"message": "Document not found"}})
                doc_text = self.docs.get(doc_id, "")
                reqs = (json_data or {}).get("requests") or []
                replies = []
                for req in reqs:
                    ins = (req or {}).get("insertText")
                    if ins:
                        ins_text = str(ins.get("text") or "")
                        new_text = doc_text + ins_text
                        if (len(new_text.encode("utf-16-le")) // 2) > 1_020_000:
                            return self._json_resp(400, {"error": {"message": "Document exceeded 1,020,000 char cap"}})
                        doc_text = new_text
                    replies.append({})
                self.docs[doc_id] = doc_text
                return self._json_resp(200, {"documentId": doc_id, "replies": replies})

            if method == "GET" and ":" not in doc_suffix:
                doc_id = doc_suffix
                rec = self.files.get(doc_id)
                if not rec or rec.get("trashed") or rec.get("mimeType") != gdrive_mod.GOOGLE_DOC_MIME:
                    return self._json_resp(404, {"error": {"message": "Document not found"}})
                doc_text = self.docs.get(doc_id, "")
                utf16_len = len((doc_text + "\n").encode("utf-16-le")) // 2
                return self._json_resp(
                    200,
                    {
                        "documentId": doc_id,
                        "title": rec.get("name"),
                        "body": {
                            "content": [
                                {
                                    "startIndex": 1,
                                    "endIndex": utf16_len + 1,
                                    "paragraph": {
                                        "elements": [
                                            {"textRun": {"content": doc_text + "\n"}},
                                        ]
                                    },
                                }
                            ]
                        },
                    },
                )

        if url == f"{gdrive_mod.GOOGLE_DRIVE_API_BASE}/files" and method == "GET":
            q = (params or {}).get("q", "")
            items = []
            for item in self.files.values():
                if "trashed = false" in q and item.get("trashed"):
                    continue
                if "appProperties has" in q and item.get("appProperties", {}).get("tg_sum_bot_root") != "1":
                    continue
                m_parent = re.search(r"'([^']+)' in parents", q)
                if m_parent and m_parent.group(1) not in (item.get("parents") or []):
                    continue
                m_mime = re.search(r"mimeType = '([^']+)'", q)
                if m_mime and item.get("mimeType") != m_mime.group(1):
                    continue
                m_name = re.search(r"name = '([^']+)'", q)
                if m_name and item.get("name") != m_name.group(1):
                    continue
                items.append(item)
            return self._json_resp(200, {"files": items})

        if url == f"{gdrive_mod.GOOGLE_DRIVE_API_BASE}/files" and method == "POST":
            fid = self._new_id()
            body = json_data or {}
            mime_type = body.get("mimeType", DRIVE_FOLDER_MIME)
            rec = {
                "id": fid,
                "name": body.get("name", "unnamed"),
                "mimeType": mime_type,
                "parents": list(body.get("parents") or []),
                "trashed": False,
                "appProperties": body.get("appProperties") or {},
                "webViewLink": (
                    f"https://docs.google.com/document/d/{fid}/edit"
                    if mime_type == gdrive_mod.GOOGLE_DOC_MIME
                    else f"https://drive.google.com/drive/folders/{fid}"
                ),
                "owners": [{"emailAddress": "owner@example.com", "displayName": "Owner"}],
            }
            self.files[fid] = rec
            return self._json_resp(201, rec)

        if url.startswith(f"{gdrive_mod.GOOGLE_DRIVE_API_BASE}/files/"):
            fid = url.rsplit("/", 1)[-1]
            rec = self.files.get(fid)
            if rec is None:
                return self._json_resp(404, {"error": {"message": "File not found"}})
            if method == "GET":
                return self._json_resp(200, rec)
            if method == "PATCH":
                for k, v in (json_data or {}).items():
                    rec[k] = v
                return self._json_resp(200, rec)

        if url.startswith(f"{gdrive_mod.GOOGLE_DRIVE_UPLOAD_BASE}/files"):
            upload_type = (params or {}).get("uploadType")
            existing_id = None if url.endswith("/files") else url.rsplit("/", 1)[-1]
            if upload_type == "multipart":
                meta, file_bytes = self._parse_multipart((headers or {}).get("Content-Type", ""), data or b"")
                fid = existing_id or self._new_id()
                if fid not in self.files:
                    self.files[fid] = {
                        "id": fid,
                        "name": meta["name"],
                        "mimeType": meta.get("mimeType", gdrive_mod.MARKDOWN_MIME),
                        "parents": list(meta.get("parents") or []),
                        "trashed": False,
                        "webViewLink": f"https://drive.google.com/file/d/{fid}/view",
                    }
                rec = self.files[fid]
                rec["name"] = meta.get("name", rec["name"])
                self.contents[fid] = file_bytes
                rec["size"] = str(len(file_bytes))
                return self._json_resp(200, rec)

            if upload_type == "resumable":
                sess_url = f"https://upload.session/{self._new_id()}"
                self.upload_sessions[sess_url] = {
                    "file_id": existing_id,
                    "meta": dict(json_data or {}),
                    "buf": bytearray(),
                }
                return HttpResponse(status=200, headers={"location": sess_url}, body=b"")

        raise AssertionError(f"Unexpected mock request: {method} {url}")


class TestGoogleDriveAndScheduler(unittest.TestCase):
    def _make_cfg(self, tmp: str) -> BotConfig:
        storage = Path(tmp) / "storage"
        return BotConfig(
            TELEGRAM_BOT_TOKEN="tok:123",
            ALLOWED_USER_IDS=[111],
            GOOGLE_CLIENT_ID="gid.apps.googleusercontent.com",
            GOOGLE_CLIENT_SECRET="gsecret",
            GOOGLE_DRIVE_FOLDER_NAME="tg-sum-bot",
            BOT_TIMEZONE="America/Montevideo",
            STORAGE_DIR=storage,
            CHATS_SEED_PATH=Path(tmp) / "chats.txt",
            CHATS_LIST_PATH=storage / "chats_list.json",
            CHATS_ARCHIVE_DIR=storage / "chats",
            EXPORTS_DIR=storage / "exports",
            TELETHON_SESSION_FILE=storage / "telethon_session.txt",
            GDRIVE_TOKEN_PATH=storage / "gdrive_token.json",
            GDRIVE_CONFIG_PATH=storage / "gdrive_config.json",
            SCHEDULE_CONFIG_PATH=storage / "schedule_settings.json",
        )

    def test_oauth_parse_upsert_resumable_and_refresh(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = self._make_cfg(tmp)
            cfg.ensure_dirs()
            transport = FakeGoogleTransport()
            now_holder = [1_700_000_000.0]
            mgr = GoogleDriveManager(cfg, transport=transport, clock=lambda: now_holder[0])

            auth_url = mgr.start_oauth(111)
            parsed = parse_qs(urlparse(auth_url).query)
            state = parsed["state"][0]
            self.assertEqual(parsed["scope"][0], "https://www.googleapis.com/auth/drive.file")
            self.assertEqual(parsed["access_type"][0], "offline")
            self.assertEqual(parsed["code_challenge_method"][0], "S256")

            with self.assertRaises(GDriveApiError):
                parse_oauth_callback_input(f"http://localhost/?state=wrong&code=abc", expected_state=state)
            with self.assertRaises(GDriveApiError):
                parse_oauth_callback_input("http://localhost/?error=access_denied", expected_state=state)
            self.assertEqual(
                parse_oauth_callback_input(f"http://localhost/?state={state}&code=4/0A_code", expected_state=state),
                "4/0A_code",
            )

            status = asyncio.run(mgr.complete_oauth(111, f"http://localhost/?state={state}&code=4/0A_code"))
            self.assertTrue(status.authorized)
            self.assertEqual(status.owner_email, "owner@example.com")
            self.assertIsNotNone(status.root_folder_id)

            # Первая загрузка создаёт <root>/uruguays/uruguays.md
            f1 = Path(tmp) / "uruguays.md"
            f1.write_text("# v1\nhello", encoding="utf-8")
            res1 = asyncio.run(mgr.sync_chat_markdown_files("uruguays", [f1]))
            self.assertEqual(len(res1.files), 1)
            self.assertEqual(res1.files[0].action, "created")
            first_file_id = res1.files[0].file_id

            # Повторная загрузка с тем же именем обновляет тот же file_id (без дубликатов)
            f1.write_text("# v2\nupdated content", encoding="utf-8")
            res2 = asyncio.run(mgr.sync_chat_markdown_files("uruguays", [f1]))
            self.assertEqual(res2.files[0].action, "updated")
            self.assertEqual(res2.files[0].file_id, first_file_id)
            self.assertEqual(transport.contents[first_file_id], b"# v2\nupdated content")

            # Переход на 2 части: создаются part1/part2, а старый uruguays.md отправляется в корзину
            p1 = Path(tmp) / "uruguays_part1_of_2.md"
            p2 = Path(tmp) / "uruguays_part2_of_2.md"
            p1.write_text("part one " * 5, encoding="utf-8")
            p2.write_text("part two " * 5, encoding="utf-8")

            # Заодно проверяем resumable upload и прозрачный рефреш токена по 401
            transport.fail_next_401 = True
            with (
                patch.object(gdrive_mod, "MULTIPART_THRESHOLD_BYTES", 10),
                patch.object(gdrive_mod, "RESUMABLE_CHUNK_SIZE", 12),
            ):
                res3 = asyncio.run(mgr.sync_chat_markdown_files("uruguays", [p1, p2]))
            self.assertEqual([f.name for f in res3.files], ["uruguays_part1_of_2.md", "uruguays_part2_of_2.md"])
            self.assertEqual(res3.trashed_stale_count, 1)
            self.assertTrue(transport.files[first_file_id]["trashed"])
            self.assertEqual(transport.contents[res3.files[0].file_id], p1.read_bytes())

            # Отозванный refresh_token переводит статус в неавторизованный, но сохраняет root_folder_id
            now_holder[0] += 5000.0
            transport.revoke_invalid_grant = True
            with self.assertRaises(GDriveNotAuthorizedError):
                asyncio.run(mgr.get_access_token())
            self.assertFalse(mgr.has_authorized_token())
            self.assertEqual(mgr.get_cached_status().root_folder_id, status.root_folder_id)

    def test_schedule_store_timezone_and_slot_guards(self):
        self.assertEqual(parse_interval_hours("6"), 6)
        self.assertEqual(parse_interval_hours("12 ч"), 12)
        self.assertEqual(parse_interval_hours("24h"), 24)
        self.assertEqual(format_every_hours_phrase(1), "Каждый час")
        self.assertEqual(format_every_hours_phrase(3), "Раз в 3 часа")
        self.assertEqual(format_every_hours_phrase(6), "Раз в 6 часов")
        with self.assertRaises(ValueError):
            parse_interval_hours("0")
        with self.assertRaises(ValueError):
            parse_interval_hours("999")
        self.assertEqual(validate_timezone_name("America/Montevideo"), "America/Montevideo")
        with self.assertRaises(ValueError):
            validate_timezone_name("Mars/Olympus")

        with tempfile.TemporaryDirectory() as tmp:
            store = ScheduleStore(Path(tmp) / "schedule.json", default_timezone="America/Montevideo")
            # Включили интервал раз в 6 часов в 09:00 UYT (12:00 UTC) -> первый запуск в 15:00 UYT (18:00 UTC)
            t_0900_utc = datetime(2026, 11, 9, 12, 0, tzinfo=timezone.utc)
            updated = store.update(enabled=True, interval_hours=6, now_utc=t_0900_utc)
            nxt = compute_next_run(updated, now_utc=t_0900_utc)
            self.assertEqual((nxt.year, nxt.month, nxt.day, nxt.hour, nxt.minute), (2026, 11, 9, 15, 0))
            self.assertIsNone(get_due_slot(updated, now_utc=t_0900_utc))
            self.assertIsNone(get_due_slot(updated, now_utc=datetime(2026, 11, 9, 17, 59, tzinfo=timezone.utc)))

            # В 15:05 UYT (18:05 UTC) слот наступает и тик выполняется ровно 1 раз
            t_1505_utc = datetime(2026, 11, 9, 18, 5, tzinfo=timezone.utc)
            runs = []

            async def on_run(slot_key: str):
                runs.append(slot_key)
                return "ok", "1/1"

            ran_first = asyncio.run(run_scheduler_tick(store, on_run, now_utc=t_1505_utc))
            ran_second = asyncio.run(run_scheduler_tick(store, on_run, now_utc=t_1505_utc))
            self.assertTrue(ran_first)
            self.assertFalse(ran_second)
            self.assertEqual(len(runs), 1)

            # Следующий запуск через 6 часов от фактического запуска (15:05 + 6ч = 21:05 UYT)
            nxt_after = compute_next_run(store.load(), now_utc=t_1505_utc)
            self.assertEqual((nxt_after.day, nxt_after.hour, nxt_after.minute), (9, 21, 5))

            # Через 5ч 59м ещё не пора, через 6ч 01м запускается второй раз
            self.assertIsNone(get_due_slot(store.load(), now_utc=datetime(2026, 11, 10, 0, 4, tzinfo=timezone.utc)))
            t_2106_utc = datetime(2026, 11, 10, 0, 6, tzinfo=timezone.utc)
            ran_third = asyncio.run(run_scheduler_tick(store, on_run, now_utc=t_2106_utc))
            self.assertTrue(ran_third)
            self.assertEqual(len(runs), 2)

            # Миграция старого файла расписания (weekday/hour/minute) без interval_hours
            legacy_path = Path(tmp) / "legacy_schedule.json"
            legacy_path.write_text(
                json.dumps({"enabled": True, "weekday": 0, "hour": 9, "minute": 0, "timezone": "UTC"}),
                encoding="utf-8",
            )
            legacy_store = ScheduleStore(legacy_path, default_timezone="UTC")
            legacy_cfg = legacy_store.load()
            self.assertTrue(legacy_cfg.enabled)
            self.assertEqual(legacy_cfg.interval_hours, 24)
            self.assertIn("Раз в 24 часа", format_schedule_line(legacy_cfg, now_utc=t_0900_utc))

            # Проверка UI-панели расписания и переключения пресета часов
            panel_text, panel_kb = bot.build_schedule_panel_view(updated)
            self.assertIn("Раз в 6 часов", panel_text)
            flat_cbs = [btn.callback_data for row in panel_kb.inline_keyboard for btn in row]
            self.assertIn("sched:hours:1", flat_cbs)
            self.assertIn("sched:hours:6", flat_cbs)
            self.assertIn("sched:hours:24", flat_cbs)
            self.assertIn("sched:hours_custom", flat_cbs)
            self.assertNotIn("sched:time_custom", flat_cbs)

    def test_download_and_batch_upload_only_to_gdrive_without_telegram_files(self):
        class FakeBot:
            def __init__(self) -> None:
                self.sent_messages = []

            async def send_message(self, chat_id, text, **kwargs):
                msg_id = len(self.sent_messages) + 1
                self.sent_messages.append({"id": msg_id, "chat_id": chat_id, "text": text})
                bot_ref = self

                class _SentMsg:
                    message_id = msg_id

                    async def edit_text(self, text="", **kw):
                        bot_ref.sent_messages[msg_id - 1]["text"] = text

                    async def delete(self):
                        return True

                return _SentMsg()

            async def send_document(self, *args, **kwargs):
                raise AssertionError("send_document must NEVER be called when delivering to Google Drive")

        with tempfile.TemporaryDirectory() as tmp:
            cfg = TestGoogleDriveAndScheduler._make_cfg(self, tmp)
            cfg.ensure_dirs()
            (Path(tmp) / "chats.txt").write_text("@uruguays\n", encoding="utf-8")
            cstore = ChatListStore(cfg.CHATS_LIST_PATH, cfg.CHATS_ARCHIVE_DIR, cfg.CHATS_SEED_PATH)
            transport = FakeGoogleTransport()
            gmgr = GoogleDriveManager(cfg, transport=transport)
            auth_url = gmgr.start_oauth(111)
            state = parse_qs(urlparse(auth_url).query)["state"][0]
            asyncio.run(gmgr.complete_oauth(111, f"http://localhost/?state={state}&code=ok_code"))

            class FakeTmgr:
                def has_credentials(self):
                    return True

                def has_saved_session(self):
                    return True

                async def sync_chat(self, username, archive_dir, progress_callback=None):
                    archive_dir.mkdir(parents=True, exist_ok=True)
                    arc = archive_dir / f"{username}.json"
                    payload = {
                        "id": 1,
                        "name": "Уругвай Чат",
                        "type": "public_supergroup",
                        "username": username,
                        "last_message_id": 10,
                        "messages": [
                            {
                                "id": 10,
                                "type": "message",
                                "date": "2026-11-10T10:00:00+00:00",
                                "date_unixtime": "1794304800",
                                "from": "Tester",
                                "text": "Привет из Уругвая",
                                "text_entities": [{"type": "plain", "text": "Привет из Уругвая"}],
                            }
                        ],
                    }
                    arc.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
                    return {
                        "username": username,
                        "title": "Уругвай Чат",
                        "type": "public_supergroup",
                        "new_messages": 1,
                        "total_messages": 1,
                        "last_message_id": 10,
                        "file": str(arc),
                    }

            fake_bot = FakeBot()
            ok = asyncio.run(
                bot.perform_single_download(
                    fake_bot,
                    tg_chat_id=111,
                    username="uruguays",
                    active_telethon=FakeTmgr(),
                    active_gdrive=gmgr,
                    active_chat_store=cstore,
                    active_cfg=cfg,
                )
            )
            self.assertTrue(ok)
            self.assertEqual(list(cfg.EXPORTS_DIR.glob("*.md")), [])
            self.assertTrue(any(m["text"].startswith("✅ <b>@uruguays</b>") and "Google Диск" in m["text"] for m in fake_bot.sent_messages))

            md_files = [f for f in transport.files.values() if f.get("name") == "uruguays.md" and not f.get("trashed")]
            self.assertEqual(len(md_files), 1)
            self.assertIn(b"uruguays", transport.contents[md_files[0]["id"]])

            status, summary = asyncio.run(
                bot.perform_batch_sync(
                    fake_bot,
                    notify_chat_ids=[111],
                    trigger_label="⏰ Автовыгрузка по расписанию",
                    active_telethon=FakeTmgr(),
                    active_gdrive=gmgr,
                    active_chat_store=cstore,
                    active_cfg=cfg,
                )
            )
            self.assertEqual(status, "ok")
            self.assertIn("чатов: 1/1", summary)
            self.assertTrue(any("Автовыгрузка по расписанию" in m["text"] for m in fake_bot.sent_messages))

    def test_gdrive_panel_and_guide_views(self):
        unconfigured_text, unconfigured_kb = bot.build_gdrive_panel_view(
            bot.GDriveStatus(configured=False, authorized=False)
        )
        self.assertIn("GOOGLE_CLIENT_ID", unconfigured_text)
        self.assertIn("GOOGLE_CLIENT_SECRET", unconfigured_text)
        self.assertIn("Desktop app", unconfigured_text)
        self.assertIn("In production", unconfigured_text)
        unconf_cbs = [btn.callback_data for row in unconfigured_kb.inline_keyboard for btn in row if btn.callback_data]
        self.assertIn("gd:guide:1", unconf_cbs)
        self.assertIn("menu:gdrive", unconf_cbs)

        unauth_text, unauth_kb = bot.build_gdrive_panel_view(
            bot.GDriveStatus(configured=True, authorized=False, error="invalid_grant")
        )
        self.assertIn("drive.file", unauth_text)
        self.assertIn("http://localhost/?code=...", unauth_text)
        unauth_cbs = [btn.callback_data for row in unauth_kb.inline_keyboard for btn in row if btn.callback_data]
        self.assertIn("gd:connect", unauth_cbs)
        self.assertIn("gd:guide:4", unauth_cbs)

        auth_text, auth_kb = bot.build_gdrive_panel_view(
            bot.GDriveStatus(
                configured=True,
                authorized=True,
                owner_email="me@example.com",
                root_folder_name="tg-sum-bot",
                root_folder_url="https://drive.google.com/drive/folders/root1",
            )
        )
        self.assertIn("me@example.com", auth_text)
        self.assertIn("chats", auth_text)
        auth_cbs = [btn.callback_data for row in auth_kb.inline_keyboard for btn in row if btn.callback_data]
        self.assertIn("gd:guide:4", auth_cbs)
        self.assertIn("gd:check_folder", auth_cbs)

        combined_guide_text = []
        for step in (1, 2, 3, 4):
            text, kb = bot.build_gdrive_guide_view(step, folder_name="tg-sum-bot")
            self.assertLess(len(text), 4096)
            self.assertIn(f"Шаг {step} из 4", text)
            combined_guide_text.append(text)
            cbs = [btn.callback_data for row in kb.inline_keyboard for btn in row if btn.callback_data]
            self.assertIn("menu:gdrive", cbs)
            if step > 1:
                self.assertIn(f"gd:guide:{step - 1}", cbs)
            if step < 4:
                self.assertIn(f"gd:guide:{step + 1}", cbs)

        full_guide = "\n".join(combined_guide_text)
        for token in (
            "Google Drive API",
            "In production",
            "Desktop app",
            "GOOGLE_CLIENT_ID",
            "GOOGLE_CLIENT_SECRET",
            "http://localhost/?code=...",
            "drive.file",
            "chats",
        ):
            self.assertIn(token, full_guide)

        # Fallback out-of-range step clamps safely to step 1
        fallback_text, _ = bot.build_gdrive_guide_view(99)
        self.assertIn("Шаг 1 из 4", fallback_text)

        setup_kb = bot._build_error_action_keyboard("gdrive_setup")
        self.assertIsNotNone(setup_kb)
        self.assertEqual(setup_kb.inline_keyboard[0][0].callback_data, "gd:guide:1")

        step2_with_domain, _ = bot.build_gdrive_guide_view(2, public_base_url="https://demo-app.up.railway.app")
        self.assertIn("https://demo-app.up.railway.app/", step2_with_domain)
        self.assertIn("https://demo-app.up.railway.app/privacy", step2_with_domain)
        self.assertIn("demo-app.up.railway.app", step2_with_domain)

    def test_public_web_pages_and_routes(self):
        self.assertEqual(normalize_site_verification_token("abcDEF_12345"), "abcDEF_12345")
        self.assertEqual(normalize_site_verification_token("googleabcDEF_12345.html"), "abcDEF_12345")
        self.assertEqual(
            normalize_site_verification_token('<meta name="google-site-verification" content="abcDEF_12345" />'),
            "abcDEF_12345",
        )
        self.assertEqual(normalize_site_verification_token("../evil"), "")

        async def _verify_routes():
            app = web.Application()
            register_public_routes(
                app,
                site_verification='<meta name="google-site-verification" content="verifyTok_999" />',
                contact_email="owner@example.com",
                base_url="https://demo-app.up.railway.app",
            )
            async with TestClient(TestServer(app)) as client:
                home_resp = await client.get("/")
                self.assertEqual(home_resp.status, 200)
                home_body = await home_resp.text()
                self.assertIn("uruguay-pulse-bot", home_body)
                self.assertIn('href="/privacy"', home_body)
                self.assertIn('content="verifyTok_999"', home_body)

                privacy_resp = await client.get("/privacy")
                self.assertEqual(privacy_resp.status, 200)
                privacy_body = await privacy_resp.text()
                self.assertIn("https://www.googleapis.com/auth/drive.file", privacy_body)
                self.assertIn("Google API Services User Data Policy", privacy_body)
                self.assertIn("owner@example.com", privacy_body)

                health_resp = await client.get("/health")
                self.assertEqual(health_resp.status, 200)
                self.assertEqual(await health_resp.json(), {"status": "ok"})

                verify_resp = await client.get("/googleverifyTok_999.html")
                self.assertEqual(verify_resp.status, 200)
                self.assertEqual((await verify_resp.text()).strip(), "google-site-verification: googleverifyTok_999.html")

        asyncio.run(_verify_routes())

    def test_hybrid_live_doc_incremental_overflow_and_auto_add(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            transport = FakeGoogleTransport()
            sender1 = SimpleNamespace(id=1, first_name="Alice", last_name="", username="alice")

            class MutableFakeClient:
                def __init__(self, entity, messages):
                    self.entity = entity
                    self.messages = messages

                async def get_entity(self, target):
                    return self.entity

                async def iter_messages(self, entity, min_id=0, reverse=True, limit=None):
                    ordered = sorted(self.messages, key=lambda m: m.id, reverse=not reverse)
                    count = 0
                    for m in ordered:
                        if reverse and min_id and m.id <= min_id:
                            continue
                        yield m
                        count += 1
                        if limit is not None and count >= limit:
                            break

            messages = [
                FakeTelethonMessage(1, "Initial history post one", 1794300000, sender=sender1),
                FakeTelethonMessage(2, "Initial history post two", 1794303600, sender=sender1),
            ]
            entity = Channel(9001, "livechan", "Live Channel")
            fake_client = MutableFakeClient(entity, messages)

            class FakeManager:
                def has_credentials(self):
                    return True

                def has_saved_session(self):
                    return True

                def is_locked(self):
                    return False

                def get_cached_status(self):
                    return SimpleNamespace(
                        connected=True,
                        has_credentials=True,
                        has_session=True,
                        display_name="Owner (@owner)",
                        last_error="",
                    )

                async def sync_chat(self, username, archive_dir, progress_callback=None):
                    return await sync_single_chat(
                        fake_client,
                        username,
                        out_dir=archive_dir,
                        progress_callback=progress_callback,
                    )

            cfg_local = self._make_cfg(tmp_dir)
            cfg_local.GOOGLE_DOC_MAX_CHARS = 420
            cfg_local.GOOGLE_DOC_MAX_WORDS = 400_000
            cfg_local.ensure_dirs()
            cfg_local.CHATS_SEED_PATH.write_text("", encoding="utf-8")
            store = ChatListStore(cfg_local.CHATS_LIST_PATH, cfg_local.CHATS_ARCHIVE_DIR, cfg_local.CHATS_SEED_PATH)
            gm = GoogleDriveManager(cfg_local, transport=transport)
            auth_url = gm.start_oauth(111)
            state_tok = parse_qs(urlparse(auth_url).query)["state"][0]
            asyncio.run(gm.complete_oauth(111, f"http://127.0.0.1/?code=c1&state={state_tok}"))

            class StubBot:
                def __init__(self):
                    self.sent = []

                async def send_message(self, chat_id, text, reply_markup=None, **kwargs):
                    idx = len(self.sent)
                    self.sent.append([chat_id, text, reply_markup])
                    parent = self

                    class Msg:
                        message_id = idx + 1
                        chat = SimpleNamespace(id=chat_id)

                        async def edit_text(self, text: str = "", reply_markup=None, **kw):
                            parent.sent[idx][1] = text
                            parent.sent[idx][2] = reply_markup

                        async def delete(self):
                            pass

                    return Msg()

            class DummyState:
                async def clear(self):
                    pass

            stub_bot = StubBot()
            tm = FakeManager()

            async def _run():
                # 1. Добавление нового канала сразу запускает выгрузку .md + создание _live Google Doc
                added = await bot._finish_add_chat(
                    stub_bot,
                    111,
                    "@livechan",
                    DummyState(),
                    active_telethon=tm,
                    active_gdrive=gm,
                    active_chat_store=store,
                    active_cfg=cfg_local,
                )
                self.assertTrue(added)

                entry = store.get_chat("livechan")
                self.assertEqual(entry["archive_exported_last_id"], 2)
                self.assertEqual(entry["live_doc_last_id"], 2)
                self.assertEqual(entry["live_doc_part"], 1)
                doc1_id = entry["live_doc_id"]
                self.assertIsNotNone(doc1_id)
                md_files_before = [f for f in transport.files.values() if f.get("name", "").endswith(".md")]
                self.assertEqual(len(md_files_before), 1)
                self.assertIn(b"Initial history post two", transport.contents[md_files_before[0]["id"]])
                self.assertIn("livechan_live", entry["live_doc_name"])
                self.assertIn("Добавьте в Google NotebookLM", "\n".join(item[1] for item in stub_bot.sent))

                # 2. Последующая синхронизация при отсутствии новых постов НЕ трогает Drive/Docs зря
                calls_before_noop = len(transport.calls)
                outcome_noop = await bot._sync_one_chat_pipeline(
                    "livechan",
                    active_telethon=tm,
                    active_gdrive=gm,
                    active_chat_store=store,
                    active_cfg=cfg_local,
                )
                self.assertTrue(outcome_noop.ok)
                self.assertTrue(outcome_noop.live_sync_mode)
                self.assertEqual(outcome_noop.new_messages, 0)
                self.assertFalse(any("batchUpdate" in u for _, u, _ in transport.calls[calls_before_noop:]))

                # 3a. Небольшое новое сообщение дописывается В ТОТ ЖЕ Google Doc без смены file_id и без перезаписи .md
                messages.append(
                    FakeTelethonMessage(3, "Short update three", 1794370000, sender=sender1),
                )
                calls_before_small = len(transport.calls)
                outcome_small = await bot._sync_one_chat_pipeline(
                    "livechan",
                    active_telethon=tm,
                    active_gdrive=gm,
                    active_chat_store=store,
                    active_cfg=cfg_local,
                )
                self.assertTrue(outcome_small.ok)
                self.assertFalse(outcome_small.initial_setup_done)
                self.assertIsNotNone(outcome_small.live_result)
                self.assertEqual(outcome_small.new_messages, 1)
                self.assertEqual(store.get_chat("livechan")["live_doc_id"], doc1_id)
                self.assertFalse(any(d.created for d in outcome_small.live_result.docs_touched))
                self.assertFalse(
                    any("upload/drive/v3" in u for _, u, _ in transport.calls[calls_before_small:])
                )
                self.assertIn("Short update three", transport.docs[doc1_id])
                self.assertNotIn("Создан новый Google Документ", bot.format_chat_sync_report(outcome_small))

                # 3b. Большой поток новых сообщений переполняет GOOGLE_DOC_MAX_CHARS -> создаёт _part2/_part3 (+ уведомление!)
                messages.extend(
                    [
                        FakeTelethonMessage(4, "Delta update four " + ("beta " * 18), 1794380300, sender=sender1),
                        FakeTelethonMessage(5, "Delta update five " + ("gamma " * 18), 1794380600, sender=sender1),
                    ]
                )
                calls_before_delta = len(transport.calls)
                outcome_delta = await bot._sync_one_chat_pipeline(
                    "livechan",
                    active_telethon=tm,
                    active_gdrive=gm,
                    active_chat_store=store,
                    active_cfg=cfg_local,
                )
                self.assertTrue(outcome_delta.ok)
                self.assertFalse(outcome_delta.initial_setup_done)
                self.assertIsNotNone(outcome_delta.live_result)
                self.assertEqual(outcome_delta.new_messages, 2)
                self.assertFalse(
                    any("upload/drive/v3" in u for _, u, _ in transport.calls[calls_before_delta:])
                )
                entry2 = store.get_chat("livechan")
                self.assertGreaterEqual(entry2["live_doc_part"], 2)
                self.assertEqual(entry2["live_doc_last_id"], 5)
                self.assertNotEqual(entry2["live_doc_id"], doc1_id)
                created_names = [d.name for d in outcome_delta.live_result.docs_touched if d.created]
                self.assertIn("livechan_live_part2", created_names)
                self.assertTrue(entry2["live_doc_name"].startswith("livechan_live_part"))
                combined_docs_text = "\n".join(transport.docs.values())
                self.assertIn("### #3", combined_docs_text)
                self.assertIn("### #4", combined_docs_text)
                self.assertIn("### #5", combined_docs_text)
                self.assertEqual(combined_docs_text.count("### #3"), 1)
                self.assertEqual(combined_docs_text.count("### #5"), 1)
                delta_report = bot.format_chat_sync_report(outcome_delta)
                self.assertIn("Создан новый Google Документ", delta_report)
                self.assertIn("livechan_live_part2", delta_report)

                # 4. Отключение Google Docs API -> понятная ошибка с кнопкой
                transport.docs_api_disabled = True
                messages.append(
                    FakeTelethonMessage(6, "Should fail docs disabled", 1794384000, sender=sender1)
                )
                outcome_disabled = await bot._sync_one_chat_pipeline(
                    "livechan",
                    active_telethon=tm,
                    active_gdrive=gm,
                    active_chat_store=store,
                    active_cfg=cfg_local,
                )
                self.assertFalse(outcome_disabled.ok)
                self.assertTrue(outcome_disabled.fatal_auth)
                self.assertEqual(outcome_disabled.error_type, "gdocs_enable")
                kb_disabled = bot._build_error_action_keyboard("gdocs_enable")
                self.assertIsNotNone(kb_disabled)
                self.assertIn("docs.googleapis.com", kb_disabled.inline_keyboard[0][0].url)

                # 5. Восстановление если текущий live-документ удалён (trashed=True) + ротация по лимиту слов
                transport.docs_api_disabled = False
                trashed_id = store.get_chat("livechan")["live_doc_id"]
                transport.files[trashed_id]["trashed"] = True
                cfg_local.GOOGLE_DOC_MAX_CHARS = 500_000
                cfg_local.GOOGLE_DOC_MAX_WORDS = 35
                messages.append(
                    FakeTelethonMessage(
                        7,
                        "Recovered word one two three four five six seven eight nine ten eleven twelve",
                        1794387600,
                        sender=sender1,
                    )
                )
                outcome_recover = await bot._sync_one_chat_pipeline(
                    "livechan",
                    active_telethon=tm,
                    active_gdrive=gm,
                    active_chat_store=store,
                    active_cfg=cfg_local,
                )
                self.assertTrue(outcome_recover.ok)
                self.assertIsNotNone(outcome_recover.live_result)
                self.assertGreaterEqual(len(outcome_recover.live_result.docs_touched), 2)
                entry3 = store.get_chat("livechan")
                self.assertNotEqual(entry3["live_doc_id"], trashed_id)
                self.assertEqual(entry3["live_doc_last_id"], 7)
                recovered_text = "\n".join(
                    transport.docs[d.file_id] for d in outcome_recover.live_result.docs_touched
                )
                self.assertIn("Should fail docs disabled", recovered_text)
                self.assertIn("Recovered word one", transport.docs[entry3["live_doc_id"]])
                self.assertEqual(recovered_text.count("### #6"), 1)
                self.assertEqual(recovered_text.count("### #7"), 1)

            asyncio.run(_run())

    def test_batch_sync_single_unified_new_files_notification(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            transport = FakeGoogleTransport()
            sender1 = SimpleNamespace(id=1, first_name="Alice", last_name="", username="alice")

            entities = {
                "chan_alpha": Channel(101, "chan_alpha", "Alpha Chat"),
                "chan_beta": Channel(102, "chan_beta", "Beta Chat"),
                "chan_gamma": Channel(103, "chan_gamma", "Gamma Chat"),
            }
            messages_by_chat = {
                "chan_alpha": [
                    FakeTelethonMessage(1, "Alpha initial message", 1794300000, sender=sender1),
                ],
                "chan_beta": [
                    FakeTelethonMessage(1, "Beta initial message", 1794300000, sender=sender1),
                ],
                "chan_gamma": [
                    FakeTelethonMessage(1, "Gamma initial message", 1794300000, sender=sender1),
                ],
            }

            class MultiClient:
                async def get_entity(self, target):
                    return entities[target.lstrip("@").lower()]

                async def iter_messages(self, entity, min_id=0, reverse=True, limit=None):
                    uname = entity.username
                    ordered = sorted(messages_by_chat[uname], key=lambda m: m.id, reverse=not reverse)
                    for m in ordered:
                        if reverse and min_id and m.id <= min_id:
                            continue
                        yield m

            mclient = MultiClient()

            class MultiTmgr:
                def has_credentials(self):
                    return True

                def has_saved_session(self):
                    return True

                def is_locked(self):
                    return False

                async def sync_chat(self, username, archive_dir, progress_callback=None):
                    return await sync_single_chat(
                        mclient,
                        username,
                        out_dir=archive_dir,
                        progress_callback=progress_callback,
                    )

            cfg_local = self._make_cfg(tmp_dir)
            cfg_local.GOOGLE_DOC_MAX_CHARS = 380
            cfg_local.GOOGLE_DOC_MAX_WORDS = 400_000
            cfg_local.ensure_dirs()
            cfg_local.CHATS_SEED_PATH.write_text("", encoding="utf-8")
            store = ChatListStore(cfg_local.CHATS_LIST_PATH, cfg_local.CHATS_ARCHIVE_DIR, cfg_local.CHATS_SEED_PATH)
            gm = GoogleDriveManager(cfg_local, transport=transport)
            auth_url = gm.start_oauth(111)
            state_tok = parse_qs(urlparse(auth_url).query)["state"][0]
            asyncio.run(gm.complete_oauth(111, f"http://127.0.0.1/?code=c1&state={state_tok}"))

            class StubBot:
                def __init__(self):
                    self.sent = []

                async def send_message(self, chat_id, text, reply_markup=None, **kwargs):
                    idx = len(self.sent)
                    self.sent.append([chat_id, text])
                    parent = self

                    class Msg:
                        message_id = idx + 1
                        chat = SimpleNamespace(id=chat_id)

                        async def edit_text(self, text: str = "", reply_markup=None, **kw):
                            parent.sent[idx][1] = text

                        async def delete(self):
                            parent.sent[idx][1] = "__DELETED__"

                    return Msg()

            async def _run():
                # Подготовим chan_alpha (уже с live_doc_id, переполнится при новых сообщениях)
                # и chan_beta (новый чат без live_doc_id), и chan_gamma (просто дозапись без новых файлов)
                store.add_chat("@chan_alpha")
                store.add_chat("@chan_gamma")
                await bot._sync_one_chat_pipeline(
                    "chan_alpha",
                    active_telethon=MultiTmgr(),
                    active_gdrive=gm,
                    active_chat_store=store,
                    active_cfg=cfg_local,
                )
                await bot._sync_one_chat_pipeline(
                    "chan_gamma",
                    active_telethon=MultiTmgr(),
                    active_gdrive=gm,
                    active_chat_store=store,
                    active_cfg=cfg_local,
                )

                # Теперь добавляем chan_beta (без первичного запуска) + добавляем посты в alpha (переполнение) и gamma (обычный)
                store.add_chat("@chan_beta")
                messages_by_chat["chan_alpha"].extend(
                    [
                        FakeTelethonMessage(2, "Alpha big overflow one " + ("x " * 90), 1794380000, sender=sender1),
                        FakeTelethonMessage(3, "Alpha big overflow two " + ("y " * 90), 1794380300, sender=sender1),
                    ]
                )
                messages_by_chat["chan_gamma"].append(
                    FakeTelethonMessage(2, "Gamma tiny", 1794380600, sender=sender1)
                )

                stub_bot = StubBot()
                status, _ = await bot.perform_batch_sync(
                    stub_bot,
                    notify_chat_ids=[111],
                    trigger_label="🔄 Синхронизация всех чатов",
                    interactive_chat_id=111,
                    active_telethon=MultiTmgr(),
                    active_gdrive=gm,
                    active_chat_store=store,
                    active_cfg=cfg_local,
                )
                self.assertEqual(status, "ok")
                delivered = [t for _, t in stub_bot.sent if t != "__DELETED__"]
                # Всё уведомление пришло ОДНИМ сообщением, где сразу перечислены новые файлы для chan_alpha и chan_beta!
                self.assertEqual(len(delivered), 1)
                msg_text = delivered[0]
                self.assertIn("chan_alpha_live_part2", msg_text)
                self.assertIn("chan_beta.md", msg_text)
                self.assertIn("chan_beta_live", msg_text)
                # chan_gamma не создавал новых файлов, поэтому не попал в список ручного добавления
                files_block = msg_text.split("Google NotebookLM", 1)[1]
                self.assertNotIn("chan_gamma", files_block)

                # Также проверим случай длинного сводного отчёта (>3900 символов):
                # блок со всеми новыми файлами разных чатов всё равно приходит ОДНИМ отдельным сообщением целиком
                outcomes_long = [
                    bot.ChatSyncOutcome(
                        ok=True,
                        username=f"pad_{i}",
                        new_messages=1,
                        total_messages=100,
                        live_sync_mode=True,
                        live_doc_url=f"https://docs.google.com/document/d/pad_{i}/edit",
                        live_doc_name=f"pad_{i}_live",
                        live_result=gdrive_mod.GDriveLiveSyncResult(
                            root_folder_id="r1",
                            root_folder_name="tg-sum-bot",
                            root_folder_url="https://drive.google.com/drive/folders/r1",
                            chat_folder_id=f"f_{i}",
                            chat_folder_url=f"https://drive.google.com/drive/folders/f_{i}" + ("x" * 200),
                            active_doc_id=f"pad_{i}",
                            active_doc_name=f"pad_{i}_live",
                            active_doc_url=f"https://docs.google.com/document/d/pad_{i}/edit",
                            active_doc_part=1,
                            last_committed_msg_id=10,
                            appended_entries=1,
                            appended_words=5,
                            docs_touched=[],
                        ),
                    )
                    for i in range(18)
                ]
                outcomes_long.append(
                    bot.ChatSyncOutcome(
                        ok=True,
                        username="chat_a",
                        total_messages=10,
                        initial_setup_done=True,
                        live_sync_mode=True,
                        drive_result=gdrive_mod.GDriveUploadResult(
                            username="chat_a",
                            root_folder_id="r1",
                            root_folder_name="tg-sum-bot",
                            root_folder_url="https://drive.google.com/drive/folders/r1",
                            chat_folder_id="fa",
                            chat_folder_url="https://drive.google.com/drive/folders/fa",
                            files=[
                                gdrive_mod.GDriveUploadedFile(
                                    file_id="mda",
                                    name="chat_a.md",
                                    url="https://drive.google.com/file/d/mda/view",
                                    size_bytes=1234,
                                    action="created",
                                )
                            ],
                        ),
                        live_result=gdrive_mod.GDriveLiveSyncResult(
                            root_folder_id="r1",
                            root_folder_name="tg-sum-bot",
                            root_folder_url="https://drive.google.com/drive/folders/r1",
                            chat_folder_id="fa",
                            chat_folder_url="https://drive.google.com/drive/folders/fa",
                            active_doc_id="da",
                            active_doc_name="chat_a_live",
                            active_doc_url="https://docs.google.com/document/d/da/edit",
                            active_doc_part=1,
                            last_committed_msg_id=10,
                            appended_entries=0,
                            appended_words=0,
                            docs_touched=[],
                        ),
                    )
                )
                outcomes_long.append(
                    bot.ChatSyncOutcome(
                        ok=True,
                        username="chat_b",
                        new_messages=5,
                        total_messages=50,
                        live_sync_mode=True,
                        live_result=gdrive_mod.GDriveLiveSyncResult(
                            root_folder_id="r1",
                            root_folder_name="tg-sum-bot",
                            root_folder_url="https://drive.google.com/drive/folders/r1",
                            chat_folder_id="fb",
                            chat_folder_url="https://drive.google.com/drive/folders/fb",
                            active_doc_id="db2",
                            active_doc_name="chat_b_live_part2",
                            active_doc_url="https://docs.google.com/document/d/db2/edit",
                            active_doc_part=2,
                            last_committed_msg_id=50,
                            appended_entries=5,
                            appended_words=100,
                            docs_touched=[
                                gdrive_mod.GDriveLiveDoc(
                                    file_id="db2",
                                    name="chat_b_live_part2",
                                    url="https://docs.google.com/document/d/db2/edit",
                                    part_number=2,
                                    created=True,
                                    added_entries=5,
                                )
                            ],
                        ),
                    )
                )
                _, _, sum_html, files_html = bot.build_batch_sync_report_parts("Длинный прогон", outcomes_long)
                self.assertGreater(len(sum_html) + len(files_html), 3900)
                self.assertIn("chat_a.md", files_html)
                self.assertIn("chat_a_live", files_html)
                self.assertIn("chat_b_live_part2", files_html)
                self.assertLessEqual(len(files_html), 3900)

            asyncio.run(_run())

    def test_forum_topics_and_nonblocking_status_and_corrupt_json_resilience(self):
        class MessageActionTopicCreate:
            def __init__(self, title: str) -> None:
                self.title = title

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            out_dir = tmp_path / "chats"
            export_dir = tmp_path / "exports"
            entity = Channel(id=777, username="uruguay_diaspora", title="УРУГВАЙ Диаспора", megagroup=True)
            sender = SimpleNamespace(id=10, first_name="Darkness", last_name="", username="darkness")

            topic_create_msg = FakeTelethonMessage(
                msg_id=446,
                text="",
                unix_ts=1_700_000_000,
                action=MessageActionTopicCreate("Продаю/отдаю"),
            )
            post_in_topic = FakeTelethonMessage(
                msg_id=500,
                text="Куплю ваш кальян",
                unix_ts=1_700_000_100,
                sender=sender,
                reply_to_msg_id=446,
            )
            post_in_topic.reply_to = SimpleNamespace(reply_to_msg_id=446, reply_to_top_id=None, forum_topic=True)

            reply_inside_topic = FakeTelethonMessage(
                msg_id=501,
                text="Написал в личку",
                unix_ts=1_700_000_200,
                sender=sender,
                reply_to_msg_id=500,
            )
            reply_inside_topic.reply_to = SimpleNamespace(reply_to_msg_id=500, reply_to_top_id=446, forum_topic=True)

            client = FakeTelethonClient(entity, [topic_create_msg, post_in_topic, reply_inside_topic])
            res = asyncio.run(sync_single_chat(client, "uruguay_diaspora", out_dir))
            self.assertEqual(res["new_messages"], 2)

            exp = export_notebooklm_markdown(Path(res["file"]), export_dir, username="uruguay_diaspora")
            md_text = exp.files[0].read_text(encoding="utf-8")
            self.assertIn("Ветка: Продаю/отдаю", md_text)
            self.assertNotIn("Ответ на #446", md_text)
            self.assertIn("Ответ на #500", md_text)

            # Resilience to corrupt JSON archive and corrupt chats_list.json
            corrupt_arc = out_dir / "broken.json"
            corrupt_arc.write_text("{corrupt json", encoding="utf-8")
            meta, msgs, seen, last_id = bot.load_chat_archive(corrupt_arc)
            self.assertEqual((meta, msgs, seen, last_id), ({}, [], set(), 0))

            corrupt_list = tmp_path / "chats_list.json"
            corrupt_list.write_text("{broken", encoding="utf-8")
            store = ChatListStore(corrupt_list, out_dir)
            self.assertEqual(store.list_chats(), [])

            # Non-blocking TelethonManager.check_status while _op_lock is held
            cfg_local = self._make_cfg(tmp)
            cfg_local.TG_API_ID = 12345
            cfg_local.TG_API_HASH = "0123456789abcdef0123456789abcdef"
            cfg_local.ensure_dirs()
            mgr = TelethonManager(cfg_local, client_factory=lambda s: FakeAuthClient(session_str=s))
            mgr.save_session_string("valid-session")

            async def _check_nonblocking():
                st_initial = await mgr.check_status()
                self.assertTrue(st_initial.authorized)
                self.assertEqual(st_initial.username, "tester")
                async with mgr._op_lock:
                    st_busy = await asyncio.wait_for(mgr.check_status(), timeout=0.2)
                    self.assertTrue(st_busy.authorized)
                    self.assertEqual(st_busy.username, "tester")

            asyncio.run(_check_nonblocking())


class MultiChatAddRemoveTests(unittest.TestCase):
    def test_split_chat_references_and_batch_store_ops(self) -> None:
        from src.chat_store import ChatListStore, split_chat_references

        tokens = split_chat_references("  @chat_one, https://t.me/chat_two;\nchat_three\t@chat_one ")
        self.assertEqual(
            tokens,
            ["@chat_one", "https://t.me/chat_two", "chat_three", "@chat_one"],
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            store = ChatListStore(os.path.join(tmpdir, "chats.json"), archive_dir=os.path.join(tmpdir, "archives"))
            store.add_chat("preset")
            added, existed, errors = store.add_chats(
                ["@alpha", "https://t.me/beta", "alpha", "@preset", "bad token!", "ab"]
            )
            self.assertEqual(added, ["alpha", "beta"])
            self.assertEqual(existed, ["preset"])
            self.assertEqual(len(errors), 2)
            self.assertEqual([c["username"] for c in store.list_chats()], ["preset", "alpha", "beta"])

            # Create archive files to verify delete_archive=True
            os.makedirs(os.path.join(tmpdir, "archives"), exist_ok=True)
            alpha_file = os.path.join(tmpdir, "archives", "alpha.json")
            beta_file = os.path.join(tmpdir, "archives", "beta.json")
            with open(alpha_file, "w", encoding="utf-8") as f:
                f.write("{}")
            with open(beta_file, "w", encoding="utf-8") as f:
                f.write("{}")

            removed, not_found, rm_errors = store.remove_chats(
                ["@alpha", "https://t.me/gamma", "ab"], delete_archive=True
            )
            self.assertEqual(removed, ["alpha"])
            self.assertEqual(not_found, ["gamma"])
            self.assertEqual(len(rm_errors), 1)
            self.assertFalse(os.path.exists(alpha_file))
            self.assertTrue(os.path.exists(beta_file))
            self.assertEqual([c["username"] for c in store.list_chats()], ["preset", "beta"])

    def test_finish_add_chat_multiple_runs_batch_sync_only_for_newly_added(self) -> None:
        import bot
        from src.chat_store import ChatListStore

        with tempfile.TemporaryDirectory() as tmpdir:
            store = ChatListStore(os.path.join(tmpdir, "chats.json"), archive_dir=os.path.join(tmpdir, "archives"))
            store.add_chat("existing_chat")

            sent_messages = []
            batch_sync_calls = []

            async def fake_send(bot_obj, chat_id, text, **kwargs):
                sent_messages.append(text)
                return SimpleNamespace(chat=SimpleNamespace(id=chat_id), message_id=len(sent_messages))

            async def fake_batch_sync(
                bot_obj,
                notify_chat_ids,
                trigger_label,
                interactive_chat_id=None,
                only_usernames=None,
                **kwargs,
            ):
                batch_sync_calls.append((notify_chat_ids, trigger_label, interactive_chat_id, only_usernames))

            fake_telethon = SimpleNamespace(
                has_credentials=lambda: True,
                has_saved_session=lambda: True,
            )
            fake_drive = SimpleNamespace(
                has_credentials=lambda: True,
                has_authorized_token=lambda: True,
                get_cached_status=lambda: SimpleNamespace(
                    configured=True,
                    authorized=True,
                    root_folder_name="tg-sum-bot",
                    root_folder_url="https://drive.google.com/drive/folders/test",
                ),
            )

            class FakeState:
                async def clear(self):
                    return None

            with (
                patch.object(bot, "send_safe_message", side_effect=fake_send),
                patch.object(bot, "perform_batch_sync", side_effect=fake_batch_sync),
                patch.object(bot, "is_sync_busy", return_value=False),
            ):
                ok = asyncio.run(
                    bot._finish_add_chat(
                        SimpleNamespace(),
                        555,
                        "@new_one, https://t.me/existing_chat @new_two invalid!",
                        FakeState(),
                        active_telethon=fake_telethon,
                        active_gdrive=fake_drive,
                        active_chat_store=store,
                    )
                )

            self.assertTrue(ok)
            self.assertEqual([c["username"] for c in store.list_chats()], ["existing_chat", "new_one", "new_two"])
            self.assertTrue(any("Добавлены чаты (2)" in m for m in sent_messages))
            self.assertTrue(any("Уже были в списке" in m and "@existing_chat" in m for m in sent_messages))
            self.assertTrue(any("Пропущены (1)" in m for m in sent_messages))
            self.assertEqual(
                batch_sync_calls,
                [([555], "📥 Первичная выгрузка (2 новых чатов)", 555, ["new_one", "new_two"])],
            )

    def test_build_remove_keyboard_multiselect(self) -> None:
        import bot

        chats = [{"username": "alpha"}, {"username": "beta"}]
        kb_empty = bot.build_remove_keyboard(chats, selected=set())
        flat_empty = [(b.text, b.callback_data) for row in kb_empty.inline_keyboard for b in row]
        self.assertIn(("⬜️ @alpha", "rm_tog:alpha"), flat_empty)
        self.assertIn(("⬜️ @beta", "rm_tog:beta"), flat_empty)
        self.assertIn(("☑️ Выбрать все", "rm_all"), flat_empty)
        self.assertFalse(any(cb == "rm_apply" for _, cb in flat_empty))

        kb_sel = bot.build_remove_keyboard(chats, selected={"alpha"})
        flat_sel = [(b.text, b.callback_data) for row in kb_sel.inline_keyboard for b in row]
        self.assertIn(("☑️ @alpha", "rm_tog:alpha"), flat_sel)
        self.assertIn(("⬜️ @beta", "rm_tog:beta"), flat_sel)
        self.assertIn(("🗑 Удалить выбранные (1)", "rm_apply"), flat_sel)
        self.assertIn(("⬜️ Снять выбор", "rm_none"), flat_sel)

    def test_cmd_download_and_cb_menu_download_only_sync_all(self) -> None:
        import bot
        from src.chat_store import ChatListStore
        from src.scheduler import ScheduleStore

        with tempfile.TemporaryDirectory() as tmpdir:
            store = ChatListStore(os.path.join(tmpdir, "chats.json"), archive_dir=os.path.join(tmpdir, "archives"))
            store.add_chats(["@alpha", "@beta"])
            sched = ScheduleStore(Path(tmpdir) / "schedule.json", "UTC")

            sent = []
            edited = []

            async def fake_send(bot_obj, chat_id, text, reply_markup=None, **kwargs):
                sent.append((text, reply_markup))
                return SimpleNamespace(chat=SimpleNamespace(id=chat_id), message_id=len(sent))

            async def fake_edit(msg, text, reply_markup=None, **kwargs):
                edited.append((text, reply_markup))
                return True

            class FakeState:
                async def clear(self):
                    return None

            fake_mgr = SimpleNamespace(
                has_credentials=lambda: False,
                has_saved_session=lambda: False,
                is_locked=lambda: False,
            )
            fake_gdrive = SimpleNamespace(
                get_cached_status=lambda: SimpleNamespace(
                    configured=False,
                    authorized=False,
                    root_folder_name=None,
                    root_folder_url=None,
                )
            )
            msg = SimpleNamespace(
                from_user=SimpleNamespace(id=111),
                chat=SimpleNamespace(id=111),
                bot=SimpleNamespace(),
            )
            cmd = SimpleNamespace(args="")

            answered = []

            async def fake_cb_answer(text=None, show_alert=False):
                answered.append((text, show_alert))

            cb = SimpleNamespace(
                from_user=SimpleNamespace(id=111),
                message=SimpleNamespace(chat=SimpleNamespace(id=111), bot=SimpleNamespace()),
                answer=fake_cb_answer,
            )

            with (
                patch.object(bot, "is_user_allowed", return_value=True),
                patch.object(bot, "chat_store", store),
                patch.object(bot, "telethon_mgr", fake_mgr),
                patch.object(bot, "gdrive_mgr", fake_gdrive),
                patch.object(bot, "schedule_store", sched),
                patch.object(bot, "send_safe_message", side_effect=fake_send),
                patch.object(bot, "_safe_edit_text", side_effect=fake_edit),
            ):
                asyncio.run(bot.cmd_download(msg, cmd, FakeState()))
                asyncio.run(bot.cb_menu_download(cb))

            self.assertEqual(len(sent), 1)
            sent_text, sent_kb = sent[0]
            self.assertNotIn("Выберите чат", sent_text)
            sent_btns = [(b.text, b.callback_data) for row in sent_kb.inline_keyboard for b in row]
            self.assertEqual(
                sent_btns,
                [("🔄 Синхронизировать все", "dl:__all__"), ("⬅️ Назад", "menu:refresh")],
            )

            self.assertEqual(len(edited), 1)
            edited_text, edited_kb = edited[0]
            self.assertNotIn("Выберите чат", edited_text)
            edited_btns = [(b.text, b.callback_data) for row in edited_kb.inline_keyboard for b in row]
            self.assertEqual(
                [(b.text, b.callback_data) for b in edited_kb.inline_keyboard[0]],
                [("💬 Чаты (2)", "menu:chats"), ("⚙️ Настройки", "menu:settings")],
            )
            self.assertNotIn(("🔄 Синхронизировать все", "dl:__all__"), edited_btns)
            self.assertFalse(any(cb_data.startswith("dl:") and cb_data != "dl:__all__" for _, cb_data in edited_btns))
            self.assertNotIn("menu:download", [cb_data for _, cb_data in edited_btns])

            batch_calls = []

            async def fake_batch_sync(*args, **kwargs):
                batch_calls.append((args, kwargs))
                return "ok", "done"

            async def _run_dl_all() -> None:
                cb_dl = SimpleNamespace(
                    from_user=SimpleNamespace(id=111),
                    data="dl:__all__",
                    message=SimpleNamespace(chat=SimpleNamespace(id=111), bot=SimpleNamespace()),
                    answer=fake_cb_answer,
                )
                with (
                    patch.object(bot, "is_user_allowed", return_value=True),
                    patch.object(bot, "is_sync_busy", return_value=False),
                    patch.object(bot, "perform_batch_sync", side_effect=fake_batch_sync),
                ):
                    await bot.cb_download_chat(cb_dl)
                    if bot._active_sync_task is not None:
                        await bot._active_sync_task

            asyncio.run(_run_dl_all())
            self.assertEqual(len(batch_calls), 1)
            self.assertIs(batch_calls[0][1].get("run_digest"), False)


class ResourceOptimizationTests(unittest.TestCase):
    def test_archive_pruning_header_read_and_incremental_totals(self) -> None:
        from src.chat_downloader import (
            load_chat_archive,
            prune_chat_archive,
            read_chat_archive_header,
            save_chat_archive_atomic,
        )

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            archive_path = tmp_path / "bigchat.json"
            big_messages = [
                {
                    "id": i,
                    "type": "message",
                    "date": "2026-11-10T10:00:00+00:00",
                    "date_unixtime": "1794304800",
                    "from": "Alice",
                    "from_id": "user1",
                    "reply_to_message_id": None,
                    "link": f"https://t.me/bigchat/{i}",
                    "text": f"Сообщение #{i} " + ("текст " * 30),
                }
                for i in range(1, 101)
            ]
            save_chat_archive_atomic(
                archive_path=archive_path,
                chat_id=12345,
                chat_title="Big Chat",
                chat_type="public_supergroup",
                username="bigchat",
                last_message_id=100,
                messages=big_messages,
                topics={"10": "Общее"},
            )
            size_before = archive_path.stat().st_size
            self.assertGreater(size_before, 10_000)

            # Быстрое чтение заголовка без парсинга messages
            header = read_chat_archive_header(archive_path)
            self.assertEqual(header["name"], "Big Chat")
            self.assertEqual(header["total_messages"], 100)
            self.assertEqual(header["last_message_id"], 100)
            self.assertEqual(header["topics"], {"10": "Общее"})

            # Частичная очистка: сообщения <= 95 удаляются, 96..100 остаются на диске
            changed = prune_chat_archive(archive_path, up_to_id=95)
            self.assertTrue(changed)
            size_after_partial = archive_path.stat().st_size
            self.assertLess(size_after_partial, size_before // 4)

            meta, msgs, _, last_id = load_chat_archive(archive_path)
            self.assertEqual([m["id"] for m in msgs], [96, 97, 98, 99, 100])
            self.assertEqual(meta["pruned_messages_count"], 95)
            self.assertEqual(meta["pruned_up_to_id"], 95)
            self.assertEqual(meta["total_messages"], 100)
            self.assertEqual(last_id, 100)

            # Полная очистка до 100 оставляет только компактные метаданные
            self.assertTrue(prune_chat_archive(archive_path, up_to_id=100))
            self.assertLess(archive_path.stat().st_size, 600)
            self.assertFalse(prune_chat_archive(archive_path, up_to_id=100))

            # Новая дозагрузка поверх сжатого архива корректно считает total_messages = 100 + 2 = 102
            entity = Channel(id=12345, username="bigchat", title="Big Chat", megagroup=True)
            sender = SimpleNamespace(id=1, first_name="Alice", last_name="", username="alice")
            client = FakeTelethonClient(
                entity,
                [
                    FakeTelethonMessage(101, "Новое 101", 1_794_305_000, sender=sender),
                    FakeTelethonMessage(102, "Новое 102", 1_794_305_100, sender=sender),
                ],
            )
            res = asyncio.run(sync_single_chat(client, "bigchat", tmp_path))
            self.assertEqual(res["new_messages"], 2)
            self.assertEqual(res["total_messages"], 102)
            self.assertEqual(res["last_message_id"], 102)

    def test_startup_archive_pruning_only_compacts_live_chats(self) -> None:
        from src.chat_downloader import save_chat_archive_atomic

        with tempfile.TemporaryDirectory() as tmp:
            storage = Path(tmp) / "storage"
            cfg_local = BotConfig(
                TELEGRAM_BOT_TOKEN="tok",
                STORAGE_DIR=storage,
                CHATS_SEED_PATH=Path(tmp) / "chats.txt",
                CHATS_LIST_PATH=storage / "chats_list.json",
                CHATS_ARCHIVE_DIR=storage / "chats",
                EXPORTS_DIR=storage / "exports",
                TELETHON_SESSION_FILE=storage / "telethon_session.txt",
                GDRIVE_TOKEN_PATH=storage / "gdrive_token.json",
                GDRIVE_CONFIG_PATH=storage / "gdrive_config.json",
                SCHEDULE_CONFIG_PATH=storage / "schedule_settings.json",
            )
            cfg_local.ensure_dirs()
            cfg_local.CHATS_SEED_PATH.write_text("", encoding="utf-8")
            store = ChatListStore(cfg_local.CHATS_LIST_PATH, cfg_local.CHATS_ARCHIVE_DIR, cfg_local.CHATS_SEED_PATH)
            store.add_chats(["@exported_chat", "@pending_chat"])
            store.update_live_doc_state(
                "exported_chat",
                archive_exported_last_id=80,
                live_doc_id="doc_1",
                live_doc_url="https://docs.google.com/document/d/doc_1/edit",
                live_doc_name="exported_chat_live",
                live_doc_part=1,
                live_doc_last_id=80,
            )

            sample_msgs = [
                {
                    "id": i,
                    "type": "message",
                    "date": "2026-11-10T10:00:00+00:00",
                    "date_unixtime": "1794304800",
                    "from": "User",
                    "from_id": "user1",
                    "reply_to_message_id": None,
                    "link": f"https://t.me/x/{i}",
                    "text": "Большое сообщение " * 25,
                }
                for i in range(1, 81)
            ]
            exp_path = cfg_local.CHATS_ARCHIVE_DIR / "exported_chat.json"
            pend_path = cfg_local.CHATS_ARCHIVE_DIR / "pending_chat.json"
            save_chat_archive_atomic(exp_path, 1, "Exported", "public_channel", "exported_chat", 80, sample_msgs)
            save_chat_archive_atomic(pend_path, 2, "Pending", "public_channel", "pending_chat", 80, sample_msgs)
            pend_size_before = pend_path.stat().st_size

            reclaimed = asyncio.run(
                bot._prune_exported_archives_on_startup(active_chat_store=store, active_cfg=cfg_local)
            )
            self.assertGreater(reclaimed, 10_000)
            self.assertLess(exp_path.stat().st_size, 600)
            self.assertEqual(pend_path.stat().st_size, pend_size_before)

    def test_telethon_batch_session_reuses_single_client_and_scheduler_cache(self) -> None:
        from src.memory_utils import release_unused_memory
        from src.scheduler import ScheduleStore, _compute_idle_sleep_seconds

        created_clients = []

        class CountingClient:
            def __init__(self, session_str: str) -> None:
                self.session_str = session_str
                self.connect_calls = 0
                self.disconnect_calls = 0
                created_clients.append(self)

            async def connect(self) -> None:
                self.connect_calls += 1

            async def disconnect(self) -> None:
                self.disconnect_calls += 1

            async def is_user_authorized(self) -> bool:
                return True

            async def get_entity(self, username: str):
                return Channel(id=100, username=username, title=username, broadcast=True)

            async def iter_messages(self, entity, min_id=0, reverse=True, limit=None):
                if False:
                    yield None

        with tempfile.TemporaryDirectory() as tmp:
            storage = Path(tmp) / "storage"
            cfg_local = BotConfig(
                TELEGRAM_BOT_TOKEN="tok",
                TG_API_ID=123456,
                TG_API_HASH="abcdef",
                STORAGE_DIR=storage,
                CHATS_ARCHIVE_DIR=storage / "chats",
                EXPORTS_DIR=storage / "exports",
                TELETHON_SESSION_FILE=storage / "telethon_session.txt",
                SCHEDULE_CONFIG_PATH=storage / "schedule_settings.json",
            )
            cfg_local.ensure_dirs()
            mgr = TelethonManager(cfg_local, client_factory=CountingClient)
            mgr.save_session_string("sess_token")

            async def _run_batch():
                async with mgr.batch_session():
                    await mgr.sync_chat("chan_one", cfg_local.CHATS_ARCHIVE_DIR)
                    await mgr.sync_chat("chan_two", cfg_local.CHATS_ARCHIVE_DIR)

            asyncio.run(_run_batch())
            self.assertEqual(len(created_clients), 1)
            self.assertEqual(created_clients[0].connect_calls, 1)
            self.assertEqual(created_clients[0].disconnect_calls, 1)

            # Проверка кэширования и адаптивного сна планировщика
            sched = ScheduleStore(cfg_local.SCHEDULE_CONFIG_PATH, "UTC")
            wake = asyncio.Event()
            sched.attach_wake_event(wake)
            st_off = sched.load()
            self.assertEqual(_compute_idle_sleep_seconds(st_off, min_interval=20.0, max_interval=300.0), 300.0)
            self.assertFalse(wake.is_set())
            sched.update(enabled=True, interval_hours=6)
            self.assertTrue(wake.is_set())
            self.assertTrue(sched.load().enabled)

            release_unused_memory()


class PublicOnlyAndVerificationTests(unittest.TestCase):
    def test_private_chat_inputs_rejected_and_legacy_ignored(self) -> None:
        from src.chat_downloader import is_private_chat_key, normalize_username, resolve_chat_entity
        from src.chat_store import ChatListStore

        self.assertTrue(is_private_chat_key("priv_c_1987654321"))
        self.assertFalse(is_private_chat_key("public_chat"))

        for bad_ref in (
            "https://t.me/c/1987654321/42",
            "t.me/c/123456/7",
            "priv_c_1987654321",
            "priv_g_555111",
            "priv_u_777888",
            "https://t.me/+AbCdEfGhIjK",
            "https://t.me/joinchat/AbCdEfGhIjK",
        ):
            with self.assertRaises(ValueError, msg=f"clean_chat_reference must reject {bad_ref}"):
                clean_chat_reference(bad_ref)
            with self.assertRaises(ValueError, msg=f"normalize_username must reject {bad_ref}"):
                normalize_username(bad_ref)

        with tempfile.TemporaryDirectory() as tmp:
            storage = Path(tmp) / "storage"
            arch_dir = storage / "chats"
            arch_dir.mkdir(parents=True)
            list_path = storage / "chats_list.json"
            list_path.write_text(
                json.dumps(
                    {
                        "version": 1,
                        "chats": [
                            {"username": "uy_news", "title": "Новости"},
                            {"username": "priv_c_777", "title": "Старый приватный", "is_private": True},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            store = ChatListStore(list_path, arch_dir)
            self.assertEqual([c["username"] for c in store.list_chats()], ["uy_news"])
            added, already, errors = store.add_chats(["priv_c_999", "https://t.me/c/12345/6", "@uy_chat"])
            self.assertEqual(added, ["uy_chat"])
            self.assertEqual(already, [])
            self.assertEqual(len(errors), 2)

            with self.assertRaises(ValueError):
                asyncio.run(resolve_chat_entity(SimpleNamespace(), "priv_c_777"))

    def test_verify_public_chats_and_finish_add_chat_blocks_private_users_and_missing(self) -> None:
        from telethon.errors import ChannelPrivateError, UsernameNotOccupiedError

        class Chat:
            def __init__(self, id: int, title: str) -> None:
                self.id = id
                self.title = title

        class User:
            def __init__(self, id: int, first_name: str, username: str, bot: bool = False) -> None:
                self.id = id
                self.first_name = first_name
                self.username = username
                self.bot = bot

        entities = {
            "uy_news": Channel(id=200200, username="uy_news", title="Public News", broadcast=True),
            "uy_chat": Channel(id=200201, username="uy_chat", title="Public Group", megagroup=True),
            "helper_bot": User(id=400600, first_name="HelperBot", username="helper_bot", bot=True),
            "basic_grp": Chat(id=300300, title="Private Basic Group"),
            "hidden_chan": Channel(id=200999, username=None, title="Hidden Channel", broadcast=True),
        }

        class VerifyClient:
            def __init__(self, session_str: str) -> None:
                self.session_str = session_str

            async def connect(self) -> None:
                pass

            async def disconnect(self) -> None:
                pass

            async def is_user_authorized(self) -> bool:
                return True

            async def get_entity(self, target: str):
                key = str(target).lstrip("@").lower()
                if key == "missing_chat":
                    raise UsernameNotOccupiedError(request=None)
                if key == "closed_chan":
                    raise ChannelPrivateError(request=None)
                if key in entities:
                    return entities[key]
                raise UsernameNotOccupiedError(request=None)

        with tempfile.TemporaryDirectory() as tmp:
            storage = Path(tmp) / "storage"
            cfg_local = BotConfig(
                TELEGRAM_BOT_TOKEN="tok",
                TG_API_ID=123456,
                TG_API_HASH="abcdef",
                STORAGE_DIR=storage,
                CHATS_ARCHIVE_DIR=storage / "chats",
                EXPORTS_DIR=storage / "exports",
                TELETHON_SESSION_FILE=storage / "telethon_session.txt",
            )
            cfg_local.ensure_dirs()
            mgr = TelethonManager(cfg_local, client_factory=VerifyClient)
            mgr.save_session_string("valid_session")

            verified, rejected = asyncio.run(
                mgr.verify_public_chats(
                    ["uy_news", "uy_chat", "helper_bot", "basic_grp", "hidden_chan", "missing_chat", "closed_chan"]
                )
            )
            self.assertEqual(verified, ["uy_news", "uy_chat"])
            rej_map = dict(rejected)
            self.assertIn("helper_bot", rej_map)
            self.assertIn("basic_grp", rej_map)
            self.assertIn("hidden_chan", rej_map)
            self.assertIn("missing_chat", rej_map)
            self.assertIn("closed_chan", rej_map)

            # _finish_add_chat принимает только проверенные публичные и отклоняет всё остальное
            store = ChatListStore(storage / "chats_list.json", cfg_local.CHATS_ARCHIVE_DIR)
            gm = SimpleNamespace(
                has_credentials=lambda: False,
                has_authorized_token=lambda: False,
                get_cached_status=lambda: SimpleNamespace(configured=False, authorized=False),
            )
            sent: list[str] = []

            async def fake_send(bot_obj, chat_id, text, **kw):
                sent.append(text)
                return SimpleNamespace(chat=SimpleNamespace(id=chat_id), message_id=len(sent))

            class DummyState:
                async def clear(self):
                    pass

            with patch.object(bot, "send_safe_message", side_effect=fake_send):
                ok = asyncio.run(
                    bot._finish_add_chat(
                        SimpleNamespace(),
                        111,
                        "@uy_news @helper_bot https://t.me/c/12345/1 @uy_chat",
                        DummyState(),
                        active_telethon=mgr,
                        active_gdrive=gm,
                        active_chat_store=store,
                        active_cfg=cfg_local,
                    )
                )
            self.assertTrue(ok)
            self.assertEqual([c["username"] for c in store.list_chats()], ["uy_news", "uy_chat"])
            self.assertTrue(any("Пропущены (2)" in m for m in sent))

            # Если переданы только приватные/несуществующие ссылки -> False
            sent.clear()
            with patch.object(bot, "send_safe_message", side_effect=fake_send):
                bad_ok = asyncio.run(
                    bot._finish_add_chat(
                        SimpleNamespace(),
                        111,
                        "https://t.me/c/12345/1 @missing_chat @helper_bot",
                        DummyState(),
                        active_telethon=mgr,
                        active_gdrive=gm,
                        active_chat_store=store,
                        active_cfg=cfg_local,
                    )
                )
            self.assertFalse(bad_ok)
            self.assertTrue(any("Не удалось добавить ни одного публичного чата" in m for m in sent))

    def test_public_only_ui_has_no_private_buttons_or_filters(self) -> None:
        chats = [
            {"username": "alpha", "title": "Alpha Public", "chat_type": "public_channel"},
            {"username": "beta", "title": "Beta Chat", "chat_type": "public_supergroup"},
        ]
        rm_kb = bot.build_remove_keyboard(chats, selected={"alpha"})
        rm_cbs = [btn.callback_data for row in rm_kb.inline_keyboard for btn in row]
        self.assertIn("rm_tog:alpha", rm_cbs)
        self.assertIn("rm_tog:beta", rm_cbs)
        self.assertFalse(any(cb and cb.startswith("rm_flt:") for cb in rm_cbs))

        _, chats_kb = bot.build_chats_menu_view(chats)
        chats_cbs = [btn.callback_data for row in chats_kb.inline_keyboard for btn in row]
        self.assertIn("menu:add", chats_cbs)
        self.assertIn("menu:list:public:0", chats_cbs)
        self.assertNotIn("menu:add_private", chats_cbs)
        self.assertNotIn("menu:list:private:0", chats_cbs)

        with tempfile.TemporaryDirectory() as tmp:
            storage = Path(tmp) / "storage"
            cfg_local = BotConfig(TELEGRAM_BOT_TOKEN="tok", STORAGE_DIR=storage)
            mgr = TelethonManager(cfg_local)
            gd = GoogleDriveManager(cfg_local)
            menu_text = bot.build_main_menu_text(chats, mgr, gdrive=gd)
            self.assertIn("публичные источники", menu_text.lower())
            self.assertNotIn("приватных", menu_text.lower())

            pub_text, pub_kb = bot.build_chat_list_view(chats, "public")
            self.assertIn("Каналы", pub_text)
            self.assertIn("Чаты", pub_text)
            self.assertIn("@alpha", pub_text)
            pub_cbs = [btn.callback_data for row in pub_kb.inline_keyboard for btn in row]
            self.assertNotIn("menu:list:private:0", pub_cbs)


class DigestChannelTests(unittest.TestCase):
    def test_digest_store_and_target_matching(self) -> None:
        from src.digest_store import DigestStore

        with tempfile.TemporaryDirectory() as tmp:
            store = DigestStore(Path(tmp) / "digest_settings.json")
            empty = store.load()
            self.assertFalse(empty.enabled)
            self.assertFalse(empty.is_ready_to_publish())

            with self.assertRaises(ValueError):
                store.update(enabled=True)

            saved = store.set_target_channel(
                chat_id=-100999888,
                title="Пульс Уругвая · Сводки",
                username="uy_pulse",
                auto_enable=True,
            )
            self.assertTrue(saved.is_ready_to_publish())
            self.assertTrue(saved.matches_target_channel(username="@UY_PULSE"))
            self.assertTrue(saved.matches_target_channel(chat_id=999888))
            self.assertTrue(saved.matches_target_channel(chat_id=-100999888))
            self.assertFalse(saved.matches_target_channel(username="uruguays", chat_id=12345))

            store.commit_digest_run(
                new_cursors={"uruguays": 500},
                new_recent_items={"uruguays": ["Курс доллара вырос"]},
                status="ok",
                summary="1/1",
                model_used="gemini-flash-latest",
                input_tokens=1200,
                output_tokens=300,
            )
            after_commit = store.load()
            self.assertEqual(after_commit.cursors["uruguays"], 500)
            self.assertEqual(after_commit.total_runs, 1)
            self.assertEqual(after_commit.total_input_tokens, 1200)
            self.assertEqual(after_commit.total_output_tokens, 300)

            # Ошибка не сдвигает курсор и не увеличивает total_runs
            store.record_run_result(status="error", summary="HTTP 503")
            after_err = store.load()
            self.assertEqual(after_err.cursors["uruguays"], 500)
            self.assertEqual(after_err.total_runs, 1)
            self.assertEqual(after_err.last_run_status, "error")

    def test_digest_prep_public_only_noise_ads_threads_and_batches(self) -> None:
        from src.chat_downloader import save_chat_archive_atomic
        from src.digest_prep import pack_sources_into_batches, prepare_public_digest_input
        from src.digest_store import DigestSettings

        now_dt = datetime.now(timezone.utc)
        now_ts = int(now_dt.timestamp())

        with tempfile.TemporaryDirectory() as tmp:
            storage = Path(tmp) / "storage"
            archive_dir = storage / "chats"
            archive_dir.mkdir(parents=True)
            seed = Path(tmp) / "chats.txt"
            seed.write_text("", encoding="utf-8")

            cs = ChatListStore(storage / "chats_list.json", archive_dir, seed)
            cs.add_chats(["@uy_news", "@uy_chat", "@uy_pulse"])
            # Подмешиваем устаревший приватный чат в mock-обёртку, чтобы проверить защиту digest_prep
            orig_list_chats = cs.list_chats

            def _list_with_legacy_priv():
                return orig_list_chats() + [
                    {
                        "username": "priv_c_777",
                        "chat_id": 777,
                        "is_private": True,
                        "title": "Приватный чат",
                        "chat_type": "private_supergroup",
                    }
                ]

            cs.list_chats = _list_with_legacy_priv

            # Канал: 1 нормальная новость + 1 реклама
            save_chat_archive_atomic(
                archive_path=archive_dir / "uy_news.json",
                chat_id=101,
                chat_title="Новости Уругвая",
                chat_type="public_channel",
                username="uy_news",
                last_message_id=20,
                messages=[
                    {
                        "id": 19,
                        "date_unixtime": str(now_ts - 3600),
                        "from": "Новости Уругвая",
                        "text": "В Монтевидео открылась новая велодорожка на Рамбле.",
                    },
                    {
                        "id": 20,
                        "date_unixtime": str(now_ts - 1800),
                        "from": "Новости Уругвая",
                        "text": "Скидка 50% на курсы! #реклама erid: 2Vtzqw12345",
                    },
                ],
            )

            # Чат: старое родительское сообщение (12ч назад) + ответ на него в окне + шум + шум, на который ответили
            save_chat_archive_atomic(
                archive_path=archive_dir / "uy_chat.json",
                chat_id=102,
                chat_title="Чат переезда",
                chat_type="public_supergroup",
                username="uy_chat",
                last_message_id=55,
                topics={"10": "Банки"},
                messages=[
                    {
                        "id": 40,
                        "date_unixtime": str(now_ts - 12 * 3600),
                        "from": "Иван",
                        "text": "Кто недавно открывал счёт в BROU по новому паспорту?",
                        "topic_id": 10,
                    },
                    {
                        "id": 51,
                        "date_unixtime": str(now_ts - 2 * 3600),
                        "from": "Анна",
                        "text": "Да, вчера открыла за 20 минут, нужна седула и подтверждение адреса.",
                        "reply_to_message_id": 40,
                        "topic_id": 10,
                    },
                    {
                        "id": 52,
                        "date_unixtime": str(now_ts - 3600),
                        "from": "Петр",
                        "text": "спасибо!",
                    },
                    {
                        "id": 53,
                        "date_unixtime": str(now_ts - 3500),
                        "from": "Мария",
                        "text": "+++",
                    },
                    {
                        "id": 54,
                        "date_unixtime": str(now_ts - 3400),
                        "from": "Олег",
                        "text": "да",
                    },
                    {
                        "id": 55,
                        "date_unixtime": str(now_ts - 3300),
                        "from": "Елена",
                        "text": "Уточните, в каком именно отделении открывали?",
                        "reply_to_message_id": 54,
                    },
                ],
            )

            # Приватный чат и сам целевой канал — не должны попасть
            save_chat_archive_atomic(
                archive_path=archive_dir / "priv_c_777.json",
                chat_id=777,
                chat_title="Приватный чат",
                chat_type="private_supergroup",
                username="priv_c_777",
                last_message_id=5,
                messages=[
                    {"id": 5, "date_unixtime": str(now_ts - 600), "from": "X", "text": "Секретное сообщение"}
                ],
            )
            save_chat_archive_atomic(
                archive_path=archive_dir / "uy_pulse.json",
                chat_id=999888,
                chat_title="Пульс Уругвая · Сводки",
                chat_type="public_channel",
                username="uy_pulse",
                last_message_id=5,
                messages=[
                    {"id": 5, "date_unixtime": str(now_ts - 600), "from": "Пульс", "text": "Прошлый дайджест"}
                ],
            )

            dcfg = DigestSettings(
                enabled=True,
                target_channel_id=-100999888,
                target_channel_username="uy_pulse",
                target_channel_title="Пульс Уругвая · Сводки",
                filter_ads=True,
            )

            prep = prepare_public_digest_input(
                chat_store=cs,
                archive_dir=archive_dir,
                digest_settings=dcfg,
                lookback_hours=8,
                dry_run=False,
                now_utc=now_dt,
            )

            self.assertEqual(prep.total_public_sources, 2)
            self.assertEqual(prep.skipped_private_count, 1)
            keys = [s.username for s in prep.sources]
            self.assertEqual(keys, ["uy_news", "uy_chat"])

            news_src = prep.sources[0]
            self.assertTrue(news_src.is_channel)
            self.assertEqual(news_src.skipped_ads, 1)
            self.assertEqual(list(news_src.index_map.keys()), ["M1"])
            self.assertEqual(news_src.index_map["M1"].msg_id, 19)

            chat_src = prep.sources[1]
            self.assertFalse(chat_src.is_channel)
            # #52 ("спасибо!") и #53 ("+++") отфильтрованы, а #54 ("да") оставлен, т.к. на него ответил #55
            kept_ids = [m.msg_id for m in chat_src.messages]
            self.assertEqual(kept_ids, [51, 54, 55])
            # Родительский контекст из #40 (вне 8ч окна) подтянут в блок
            self.assertIn("контекст родителя", chat_src.formatted_block)
            self.assertIn("ветка: Банки", chat_src.formatted_block)
            self.assertIn("ответ на [M2]", chat_src.formatted_block)

            batches = pack_sources_into_batches(prep.sources, max_batch_tokens=20_000)
            self.assertEqual(len(batches), 1)
            self.assertEqual(len(batches[0]), 2)

    def test_digest_llm_fallback_and_structured_json(self) -> None:
        from src.digest_llm import GeminiDigestClient
        from src.digest_prep import IndexedMessage, PreparedSource

        calls: list[str] = []

        async def fake_request(model: str, payload: dict) -> tuple[int, str]:
            calls.append(model)
            if model == "gemini-flash-latest":
                return 429, json.dumps({"error": {"message": "Quota exceeded"}})
            if model == "gemini-3.7-flash":
                return 404, json.dumps({"error": {"message": "Model not found"}})
            body = {
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": "```json\n"
                                    + json.dumps(
                                        {
                                            "sources": [
                                                {
                                                    "source_key": "uruguays",
                                                    "items": [
                                                        {
                                                            "text": "Новая дорога открыта.",
                                                            "source_ids": ["M1"],
                                                        }
                                                    ],
                                                }
                                            ]
                                        },
                                        ensure_ascii=False,
                                    )
                                    + "\n```"
                                }
                            ]
                        }
                    }
                ],
                "usageMetadata": {
                    "promptTokenCount": 500,
                    "candidatesTokenCount": 80,
                    "thoughtsTokenCount": 20,
                },
            }
            return 200, json.dumps(body)

        src = PreparedSource(
            username="uruguays",
            title="Уругвай",
            chat_type="public_channel",
            is_channel=True,
            total_new_messages=1,
            kept_messages=1,
            max_msg_id=10,
            min_unixtime=1000,
            max_unixtime=2000,
            index_map={
                "M1": IndexedMessage(
                    tag="M1",
                    msg_id=10,
                    chat_username="uruguays",
                    url="https://t.me/uruguays/10",
                    author="Уругвай",
                    date_str="2026-11-22 10:00",
                    unixtime=1500,
                    text="Открыли новую дорогу.",
                )
            },
            formatted_block="=== ИСТОЧНИК: source_key=uruguays ===\n[M1] Открыли новую дорогу.",
            estimated_tokens=50,
        )

        client = GeminiDigestClient(
            api_key="test-key",
            primary_model="gemini-flash-latest",
            fallback_models=["gemini-3.7-flash", "gemini-3.5-flash-lite"],
            max_retries=0,
            request_fn=fake_request,
        )
        res = asyncio.run(client.generate_digest([src]))
        self.assertEqual(calls, ["gemini-flash-latest", "gemini-3.7-flash", "gemini-3.5-flash-lite"])
        self.assertEqual(res.primary_model_label, "gemini-3.5-flash-lite")
        self.assertEqual(res.input_tokens, 500)
        self.assertEqual(res.output_tokens, 100)
        self.assertEqual(len(res.raw_sources), 1)

        # Проверка цепочки: 503 -> следующая старшая модель 200 (без падения в lite)
        chain_calls: list[str] = []

        async def fake_chain_request(model: str, payload: dict) -> tuple[int, str]:
            chain_calls.append(model)
            if model == "gemini-flash-latest":
                return 503, json.dumps({"error": {"message": "High demand"}})
            return 200, json.dumps(
                {
                    "candidates": [
                        {
                            "content": {
                                "parts": [
                                    {
                                        "text": json.dumps(
                                            {"sources": [{"source_key": "uruguays", "items": [{"text": "Ок.", "source_ids": ["M1"]}]}]}
                                        )
                                    }
                                ]
                            }
                        }
                    ],
                    "usageMetadata": {"promptTokenCount": 100, "candidatesTokenCount": 20},
                }
            )

        chain_client = GeminiDigestClient(
            api_key="test-key",
            primary_model="gemini-flash-latest",
            fallback_models=["gemini-3.7-flash", "gemini-3.5-flash-lite"],
            max_retries=0,
            request_fn=fake_chain_request,
        )
        chain_res = asyncio.run(chain_client.generate_digest([src]))
        self.assertEqual(chain_calls, ["gemini-flash-latest", "gemini-3.7-flash"])
        self.assertEqual(chain_res.primary_model_label, "gemini-3.7-flash")

    def test_digest_verifier_anti_hallucination_and_html_split(self) -> None:
        from src.digest_prep import IndexedMessage, PreparedSource
        from src.digest_render import render_digest_messages, verify_digest_sources

        src_a = PreparedSource(
            username="chan_a",
            title="Канал A <Новости>",
            chat_type="public_channel",
            is_channel=True,
            total_new_messages=5,
            kept_messages=2,
            max_msg_id=102,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 101, "chan_a", "https://t.me/chan_a/101", "A", "2026-11-22 10:00", 1_795_340_000, "Пост 1"),
                "M2": IndexedMessage("M2", 102, "chan_a", "https://t.me/chan_a/102", "A", "2026-11-22 11:00", 1_795_343_600, "Пост 2"),
            },
        )
        src_b = PreparedSource(
            username="chat_b",
            title="Чат B",
            chat_type="public_supergroup",
            is_channel=False,
            total_new_messages=12,
            kept_messages=1,
            max_msg_id=501,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 501, "chat_b", "https://t.me/chat_b/501", "Bob", "2026-11-22 12:00", 1_795_347_200, "Обсуждение"),
            },
        )

        raw_llm = [
            {
                "source_key": "chan_a",
                "items": [
                    {
                        "text": "**Экономика:** Курс вырос <5%> [M1].",
                        "source_ids": ["M1", "M999"],  # M999 выдуман -> должен быть отброшен, M1 остаётся
                    },
                    {
                        "text": "Выдуманная новость без реального источника.",
                        "source_ids": ["M777"],  # полностью выдуман -> весь пункт удаляется!
                    },
                ],
            },
            {
                "source_key": "chat_b",
                "items": [
                    {
                        "text": "**Банки:** " + ("Подробный разбор условий переводов. " * 25),
                        "source_ids": ["m1"],
                    }
                ],
            },
            {
                "source_key": "invented_channel",
                "items": [{"text": "Несуществующий канал", "source_ids": ["M1"]}],
            },
        ]

        verified = verify_digest_sources(raw_llm, [src_a, src_b])
        self.assertEqual(len(verified), 2)
        self.assertEqual(len(verified[0].items), 1)
        self.assertEqual(verified[0].dropped_unverified_count, 1)
        self.assertEqual(verified[0].items[0].citations, [(101, "https://t.me/chan_a/101")])
        self.assertNotIn("[M1]", verified[0].items[0].text)

        # Проверка HTML-рендера (по умолчанию без названий чатов) и безопасного разбиения по границам каналов
        parts = render_digest_messages(
            verified,
            total_public_sources=3,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            timezone_name="America/Montevideo",
            channel_title="Пульс Уругвая · Сводки",
            dry_run=False,
            max_len=700,
        )
        self.assertGreaterEqual(len(parts), 2)
        joined = "\n".join(parts)
        self.assertIn("#Сводка за ", joined)
        self.assertNotIn("Пульс Уругвая · Сводки", joined)
        self.assertNotIn("в остальных без значимых обновлений", joined)
        self.assertNotIn("Канал A &lt;Новости&gt;", joined)
        self.assertNotIn(" — ", joined)
        self.assertIn("&lt;5%&gt;", joined)
        self.assertIn("<b>Экономика:</b>", joined)
        self.assertIn('href="https://t.me/chan_a/101"', joined)
        self.assertIn('href="https://t.me/chat_b/501"', joined)
        self.assertIn("Деньги, банки и налоги", joined)
        self.assertIn("Жизнь и опыт в Уругвае", joined)
        self.assertNotIn("Выдуманная новость", joined)
        self.assertNotIn("Несуществующий канал", joined)
        # Блок finance (chat_b) и блок general (chan_a) оказались в разных частях без разрыва внутри блока
        part_with_chat_b = next(i for i, p in enumerate(parts) if "chat_b" in p)
        part_with_chan_a = next(i for i, p in enumerate(parts) if "chan_a" in p)
        self.assertNotEqual(part_with_chat_b, part_with_chan_a)

        # При show_source_names=True названия источников безопасно экранируются и выводятся
        parts_named = render_digest_messages(
            verified,
            total_public_sources=3,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            timezone_name="America/Montevideo",
            max_len=700,
            show_source_names=True,
        )
        self.assertIn("Канал A &lt;Новости&gt;", "\n".join(parts_named))

    def test_safe_prune_and_unified_batch_sync_publishes_digest_and_dry_run(self) -> None:
        from src.chat_downloader import load_chat_archive, save_chat_archive_atomic
        from src.digest_llm import GeminiDigestClient
        from src.digest_store import DigestStore
        from src.gdrive_client import GDriveLiveSyncResult, GDriveUploadResult

        now_dt = datetime.now(timezone.utc)
        now_ts = int(now_dt.timestamp())

        with tempfile.TemporaryDirectory() as tmp:
            storage = Path(tmp) / "storage"
            cfg_local = BotConfig(
                TELEGRAM_BOT_TOKEN="tok",
                ALLOWED_USER_IDS=[111],
                GEMINI_API_KEY="fake-key",
                STORAGE_DIR=storage,
                CHATS_SEED_PATH=Path(tmp) / "chats.txt",
                CHATS_LIST_PATH=storage / "chats_list.json",
                CHATS_ARCHIVE_DIR=storage / "chats",
                EXPORTS_DIR=storage / "exports",
                TELETHON_SESSION_FILE=storage / "telethon_session.txt",
                GDRIVE_TOKEN_PATH=storage / "gdrive_token.json",
                GDRIVE_CONFIG_PATH=storage / "gdrive_config.json",
                SCHEDULE_CONFIG_PATH=storage / "schedule_settings.json",
                DIGEST_CONFIG_PATH=storage / "digest_settings.json",
                DIGEST_RETENTION_HOURS=48,
            )
            cfg_local.ensure_dirs()
            cfg_local.CHATS_SEED_PATH.write_text("", encoding="utf-8")

            cs = ChatListStore(cfg_local.CHATS_LIST_PATH, cfg_local.CHATS_ARCHIVE_DIR, cfg_local.CHATS_SEED_PATH)
            cs.add_chats(["@uruguays"])
            ds = DigestStore(cfg_local.DIGEST_CONFIG_PATH)
            ds.set_target_channel(
                chat_id=-100555444,
                title="Пульс Уругвая · Сводки",
                username="uy_pulse",
                auto_enable=True,
            )
            ss = ScheduleStore(cfg_local.SCHEDULE_CONFIG_PATH, default_timezone="America/Montevideo")
            ss.update(enabled=True, interval_hours=8, now_utc=now_dt)

            class FakeTelethon:
                def has_credentials(self) -> bool:
                    return True

                def has_saved_session(self) -> bool:
                    return True

                async def sync_chat(self, username: str, archive_dir: Path, **kwargs):
                    arch_path = archive_dir / f"{username}.json"
                    msgs = [
                        {
                            "id": 10,
                            "date_unixtime": str(now_ts - 10 * 24 * 3600),  # 10 дней назад -> должен вычиститься prune
                            "from": "Old",
                            "text": "Старая запись " * 20,
                        },
                        {
                            "id": 11,
                            "date_unixtime": str(now_ts - 2 * 3600),  # 2 часа назад -> должен сохраниться для дайджеста!
                            "from": "Уругвай Чат",
                            "text": "В Монтевидео сегодня солнечно, +24°C, фестиваль на набережной.",
                        },
                    ]
                    save_chat_archive_atomic(
                        arch_path, 500, "Уругвай Чат", "public_channel", username, 11, msgs
                    )
                    return {
                        "username": username,
                        "title": "Уругвай Чат",
                        "type": "public_channel",
                        "file": str(arch_path),
                        "new_messages": 2,
                        "total_messages": 2,
                        "last_message_id": 11,
                    }

            class FakeGDrive:
                def has_credentials(self) -> bool:
                    return True

                def has_authorized_token(self) -> bool:
                    return True

                async def sync_chat_markdown_files(self, username: str, files: list):
                    return GDriveUploadResult(
                        username=username,
                        root_folder_id="root",
                        root_folder_name="tg-sum-bot",
                        root_folder_url="https://drive.google.com/root",
                        chat_folder_id="cf1",
                        chat_folder_url="https://drive.google.com/cf1",
                        files=[],
                    )

                async def create_initial_live_doc(self, username: str, title: str, baseline_msg_id: int):
                    return GDriveLiveSyncResult(
                        root_folder_id="root",
                        root_folder_name="tg-sum-bot",
                        root_folder_url="https://drive.google.com/root",
                        chat_folder_id="cf1",
                        chat_folder_url="https://drive.google.com/cf1",
                        active_doc_id="doc1",
                        active_doc_name=f"{username}_live",
                        active_doc_url="https://docs.google.com/doc1",
                        active_doc_part=1,
                        last_committed_msg_id=baseline_msg_id,
                        appended_entries=0,
                        appended_words=0,
                    )

                async def close(self) -> None:
                    pass

            async def fake_gemini(model: str, payload: dict) -> tuple[int, str]:
                resp = {
                    "candidates": [
                        {
                            "content": {
                                "parts": [
                                    {
                                        "text": json.dumps(
                                            {
                                                "sources": [
                                                    {
                                                        "source_key": "uruguays",
                                                        "items": [
                                                            {
                                                                "text": "В Монтевидео солнечно (+24°C) и проходит фестиваль на набережной.",
                                                                "source_ids": ["M1"],
                                                            }
                                                        ],
                                                    }
                                                ]
                                            },
                                            ensure_ascii=False,
                                        )
                                    }
                                ]
                            }
                        }
                    ],
                    "usageMetadata": {"promptTokenCount": 300, "candidatesTokenCount": 60},
                }
                return 200, json.dumps(resp)

            sent_messages: list[tuple[int, str]] = []

            class FakeBot:
                async def send_message(self, chat_id: int, text: str, **kwargs):
                    sent_messages.append((chat_id, text))
                    return SimpleNamespace(chat=SimpleNamespace(id=chat_id), message_id=len(sent_messages))

            fake_bot = FakeBot()
            llm_client = GeminiDigestClient("fake-key", max_retries=0, request_fn=fake_gemini)

            # 1. Единый проход (Вариант 2): Telethon -> GDrive -> безопасный prune -> публикация дайджеста в канал
            status, summary = asyncio.run(
                bot.perform_batch_sync(
                    fake_bot,
                    notify_chat_ids=[111],
                    trigger_label="⏰ Автовыгрузка",
                    active_telethon=FakeTelethon(),
                    active_gdrive=FakeGDrive(),
                    active_chat_store=cs,
                    active_digest_store=ds,
                    active_schedule_store=ss,
                    active_llm_client=llm_client,
                    active_cfg=cfg_local,
                )
            )
            self.assertEqual(status, "ok")
            self.assertIn("дайджест: ok", summary)

            # В канал -100555444 ушёл дайджест со ссылкой на пост #11
            channel_msgs = [txt for cid, txt in sent_messages if cid == -100555444]
            self.assertEqual(len(channel_msgs), 1)
            self.assertIn("#Сводка за ", channel_msgs[0])
            self.assertNotIn("Пульс Уругвая · Сводки", channel_msgs[0])
            self.assertIn('href="https://t.me/uruguays/11"', channel_msgs[0])

            # Владельцу (111) пришёл объединённый отчёт с подробным блоком о дайджесте
            owner_msgs = [txt for cid, txt in sent_messages if cid == 111]
            self.assertTrue(any("Дайджест опубликован" in m for m in owner_msgs))
            self.assertTrue(any("Источников в выпуске:" in m and "Тезисов:" in m and "Токенов:" in m for m in owner_msgs))

            # Курсор дайджеста сдвинулся на 11; старое сообщение #10 вычищено, а свежее #11 сохранилось в 48ч хвосте
            self.assertEqual(ds.get_cursor("uruguays"), 11)
            _, remaining_msgs, _, _ = load_chat_archive(cfg_local.CHATS_ARCHIVE_DIR / "uruguays.json")
            self.assertEqual([m["id"] for m in remaining_msgs], [11])

            # 2. Тестовый прогон (dry-run) отправляет превью ТОЛЬКО в личку 111 и НЕ шлёт в канал
            sent_messages.clear()
            dry_outcome = asyncio.run(
                bot.perform_digest_generation(
                    fake_bot,
                    dry_run=True,
                    preview_chat_id=111,
                    active_chat_store=cs,
                    active_digest_store=ds,
                    active_schedule_store=ss,
                    active_cfg=cfg_local,
                    active_llm_client=llm_client,
                    now_utc=now_dt,
                )
            )
            self.assertEqual(dry_outcome.status, "ok")
            self.assertEqual([cid for cid, _ in sent_messages], [111])
            self.assertIn("ТЕСТОВЫЙ ДАЙДЖЕСТ", sent_messages[0][1])

            # 3. Проверка UI панели /digest и парсера привязки канала
            panel_text, panel_kb = bot.build_digest_panel_view(
                ds.load(), ss.load(), cs.list_chats(), bot_cfg=cfg_local
            )
            self.assertIn("Пульс Уругвая · Сводки", panel_text)
            flat_cbs = [btn.callback_data for row in panel_kb.inline_keyboard for btn in row]
            self.assertIn("digest:test", flat_cbs)
            self.assertIn("digest:publish_now", flat_cbs)

            test_text, test_kb = bot.build_digest_test_choice_view()
            self.assertIn("Без синхронизации", test_text)
            test_cbs = [btn.callback_data for row in test_kb.inline_keyboard for btn in row]
            self.assertIn("digest:test:sync", test_cbs)
            self.assertIn("digest:test:nosync", test_cbs)
            self.assertIn("menu:digest", test_cbs)

            # Настройка цепочки моделей через DigestStore и UI
            ds.set_model_chain(["gemini-3.7-flash", "gemini-3.5-flash-lite"])
            models_text, models_kb = bot.build_digest_models_view(
                ds.load(),
                bot_cfg=cfg_local,
                available_models=[{"id": "gemini-3.7-flash", "display_name": "Gemini 3.7 Flash"}],
            )
            self.assertIn("gemini-3.7-flash", models_text)
            models_cbs = [btn.callback_data for row in models_kb.inline_keyboard for btn in row]
            self.assertIn("digest:mp:0", models_cbs)
            self.assertIn("digest:model_reset", models_cbs)
            self.assertIn("digest:model_custom", models_cbs)

            sorted_models = bot._sort_gemini_models(
                [
                    {"id": "gemini-2.5-flash"},
                    {"id": "gemini-3.5-flash"},
                    {"id": "gemini-4-hydrogen"},
                    {"id": "gemini-3.8-flash"},
                    {"id": "gemini-flash-latest"},
                    {"id": "gemini-3.7-flash"},
                    {"id": "gemini-3.5-flash-lite"},
                ]
            )
            self.assertEqual(
                [m["id"] for m in sorted_models],
                [
                    "gemini-4-hydrogen",
                    "gemini-flash-latest",
                    "gemini-3.8-flash",
                    "gemini-3.7-flash",
                    "gemini-3.5-flash",
                    "gemini-2.5-flash",
                    "gemini-3.5-flash-lite",
                ],
            )

            ref1, err1 = bot._parse_digest_channel_input(SimpleNamespace(text="@uy_pulse", forward_origin=None, forward_from_chat=None))
            self.assertEqual((ref1, err1), ("@uy_pulse", ""))
            ref2, err2 = bot._parse_digest_channel_input(
                SimpleNamespace(
                    text="",
                    forward_origin=SimpleNamespace(chat=SimpleNamespace(id=-100555444)),
                    forward_from_chat=None,
                )
            )
            self.assertEqual((ref2, err2), (-100555444, ""))

    def test_fixed_times_schedule_slots_and_ui(self) -> None:
        from src.scheduler import (
            ScheduleStore,
            compute_next_run,
            format_schedule_line,
            get_due_slot,
            parse_fixed_times,
            run_scheduler_tick,
        )

        self.assertEqual(
            parse_fixed_times("6 12 18 0"),
            ["00:00", "06:00", "12:00", "18:00"],
        )
        self.assertEqual(
            parse_fixed_times("06:00, 12:00, 18:00, 24:00"),
            ["00:00", "06:00", "12:00", "18:00"],
        )
        with self.assertRaises(ValueError):
            parse_fixed_times("25:00")
        with self.assertRaises(ValueError):
            parse_fixed_times("abc")

        with tempfile.TemporaryDirectory() as tmp:
            store = ScheduleStore(Path(tmp) / "sched.json", default_timezone="America/Montevideo")
            # В 11:51 UYT (14:51 UTC) задаём точные времена 00:00, 06:00, 12:00, 18:00
            t_1151_utc = datetime(2026, 11, 22, 14, 51, tzinfo=timezone.utc)
            cfg_fixed = store.update(
                enabled=True,
                fixed_times=["00:00", "06:00", "12:00", "18:00"],
                now_utc=t_1151_utc,
            )
            self.assertIsNone(get_due_slot(cfg_fixed, now_utc=t_1151_utc))
            nxt = compute_next_run(cfg_fixed, now_utc=t_1151_utc)
            self.assertEqual((nxt.year, nxt.month, nxt.day, nxt.hour, nxt.minute), (2026, 11, 22, 12, 0))
            self.assertIn("00:00, 06:00, 12:00, 18:00", format_schedule_line(cfg_fixed, now_utc=t_1151_utc))

            # В 12:00:05 UYT (15:00:05 UTC) слот 12:00 срабатывает ровно один раз
            t_1200_utc = datetime(2026, 11, 22, 15, 0, 5, tzinfo=timezone.utc)
            runs = []

            async def on_run(slot_key: str):
                runs.append(slot_key)
                return "ok", "done"

            self.assertTrue(asyncio.run(run_scheduler_tick(store, on_run, now_utc=t_1200_utc)))
            self.assertFalse(asyncio.run(run_scheduler_tick(store, on_run, now_utc=t_1200_utc)))
            self.assertEqual(len(runs), 1)

            # Следующий слот — 18:00 сегодня, затем 00:00 следующего дня
            nxt_after = compute_next_run(store.load(), now_utc=t_1200_utc)
            self.assertEqual((nxt_after.day, nxt_after.hour, nxt_after.minute), (22, 18, 0))

            t_1800_utc = datetime(2026, 11, 22, 21, 0, 2, tzinfo=timezone.utc)
            self.assertTrue(asyncio.run(run_scheduler_tick(store, on_run, now_utc=t_1800_utc)))
            nxt_midnight = compute_next_run(store.load(), now_utc=t_1800_utc)
            self.assertEqual((nxt_midnight.day, nxt_midnight.hour, nxt_midnight.minute), (23, 0, 0))

            # UI-панели расписания и точного времени
            panel_text, panel_kb = bot.build_schedule_panel_view(store.load())
            self.assertIn("00:00, 06:00, 12:00, 18:00", panel_text)
            panel_cbs = [btn.callback_data for row in panel_kb.inline_keyboard for btn in row]
            self.assertIn("sched:times_menu", panel_cbs)

            times_text, times_kb = bot.build_schedule_times_view(store.load())
            self.assertIn("00:00, 06:00, 12:00, 18:00", times_text)
            times_cbs = [btn.callback_data for row in times_kb.inline_keyboard for btn in row]
            self.assertIn("sched:times_preset:0", times_cbs)
            self.assertIn("sched:times_clear", times_cbs)

            # Возврат в режим интервала
            reverted = store.update(interval_hours=8, fixed_times=[], now_utc=t_1800_utc)
            self.assertEqual(reverted.fixed_times, [])
            self.assertIn("Раз в 8 часов", format_schedule_line(reverted, now_utc=t_1800_utc))

            # Проверка компактного главного меню и пагинации списков при большом числе чатов (80 чатов)
            many_chats = [
                {
                    "username": f"uruguay_channel_{i:02d}",
                    "title": f"Очень длинное название канала номер {i}",
                    "chat_type": "public_channel" if i % 2 == 0 else "public_supergroup",
                    "total_messages": 1000 + i,
                    "last_sync_at": "2026-11-22T12:00:00+00:00",
                }
                for i in range(1, 81)
            ]
            long_menu = bot.build_main_menu_text(many_chats, bot.telethon_mgr, sched_store=store)
            self.assertLessEqual(len(long_menu), 1500)
            self.assertIn("Отслеживаемые публичные источники:</b> 80", long_menu)
            self.assertIn("22.11.2026", long_menu)
            self.assertNotIn("uruguay_channel_01", long_menu)

            page0_text, page0_kb = bot.build_chat_list_view(many_chats, "public", page=0)
            self.assertLessEqual(len(page0_text), 3900)
            self.assertIn("Каналы (40)", page0_text)
            page0_cbs = [btn.callback_data for row in page0_kb.inline_keyboard for btn in row]
            self.assertIn("menu:list:public:1", page0_cbs)

            page1_text, page1_kb = bot.build_chat_list_view(many_chats, "public", page=1)
            self.assertLessEqual(len(page1_text), 3900)
            self.assertIn("Чаты (40)", page1_text + page0_text)
            page1_cbs = [btn.callback_data for row in page1_kb.inline_keyboard for btn in row]
            self.assertIn("menu:list:public:0", page1_cbs)

    def test_config_security_and_model_validation(self) -> None:
        from src.config import BotConfig, is_valid_gemini_model_id

        with tempfile.TemporaryDirectory() as tmp:
            env_path = Path(tmp) / ".env"
            env_path.write_text("TELEGRAM_BOT_TOKEN=from-dotenv\n", encoding="utf-8")
            with patch.dict(
                os.environ,
                {
                    "TELEGRAM_BOT_TOKEN": "secret-bot-token-123",
                    "TG_API_HASH": "secret-api-hash-456",
                    "GEMINI_API_KEY": "AIzaSecretKey789",
                    "GEMINI_DRY_RUN_API_KEY": "AIzaDryRunKey111",
                    "GOOGLE_CLIENT_SECRET": "GOCSPX-secret",
                    "WEBHOOK_SECRET": "super-webhook-secret",
                    "GEMINI_MODEL": "gemini-3.8-flash",
                    "DIGEST_FALLBACK_MODEL": "gemini-3.5-flash-lite",
                    "STORAGE_DIR": tmp,
                },
                clear=True,
            ):
                cfg_obj = BotConfig.from_env(env_file=None)
                rendered = repr(cfg_obj)
                for secret in (
                    "secret-bot-token-123",
                    "secret-api-hash-456",
                    "AIzaSecretKey789",
                    "AIzaDryRunKey111",
                    "GOCSPX-secret",
                    "super-webhook-secret",
                ):
                    self.assertNotIn(secret, rendered)
                # GEMINI_MODEL из окружения игнорируется, по умолчанию используется gemini-4-hydrogen
                self.assertEqual(cfg_obj.DIGEST_MODEL, "gemini-4-hydrogen")
                self.assertEqual(cfg_obj.get_gemini_api_key(dry_run=False), "AIzaSecretKey789")
                self.assertEqual(cfg_obj.get_gemini_api_key(dry_run=True), "AIzaDryRunKey111")
                self.assertEqual(
                    cfg_obj.get_digest_model_chain()[:2],
                    ["gemini-4-hydrogen", "gemini-3.5-flash-lite"],
                )

            # env_file=None не подхватывает локальный .env файл
            old_cwd = os.getcwd()
            try:
                os.chdir(tmp)
                with patch.dict(os.environ, {}, clear=True):
                    isolated = BotConfig.from_env(env_file=None)
                    self.assertEqual(isolated.TELEGRAM_BOT_TOKEN, "")
            finally:
                os.chdir(old_cwd)

        self.assertTrue(is_valid_gemini_model_id("gemini-3.7-flash"))
        self.assertTrue(is_valid_gemini_model_id("gemini-flash-latest"))
        self.assertFalse(is_valid_gemini_model_id("../etc/passwd"))
        self.assertFalse(is_valid_gemini_model_id("gemini-3.7-flash?key=1"))
        self.assertFalse(is_valid_gemini_model_id(""))

    def test_gdrive_live_doc_defaults_metrics_and_oauth_state(self) -> None:
        from src.gdrive_client import (
            GOOGLE_DOC_HARD_CHAR_CAP,
            GDriveApiError,
            GoogleDriveManager,
            _extract_google_doc_metrics,
            parse_oauth_callback_input,
        )
        from src.notebook_export import LiveDocEntry

        # 1. OAuth callback URL без state при заданном expected_state должен отклоняться
        with self.assertRaises(GDriveApiError):
            parse_oauth_callback_input("http://localhost/?code=4/abc123", expected_state="expected-xyz")
        self.assertEqual(
            parse_oauth_callback_input(
                "http://localhost/?code=4/abc123&state=expected-xyz",
                expected_state="expected-xyz",
            ),
            "4/abc123",
        )

        # 2. Потоковый подсчёт UTF-16 и слов через границы textRun
        doc_json = {
            "body": {
                "content": [
                    {
                        "endIndex": 15,
                        "paragraph": {
                            "elements": [
                                {"textRun": {"content": "Hel"}},
                                {"textRun": {"content": "lo 😀 world\n"}},
                            ]
                        },
                    }
                ]
            }
        }
        char_count, word_count = _extract_google_doc_metrics(doc_json)
        # 'Hello ' (6) + '😀' (2 UTF-16 code units) + ' world\n' (7) = 15
        self.assertEqual(char_count, 15)
        self.assertEqual(word_count, 3)

        # 3. create_initial_live_doc / append_entries_to_live_docs с max_chars=None, max_words=None (self.config fix)
        with tempfile.TemporaryDirectory() as tmp:
            cfg_local = BotConfig(
                STORAGE_DIR=Path(tmp),
                GOOGLE_CLIENT_ID="test-client-id",
                GOOGLE_CLIENT_SECRET="test-client-secret",
                GOOGLE_DRIVE_FOLDER_NAME="TestExports",
            )
            cfg_local.ensure_dirs()
            transport = FakeGoogleTransport()
            mgr = GoogleDriveManager(cfg_local, transport=transport)
            mgr._save_token_data(
                {
                    "access_token": "tok_live",
                    "refresh_token": "ref_live",
                    "expires_at": int(datetime.now(timezone.utc).timestamp()) + 3600,
                }
            )
            init_res = asyncio.run(
                mgr.create_initial_live_doc(
                    username="testlive",
                    title="Test Live",
                    baseline_msg_id=10,
                )
            )
            self.assertTrue(init_res.active_doc_id)

            entries = [
                LiveDocEntry(
                    msg_id=11,
                    date_str="2026-11-22",
                    text="\n[12:00] Alice: Привет!\n",
                    word_count=3,
                    char_count=len("\n[12:00] Alice: Привет!\n".encode("utf-16-le")) // 2,
                )
            ]
            app_res = asyncio.run(
                mgr.append_entries_to_live_docs(
                    username="testlive",
                    title="Test Live",
                    entries=entries,
                    current_doc_id=init_res.active_doc_id,
                    current_doc_part=1,
                    max_chars=None,
                    max_words=None,
                )
            )
            self.assertEqual(app_res.appended_entries, 1)
            self.assertEqual(app_res.last_committed_msg_id, 11)

            # 4. Защита от бесконечного цикла при гигантской одиночной записи > GOOGLE_DOC_HARD_CHAR_CAP
            huge_text = "x" * (GOOGLE_DOC_HARD_CHAR_CAP + 10)
            huge = LiveDocEntry(
                msg_id=12,
                date_str="2026-11-22",
                text=huge_text,
                word_count=1,
                char_count=len(huge_text),
            )
            with self.assertRaises(GDriveApiError):
                asyncio.run(
                    mgr.append_entries_to_live_docs(
                        username="testlive",
                        title="Test Live",
                        entries=[huge],
                        current_doc_id=init_res.active_doc_id,
                        current_doc_part=1,
                    )
                )

    def test_digest_llm_hardening_thinking_circuit_breaker_and_safety(self) -> None:
        from src.digest_llm import (
            DigestApiError,
            GeminiDigestClient,
            _build_model_generation_config,
        )
        from src.digest_prep import IndexedMessage, PreparedSource

        # 1. Проверка generationConfig по семействам моделей
        base_cfg = {"temperature": 0.15, "maxOutputTokens": 8192}
        cfg_37 = _build_model_generation_config("gemini-3.7-flash", base_cfg, is_map_stage=False)
        self.assertEqual(cfg_37.get("thinkingConfig"), {"thinkingLevel": "low"})
        self.assertIn("temperature", cfg_37)

        cfg_25 = _build_model_generation_config("gemini-2.5-flash", base_cfg, is_map_stage=False)
        self.assertEqual(cfg_25.get("thinkingConfig"), {"thinkingBudget": 1024})
        cfg_25_map = _build_model_generation_config("gemini-2.5-flash", base_cfg, is_map_stage=True)
        self.assertEqual(cfg_25_map.get("thinkingConfig"), {"thinkingBudget": 0})

        cfg_4 = _build_model_generation_config("gemini-4.0-flash", base_cfg, is_map_stage=False)
        self.assertNotIn("temperature", cfg_4)

        # 2. HTTP 400 авто-повтор со снятием thinkingConfig + circuit breaker на 404
        calls: list[tuple[str, dict]] = []

        async def fake_request(model: str, payload: dict) -> tuple[int, str]:
            calls.append((model, payload))
            if model == "gemini-dead-404":
                return 404, '{"error": {"message": "Model not found"}}'
            gen_cfg = payload.get("generationConfig") or {}
            if "thinkingConfig" in gen_cfg:
                return 400, '{"error": {"message": "Unknown field thinkingConfig"}}'
            return 200, json.dumps(
                {
                    "candidates": [
                        {
                            "finishReason": "STOP",
                            "content": {
                                "parts": [
                                    {"thought": True, "text": '{"sources": [{"source_key": "fake"}]}'},
                                    {
                                        "text": json.dumps(
                                            {
                                                "sources": [
                                                    {
                                                        "source_key": "chan_a",
                                                        "items": [{"text": "Новость", "source_ids": ["M1"]}],
                                                    }
                                                ]
                                            },
                                            ensure_ascii=False,
                                        )
                                    },
                                ]
                            },
                        }
                    ],
                    "usageMetadata": {"promptTokenCount": 50, "candidatesTokenCount": 20},
                }
            )

        def _make_src(name: str, tokens: int = 30000) -> PreparedSource:
            msg = IndexedMessage(
                tag="M1",
                msg_id=1,
                chat_username=name,
                url=f"https://t.me/{name}/1",
                author="User",
                date_str="22.11 10:00",
                unixtime=1763805600,
                text="Новость",
            )
            return PreparedSource(
                username=name,
                title=f"Chan {name}",
                chat_type="public_channel",
                is_channel=True,
                total_new_messages=1,
                kept_messages=1,
                max_msg_id=1,
                min_unixtime=1763805600,
                max_unixtime=1763805600,
                index_map={"M1": msg},
                messages=[msg],
                formatted_block=f"=== ИСТОЧНИК: source_key={name} ===\n[M1] (10:00) Новость\n",
                estimated_tokens=tokens,
            )

        # Два источника по 55000 токенов -> пакуются в 2 отдельных батча (лимит 90000)
        client = GeminiDigestClient(
            "AIzaSuperSecretKey999",
            primary_model="gemini-dead-404",
            fallback_models=["gemini-3.7-flash"],
            max_retries=0,
            request_fn=fake_request,
        )
        res = asyncio.run(
            client.generate_digest([_make_src("chan_a", tokens=55000), _make_src("chan_b", tokens=55000)])
        )
        self.assertEqual(res.models_used, ["gemini-3.7-flash", "gemini-3.7-flash"])
        # gemini-dead-404 должен быть вызван ровно 1 раз (circuit breaker пропустит его на 2-м батче)
        dead_calls = [m for m, _ in calls if m == "gemini-dead-404"]
        self.assertEqual(len(dead_calls), 1)
        self.assertEqual(len(res.raw_sources), 2)

        # 3. SAFETY не тратит резервные модели и не подставляет thought=True
        safety_models: list[str] = []

        async def fake_safety(model: str, payload: dict) -> tuple[int, str]:
            safety_models.append(model)
            return 200, json.dumps(
                {
                    "candidates": [
                        {
                            "finishReason": "SAFETY",
                            "content": {"parts": [{"thought": True, "text": '{"sources": []}'}]},
                        }
                    ]
                }
            )

        client_s = GeminiDigestClient(
            "AIzaSuperSecretKey999",
            primary_model="gemini-3.7-flash",
            fallback_models=["gemini-3.5-flash-lite"],
            max_retries=0,
            request_fn=fake_safety,
        )
        with self.assertRaises(DigestApiError):
            asyncio.run(client_s.generate_digest([_make_src("chan_a", tokens=100)]))
        self.assertEqual(safety_models, ["gemini-3.7-flash"])

        # 4. TimeoutError даёт непустое сообщение и маскирует API-ключ
        async def fake_timeout(model: str, payload: dict) -> tuple[int, str]:
            raise asyncio.TimeoutError()

        client_t = GeminiDigestClient(
            "AIzaSuperSecretKey999",
            primary_model="gemini-3.7-flash",
            fallback_models=[],
            max_retries=0,
            request_fn=fake_timeout,
        )
        with self.assertRaises(DigestApiError) as ctx:
            asyncio.run(client_t.generate_digest([_make_src("chan_a", tokens=100)]))
        self.assertIn("TimeoutError", str(ctx.exception))
        self.assertNotIn("AIzaSuperSecretKey999", str(ctx.exception))

        # 5. Повторный проход по цепочке при сплошном HTTP 503 (high demand),
        #    даже если последняя модель в цепочке возвращает 404
        pass_calls: list[str] = []

        async def fake_503_then_ok(model: str, payload: dict) -> tuple[int, str]:
            pass_calls.append(model)
            if model == "gemini-dead-tail":
                return 404, '{"error": {"message": "Model retired"}}'
            if len(pass_calls) <= 3:
                return 503, '{"error": {"message": "High demand"}}'
            return 200, json.dumps(
                {
                    "candidates": [
                        {
                            "content": {"parts": [{"text": '{"sources": []}'}]},
                            "finishReason": "STOP",
                        }
                    ],
                    "usageMetadata": {"promptTokenCount": 5, "candidatesTokenCount": 5},
                }
            )

        client_503 = GeminiDigestClient(
            "fake-key",
            primary_model="gemini-4-hydrogen",
            fallback_models=["gemini-3.5-flash-lite", "gemini-dead-tail"],
            max_retries=0,
            request_fn=fake_503_then_ok,
        )
        client_503._chain_retry_passes = 1
        client_503._chain_retry_delay = 0.0
        res_503 = asyncio.run(client_503.generate_digest([_make_src("chan_a", tokens=100)]))
        self.assertEqual(
            pass_calls,
            ["gemini-4-hydrogen", "gemini-3.5-flash-lite", "gemini-dead-tail", "gemini-4-hydrogen"],
        )
        self.assertEqual(res_503.models_used, ["gemini-4-hydrogen"])

    def test_digest_render_overflow_and_no_orphan_header(self) -> None:
        from src.digest_render import VerifiedItem, VerifiedSourceDigest, render_digest_messages

        huge_text = ("Очень длинная новость про инфраструктуру Уругвая и важные детали " * 60).strip()
        sections = [
            VerifiedSourceDigest(
                username="uruguays",
                title="Уругвай Чат",
                is_channel=False,
                total_new_messages=3,
                items=[
                    VerifiedItem(
                        text=f"Новость 1: {huge_text}",
                        citations=[(101, "https://t.me/uruguays/101")],
                    ),
                    VerifiedItem(
                        text=f"Новость 2: {huge_text}",
                        citations=[(102, "https://t.me/uruguays/102")],
                    ),
                    VerifiedItem(
                        text=f"Новость 3: {huge_text}",
                        citations=[(103, "https://t.me/uruguays/103")],
                    ),
                ],
            )
        ]
        posts = render_digest_messages(
            sections,
            total_public_sources=1,
            window_start_ts=int(datetime(2026, 11, 22, 6, 0, tzinfo=timezone.utc).timestamp()),
            window_end_ts=int(datetime(2026, 11, 22, 12, 0, tzinfo=timezone.utc).timestamp()),
            timezone_name="America/Montevideo",
            max_len=1400,
        )
        self.assertGreaterEqual(len(posts), 2)
        for p in posts:
            self.assertLessEqual(len(p), 1400)
        # Первый пост обязан содержать контент, а не только заголовок-сироту
        self.assertIn("Новость 1:", posts[0])
        self.assertIn("https://t.me/uruguays/101", posts[0])

    def test_path_traversal_and_header_regex_fixes(self) -> None:
        from src.chat_downloader import read_chat_archive_header, sync_single_chat
        from src.chat_store import clean_chat_reference
        from src.notebook_export import export_notebooklm_markdown

        # 1. Поддельные домены и приватные ключи отклоняются
        with self.assertRaises(ValueError):
            clean_chat_reference("https://evil-t.me/uruguays")
        with self.assertRaises(ValueError):
            clean_chat_reference("priv_c_00012345")

        # 2. Path traversal отклоняется в sync_single_chat и export_notebooklm_markdown
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            with self.assertRaises(ValueError):
                asyncio.run(sync_single_chat(SimpleNamespace(), "../etc/passwd", tmp_path))
            export_dir = tmp_path / "exports"
            exp_res = export_notebooklm_markdown(
                tmp_path / "dummy.json",
                export_dir,
                username="../etc/passwd",
                preloaded_archive=(
                    {"title": "Bad"},
                    [{"id": 1, "date": "2026-01-01T00:00:00+00:00", "text": "hi"}],
                ),
            )
            self.assertTrue(exp_res.files)
            for fp in exp_res.files:
                self.assertTrue(fp.resolve().is_relative_to(export_dir.resolve()))
                self.assertNotIn("..", fp.name)

            # 3. Заголовок архива, содержащий подстроку "messages", не ломает потоковое чтение
            archive = tmp_path / "weird.json"
            payload = {
                "username": "weird",
                "title": 'Чат про "messages": [1, 2, 3] и новости',
                "last_id": 77,
                "messages": [{"id": 77, "date": "2026-01-01T00:00:00+00:00", "text": "hello"}],
            }
            archive.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            meta = read_chat_archive_header(archive)
            self.assertEqual(meta.get("last_id"), 77)
            self.assertIn("messages", meta.get("title", ""))

    def test_scheduler_interrupted_and_no_self_wakeup(self) -> None:
        from src.scheduler import ScheduleStore, run_scheduler_tick

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "sched.json"
            # 1. Включённый интервальный конфиг без updated_at автоинициализируется
            path.write_text(
                json.dumps({"enabled": True, "interval_hours": 6, "timezone": "UTC"}),
                encoding="utf-8",
            )
            store = ScheduleStore(path, default_timezone="UTC")
            loaded = store.load()
            self.assertTrue(loaded.updated_at)

            # 2. mark_slot_started / mark_slot_finished не дёргают wake_event (нет холостого пробуждения)
            ev = asyncio.Event()
            store.attach_wake_event(ev)
            store.mark_slot_started("slot_1", now_utc=datetime(2026, 11, 22, 12, 0, tzinfo=timezone.utc))
            self.assertFalse(ev.is_set())
            store.mark_slot_finished("slot_1", status="ok", summary="done")
            self.assertFalse(ev.is_set())

            # 3. CancelledError внутри on_run фиксирует статус interrupted
            store2 = ScheduleStore(Path(tmp) / "sched_cancel.json", default_timezone="UTC")
            t0 = datetime(2026, 11, 22, 0, 0, tzinfo=timezone.utc)
            store2.update(enabled=True, interval_hours=6, fixed_times=[], now_utc=t0)

            async def cancelled_run(_slot: str):
                raise asyncio.CancelledError()

            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(
                    run_scheduler_tick(
                        store2,
                        cancelled_run,
                        now_utc=datetime(2026, 11, 22, 6, 5, tzinfo=timezone.utc),
                    )
                )
            self.assertEqual(store2.load().last_run_status, "interrupted")

    def test_bot_long_message_split_atomic_launch_and_security_headers(self) -> None:
        from aiohttp.test_utils import TestClient, TestServer
        from aiohttp import web
        from src.public_web import register_public_routes

        # 1. send_safe_message автоматически режет текст > 4096 символов
        sent: list[str] = []

        class FakeBot:
            async def send_message(self, chat_id: int, text: str, **kwargs):
                self.last_kwargs = kwargs
                sent.append(text)
                return SimpleNamespace(chat=SimpleNamespace(id=chat_id), message_id=len(sent))

        long_html = "\n".join(f"• Строка отчёта #{i}: {'текст ' * 12}" for i in range(1, 100))
        self.assertGreater(len(long_html), 5000)
        asyncio.run(bot.send_safe_message(FakeBot(), 111, long_html))
        self.assertGreaterEqual(len(sent), 2)
        for chunk in sent:
            self.assertLessEqual(len(chunk), 4096)

        # 2. _try_launch_background_sync атомарно блокирует параллельный запуск
        async def _test_atomic_launch() -> None:
            gate = asyncio.Event()

            async def _worker():
                await gate.wait()

            t1 = bot._try_launch_background_sync(_worker, "task-1")
            self.assertIsNotNone(t1)
            t2 = bot._try_launch_background_sync(_worker, "task-2")
            self.assertIsNone(t2)
            gate.set()
            await t1

        asyncio.run(_test_atomic_launch())

        # 3. HTTP security headers на публичных страницах и /health
        async def _test_headers() -> None:
            app = web.Application()
            register_public_routes(app, contact_email="not-an-email<script>")
            async with TestClient(TestServer(app)) as client:
                resp = await client.get("/health")
                self.assertEqual(resp.status, 200)
                self.assertEqual(resp.headers.get("X-Content-Type-Options"), "nosniff")
                self.assertEqual(resp.headers.get("X-Frame-Options"), "DENY")
                self.assertEqual(resp.headers.get("Cache-Control"), "no-store")
                self.assertIn("default-src 'none'", resp.headers.get("Content-Security-Policy", ""))

                priv = await client.get("/privacy")
                body = await priv.text()
                self.assertNotIn("mailto:", body)
                self.assertNotIn("<script>", body)

        asyncio.run(_test_headers())

    def test_digest_thematic_grouping_dedup_and_service_not_ad(self) -> None:
        from src.digest_llm import _build_map_system_instruction, build_digest_system_instruction
        from src.digest_prep import IndexedMessage, PreparedSource, is_ad_message
        from src.digest_render import render_digest_messages, verify_digest_sources

        # 1. Блокировка рекламы НЕ отсеивает обычные предложения услуг от людей
        self.assertFalse(is_ad_message("Предлагаю услуги переводчика с испанского в Монтевидео, 25 USD/час."))
        self.assertFalse(is_ad_message("Делаю ремонт кондиционеров и стиральных машин в Поситос, пишите в ЛС."))
        self.assertFalse(is_ad_message("Ищу мастера по электрике, готов оплатить сегодня."))
        self.assertTrue(is_ad_message("Скидка 50% на всё! #реклама"))
        self.assertTrue(is_ad_message("Выгодный вклад! erid: 2Vtzqwp1234"))

        # 2. Пользовательские инструкции попадают и в основной промпт, и в Map-стадию
        custom = "Выделяй курсы валют и мероприятия в Монтевидео."
        self.assertIn(custom, build_digest_system_instruction(custom))
        self.assertIn(custom, _build_map_system_instruction(custom))

        # 3. Тематическая группировка + склейка дубля между каналом и его чатом
        src_chan = PreparedSource(
            username="uruguays",
            title="Уругвай | Банки",
            chat_type="public_channel",
            is_channel=True,
            total_new_messages=3,
            kept_messages=2,
            max_msg_id=10,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 10, "uruguays", "https://t.me/uruguays/10", "Admin", "2026-11-22 10:00", 1_795_340_000, "Itau"),
            },
        )
        src_chat = PreparedSource(
            username="uruguays_chat",
            title="Уругвай | Банки | Чат",
            chat_type="public_supergroup",
            is_channel=False,
            total_new_messages=8,
            kept_messages=3,
            max_msg_id=50,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 48, "uruguays_chat", "https://t.me/uruguays_chat/48", "Ivan", "2026-11-22 10:30", 1_795_342_000, "Itau"),
                "M2": IndexedMessage("M2", 49, "uruguays_chat", "https://t.me/uruguays_chat/49", "Maria", "2026-11-22 11:00", 1_795_344_000, "Concert"),
                "M3": IndexedMessage("M3", 50, "uruguays_chat", "https://t.me/uruguays_chat/50", "Alex", "2026-11-22 11:30", 1_795_346_000, "Service"),
            },
        )

        raw_llm = [
            {
                "source_key": "uruguays",
                "items": [
                    {
                        "text": "**Itaú:** Комиссия за SWIFT снижена до 15 USD.",
                        "category": "finance",
                        "source_ids": ["M1"],
                    }
                ],
            },
            {
                "source_key": "uruguays_chat",
                "items": [
                    {
                        # Точный дубль из связанного чата -> должен склеиться в 1 пункт с двумя ссылками
                        "text": "**Itaú:** Комиссия за SWIFT снижена до 15 USD.",
                        "category": "finance",
                        "source_ids": ["M1"],
                    },
                    {
                        "text": "**Концерт:** 25 ноября в 19:00 на Рамбле пройдёт джазовый вечер, вход свободный.",
                        "category": "events",
                        "source_ids": ["M2"],
                    },
                    {
                        "text": "**Переводы:** Присяжный переводчик в Монтевидео принимает заказы на справки, 25 USD/стр.",
                        "category": "services",
                        "source_ids": ["M3"],
                    },
                ],
            },
        ]

        verified = verify_digest_sources(raw_llm, [src_chan, src_chat])
        posts = render_digest_messages(
            verified,
            total_public_sources=2,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            timezone_name="America/Montevideo",
            channel_title="Пульс Уругвая",
        )
        self.assertEqual(len(posts), 1)
        out = posts[0]
        # Все три рубрики на месте и в правильном порядке
        idx_fin = out.index("🏦 <b>Деньги, банки и налоги</b>")
        idx_evt = out.index("📅 <b>Афиша и встречи</b>")
        idx_srv = out.index("🛠 <b>Услуги</b>")
        self.assertLess(idx_fin, idx_evt)
        self.assertLess(idx_evt, idx_srv)
        # Дубль про Itaú встречается ровно 1 раз, но с обеими ссылками (из канала и из чата)
        self.assertEqual(out.count("Комиссия за SWIFT снижена до 15 USD."), 1)
        self.assertIn('<a href="https://t.me/uruguays/10">[1]</a>', out)
        self.assertIn('<a href="https://t.me/uruguays_chat/48">[2]</a>', out)
        self.assertIn('<a href="https://t.me/uruguays_chat/49">[3]</a>', out)
        self.assertIn('<a href="https://t.me/uruguays_chat/50">[4]</a>', out)

        # Сквозная нумерация также работает и при группировке по источникам (group_by_topic=False)
        posts_by_src = render_digest_messages(
            verified,
            total_public_sources=2,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            timezone_name="America/Montevideo",
            group_by_topic=False,
        )
        self.assertEqual(len(posts_by_src), 1)
        self.assertIn('<a href="https://t.me/uruguays/10">[1]</a>', posts_by_src[0])
        self.assertIn('<a href="https://t.me/uruguays_chat/48">[2]</a>', posts_by_src[0])
        self.assertIn('<a href="https://t.me/uruguays_chat/49">[3]</a>', posts_by_src[0])
        self.assertIn('<a href="https://t.me/uruguays_chat/50">[4]</a>', posts_by_src[0])


        # 4. Дублирующие префиксы рубрик («Документы и законы:», «**Услуги:**») удаляются,
        # а конкретные подтемы («**Itaú:**») и обычные фразы сохраняются
        from src.digest_render import _strip_redundant_category_prefix

        self.assertEqual(
            _strip_redundant_category_prefix("**Документы и законы:** В чате обсуждали правила BPS."),
            "В чате обсуждали правила BPS.",
        )
        self.assertEqual(
            _strip_redundant_category_prefix("Услуги: присяжный переводчик принимает заказы."),
            "Присяжный переводчик принимает заказы.",
        )
        self.assertEqual(
            _strip_redundant_category_prefix("**Itaú:** Комиссия снижена."),
            "**Itaú:** Комиссия снижена.",
        )
        self.assertEqual(
            _strip_redundant_category_prefix("Жильё в Поситос подорожало на 5%."),
            "Жильё в Поситос подорожало на 5%.",
        )

        # 5. Подбуллиты внутри одного пункта (несколько мероприятий из одного чата) сохраняют переносы строк
        src_events = PreparedSource(
            username="diaspora_uy",
            title="УРУГВАЙ 🇺🇾 Диаспора",
            chat_type="public_supergroup",
            is_channel=False,
            total_new_messages=2,
            kept_messages=2,
            max_msg_id=10,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 9, "diaspora_uy", "https://t.me/diaspora_uy/9", "Admin", "2026-11-26 10:00", 1_795_340_000, "Afisha"),
                "M2": IndexedMessage("M2", 10, "diaspora_uy", "https://t.me/diaspora_uy/10", "Admin", "2026-11-26 10:05", 1_795_340_300, "Party"),
            },
        )
        raw_events = [
            {
                "source_key": "diaspora_uy",
                "items": [
                    {
                        "text": (
                            "**Афиша на 27–29 ноября:**\n"
                            "  - Пунта-дель-Эсте: пикник на террасе (пт, 16:00)\n"
                            "  - Монтевидео: вечеринка в стиле Гарри Поттера (вс, 14:00, 1 200 песо)"
                        ),
                        "category": "events",
                        "source_ids": ["M1", "M2"],
                    }
                ],
            }
        ]
        ver_events = verify_digest_sources(raw_events, [src_events])
        ev_posts = render_digest_messages(
            ver_events,
            total_public_sources=1,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
        )
        self.assertEqual(len(ev_posts), 1)
        expected_compact = (
            "• <b>Афиша на 27–29 ноября:</b>\n"
            "  ◦ Пунта-дель-Эсте: пикник на террасе (пт, 16:00)\n"
            "  ◦ Монтевидео: вечеринка в стиле Гарри Поттера (вс, 14:00, 1 200 песо) "
            '<a href="https://t.me/diaspora_uy/9">[1]</a> <a href="https://t.me/diaspora_uy/10">[2]</a>'
        )
        self.assertIn(expected_compact, ev_posts[0])

        ev_posts_named = render_digest_messages(
            ver_events,
            total_public_sources=1,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            show_source_names=True,
        )
        expected_named = (
            "• <b>Афиша на 27–29 ноября:</b>\n"
            "  ◦ Пунта-дель-Эсте: пикник на террасе (пт, 16:00)\n"
            "  ◦ Монтевидео: вечеринка в стиле Гарри Поттера (вс, 14:00, 1 200 песо) — "
            "<i>УРУГВАЙ 🇺🇾 Диаспора</i> "
            '<a href="https://t.me/diaspora_uy/9">[1]</a> <a href="https://t.me/diaspora_uy/10">[2]</a>'
        )
        self.assertIn(expected_named, ev_posts_named[0])

    def test_digest_instruction_requires_citations_to_match_each_item(self) -> None:
        from src.digest_llm import build_digest_system_instruction

        instruction = build_digest_system_instruction()
        self.assertIn(
            "Все теги в source_ids одного пункта ОБЯЗАНЫ относиться строго к одной "
            "и той же новости, обсуждению или мероприятию.",
            instruction,
        )
        self.assertIn("Каждая ссылка должна соответствовать всему тексту пункта", instruction)
        self.assertIn(
            "НЕ объединяй разные мероприятия из разных сообщений в один пункт",
            instruction,
        )
        self.assertIn(
            "из отдельного сообщения оформляй ОТДЕЛЬНЫМ пунктом в items со СВОИМ source_ids",
            instruction,
        )
        self.assertIn("ТОЛЬКО если все они анонсированы в ОДНОМ И ТОМ ЖЕ исходном сообщении", instruction)

    def test_digest_redundant_events_prefix_does_not_leave_a_double_bullet(self) -> None:
        from src.digest_render import (
            VerifiedItem,
            VerifiedSourceDigest,
            _strip_redundant_category_prefix,
            render_digest_messages,
        )

        text = "**Афиша:**\n  ◦ Кордон (Монтевидео): зефир\n  ◦ Пунта-дель-Эсте: йога"
        expected = "Кордон (Монтевидео): зефир\n  ◦ Пунта-дель-Эсте: йога"
        self.assertEqual(_strip_redundant_category_prefix(text), expected)

        url = "https://t.me/diaspora_uy/9"
        source = VerifiedSourceDigest(
            username="diaspora_uy",
            title="Диаспора",
            is_channel=False,
            total_new_messages=1,
            items=[VerifiedItem(text=text, citations=[(9, url)], category="events")],
        )
        posts = render_digest_messages(
            [source],
            total_public_sources=1,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
        )
        self.assertEqual(len(posts), 1)
        self.assertNotIn("• ◦ ", posts[0])
        self.assertIn(f'• {expected} <a href="{url}">[1]</a>', posts[0])

    def test_digest_lexical_fallback_keeps_separate_event_sessions(self) -> None:
        from src.digest_render import (
            VerifiedItem,
            VerifiedSourceDigest,
            _items_lexically_similar,
            _render_category_block_lines,
        )

        norte = "**Урок танго:** Начальный урок аргентинского танго 5 декабря в 18:00 в студии Norte."
        sur = "**Урок танго:** Начальный урок аргентинского танго 8 декабря в 18:00 в студии Sur."
        self.assertFalse(_items_lexically_similar(norte, sur))
        self.assertFalse(_items_lexically_similar(norte, norte.replace("18:00", "19:00")))
        self.assertFalse(_items_lexically_similar(norte, norte.replace("18:00", "18:00 и 19:00")))
        self.assertTrue(_items_lexically_similar(norte, norte + " Нужна запись."))
        self.assertTrue(_items_lexically_similar(norte, norte.replace("5 декабря", "05/12")))

        for first_date, second_date in (("05.12", "08.12"), ("05/12", "08/12"), ("2026-12-05", "2026-12-08")):
            with self.subTest(first_date=first_date, second_date=second_date):
                first = norte.replace("5 декабря", first_date)
                second = sur.replace("8 декабря", second_date)
                self.assertFalse(_items_lexically_similar(first, second))

        entries = []
        expected_urls = {}
        for username, text, date_text in (("studio_norte", norte, "5 декабря"), ("studio_sur", sur, "8 декабря")):
            url = f"https://t.me/{username}/1"
            item = VerifiedItem(text=text, citations=[(1, url)], category="events")
            source = VerifiedSourceDigest(
                username=username,
                title=username,
                is_channel=True,
                total_new_messages=1,
                items=[item],
            )
            entries.append((source, item))
            expected_urls[date_text] = url

        _, bullets = _render_category_block_lines("events", entries)
        self.assertEqual(len(bullets), 2)
        for date_text, url in expected_urls.items():
            with self.subTest(date=date_text):
                matching_lines = [bullet.render(1)[0] for bullet in bullets if date_text in bullet.body_html]
                self.assertEqual(len(matching_lines), 1)
                self.assertTrue(matching_lines[0].startswith("• "))
                self.assertEqual(re.findall(r'href="([^"]+)"', matching_lines[0]), [url])

    def test_smart_cross_source_deduplication_llm_and_lexical_fallback(self) -> None:
        from src.digest_llm import GeminiDigestClient
        from src.digest_prep import IndexedMessage, PreparedSource
        from src.digest_render import build_dedup_prompt_items, render_digest_messages, verify_digest_sources

        src1 = PreparedSource(
            username="uru_news",
            title="Новости Уругвая",
            chat_type="public_channel",
            is_channel=True,
            total_new_messages=2,
            kept_messages=2,
            max_msg_id=102,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 101, "uru_news", "https://t.me/uru_news/101", "A", "2026-11-22 10:00", 1_795_340_000, "BPS"),
                "M2": IndexedMessage("M2", 102, "uru_news", "https://t.me/uru_news/102", "A", "2026-11-22 11:00", 1_795_343_600, "Bus"),
            },
        )
        src2 = PreparedSource(
            username="uruguays_chat",
            title="Уругвай Чат",
            chat_type="public_supergroup",
            is_channel=False,
            total_new_messages=5,
            kept_messages=1,
            max_msg_id=501,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 501, "uruguays_chat", "https://t.me/uruguays_chat/501", "Bob", "2026-11-22 12:00", 1_795_347_200, "BPS"),
            },
        )

        # Перефразы одной и той же новости в двух разных источниках + 1 уникальная новость в другой рубрике
        raw_llm = [
            {
                "source_key": "uru_news",
                "items": [
                    {
                        "text": "На выборах BPS участки открыты с 8:00, за неявку предусмотрен штраф.",
                        "category": "docs_laws",
                        "source_ids": ["M1"],
                    },
                    {
                        "text": "Автобусы № 121 сменили маршрут на улице 18 de Julio.",
                        "category": "general",
                        "source_ids": ["M2"],
                    },
                ],
            },
            {
                "source_key": "uruguays_chat",
                "items": [
                    {
                        "text": "Голосование в BPS проходит с 8 утра; оправдать отсутствие можно до 21 января 2027 года.",
                        "category": "docs_laws",
                        "source_ids": ["M1"],
                    }
                ],
            },
        ]

        verified = verify_digest_sources(raw_llm, [src1, src2])
        dedup_items = build_dedup_prompt_items(verified)
        self.assertEqual(len(dedup_items), 3)

        # 1. Склейка через GeminiDigestClient.deduplicate_items (одиночный пункт I3 не возвращён -> должен сохраниться)
        docs_ids = [x["id"] for x in dedup_items if x["category"] == "docs_laws"]
        self.assertEqual(len(docs_ids), 2)

        async def fake_dedup_request(model: str, payload: dict) -> tuple[int, str]:
            return 200, json.dumps(
                {
                    "candidates": [
                        {
                            "finishReason": "STOP",
                            "content": {
                                "parts": [
                                    {
                                        "text": json.dumps(
                                            {
                                                "clusters": [
                                                    {
                                                        "item_ids": docs_ids,
                                                        "merged_text": "Выборы BPS проходят с 8:00; за неявку предусмотрен штраф, оправдаться можно до 21 января 2027 года.",
                                                    }
                                                ]
                                            },
                                            ensure_ascii=False,
                                        )
                                    }
                                ]
                            },
                        }
                    ],
                    "usageMetadata": {"promptTokenCount": 120, "candidatesTokenCount": 40},
                }
            )

        client = GeminiDigestClient("fake-key", max_retries=0, request_fn=fake_dedup_request)
        clusters, used_model, in_t, out_t = asyncio.run(client.deduplicate_items(dedup_items))
        self.assertTrue(used_model)
        self.assertEqual((in_t, out_t), (120, 40))

        posts = render_digest_messages(
            verified,
            total_public_sources=2,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            timezone_name="America/Montevideo",
            channel_title="Пульс Уругвая",
            dedup_clusters=clusters,
        )
        self.assertEqual(len(posts), 1)
        out = posts[0]
        # Объединённый тезис содержит обе ссылки (и канал, и чат), а уникальная новость про автобус сохранена
        self.assertEqual(out.count("оправдаться можно до 21 января 2027 года"), 1)
        self.assertIn('href="https://t.me/uru_news/101"', out)
        self.assertIn('href="https://t.me/uruguays_chat/501"', out)
        self.assertIn("Автобусы № 121 сменили маршрут", out)
        self.assertIn('href="https://t.me/uru_news/102"', out)

        # 2. Локальный лексический фоллбэк без LLM (dedup_clusters=None)
        raw_lex = [
            {
                "source_key": "uru_news",
                "items": [
                    {
                        "text": "Переводчик документов присяжный принимает заказы в Монтевидео, стоимость 25 USD за страницу.",
                        "category": "services",
                        "source_ids": ["M1"],
                    }
                ],
            },
            {
                "source_key": "uruguays_chat",
                "items": [
                    {
                        "text": "Присяжный переводчик документов в Монтевидео принимает заказы, 25 USD за страницу.",
                        "category": "services",
                        "source_ids": ["M1"],
                    }
                ],
            },
        ]
        ver_lex = verify_digest_sources(raw_lex, [src1, src2])
        posts_lex = render_digest_messages(
            ver_lex,
            total_public_sources=2,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            timezone_name="America/Montevideo",
            channel_title="Пульс Уругвая",
            dedup_clusters=None,
        )
        self.assertEqual(posts_lex[0].lower().count("переводчик"), 1)
        self.assertIn('href="https://t.me/uru_news/101"', posts_lex[0])
        self.assertIn('href="https://t.me/uruguays_chat/501"', posts_lex[0])

    def test_digest_custom_instructions_display_and_prompt(self) -> None:
        from unittest.mock import AsyncMock
        from src.digest_store import DigestSettings
        from src.scheduler import ScheduleSettings

        long_instr = (
            "Выделяй курсы валют, изменения законов, аренду и важные объявления в Монтевидео, "
            "а также новости про ВНЖ, банки, налоги, транспорт и важные мероприятия для экспатов."
        )
        self.assertGreater(len(long_instr), 120)
        very_long_instr = (long_instr + "\n") * 60  # ~10000 символов (раньше резалось на 4000)
        with tempfile.TemporaryDirectory() as tmp:
            from src.digest_store import DigestStore, MAX_CUSTOM_INSTRUCTIONS_LEN

            self.assertGreaterEqual(MAX_CUSTOM_INSTRUCTIONS_LEN, 20000)
            ds_local = DigestStore(Path(tmp) / "digest_settings.json")
            saved = ds_local.update(custom_instructions=very_long_instr)
            self.assertEqual(saved.custom_instructions, very_long_instr.strip())
        dcfg = DigestSettings(custom_instructions=long_instr)
        scfg = ScheduleSettings()
        panel_text, _ = bot.build_digest_panel_view(dcfg, scfg, [], bot_cfg=bot.cfg)
        self.assertIn(long_instr, panel_text)
        self.assertNotIn("…", panel_text)

        sent_texts = []

        async def _run() -> None:
            fake_msg = SimpleNamespace(bot=object(), chat=SimpleNamespace(id=111))
            fake_cb = SimpleNamespace(
                from_user=SimpleNamespace(id=111),
                message=fake_msg,
                answer=AsyncMock(),
            )
            fake_state = SimpleNamespace(set_state=AsyncMock())
            with patch.object(bot, "is_user_allowed", return_value=True), patch.object(
                bot,
                "send_safe_message",
                AsyncMock(side_effect=lambda _b, _cid, txt, **kw: sent_texts.append(txt)),
            ):
                await bot.cb_digest_set_instructions(fake_cb, fake_state)

        asyncio.run(_run())
        self.assertEqual(len(sent_texts), 1)
        self.assertIn("✏️ <b>Дополнительные инструкции для редактора дайджеста</b>", sent_texts[0])
        self.assertIn("Отправьте текст инструкций ответным сообщением", sent_texts[0])
        self.assertIn("/cancel", sent_texts[0])

    def test_public_entity_resolution_bypasses_resolve_username_floodwait(self) -> None:
        from telethon.errors import FloodWaitError
        from src.chat_downloader import resolve_chat_entity

        username_calls: list[str] = []
        peer_calls: list[object] = []

        class FloodedResolveClient:
            async def get_entity(self, target):
                if isinstance(target, str):
                    username_calls.append(target)
                    raise FloodWaitError(request=None, capture=13397)
                peer_calls.append(target)
                return SimpleNamespace(
                    id=getattr(target, "channel_id", 777),
                    access_hash=getattr(target, "access_hash", 999),
                    username="cached_chan",
                    title="Cached Channel",
                )

            async def iter_dialogs(self):
                yield SimpleNamespace(
                    entity=SimpleNamespace(
                        id=888,
                        access_hash=555444,
                        username="dialog_chan",
                        title="Dialog Channel",
                    )
                )

        client = FloodedResolveClient()

        # 1. Канал с сохранёнными chat_id + access_hash резолвится через InputPeerChannel (0 вызовов по строке username)
        ent1 = asyncio.run(resolve_chat_entity(client, "cached_chan", access_hash=999, chat_id=777))
        self.assertEqual(ent1.id, 777)
        self.assertEqual(len(peer_calls), 1)
        self.assertEqual(len(username_calls), 0)

        # 2. Канал из подписок аккаунта резолвится из кэша диалогов даже без access_hash и при FloodWait на ResolveUsername
        ent2 = asyncio.run(resolve_chat_entity(client, "dialog_chan"))
        self.assertEqual(ent2.id, 888)
        self.assertEqual(len(username_calls), 0)

        # 3. Неизвестный внешний канал при длинном FloodWait делает ровно 1 сетевой вызов, а следующий сразу прерывается кэшем
        with self.assertRaises(FloodWaitError):
            asyncio.run(resolve_chat_entity(client, "external_one"))
        with self.assertRaises(FloodWaitError):
            asyncio.run(resolve_chat_entity(client, "external_two"))
        self.assertEqual(username_calls, ["external_one"])

    def test_dry_run_anchors_period_to_latest_available_message(self) -> None:
        from src.chat_downloader import save_chat_archive_atomic
        from src.chat_store import ChatListStore
        from src.digest_prep import prepare_public_digest_input
        from src.digest_store import DigestSettings

        now_dt = datetime(2026, 11, 23, 14, 0, tzinfo=timezone.utc)
        now_ts = int(now_dt.timestamp())

        with tempfile.TemporaryDirectory() as tmp:
            storage = Path(tmp) / "storage"
            archive_dir = storage / "chats"
            archive_dir.mkdir(parents=True)
            seed = Path(tmp) / "chats.txt"
            seed.write_text("", encoding="utf-8")

            cs = ChatListStore(storage / "chats_list.json", archive_dir, seed)
            cs.add_chats(["@uy_news"])

            # Сценарий 1: последняя синхронизация была 4 часа назад (t = now - 4h),
            # а утреннее сообщение этого 8-часового окна было за 7 часов до той синхронизации (t = now - 11h).
            # В режиме dry_run («без синхронизации») окно 8ч должно отсчитываться от последнего доступного
            # сообщения (now - 4h), захватывая оба сообщения (от now - 12h до now - 4h)!
            t_last_sync_msg = now_ts - 4 * 3600
            t_earlier_in_window = now_ts - 11 * 3600
            t_too_old = now_ts - 15 * 3600

            save_chat_archive_atomic(
                archive_path=archive_dir / "uy_news.json",
                chat_id=101,
                chat_title="Новости Уругвая",
                chat_type="public_channel",
                username="uy_news",
                last_message_id=12,
                messages=[
                    {"id": 10, "date_unixtime": str(t_too_old), "text": "Слишком старая новость за пределами 8ч"},
                    {"id": 11, "date_unixtime": str(t_earlier_in_window), "text": "Утренняя новость внутри 8ч от последней синхронизации"},
                    {"id": 12, "date_unixtime": str(t_last_sync_msg), "text": "Последняя скачанная новость 4 часа назад"},
                ],
            )

            dcfg = DigestSettings(enabled=True, target_channel_id=-100999)
            prep_nosync = prepare_public_digest_input(
                chat_store=cs,
                archive_dir=archive_dir,
                digest_settings=dcfg,
                lookback_hours=8,
                dry_run=True,
                now_utc=now_dt,
            )
            self.assertEqual(prep_nosync.window_end_ts, t_last_sync_msg)
            self.assertEqual(prep_nosync.window_start_ts, t_last_sync_msg - 8 * 3600)
            self.assertEqual([m.msg_id for m in prep_nosync.sources[0].messages], [11, 12])

            # Сценарий 2: прошла свежая синхронизация и появилось новое сообщение в now_ts ->
            # окно 8ч сдвигается к новому сообщению (now - 8h .. now), поэтому #11 (now - 11h) выходит из окна.
            save_chat_archive_atomic(
                archive_path=archive_dir / "uy_news.json",
                chat_id=101,
                chat_title="Новости Уругвая",
                chat_type="public_channel",
                username="uy_news",
                last_message_id=13,
                messages=[
                    {"id": 10, "date_unixtime": str(t_too_old), "text": "Слишком старая новость"},
                    {"id": 11, "date_unixtime": str(t_earlier_in_window), "text": "Утренняя новость"},
                    {"id": 12, "date_unixtime": str(t_last_sync_msg), "text": "Новость 4 часа назад"},
                    {"id": 13, "date_unixtime": str(now_ts), "text": "Только что синхронизированная свежая новость"},
                ],
            )
            prep_synced = prepare_public_digest_input(
                chat_store=cs,
                archive_dir=archive_dir,
                digest_settings=dcfg,
                lookback_hours=8,
                dry_run=True,
                now_utc=now_dt,
            )
            self.assertEqual(prep_synced.window_end_ts, now_ts)
            self.assertEqual(prep_synced.window_start_ts, now_ts - 8 * 3600)
            self.assertEqual([m.msg_id for m in prep_synced.sources[0].messages], [12, 13])

            # 3. Лимит количества сообщений сводки (по умолчанию 2): 1-й проход не режет объём, 2-й проход ужимает под лимит
            from src.digest_llm import build_digest_system_instruction

            self.assertEqual(dcfg.max_messages, 2)
            sys_prompt = build_digest_system_instruction(max_messages=3)
            self.assertIn("на этом первом этапе НЕ урезай важные темы под общий лимит", sys_prompt)
            outcome_quiet = bot.DigestRunOutcome(
                status="ok",
                summary="ok",
                active_sources=5,
                total_public_sources=52,
                total_items=10,
                empty_window_sources=40,
                filtered_only_sources=4,
                llm_skipped_sources=3,
                skipped_ads_messages=7,
                model_used="gemini-4-hydrogen",
                input_tokens=100,
                output_tokens=50,
            )
            stats_html = bot._format_digest_stats_lines(outcome_quiet)
            self.assertIn("В выпуске <b>5 из 52</b> источников <i>(в остальных без значимых обновлений)</i>", stats_html)
            self.assertIn("без новых постов: 40, шум/реклама: 4, отсеяно ИИ: 3, рекламных постов скрыто: 7", stats_html)

            # 4. Режим «С синхронизацией» (anchor_to_latest=False) якорит окно от now_utc, а не от старого архива
            save_chat_archive_atomic(
                archive_path=archive_dir / "uy_news.json",
                chat_id=101,
                chat_title="Новости Уругвая",
                chat_type="public_channel",
                username="uy_news",
                last_message_id=12,
                access_hash=987654321,
                messages=[
                    {"id": 11, "date_unixtime": str(t_earlier_in_window), "text": "Утренняя новость 11ч назад"},
                    {"id": 12, "date_unixtime": str(t_last_sync_msg), "text": "Новость 4 часа назад"},
                ],
            )
            prep_live_window = prepare_public_digest_input(
                chat_store=cs,
                archive_dir=archive_dir,
                digest_settings=dcfg,
                lookback_hours=8,
                dry_run=True,
                anchor_to_latest=False,
                now_utc=now_dt,
            )
            self.assertEqual(prep_live_window.window_end_ts, now_ts)
            self.assertEqual([m.msg_id for m in prep_live_window.sources[0].messages], [12])

            # 5. Гидратация chat_id и access_hash из шапки архива в ChatListStore
            hydrated = cs.get_chat("uy_news")
            self.assertIsNotNone(hydrated)
            self.assertEqual(hydrated.get("chat_id"), 101)
            self.assertEqual(hydrated.get("access_hash"), 987654321)

            # 6. Бесшовное общее окно по last_window_end_ts даже при внеплановом ручном запуске
            t_prev_end = int(datetime(2026, 11, 24, 6, 1, tzinfo=timezone.utc).timestamp())
            t_manual_now = datetime(2026, 11, 24, 14, 19, tzinfo=timezone.utc)
            dcfg_seamless = DigestSettings(
                enabled=True,
                target_channel_id=-100999,
                last_window_end_ts=t_prev_end,
            )
            prep_seamless = prepare_public_digest_input(
                chat_store=cs,
                archive_dir=archive_dir,
                digest_settings=dcfg_seamless,
                lookback_hours=8,
                dry_run=False,
                now_utc=t_manual_now,
            )
            self.assertEqual(prep_seamless.window_start_ts, t_prev_end)
            self.assertEqual(prep_seamless.window_end_ts, int(t_manual_now.timestamp()))

    def test_prepare_public_digest_input_ignore_cursors_uses_lookback(self) -> None:
        from src.chat_downloader import save_chat_archive_atomic
        from src.digest_prep import prepare_public_digest_input
        from src.digest_store import DigestSettings

        now_dt = datetime(2026, 11, 23, 14, 0, tzinfo=timezone.utc)
        now_ts = int(now_dt.timestamp())
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            archive_dir = root / "chats"
            archive_dir.mkdir()
            seed = root / "chats.txt"
            seed.write_text("", encoding="utf-8")
            cs = ChatListStore(root / "chats.json", archive_dir, seed)
            cs.add_chat("@uy_news")
            save_chat_archive_atomic(
                archive_path=archive_dir / "uy_news.json",
                chat_id=101,
                chat_title="Новости Уругвая",
                chat_type="public_channel",
                username="uy_news",
                last_message_id=4,
                messages=[
                    {"id": 1, "date_unixtime": str(now_ts - 9 * 3600), "text": "Старая новость про жильё"},
                    {"id": 2, "date_unixtime": str(now_ts - 8 * 3600), "text": "Новость про новые тарифы банков"},
                    {"id": 3, "date_unixtime": str(now_ts - 3600), "text": "Обновление правил оформления документов"},
                    {"id": 4, "date_unixtime": str(now_ts - 10 * 3600), "text": "Непрочитанная новость про транспорт"},
                ],
            )
            prepared = prepare_public_digest_input(
                chat_store=cs,
                archive_dir=archive_dir,
                digest_settings=DigestSettings(
                    cursors={"uy_news": 3},
                    last_window_end_ts=now_ts - 2 * 3600,
                ),
                lookback_hours=8,
                dry_run=False,
                ignore_cursors=True,
                now_utc=now_dt,
            )
            self.assertEqual(prepared.window_start_ts, now_ts - 8 * 3600)
            self.assertEqual(prepared.window_end_ts, now_ts)
            self.assertEqual([msg.msg_id for msg in prepared.sources[0].messages], [2, 3, 4])

    def test_second_pass_drop_ids_condensation_and_proportional_category_trim(self) -> None:
        from src.digest_llm import GeminiDigestClient
        from src.digest_prep import IndexedMessage, PreparedSource
        from src.digest_render import build_dedup_prompt_items, render_digest_messages, verify_digest_sources
        from src.digest_store import DigestStore

        def _make_src(uname: str, title: str, base_id: int) -> PreparedSource:
            return PreparedSource(
                username=uname,
                title=title,
                chat_type="public_channel",
                is_channel=True,
                total_new_messages=5,
                kept_messages=5,
                max_msg_id=base_id + 5,
                min_unixtime=1_795_340_000,
                max_unixtime=1_795_368_800,
                index_map={
                    f"M{i}": IndexedMessage(
                        f"M{i}",
                        base_id + i,
                        uname,
                        f"https://t.me/{uname}/{base_id + i}",
                        "Author",
                        "2026-11-23 12:00",
                        1_795_350_000,
                        f"Msg {i}",
                    )
                    for i in range(1, 6)
                },
            )

        s1 = _make_src("fin_uy", "Финансы Уругвая", 100)
        s2 = _make_src("life_uy", "Жизнь в Уругвае", 200)
        raw_payload = [
            {
                "source_key": "fin_uy",
                "items": [
                    {"text": "Банк Itaú обновил лимиты переводов до 10 000 USD.", "category": "finance", "source_ids": ["M1"]},
                    {"text": "Второстепенная заметка про банкомат на углу.", "category": "finance", "source_ids": ["M2"]},
                    {"text": "Концерт в парке Родо состоится 28 ноября в 19:00, вход свободный.", "category": "events", "source_ids": ["M3"]},
                ],
            },
            {
                "source_key": "life_uy",
                "items": [
                    {"text": "Сантехник в Поситос: ремонт труб и бойлеров, выезд в день обращения.", "category": "services", "source_ids": ["M1"]},
                ],
            },
        ]
        verified = verify_digest_sources(raw_payload, [s1, s2])
        dedup_items = build_dedup_prompt_items(verified)
        self.assertEqual(len(dedup_items), 4)

        # Второй проход LLM: сжимает I1, удаляет второстепенный I2 через drop_ids, оставляя events и services
        async def fake_dedup_trim(model: str, payload: dict) -> tuple[int, str]:
            return 200, json.dumps(
                {
                    "candidates": [
                        {
                            "finishReason": "STOP",
                            "content": {
                                "parts": [
                                    {
                                        "text": json.dumps(
                                            {
                                                "clusters": [
                                                    {
                                                        "item_ids": ["I1"],
                                                        "merged_text": "**Itaú:** лимит переводов повышен до 10 000 USD.",
                                                    }
                                                ],
                                                "drop_ids": ["I2"],
                                            },
                                            ensure_ascii=False,
                                        )
                                    }
                                ]
                            },
                        }
                    ],
                    "usageMetadata": {"promptTokenCount": 90, "candidatesTokenCount": 35},
                }
            )

        client = GeminiDigestClient("fake-key", max_retries=0, request_fn=fake_dedup_trim)
        client._deprioritized_models.add("gemini-4-hydrogen")
        clusters, used_model, _, _ = asyncio.run(
            client.deduplicate_items(
                dedup_items,
                max_messages=1,
                global_recent_items=["Старая тема из прошлого выпуска"],
            )
        )
        # Убеждаемся, что deprioritized_models сохранился между вызовами клиента
        self.assertIn("gemini-4-hydrogen", client._deprioritized_models)

        rendered = render_digest_messages(
            verified,
            total_public_sources=2,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            max_messages=1,
            dedup_clusters=clusters,
        )
        self.assertEqual(len(rendered), 1)
        self.assertIn("<b>Itaú:</b> лимит переводов повышен до 10 000 USD.", rendered[0])
        self.assertNotIn("банкомат на углу", rendered[0])
        self.assertIn("Концерт в парке Родо", rendered[0])
        self.assertIn("Сантехник в Поситос", rendered[0])

        # Пропорциональное сжатие в рендерере при переполнении max_messages=1 сохраняет все рубрики (включая Услуги)
        many_finance = [
            {"text": f"Финансовая новость номер {i} с подробностями и деталями ({'x' * 140}).", "category": "finance", "source_ids": [f"M{(i % 5) + 1}"]}
            for i in range(1, 7)
        ]
        many_docs = [
            {"text": f"Новость про документы номер {i} с деталями ({'y' * 140}).", "category": "docs_laws", "source_ids": [f"M{(i % 5) + 1}"]}
            for i in range(1, 4)
        ]
        raw_overflow = [
            {"source_key": "fin_uy", "items": many_finance},
            {
                "source_key": "life_uy",
                "items": many_docs + [
                    {"text": "Важный мастер по ремонту кондиционеров в Монтевидео.", "category": "services", "source_ids": ["M1"]},
                ],
            },
        ]
        ver_overflow = verify_digest_sources(raw_overflow, [s1, s2])
        trimmed_posts = render_digest_messages(
            ver_overflow,
            total_public_sources=2,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            max_len=1400,
            max_messages=1,
        )
        self.assertEqual(len(trimmed_posts), 1)
        # Последняя рубрика «Услуги» не должна быть отрезана!
        self.assertIn("Услуги", trimmed_posts[0])
        self.assertIn("мастер по ремонту кондиционеров", trimmed_posts[0])
        # После сокращения под max_messages=1 нумерация ссылок в сообщении остаётся сквозной без пропусков
        cite_nums = [int(n) for n in re.findall(r'<a href="https://t\.me/[^"]+">\[(\d+)\]</a>', trimmed_posts[0])]
        self.assertEqual(cite_nums, list(range(1, len(cite_nums) + 1)))
        self.assertGreaterEqual(len(cite_nums), 3)

        # Проверка сохранения global_recent_items в DigestStore
        with tempfile.TemporaryDirectory() as tmp:
            ds = DigestStore(Path(tmp) / "digest_settings.json")
            committed = ds.commit_digest_run(
                new_cursors={"fin_uy": 105},
                new_recent_items={"fin_uy": ["Тема 1", "Тема 2"], "life_uy": ["Тема 2", "Тема 3"]},
                status="ok",
                summary="ok",
            )
            self.assertEqual(committed.global_recent_items, ["Тема 1", "Тема 2", "Тема 3"])

    def test_chat_added_keyboard_and_sync_stop_flow(self) -> None:
        """Тест кнопок добавления нового чата и остановки первичной синхронизации."""
        from src.bot_views import build_chat_added_keyboard
        from src.config import BotConfig
        from src.gdrive_client import GoogleDriveManager

        def _make_local_cfg(tmp: str) -> BotConfig:
            storage = Path(tmp) / "storage"
            return BotConfig(
                TELEGRAM_BOT_TOKEN="tok:123",
                ALLOWED_USER_IDS=[111],
                GOOGLE_CLIENT_ID="gid.apps.googleusercontent.com",
                GOOGLE_CLIENT_SECRET="gsecret",
                GOOGLE_DRIVE_FOLDER_NAME="tg-sum-bot",
                BOT_TIMEZONE="America/Montevideo",
                STORAGE_DIR=storage,
                CHATS_SEED_PATH=Path(tmp) / "chats.txt",
                CHATS_LIST_PATH=storage / "chats_list.json",
                CHATS_ARCHIVE_DIR=storage / "chats",
                EXPORTS_DIR=storage / "exports",
                TELETHON_SESSION_FILE=storage / "telethon_session.txt",
                GDRIVE_TOKEN_PATH=storage / "gdrive_token.json",
                GDRIVE_CONFIG_PATH=storage / "gdrive_config.json",
                SCHEDULE_CONFIG_PATH=storage / "schedule_settings.json",
            )

        # 1. Проверяем структуру клавиатуры
        kb = build_chat_added_keyboard([{"username": "test_chat", "title": "Test Chat"}], added_username="new_chat")
        all_buttons = [btn for row in kb.inline_keyboard for btn in row]
        button_texts = [btn.text for btn in all_buttons]
        callbacks = [btn.callback_data for btn in all_buttons]

        self.assertIn("➕ Добавить публичный чат", button_texts)
        self.assertIn("🛑 Остановить синхронизацию", button_texts)
        self.assertIn("menu:add", callbacks)
        self.assertNotIn("menu:add_private", callbacks)
        self.assertIn("sync_stop:new_chat", callbacks)

        # 2. Проверяем delete_chat_artifacts на GoogleDriveManager
        with tempfile.TemporaryDirectory() as tmp:
            cfg_local = _make_local_cfg(tmp)
            cfg_local.ensure_dirs()
            cfg_local.GDRIVE_TOKEN_PATH.write_text(json.dumps({"refresh_token": "fake_rt"}))
            cfg_file = cfg_local.GDRIVE_CONFIG_PATH
            cfg_file.write_text(json.dumps({
                "authorized": True,
                "token_info": {"access_token": "fake", "expires_at": 9999999999},
                "chat_folders": {
                    "test_stop": {"id": "f_123", "name": "test_stop"}
                }
            }))
            requests_log = []

            async def fake_drive_req(method, url, **kwargs):
                requests_log.append((method, url, kwargs.get("json_data")))
                return {"id": "ok", "trashed": True}

            gm = GoogleDriveManager(cfg_local)
            gm._drive_request = fake_drive_req

            res = asyncio.run(gm.delete_chat_artifacts("test_stop", live_doc_id="doc_456"))
            self.assertTrue(res)
            # Должно быть 2 PATCH-запроса с trashed: True
            self.assertEqual(len(requests_log), 2)
            self.assertIn("files/doc_456", requests_log[0][1])
            self.assertEqual(requests_log[0][2], {"trashed": True})
            self.assertIn("files/f_123", requests_log[1][1])
            self.assertEqual(requests_log[1][2], {"trashed": True})

            # Папка удалена из gdrive_config.json
            reloaded = json.loads(cfg_file.read_text())
            self.assertNotIn("test_stop", reloaded.get("chat_folders", {}))

            # 3. Проверяем _cleanup_removed_chat_artifacts
            from bot import _cleanup_removed_chat_artifacts
            md_file = cfg_local.EXPORTS_DIR / "test_stop_part1.md"
            md_file.write_text("# Test")
            self.assertTrue(md_file.exists())

            cleanup_called = []
            async def fake_del_art(u, live_doc_id=None):
                cleanup_called.append((u, live_doc_id))
                return True
            gm.delete_chat_artifacts = fake_del_art

            asyncio.run(_cleanup_removed_chat_artifacts("test_stop", live_doc_id="doc_789", active_gdrive=gm, active_cfg=cfg_local))
            self.assertFalse(md_file.exists())
            self.assertEqual(cleanup_called, [("test_stop", "doc_789")])

    def test_model_chain_appends_fallbacks_and_dedup_accepts_instructions(self) -> None:
        """Проверяем, что к кастомной модели всегда добавляются резервные, а в дедупликацию передаются инструкции."""
        from src.config import BotConfig
        from src.digest_llm import GeminiDigestClient

        def _make_local_cfg(tmp: str) -> BotConfig:
            storage = Path(tmp) / "storage"
            return BotConfig(
                TELEGRAM_BOT_TOKEN="tok:123",
                ALLOWED_USER_IDS=[111],
                GOOGLE_CLIENT_ID="gid.apps.googleusercontent.com",
                GOOGLE_CLIENT_SECRET="gsecret",
                GOOGLE_DRIVE_FOLDER_NAME="tg-sum-bot",
                BOT_TIMEZONE="America/Montevideo",
                STORAGE_DIR=storage,
                CHATS_SEED_PATH=Path(tmp) / "chats.txt",
                CHATS_LIST_PATH=storage / "chats_list.json",
                CHATS_ARCHIVE_DIR=storage / "chats",
                EXPORTS_DIR=storage / "exports",
                TELETHON_SESSION_FILE=storage / "telethon_session.txt",
                GDRIVE_TOKEN_PATH=storage / "gdrive_token.json",
                GDRIVE_CONFIG_PATH=storage / "gdrive_config.json",
                SCHEDULE_CONFIG_PATH=storage / "schedule_settings.json",
            )

        with tempfile.TemporaryDirectory() as tmp:
            cfg_inst = _make_local_cfg(tmp)
            # Пользователь выбрал только gemini-3.5-flash-lite
            chain = cfg_inst.get_digest_model_chain(["gemini-3.5-flash-lite"])
            self.assertEqual(chain[0], "gemini-3.5-flash-lite")
            # Но цепочка не остаётся из одной модели — за ней есть резервные!
            self.assertGreater(len(chain), 2)
            self.assertIn("gemini-4-hydrogen", chain)
            self.assertIn("gemini-flash-latest", chain)

        # Проверка передачи custom_instructions в deduplicate_items
        payload_captured = []

        async def fake_req(model, payload):
            payload_captured.append(payload)
            return 200, json.dumps({
                "candidates": [
                    {
                        "content": {"parts": [{"text": '{"clusters": [], "drop_ids": ["I1"]}'}]},
                        "finishReason": "STOP",
                    }
                ],
                "usageMetadata": {"promptTokenCount": 10, "candidatesTokenCount": 5},
            })

        client = GeminiDigestClient("fake-key", request_fn=fake_req)
        items = [
            {"id": "I1", "category": "general", "text": "Новость 1", "source_key": "uruguay_info"},
            {"id": "I2", "category": "general", "text": "Новость 2", "source_key": "other_chat"},
        ]
        user_inst = "если не вмещается, жертвовать постами из @uruguay_info"
        clusters, model_used, in_t, out_t = asyncio.run(
            client.deduplicate_items(
                items,
                max_messages=2,
                custom_instructions=user_inst,
            )
        )
        self.assertEqual(len(clusters), 1)
        self.assertTrue(clusters[0].get("drop"))
        self.assertIn("I1", clusters[0].get("item_ids"))

        # Проверяем, что в системную инструкцию попали указания
        sys_text = payload_captured[0]["systemInstruction"]["parts"][0]["text"]
        self.assertIn("ДОПОЛНИТЕЛЬНЫЕ УКАЗАНИЯ ВЛАДЕЛЬЦА КАНАЛА", sys_text)
        self.assertIn("@uruguay_info", sys_text)

    def test_gemini_dry_run_api_key_separation(self) -> None:
        from src.config import BotConfig

        # 1. Задан только GEMINI_API_KEY -> и прод, и dry_run используют его
        with patch.dict(os.environ, {"GEMINI_API_KEY": "prod-key"}, clear=True):
            cfg = BotConfig.from_env(env_file=None)
            self.assertEqual(cfg.get_gemini_api_key(dry_run=False), "prod-key")
            self.assertEqual(cfg.get_gemini_api_key(dry_run=True), "prod-key")

        # 2. Заданы и GEMINI_API_KEY, и GEMINI_DRY_RUN_API_KEY -> разделяются
        with patch.dict(os.environ, {"GEMINI_API_KEY": "prod-key", "GEMINI_DRY_RUN_API_KEY": "dry-key"}, clear=True):
            cfg = BotConfig.from_env(env_file=None)
            self.assertEqual(cfg.get_gemini_api_key(dry_run=False), "prod-key")
            self.assertEqual(cfg.get_gemini_api_key(dry_run=True), "dry-key")

        # 3. Поддержка алиаса GEMINI_API_KEY_DRY_RUN
        with patch.dict(os.environ, {"GEMINI_API_KEY": "prod-key", "GEMINI_API_KEY_DRY_RUN": "dry-alias-key"}, clear=True):
            cfg = BotConfig.from_env(env_file=None)
            self.assertEqual(cfg.get_gemini_api_key(dry_run=False), "prod-key")
            self.assertEqual(cfg.get_gemini_api_key(dry_run=True), "dry-alias-key")

        # 4. Задан только dry-run ключ -> прод пустой, dry-run возвращает ключ
        with patch.dict(os.environ, {"GEMINI_DRY_RUN_API_KEY": "dry-only-key"}, clear=True):
            cfg = BotConfig.from_env(env_file=None)
            self.assertEqual(cfg.get_gemini_api_key(dry_run=False), "")
            self.assertEqual(cfg.get_gemini_api_key(dry_run=True), "dry-only-key")

        # 5. На втором проходе после 503 модели с 429 НЕ опрашиваются повторно (фикс dep = deprioritized_models)
        from src.digest_llm import GeminiDigestClient
        from src.digest_prep import IndexedMessage, PreparedSource

        calls_log: list[tuple[str, str]] = []
        client_ref: list[GeminiDigestClient] = []

        async def fake_429_503_req(model: str, payload: dict) -> tuple[int, str]:
            active_key = client_ref[0].api_key
            calls_log.append((active_key, model))
            if model in ("gemini-4-hydrogen", "gemini-flash-latest"):
                return 429, '{"error": {"message": "Quota exceeded"}}'
            # Первая попытка на lite даёт 503, на втором проходе — 200 OK
            if sum(1 for _, m in calls_log if m == "gemini-3.5-flash-lite") == 1:
                return 503, '{"error": {"message": "High demand"}}'
            return 200, json.dumps(
                {
                    "candidates": [
                        {
                            "content": {"parts": [{"text": '{"sources": []}'}]},
                            "finishReason": "STOP",
                        }
                    ],
                    "usageMetadata": {"promptTokenCount": 10, "candidatesTokenCount": 5},
                }
            )

        c_retry = GeminiDigestClient(
            "prod-key",
            primary_model="gemini-4-hydrogen",
            fallback_models=["gemini-flash-latest", "gemini-3.5-flash-lite"],
            max_retries=0,
            request_fn=fake_429_503_req,
        )
        c_retry._chain_retry_passes = 1
        c_retry._chain_retry_delay = 0.0
        client_ref.append(c_retry)

        dummy_src = PreparedSource(
            username="test_ch",
            title="Test",
            chat_type="public_channel",
            is_channel=True,
            total_new_messages=1,
            kept_messages=1,
            max_msg_id=1,
            min_unixtime=100,
            max_unixtime=200,
            index_map={"M1": IndexedMessage("M1", 1, "test_ch", "https://t.me/test_ch/1", "A", "2026-11-24", 100, "Hi")},
            formatted_block="test",
            estimated_tokens=10,
        )
        asyncio.run(c_retry.generate_digest([dummy_src]))
        # На проходе 2 вызвана ТОЛЬКО gemini-3.5-flash-lite (модели с 429 пропущены!)
        self.assertEqual(
            [m for _, m in calls_log],
            ["gemini-4-hydrogen", "gemini-flash-latest", "gemini-3.5-flash-lite", "gemini-3.5-flash-lite"],
        )

        # 6. Односторонний резерв ключа для боевого запуска: если prod-key исчерпан (429), переключается на backup-key
        key_calls: list[str] = []
        c_key_fb_ref: list[GeminiDigestClient] = []

        async def fake_key_fallback_req(model: str, payload: dict) -> tuple[int, str]:
            cur_k = c_key_fb_ref[0].api_key
            key_calls.append(cur_k)
            if cur_k == "exhausted-prod-key":
                return 429, '{"error": {"message": "Daily quota exceeded"}}'
            return 200, json.dumps(
                {
                    "candidates": [
                        {
                            "content": {"parts": [{"text": '{"sources": []}'}]},
                            "finishReason": "STOP",
                        }
                    ],
                    "usageMetadata": {"promptTokenCount": 10, "candidatesTokenCount": 5},
                }
            )

        c_key_fb = GeminiDigestClient(
            "exhausted-prod-key",
            fallback_api_key="reserve-key",
            primary_model="gemini-4-hydrogen",
            fallback_model="",
            fallback_models=[],
            max_retries=0,
            request_fn=fake_key_fallback_req,
        )
        c_key_fb_ref.append(c_key_fb)
        asyncio.run(c_key_fb.generate_digest([dummy_src]))
        self.assertEqual(key_calls, ["exhausted-prod-key", "reserve-key"])

        # 7. Fast-failover при 503: даже при max_retries=2 модель с резервом делает ровно 1 попытку и сразу идёт к следующей
        fast_calls: list[str] = []

        async def fake_503_fast(model: str, payload: dict) -> tuple[int, str]:
            fast_calls.append(model)
            if model == "gemini-4-hydrogen":
                return 503, '{"error": {"message": "High demand"}}'
            return 200, json.dumps(
                {
                    "candidates": [
                        {
                            "content": {"parts": [{"text": '{"sources": []}'}]},
                            "finishReason": "STOP",
                        }
                    ],
                    "usageMetadata": {"promptTokenCount": 10, "candidatesTokenCount": 5},
                }
            )

        c_fast = GeminiDigestClient(
            "prod-key",
            primary_model="gemini-4-hydrogen",
            fallback_models=["gemini-3.5-flash-lite"],
            max_retries=2,
            request_fn=fake_503_fast,
        )
        asyncio.run(c_fast.generate_digest([dummy_src]))
        self.assertEqual(fast_calls, ["gemini-4-hydrogen", "gemini-3.5-flash-lite"])

    def test_sync_single_chat_skips_full_load_when_no_new_messages(self) -> None:
        from unittest import mock
        from src.chat_downloader import save_chat_archive_atomic, sync_single_chat

        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "chats"
            archive_path = out_dir / "quietchat.json"
            save_chat_archive_atomic(
                archive_path=archive_path,
                chat_id=12345,
                chat_title="Quiet Chat",
                chat_type="public_channel",
                username="quietchat",
                last_message_id=500,
                messages=[
                    {
                        "id": 500,
                        "type": "message",
                        "date": "2026-11-24T12:00:00+00:00",
                        "date_unixtime": "1795521600",
                        "from": "Quiet Chat",
                        "from_id": "channel12345",
                        "reply_to_message_id": None,
                        "link": "https://t.me/quietchat/500",
                        "text": "Старое сообщение",
                    }
                ],
                pruned_up_to_id=400,
                pruned_messages_count=40,
            )

            class EmptyIterClient:
                async def get_entity(self, target):
                    Channel = type("Channel", (), {})
                    ent = Channel()
                    ent.id = 12345
                    ent.title = "Quiet Chat"
                    ent.username = "quietchat"
                    ent.megagroup = False
                    ent.access_hash = 999
                    return ent

                async def iter_messages(self, entity, **kwargs):
                    if False:
                        yield None

            with mock.patch("src.chat_downloader.load_chat_archive", side_effect=AssertionError("must not load full JSON")):
                res = asyncio.run(
                    sync_single_chat(
                        client=EmptyIterClient(),
                        username="quietchat",
                        out_dir=out_dir,
                    )
                )
            self.assertEqual(res["new_messages"], 0)
            self.assertEqual(res["total_messages"], 41)
            self.assertEqual(res["last_message_id"], 500)

    def test_pipeline_fast_skips_empty_synced_chat(self) -> None:
        from unittest import mock

        with tempfile.TemporaryDirectory() as tmp:
            storage = Path(tmp) / "storage"
            cfg_local = BotConfig(
                TELEGRAM_BOT_TOKEN="tok",
                ALLOWED_USER_IDS=[111],
                STORAGE_DIR=storage,
                CHATS_ARCHIVE_DIR=storage / "chats",
                EXPORTS_DIR=storage / "exports",
            )
            cfg_local.ensure_dirs()
            cs = ChatListStore(storage / "chats_list.json", cfg_local.CHATS_ARCHIVE_DIR)
            cs.add_chat("emptychan")
            archive_file = cfg_local.CHATS_ARCHIVE_DIR / "emptychan.json"
            cs.update_chat_stats(
                "emptychan",
                {
                    "title": "Empty Chan",
                    "type": "public_channel",
                    "total_messages": 0,
                    "last_message_id": 0,
                },
            )

            class FakeTM:
                async def sync_chat(self, **kwargs):
                    return {
                        "username": "emptychan",
                        "title": "Empty Chan",
                        "type": "public_channel",
                        "file": str(archive_file),
                        "new_messages": 0,
                        "scanned": 0,
                        "total_messages": 0,
                        "last_message_id": 0,
                    }

            class FakeGM:
                def has_credentials(self) -> bool:
                    return True

                def has_authorized_token(self) -> bool:
                    return True

            with mock.patch("bot.export_notebooklm_markdown", side_effect=AssertionError("must not export empty chat")):
                outcome = asyncio.run(
                    bot._sync_one_chat_pipeline(
                        "emptychan",
                        active_telethon=FakeTM(),
                        active_gdrive=FakeGM(),
                        active_chat_store=cs,
                        active_cfg=cfg_local,
                    )
                )
            self.assertTrue(outcome.ok)
            self.assertEqual(outcome.new_messages, 0)
            self.assertEqual(outcome.total_messages, 0)

    def test_free_primary_paid_fallback_and_cost_optimizations(self) -> None:
        from unittest.mock import patch
        from src.chat_downloader import save_chat_archive_atomic
        from src.digest_prep import pack_sources_into_batches, prepare_public_digest_input
        from src.digest_store import DigestStore
        from src.scheduler import ScheduleStore

        # 1. Ключи: GEMINI_FREE_API_KEY идёт первым в live, GEMINI_API_KEY — только резервом, dry_run не трогает платный ключ
        with patch.dict(
            os.environ,
            {
                "GEMINI_FREE_API_KEY": "free-key-1",
                "GEMINI_API_KEY": "paid-key-20usd",
                "GEMINI_DRY_RUN_API_KEY": "dry-key-only",
            },
            clear=True,
        ):
            cfg_tiered = BotConfig.from_env(env_file=None)
            self.assertEqual(cfg_tiered.get_gemini_api_key(dry_run=False), "free-key-1")
            self.assertEqual(cfg_tiered.get_gemini_fallback_api_keys(dry_run=False), ["paid-key-20usd"])
            self.assertEqual(cfg_tiered.get_gemini_api_key(dry_run=True), "dry-key-only")
            self.assertEqual(cfg_tiered.get_gemini_fallback_api_keys(dry_run=True), [])

        # 2. Дедупликация одинаковых кросспостов до отправки в Gemini + укрупнённые батчи (90k)
        with tempfile.TemporaryDirectory() as tmp:
            storage = Path(tmp) / "storage"
            cfg_local = BotConfig(
                TELEGRAM_BOT_TOKEN="tok",
                ALLOWED_USER_IDS=[111],
                GEMINI_FREE_API_KEY="free-key-1",
                GEMINI_API_KEY="paid-key-20usd",
                STORAGE_DIR=storage,
                CHATS_ARCHIVE_DIR=storage / "chats",
                DIGEST_CONFIG_PATH=storage / "digest_settings.json",
                SCHEDULE_CONFIG_PATH=storage / "schedule_settings.json",
            )
            cfg_local.ensure_dirs()
            cs = ChatListStore(storage / "chats_list.json", cfg_local.CHATS_ARCHIVE_DIR)
            cs.add_chats(["chat_news", "chat_events"])
            ds = DigestStore(cfg_local.DIGEST_CONFIG_PATH)
            ss = ScheduleStore(cfg_local.SCHEDULE_CONFIG_PATH)
            dcfg = ds.load()
            dcfg.enabled = True
            dcfg.target_channel_id = -10012345
            ds.save(dcfg)

            crosspost_body = (
                "Срочное объявление: в эту субботу в Поситос пройдёт большая ярмарка ремесленников "
                "и фермерских продуктов с 10:00 до 19:00 на площади Томас Гоменсоро."
            )
            now_dt = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)
            recent_ts = str(int(now_dt.timestamp()) - 1800)
            save_chat_archive_atomic(
                archive_path=cfg_local.CHATS_ARCHIVE_DIR / "chat_news.json",
                chat_id=101,
                chat_title="Новости Уругвая",
                chat_type="public_channel",
                username="chat_news",
                last_message_id=11,
                messages=[
                    {
                        "id": 10,
                        "type": "message",
                        "date": "2026-11-25T11:30:00+00:00",
                        "date_unixtime": recent_ts,
                        "from": "Новости",
                        "from_id": "channel101",
                        "reply_to_message_id": None,
                        "link": "https://t.me/chat_news/10",
                        "text": crosspost_body,
                    },
                    {
                        "id": 11,
                        "type": "message",
                        "date": "2026-11-25T11:35:00+00:00",
                        "date_unixtime": recent_ts,
                        "from": "Новости",
                        "from_id": "channel101",
                        "reply_to_message_id": None,
                        "link": "https://t.me/chat_news/11",
                        "text": "В Монтевидео открылась новая автобусная линия до аэропорта Карраско.",
                    },
                ],
            )
            save_chat_archive_atomic(
                archive_path=cfg_local.CHATS_ARCHIVE_DIR / "chat_events.json",
                chat_id=102,
                chat_title="Афиша Монтевидео",
                chat_type="public_channel",
                username="chat_events",
                last_message_id=21,
                messages=[
                    {
                        "id": 20,
                        "type": "message",
                        "date": "2026-11-25T11:31:00+00:00",
                        "date_unixtime": recent_ts,
                        "from": "Афиша",
                        "from_id": "channel102",
                        "reply_to_message_id": None,
                        "link": "https://t.me/chat_events/20",
                        "text": crosspost_body,
                    },
                    {
                        "id": 21,
                        "type": "message",
                        "date": "2026-11-25T11:40:00+00:00",
                        "date_unixtime": recent_ts,
                        "from": "Афиша",
                        "from_id": "channel102",
                        "reply_to_message_id": None,
                        "link": "https://t.me/chat_events/21",
                        "text": "В пятницу в Театре Солис состоится бесплатный концерт камерной музыки в 20:00.",
                    },
                ],
            )

            prep = prepare_public_digest_input(
                chat_store=cs,
                archive_dir=cfg_local.CHATS_ARCHIVE_DIR,
                digest_settings=ds.load(),
                lookback_hours=8,
                now_utc=now_dt,
            )
            self.assertEqual(len(prep.sources), 2)
            self.assertEqual(prep.sources[0].kept_messages, 2)
            self.assertEqual(prep.sources[1].kept_messages, 1)  # дубликат-кросспост вырезан локально!
            batches = pack_sources_into_batches(prep.sources)
            self.assertEqual(len(batches), 1)

            # 3. Умный пропуск 2-го прохода: разные рубрики + помещается в max_messages -> ровно 1 LLM-запрос
            from src.digest_llm import GeminiDigestClient

            llm_calls: list[dict] = []

            async def fake_single_pass_llm(model: str, payload: dict) -> tuple[int, str]:
                llm_calls.append(payload)
                inner_json = json.dumps(
                    {
                        "sources": [
                            {
                                "source_key": "chat_news",
                                "items": [
                                    {
                                        "category": "news",
                                        "text": "Открылась новая автобусная линия до аэропорта Карраско.",
                                        "source_ids": ["M2"],
                                    }
                                ],
                            },
                            {
                                "source_key": "chat_events",
                                "items": [
                                    {
                                        "category": "events",
                                        "text": "В пятницу в 20:00 в Театре Солис пройдёт бесплатный концерт.",
                                        "source_ids": ["M1"],
                                    }
                                ],
                            },
                        ]
                    },
                    ensure_ascii=False,
                )
                return 200, json.dumps(
                    {
                        "candidates": [
                            {
                                "finishReason": "STOP",
                                "content": {"parts": [{"text": inner_json}]},
                            }
                        ],
                        "usageMetadata": {"promptTokenCount": 120, "candidatesTokenCount": 40},
                    },
                    ensure_ascii=False,
                )

            fake_client = GeminiDigestClient(
                "free-key-1",
                primary_model="gemini-4-hydrogen",
                max_retries=0,
                request_fn=fake_single_pass_llm,
            )

            class FakeSendBot:
                def __init__(self) -> None:
                    self.sent: list[str] = []

                async def send_message(self, chat_id, text, **kwargs):
                    self.sent.append(text)
                    return SimpleNamespace(message_id=len(self.sent))

            sb = FakeSendBot()
            out = asyncio.run(
                bot.perform_digest_generation(
                    sb,
                    dry_run=False,
                    active_chat_store=cs,
                    active_digest_store=ds,
                    active_schedule_store=ss,
                    active_cfg=cfg_local,
                    active_llm_client=fake_client,
                    now_utc=now_dt,
                )
            )
            self.assertEqual(out.status, "ok")
            self.assertEqual(len(llm_calls), 1)  # 2-й проход пропущен!
            self.assertEqual(
                llm_calls[0]["generationConfig"]["thinkingConfig"],
                {"thinkingLevel": "minimal"},
            )
            self.assertEqual(out.api_tier_note, "🟢 бесплатный проект ($0)")
            report_line = bot._format_digest_outcome_report_line(out, "@uruguay_pulse")
            self.assertIn("Проект API: <b>🟢 бесплатный проект ($0)</b>", report_line)

            out.api_tier_note = "💳 платный резерв (бесплатный был перегружен/лимит)"
            paid_report = bot._format_digest_outcome_report_line(out, "@uruguay_pulse")
            self.assertIn("Проект API: <b>💳 платный резерв (бесплатный был перегружен/лимит)</b>", paid_report)

    def test_multi_provider_env_config_and_openai_anthropic_clients(self) -> None:
        from src.config import BotConfig, DEFAULT_GEMINI_API_BASE, is_valid_llm_model_id
        from src.digest_llm import GeminiDigestClient
        from src.digest_prep import IndexedMessage, PreparedSource
        from src.digest_store import DigestSettings
        from src.scheduler import ScheduleSettings

        # 1. Валидация моделей поддерживает OpenRouter / Ollama / Fireworks форматы, но блокирует path traversal
        self.assertTrue(is_valid_llm_model_id("openai/gpt-4o-mini"))
        self.assertTrue(is_valid_llm_model_id("qwen2.5:14b"))
        self.assertTrue(is_valid_llm_model_id("accounts/fireworks/models/deepseek-v3"))
        self.assertFalse(is_valid_llm_model_id("a/../b"))
        self.assertFalse(is_valid_llm_model_id("foo//bar"))

        # 2. Дефолтный Railway-режим с GEMINI_API_KEY остаётся абсолютно без изменений
        with tempfile.TemporaryDirectory() as tmp:
            with patch.dict(
                os.environ,
                {
                    "TELEGRAM_BOT_TOKEN": "tok",
                    "GEMINI_API_KEY": "AIzaGeminiOnlyKey",
                    "STORAGE_DIR": tmp,
                },
                clear=True,
            ):
                gem_cfg = BotConfig.from_env(env_file=None)
                self.assertEqual(gem_cfg.LLM_PROVIDER, "gemini")
                self.assertEqual(gem_cfg.LLM_API_URL, DEFAULT_GEMINI_API_BASE)
                self.assertEqual(gem_cfg.DIGEST_MODEL, "gemini-4-hydrogen")
                self.assertEqual(gem_cfg.LLM_INTER_BATCH_DELAY, 13.0)
                self.assertTrue(gem_cfg.is_gemini_provider())
                self.assertEqual(gem_cfg.get_llm_api_key(), "AIzaGeminiOnlyKey")
                gem_panel, _ = bot.build_digest_panel_view(DigestSettings(), ScheduleSettings(), [], bot_cfg=gem_cfg)
                self.assertIn("Gemini API:", gem_panel)
                self.assertIn("gemini-4-hydrogen", gem_panel)

            # 3. OpenAI-совместимый API полностью через переменные окружения (без правки кода)
            with patch.dict(
                os.environ,
                {
                    "TELEGRAM_BOT_TOKEN": "tok",
                    "LLM_API_URL": "https://openrouter.ai/api/v1/",
                    "LLM_API_KEY": "sk-or-secret-999",
                    "LLM_FALLBACK_API_KEY": "sk-or-backup-888",
                    "LLM_MODEL": "openai/gpt-4o-mini",
                    "LLM_FALLBACK_MODELS": "anthropic/claude-3.5-sonnet,deepseek/deepseek-chat",
                    "LLM_AUTH_HEADER": "Authorization",
                    "LLM_AUTH_PREFIX": "Bearer ",
                    "LLM_EXTRA_HEADERS_JSON": '{"X-Title": "tg-sum-bot", "X-Custom-Token": "secret-hdr-777"}',
                    "LLM_INTER_BATCH_DELAY": "0.5",
                    "STORAGE_DIR": tmp,
                },
                clear=True,
            ):
                oa_cfg = BotConfig.from_env(env_file=None)
                self.assertEqual(oa_cfg.LLM_PROVIDER, "openai")
                self.assertEqual(oa_cfg.LLM_API_URL, "https://openrouter.ai/api/v1")
                self.assertEqual(oa_cfg.DIGEST_MODEL, "openai/gpt-4o-mini")
                self.assertEqual(oa_cfg.LLM_INTER_BATCH_DELAY, 0.5)
                self.assertFalse(oa_cfg.is_gemini_provider())
                self.assertEqual(
                    oa_cfg.get_digest_model_chain(),
                    ["openai/gpt-4o-mini", "anthropic/claude-3.5-sonnet", "deepseek/deepseek-chat"],
                )
                self.assertEqual(oa_cfg.get_llm_api_key(), "sk-or-secret-999")
                self.assertEqual(oa_cfg.get_llm_fallback_api_keys(), ["sk-or-backup-888"])
                self.assertNotIn("sk-or-secret-999", repr(oa_cfg))
                self.assertNotIn("secret-hdr-777", repr(oa_cfg))

                built_client = bot._build_llm_client(oa_cfg)
                self.assertEqual(built_client.provider, "openai")
                self.assertEqual(built_client.api_base, "https://openrouter.ai/api/v1")
                self.assertEqual(built_client._build_generate_url("openai/gpt-4o-mini"), "https://openrouter.ai/api/v1/chat/completions")
                self.assertEqual(built_client._build_models_url(), "https://openrouter.ai/api/v1/models")
                hdrs = built_client._build_auth_headers()
                self.assertEqual(hdrs["Authorization"], "Bearer sk-or-secret-999")
                self.assertEqual(hdrs["X-Title"], "tg-sum-bot")
                self.assertIn("secret-hdr-777", built_client.extra_headers.values())
                self.assertNotIn("secret-hdr-777", built_client._scrub_secret("err secret-hdr-777"))

                oa_panel, _ = bot.build_digest_panel_view(DigestSettings(), ScheduleSettings(), [], bot_cfg=oa_cfg)
                self.assertIn("LLM API (OpenAI-compatible):", oa_panel)
                self.assertIn("openrouter.ai", oa_panel)
                self.assertIn("openai/gpt-4o-mini", oa_panel)

            # 4. Локальный сервер (Ollama/vLLM) без API-ключа
            with patch.dict(
                os.environ,
                {
                    "TELEGRAM_BOT_TOKEN": "tok",
                    "LLM_API_URL": "http://localhost:11434/v1",
                    "LLM_MODEL": "qwen2.5:14b",
                    "STORAGE_DIR": tmp,
                },
                clear=True,
            ):
                loc_cfg = BotConfig.from_env(env_file=None)
                self.assertEqual(loc_cfg.LLM_PROVIDER, "openai")
                self.assertTrue(loc_cfg.LLM_ALLOW_EMPTY_API_KEY)
                self.assertTrue(loc_cfg.has_llm_credentials())

            # 5. Anthropic API авто-детектируется по URL/ключу
            with patch.dict(
                os.environ,
                {
                    "TELEGRAM_BOT_TOKEN": "tok",
                    "LLM_API_URL": "https://api.anthropic.com/v1",
                    "LLM_API_KEY": "sk-ant-test-123",
                    "LLM_MODEL": "claude-sonnet-4-20250514",
                    "STORAGE_DIR": tmp,
                },
                clear=True,
            ):
                ant_cfg = BotConfig.from_env(env_file=None)
                self.assertEqual(ant_cfg.LLM_PROVIDER, "anthropic")
                ant_client = bot._build_llm_client(ant_cfg)
                self.assertEqual(ant_client._build_generate_url("claude-sonnet-4-20250514"), "https://api.anthropic.com/v1/messages")
                self.assertEqual(ant_client._build_auth_headers()["x-api-key"], "sk-ant-test-123")
                self.assertEqual(ant_client._build_auth_headers()["anthropic-version"], "2023-06-01")

        # 6. OpenAI-клиент: адаптация при HTTP 400 (json_schema -> json_object, max_tokens -> max_completion_tokens)
        src = PreparedSource(
            username="uruguays",
            title="Уругвай Чат",
            chat_type="public_supergroup",
            is_channel=False,
            total_new_messages=1,
            kept_messages=1,
            max_msg_id=10,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 10, "uruguays", "https://t.me/uruguays/10", "User", "2026-11-26 10:00", 1_795_340_000, "Itau"),
            },
            formatted_block="[M1] (2026-11-26 10:00) User: Itau снизил комиссию",
        )
        seen_oa_payloads: list[dict] = []

        async def fake_openai_adapt(model: str, payload: dict) -> tuple[int, str]:
            seen_oa_payloads.append(json.loads(json.dumps(payload)))
            if isinstance(payload.get("response_format"), dict) and payload["response_format"].get("type") == "json_schema":
                return 400, json.dumps({"error": {"message": "response_format json_schema is not supported"}})
            if "max_tokens" in payload:
                return 400, json.dumps({"error": {"message": "Unsupported parameter: max_tokens, use max_completion_tokens"}})
            inner = json.dumps(
                {
                    "sources": [
                        {
                            "source_key": "uruguays",
                            "items": [{"text": "**Itaú:** комиссия снижена.", "category": "finance", "source_ids": ["M1"]}],
                        }
                    ]
                },
                ensure_ascii=False,
            )
            return 200, json.dumps(
                {
                    "choices": [{"finish_reason": "stop", "message": {"content": inner}}],
                    "usage": {"prompt_tokens": 200, "completion_tokens": 50},
                }
            )

        oa_client = GeminiDigestClient(
            "sk-test",
            provider="openai",
            api_base="https://api.openai.com/v1",
            primary_model="o3-mini",
            max_retries=1,
            request_fn=fake_openai_adapt,
        )
        oa_res = asyncio.run(oa_client.generate_digest([src]))
        self.assertEqual(oa_res.input_tokens, 200)
        self.assertEqual(oa_res.output_tokens, 50)
        self.assertEqual(oa_res.raw_sources[0]["source_key"], "uruguays")
        self.assertGreaterEqual(len(seen_oa_payloads), 3)
        self.assertIn("max_completion_tokens", seen_oa_payloads[-1])
        self.assertEqual(seen_oa_payloads[-1]["response_format"], {"type": "json_object"})

        # 7. Anthropic-клиент: корректный разбор ответа и токенов
        async def fake_anthropic(model: str, payload: dict) -> tuple[int, str]:
            inner = json.dumps(
                {
                    "sources": [
                        {
                            "source_key": "uruguays",
                            "items": [{"text": "**Itaú:** комиссия снижена.", "category": "finance", "source_ids": ["M1"]}],
                        }
                    ]
                },
                ensure_ascii=False,
            )
            return 200, json.dumps(
                {
                    "content": [{"type": "text", "text": inner}],
                    "stop_reason": "end_turn",
                    "usage": {"input_tokens": 180, "output_tokens": 45},
                }
            )

        ant_client = GeminiDigestClient(
            "sk-ant-test",
            provider="anthropic",
            api_base="https://api.anthropic.com/v1",
            primary_model="claude-sonnet-4-20250514",
            max_retries=0,
            request_fn=fake_anthropic,
        )
        ant_res = asyncio.run(ant_client.generate_digest([src]))
        self.assertEqual(ant_res.input_tokens, 180)
        self.assertEqual(ant_res.output_tokens, 45)
        self.assertEqual(ant_res.raw_sources[0]["items"][0]["category"], "finance")

    def test_scheduled_run_sends_and_updates_progress_status_messages(self) -> None:
        from src.chat_store import ChatListStore
        from src.digest_llm import GeminiDigestClient
        from src.digest_store import DigestStore
        from src.scheduler import ScheduleStore

        now_dt = datetime.now(timezone.utc)
        now_ts = int(now_dt.timestamp())

        with tempfile.TemporaryDirectory() as tmp:
            storage = Path(tmp) / "storage"
            cfg_local = BotConfig(
                TELEGRAM_BOT_TOKEN="tok",
                ALLOWED_USER_IDS=[111, 222],
                GEMINI_API_KEY="fake-key",
                STORAGE_DIR=storage,
                CHATS_SEED_PATH=Path(tmp) / "chats.txt",
                CHATS_LIST_PATH=storage / "chats_list.json",
                CHATS_ARCHIVE_DIR=storage / "chats",
                EXPORTS_DIR=storage / "exports",
                TELETHON_SESSION_FILE=storage / "telethon.txt",
                GDRIVE_TOKEN_PATH=storage / "gd_tok.json",
                GDRIVE_CONFIG_PATH=storage / "gd_cfg.json",
                SCHEDULE_CONFIG_PATH=storage / "sched.json",
                DIGEST_CONFIG_PATH=storage / "digest.json",
            )
            cfg_local.ensure_dirs()
            cfg_local.CHATS_SEED_PATH.write_text("", encoding="utf-8")

            cs = ChatListStore(cfg_local.CHATS_LIST_PATH, cfg_local.CHATS_ARCHIVE_DIR, cfg_local.CHATS_SEED_PATH)
            cs.add_chat("@uruguays")
            ds = DigestStore(cfg_local.DIGEST_CONFIG_PATH)
            ds.set_target_channel(-100555444, username="uruguay_pulse", title="Пульс")
            ds.update(enabled=True)
            ss = ScheduleStore(cfg_local.SCHEDULE_CONFIG_PATH)

            # 1. _build_scheduled_run_callback передаёт interactive_chat_ids для всех получателей
            recorded_calls: list[tuple] = []

            async def spy_sync(bot_obj, notify_chat_ids, trigger_label, **kwargs):
                recorded_calls.append((notify_chat_ids, trigger_label, kwargs.get("interactive_chat_ids")))
                return "ok", "done"

            cb_spy = bot._build_scheduled_run_callback(SimpleNamespace(), active_cfg=cfg_local, batch_sync_fn=spy_sync)
            asyncio.run(cb_spy("slot_1"))
            self.assertEqual(
                recorded_calls,
                [([111, 222], "⏰ Автовыгрузка по расписанию", [111, 222])],
            )

            # 2. Живой прогресс при запуске по расписанию: старт -> чат -> этап дайджеста -> удаление и финальный отчёт
            events_log: list[tuple[str, int, str]] = []

            class ProgressBot:
                async def send_message(self, chat_id: int, text: str, **kwargs):
                    events_log.append(("send", chat_id, text))

                    class Msg:
                        message_id = len(events_log)
                        chat = SimpleNamespace(id=chat_id)

                        async def edit_text(self, text: str = "", **kw):
                            events_log.append(("edit", chat_id, text))

                        async def delete(self):
                            events_log.append(("delete", chat_id, ""))

                    return Msg()

            class FakeTelethon:
                def has_credentials(self):
                    return True

                def has_saved_session(self):
                    return True

                async def sync_chat(self, username, archive_dir: Path, **kwargs):
                    from src.chat_downloader import save_chat_archive_atomic

                    arch_path = archive_dir / f"{username}.json"
                    save_chat_archive_atomic(
                        arch_path,
                        500,
                        "Уругвай",
                        "public_channel",
                        username,
                        11,
                        [
                            {
                                "id": 11,
                                "date_unixtime": str(now_ts - 600),
                                "from": "Уругвай",
                                "text": "Новость для дайджеста и жизни в Уругвае.",
                            }
                        ],
                    )
                    return {
                        "username": username,
                        "title": "Уругвай",
                        "type": "public_channel",
                        "file": str(arch_path),
                        "new_messages": 1,
                        "total_messages": 1,
                        "last_message_id": 11,
                    }

            class FakeGDrive:
                def has_credentials(self):
                    return True

                def has_authorized_token(self):
                    return True

                async def sync_chat_markdown_files(self, username: str, files: list):
                    from src.gdrive_client import GDriveUploadResult

                    return GDriveUploadResult(
                        username=username,
                        root_folder_id="root",
                        root_folder_name="tg-sum-bot",
                        root_folder_url="https://drive.google.com/root",
                        chat_folder_id="cf1",
                        chat_folder_url="https://drive.google.com/cf1",
                        files=[],
                    )

                async def create_initial_live_doc(self, username: str, title: str, baseline_msg_id: int):
                    from src.gdrive_client import GDriveLiveSyncResult

                    return GDriveLiveSyncResult(
                        root_folder_id="root",
                        root_folder_name="tg-sum-bot",
                        root_folder_url="https://drive.google.com/root",
                        chat_folder_id="cf1",
                        chat_folder_url="https://drive.google.com/cf1",
                        active_doc_id="d1",
                        active_doc_name=f"{username}_live",
                        active_doc_url="https://docs.google.com/document/d/d1/edit",
                        active_doc_part=1,
                        last_committed_msg_id=baseline_msg_id,
                        appended_entries=0,
                        appended_words=0,
                    )

                async def close(self) -> None:
                    pass

            async def fake_gemini(model: str, payload: dict) -> tuple[int, str]:
                inner = json.dumps(
                    {
                        "sources": [
                            {
                                "source_key": "uruguays",
                                "items": [{"text": "**Уругвай:** свежая новость.", "category": "general", "source_ids": ["M1"]}],
                            }
                        ]
                    },
                    ensure_ascii=False,
                )
                return 200, json.dumps(
                    {
                        "candidates": [{"finishReason": "STOP", "content": {"parts": [{"text": inner}]}}],
                        "usageMetadata": {"promptTokenCount": 50, "candidatesTokenCount": 20},
                    }
                )

            pbot = ProgressBot()
            llm = GeminiDigestClient("fake-key", max_retries=0, request_fn=fake_gemini)
            status, _ = asyncio.run(
                bot.perform_batch_sync(
                    pbot,
                    notify_chat_ids=[111, 222],
                    trigger_label="⏰ Автовыгрузка по расписанию",
                    interactive_chat_ids=[111, 222],
                    active_telethon=FakeTelethon(),
                    active_gdrive=FakeGDrive(),
                    active_chat_store=cs,
                    active_digest_store=ds,
                    active_schedule_store=ss,
                    active_llm_client=llm,
                    active_cfg=cfg_local,
                )
            )
            self.assertEqual(status, "ok")
            for uid in (111, 222):
                user_events = [(kind, txt) for kind, cid, txt in events_log if cid == uid]
                self.assertTrue(any(k == "send" and "запускаю выгрузку 1 чат(ов)" in t for k, t in user_events))
                self.assertTrue(any(k == "edit" and "[1/1]: обрабатываю" in t for k, t in user_events))
                self.assertTrue(any(k == "edit" and "формирую дайджест" in t for k, t in user_events))
                self.assertTrue(any(k == "edit" and "анализ Gemini" in t for k, t in user_events))
                self.assertTrue(any(k == "delete" for k, _ in user_events))
                self.assertTrue(any(k == "send" and "✅ <b>⏰ Автовыгрузка по расписанию</b>" in t and "Дайджест опубликован" in t for k, t in user_events))


class TestEventsPriority(unittest.TestCase):
    def test_render_digest_messages_overflow_drops_general_before_events(self) -> None:
        from src.digest_render import VerifiedItem, VerifiedSourceDigest, render_digest_messages

        pad = "подробности обсуждения в чате для проверки переполнения лимита " * 4
        items = [
            VerifiedItem(
                category="events",
                text="Концерт джаза в Монтевидео 28 ноября в 20:00, вход 500 песо",
                citations=[(1, "https://t.me/afisha/1")],
            ),
            VerifiedItem(
                category="events",
                text="Выставка современного искусства 29 ноября в 18:00, вход свободный",
                citations=[(2, "https://t.me/afisha/2")],
            ),
            VerifiedItem(
                category="events",
                text="Встреча настольных игр 30 ноября в 19:00, район Поситос",
                citations=[(3, "https://t.me/afisha/3")],
            ),
            VerifiedItem(
                category="general",
                text=f"Обсуждение пробок 1: {pad}",
                citations=[(10, "https://t.me/chat/10")],
            ),
            VerifiedItem(
                category="general",
                text=f"Обсуждение погоды 2: {pad}",
                citations=[(11, "https://t.me/chat/11")],
            ),
            VerifiedItem(
                category="general",
                text=f"Обсуждение очередей 3: {pad}",
                citations=[(12, "https://t.me/chat/12")],
            ),
        ]
        sections = [
            VerifiedSourceDigest(
                username="afisha",
                title="Афиша и чат",
                is_channel=False,
                total_new_messages=6,
                items=items,
            )
        ]
        posts = render_digest_messages(
            sections,
            total_public_sources=1,
            window_start_ts=int(datetime(2026, 11, 22, 6, 0, tzinfo=timezone.utc).timestamp()),
            window_end_ts=int(datetime(2026, 11, 22, 12, 0, tzinfo=timezone.utc).timestamp()),
            timezone_name="America/Montevideo",
            max_len=700,
            max_messages=1,
            group_by_topic=True,
        )
        self.assertEqual(len(posts), 1)
        body = posts[0]
        self.assertLessEqual(len(body), 700)
        # Все три мероприятия должны сохраниться, а general — удалиться первым
        self.assertIn("Концерт джаза в Монтевидео", body)
        self.assertIn("Выставка современного искусства", body)
        self.assertIn("Встреча настольных игр", body)
        self.assertNotIn("Обсуждение очередей 3", body)
        self.assertNotIn("Обсуждение погоды 2", body)
        self.assertNotIn("Обсуждение пробок 1", body)
        self.assertNotIn("Жизнь и опыт в Уругвае", body)


class TestDigestAutoReactions(unittest.TestCase):
    def test_digest_store_auto_react_and_cursor_persistence(self) -> None:
        from src.digest_store import DIGEST_AUTO_REACTIONS, DigestStore

        self.assertEqual(DIGEST_AUTO_REACTIONS, ("👍", "🔥", "❤", "⚡"))
        with tempfile.TemporaryDirectory() as tmp:
            store = DigestStore(Path(tmp) / "digest_settings.json")
            empty = store.load()
            self.assertTrue(empty.auto_react)
            self.assertEqual(empty.reaction_cursor, 0)

            store.set_target_channel(-100777888, title="Тест", username="test_digest")
            toggled = store.update(auto_react=False)
            self.assertFalse(toggled.auto_react)
            self.assertFalse(store.load().auto_react)

            committed = store.commit_digest_run(
                new_cursors={"uruguays": 10},
                new_recent_items={"uruguays": ["Новость"]},
                status="ok",
                summary="1/1",
                reaction_cursor=5,
            )
            self.assertEqual(committed.reaction_cursor, 1)
            self.assertEqual(store.load().reaction_cursor, 1)

            store.record_run_result(status="skipped", summary="нет новых")
            self.assertEqual(store.load().reaction_cursor, 1)

    def test_digest_panel_ui_and_toggle_reactions_callback(self) -> None:
        from unittest.mock import AsyncMock
        from src.digest_store import DigestStore
        from src.scheduler import ScheduleStore

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            storage = root / "storage"
            cfg_local = BotConfig(
                TELEGRAM_BOT_TOKEN="123456:TESTTOKEN",
                ALLOWED_USER_IDS=[111],
                STORAGE_DIR=storage,
                CHATS_SEED_PATH=root / "chats.txt",
                CHATS_LIST_PATH=storage / "chats_list.json",
                CHATS_ARCHIVE_DIR=storage / "chats",
                EXPORTS_DIR=storage / "exports",
                TELETHON_SESSION_FILE=storage / "telethon_session.txt",
                GDRIVE_TOKEN_PATH=storage / "gdrive_token.json",
                GDRIVE_CONFIG_PATH=storage / "gdrive_config.json",
                SCHEDULE_CONFIG_PATH=storage / "schedule.json",
                DIGEST_CONFIG_PATH=storage / "digest_settings.json",
            )
            cfg_local.ensure_dirs()
            cfg_local.CHATS_SEED_PATH.write_text("", encoding="utf-8")
            ds = DigestStore(cfg_local.DIGEST_CONFIG_PATH)
            ss = ScheduleStore(cfg_local.SCHEDULE_CONFIG_PATH)
            cs = ChatListStore(cfg_local.CHATS_LIST_PATH, cfg_local.CHATS_ARCHIVE_DIR, cfg_local.CHATS_SEED_PATH)
            ds.set_target_channel(-100555444, title="Пульс", username="uy_pulse")

            panel_text, panel_kb = bot.build_digest_panel_view(ds.load(), ss.load(), cs.list_chats(), bot_cfg=cfg_local)
            self.assertIn("Реакции на посты:", panel_text)
            self.assertIn("след.: 👍", panel_text)
            flat_btns = {btn.callback_data: btn.text for row in panel_kb.inline_keyboard for btn in row}
            self.assertEqual(flat_btns.get("digest:toggle_reactions"), "👍 Реакции: вкл")

            shown_panels: list[str] = []

            async def _fake_show(_b, _cid, edit_target=None):
                txt, _ = bot.build_digest_panel_view(ds.load(), ss.load(), cs.list_chats(), bot_cfg=cfg_local)
                shown_panels.append(txt)

            fake_cb = SimpleNamespace(
                from_user=SimpleNamespace(id=111),
                message=SimpleNamespace(bot=object(), chat=SimpleNamespace(id=111)),
                answer=AsyncMock(),
            )
            with (
                patch.object(bot, "digest_store", ds),
                patch.object(bot, "is_user_allowed", return_value=True),
                patch.object(bot, "_show_digest_panel", AsyncMock(side_effect=_fake_show)),
            ):
                asyncio.run(bot.cb_digest_toggle_reactions(fake_cb))
                self.assertFalse(ds.load().auto_react)
                self.assertIn("Реакции на посты: <b>выкл.</b>", shown_panels[-1])
                fake_cb.answer.assert_awaited_with("Автореакции на посты выключены")

                asyncio.run(bot.cb_digest_toggle_reactions(fake_cb))
                self.assertTrue(ds.load().auto_react)
                self.assertIn("след.: 👍", shown_panels[-1])
                fake_cb.answer.assert_awaited_with("Автореакции на посты включены")

    def test_perform_digest_generation_cycles_reactions_across_posts_and_runs(self) -> None:
        from aiogram.types import ReactionTypeEmoji
        from src.chat_downloader import save_chat_archive_atomic
        from src.digest_llm import GeminiDigestClient
        from src.digest_store import DigestStore
        from src.scheduler import ScheduleStore

        now_dt = datetime(2026, 11, 27, 15, 0, tzinfo=timezone.utc)
        now_ts = int(now_dt.timestamp())

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            storage = root / "storage"
            archive_dir = storage / "chats"
            cfg_local = BotConfig(
                TELEGRAM_BOT_TOKEN="123456:TESTTOKEN",
                ALLOWED_USER_IDS=[111],
                GEMINI_API_KEY="fake-gemini-key",
                STORAGE_DIR=storage,
                CHATS_SEED_PATH=root / "chats.txt",
                CHATS_LIST_PATH=storage / "chats_list.json",
                CHATS_ARCHIVE_DIR=archive_dir,
                EXPORTS_DIR=storage / "exports",
                TELETHON_SESSION_FILE=storage / "telethon_session.txt",
                GDRIVE_TOKEN_PATH=storage / "gdrive_token.json",
                GDRIVE_CONFIG_PATH=storage / "gdrive_config.json",
                SCHEDULE_CONFIG_PATH=storage / "schedule.json",
                DIGEST_CONFIG_PATH=storage / "digest_settings.json",
            )
            cfg_local.ensure_dirs()
            cfg_local.CHATS_SEED_PATH.write_text("", encoding="utf-8")
            cs = ChatListStore(cfg_local.CHATS_LIST_PATH, cfg_local.CHATS_ARCHIVE_DIR, cfg_local.CHATS_SEED_PATH)
            cs.add_chat("@uruguays")
            ds = DigestStore(cfg_local.DIGEST_CONFIG_PATH)
            ss = ScheduleStore(cfg_local.SCHEDULE_CONFIG_PATH)
            ds.set_target_channel(-100555444, username="uy_pulse", title="Пульс")

            async def fake_gemini(model: str, payload: dict) -> tuple[int, str]:
                return 200, json.dumps(
                    {
                        "candidates": [
                            {
                                "finishReason": "STOP",
                                "content": {
                                    "parts": [
                                        {
                                            "text": json.dumps(
                                                {
                                                    "sources": [
                                                        {
                                                            "source_key": "uruguays",
                                                            "items": [
                                                                {
                                                                    "text": "Новость дня в Монтевидео.",
                                                                    "category": "general",
                                                                    "source_ids": ["M1"],
                                                                }
                                                            ],
                                                        }
                                                    ]
                                                }
                                            )
                                        }
                                    ]
                                },
                            }
                        ],
                        "usageMetadata": {"promptTokenCount": 50, "candidatesTokenCount": 20},
                    }
                )

            sent_log: list[tuple[int, int, str]] = []
            reaction_log: list[tuple[int, int, list[str]]] = []

            class ReactionBot:
                async def send_message(self, chat_id: int, text: str, **kwargs):
                    msg_id = len(sent_log) + 100
                    sent_log.append((chat_id, msg_id, text))
                    return SimpleNamespace(chat=SimpleNamespace(id=chat_id), message_id=msg_id)

                async def set_message_reaction(self, chat_id: int, message_id: int, reaction=None, **kwargs):
                    emojis = [
                        r.emoji if isinstance(r, ReactionTypeEmoji) else str(r)
                        for r in (reaction or [])
                    ]
                    reaction_log.append((chat_id, message_id, emojis))
                    return True

            fake_bot = ReactionBot()
            llm = GeminiDigestClient("fake-key", max_retries=0, request_fn=fake_gemini)

            def _write_msg(msg_id: int) -> None:
                save_chat_archive_atomic(
                    archive_dir / "uruguays.json",
                    100,
                    "Уругвай",
                    "public_channel",
                    "uruguays",
                    msg_id,
                    [
                        {
                            "id": msg_id,
                            "date_unixtime": str(now_ts - 600),
                            "from": "Уругвай",
                            "text": f"Практическая новость #{msg_id} для резидентов Уругвая.",
                        }
                    ],
                )

            # Прогон 1 (2 поста): 👍, 🔥
            _write_msg(11)
            with patch.object(bot, "render_digest_messages", return_value=["Пост 1", "Пост 2"]):
                out1 = asyncio.run(
                    bot.perform_digest_generation(
                        fake_bot,
                        active_chat_store=cs,
                        active_digest_store=ds,
                        active_schedule_store=ss,
                        active_cfg=cfg_local,
                        active_llm_client=llm,
                        now_utc=now_dt,
                    )
                )
            self.assertEqual(out1.status, "ok")
            self.assertEqual(
                reaction_log,
                [(-100555444, 100, ["👍"]), (-100555444, 101, ["🔥"])],
            )
            self.assertEqual(ds.load().reaction_cursor, 2)

            # Dry-run не ставит реакции и не сдвигает reaction_cursor
            reaction_log.clear()
            with patch.object(bot, "render_digest_messages", return_value=["Тест 1", "Тест 2"]):
                dry_out = asyncio.run(
                    bot.perform_digest_generation(
                        fake_bot,
                        dry_run=True,
                        preview_chat_id=111,
                        active_chat_store=cs,
                        active_digest_store=ds,
                        active_schedule_store=ss,
                        active_cfg=cfg_local,
                        active_llm_client=llm,
                        now_utc=now_dt,
                    )
                )
            self.assertEqual(dry_out.status, "ok")
            self.assertEqual(reaction_log, [])
            self.assertEqual(ds.load().reaction_cursor, 2)

            # Прогон 2 (2 поста): ❤, ⚡ -> круг завершается, cursor становится 0
            reaction_log.clear()
            _write_msg(12)
            with patch.object(bot, "render_digest_messages", return_value=["Пост 3", "Пост 4"]):
                out2 = asyncio.run(
                    bot.perform_digest_generation(
                        fake_bot,
                        active_chat_store=cs,
                        active_digest_store=ds,
                        active_schedule_store=ss,
                        active_cfg=cfg_local,
                        active_llm_client=llm,
                        now_utc=now_dt,
                    )
                )
            self.assertEqual(out2.status, "ok")
            self.assertEqual(
                reaction_log,
                [(-100555444, 104, ["❤"]), (-100555444, 105, ["⚡"])],
            )
            self.assertEqual(ds.load().reaction_cursor, 0)

            # Прогон 3 (1 пост): снова 👍
            reaction_log.clear()
            _write_msg(13)
            with patch.object(bot, "render_digest_messages", return_value=["Пост 5"]):
                out3 = asyncio.run(
                    bot.perform_digest_generation(
                        fake_bot,
                        active_chat_store=cs,
                        active_digest_store=ds,
                        active_schedule_store=ss,
                        active_cfg=cfg_local,
                        active_llm_client=llm,
                        now_utc=now_dt,
                    )
                )
            self.assertEqual(out3.status, "ok")
            self.assertEqual(reaction_log, [(-100555444, 106, ["👍"])])
            self.assertEqual(ds.load().reaction_cursor, 1)

            # При отключении auto_react реакции не ставятся
            reaction_log.clear()
            ds.update(auto_react=False)
            _write_msg(14)
            with patch.object(bot, "render_digest_messages", return_value=["Пост 6"]):
                out4 = asyncio.run(
                    bot.perform_digest_generation(
                        fake_bot,
                        active_chat_store=cs,
                        active_digest_store=ds,
                        active_schedule_store=ss,
                        active_cfg=cfg_local,
                        active_llm_client=llm,
                        now_utc=now_dt,
                    )
                )
            self.assertEqual(out4.status, "ok")
            self.assertEqual(reaction_log, [])
            self.assertEqual(ds.load().reaction_cursor, 1)

    def test_digest_post_reaction_error_resilience(self) -> None:
        from unittest.mock import AsyncMock

        bot_invalid = SimpleNamespace(
            set_message_reaction=AsyncMock(side_effect=RuntimeError("Bad Request: REACTION_INVALID"))
        )
        ok_invalid, adv_invalid = asyncio.run(bot._set_digest_post_reaction(bot_invalid, -1001, 10, "⚡"))
        self.assertFalse(ok_invalid)
        self.assertTrue(adv_invalid)

        bot_net = SimpleNamespace(
            set_message_reaction=AsyncMock(side_effect=RuntimeError("Temporary connection reset"))
        )
        ok_net, adv_net = asyncio.run(bot._set_digest_post_reaction(bot_net, -1001, 10, "👍"))
        self.assertFalse(ok_net)
        self.assertFalse(adv_net)

        bot_no_method = SimpleNamespace()
        ok_none, adv_none = asyncio.run(bot._set_digest_post_reaction(bot_no_method, -1001, 10, "👍"))
        self.assertFalse(ok_none)
        self.assertFalse(adv_none)


class TestOptimizationsAndRailwayHardening(unittest.TestCase):
    def test_fallback_model_uses_token_boundary_not_gemini_substring(self) -> None:
        from src.digest_llm import GeminiDigestClient

        client = GeminiDigestClient(
            api_key="test-key",
            primary_model="gemini-4-hydrogen",
            fallback_models=["gemini-flash-latest", "gemini-3.5-flash-lite"],
        )
        self.assertEqual(client.fallback_model, "gemini-3.5-flash-lite")

    def test_build_model_generation_config_sets_thinking_for_flash_latest(self) -> None:
        from src.digest_llm import _build_model_generation_config

        base_cfg = {"temperature": 0.2, "maxOutputTokens": 2048}
        cfg_reduce = _build_model_generation_config("gemini-flash-latest", base_cfg, is_map_stage=False)
        self.assertEqual(cfg_reduce.get("thinkingConfig"), {"thinkingLevel": "low"})

        cfg_map = _build_model_generation_config("gemini-flash-latest", base_cfg, is_map_stage=True)
        self.assertEqual(cfg_map.get("thinkingConfig"), {"thinkingLevel": "minimal"})

        cfg_lite = _build_model_generation_config("gemini-flash-lite-latest", base_cfg, is_map_stage=False)
        self.assertEqual(cfg_lite.get("thinkingConfig"), {"thinkingLevel": "minimal"})

    def test_soft_deprioritization_of_503_models_across_calls(self) -> None:
        from src.digest_llm import GeminiDigestClient

        calls: list[str] = []

        async def fake_request(model: str, payload: dict):
            calls.append(model)
            if model == "gemini-4-hydrogen":
                return 503, json.dumps({"error": {"message": "High demand"}})
            return (
                200,
                json.dumps(
                    {
                        "candidates": [{"content": {"parts": [{"text": "{}"}]}}],
                        "usageMetadata": {"promptTokenCount": 10, "candidatesTokenCount": 5},
                    }
                ),
            )

        client = GeminiDigestClient(
            api_key="test-key",
            primary_model="gemini-4-hydrogen",
            fallback_models=["gemini-flash-latest", "gemini-3.5-flash-lite"],
            request_fn=fake_request,
        )

        # Первый вызов: gemini-4-hydrogen даёт 503 -> падаем на gemini-flash-latest
        _, used1, _, _ = asyncio.run(client._call_with_fallback({"contents": []}))
        self.assertEqual(used1, "gemini-flash-latest")
        self.assertEqual(calls, ["gemini-4-hydrogen", "gemini-flash-latest"])
        self.assertIn("gemini-4-hydrogen", client._soft_deprioritized_models)
        self.assertEqual(client._last_working_model, "gemini-flash-latest")

        # Второй вызов с preferred_model="gemini-4-hydrogen": сразу идём на _last_working_model
        calls.clear()
        _, used2, _, _ = asyncio.run(
            client._call_with_fallback({"contents": []}, preferred_model="gemini-4-hydrogen")
        )
        self.assertEqual(used2, "gemini-flash-latest")
        self.assertEqual(calls, ["gemini-flash-latest"])

    def test_fast_failover_on_timeout_for_non_last_candidate(self) -> None:
        from src.digest_llm import GeminiDigestClient

        post_calls: list[tuple[str, object]] = []

        async def fake_post(model: str, payload: dict, *, timeout_override=None):
            post_calls.append((model, timeout_override))
            if model == "gemini-4-hydrogen":
                raise asyncio.TimeoutError()
            return (
                200,
                json.dumps(
                    {
                        "candidates": [{"content": {"parts": [{"text": "{}"}]}}],
                        "usageMetadata": {"promptTokenCount": 12, "candidatesTokenCount": 4},
                    }
                ),
                None,
            )

        client = GeminiDigestClient(
            api_key="test-key",
            primary_model="gemini-4-hydrogen",
            fallback_models=["gemini-3.5-flash-lite"],
            timeout_seconds=90.0,
            max_retries=2,
        )
        with patch.object(client, "_post_generate_content", side_effect=fake_post):
            _, used, _, _ = asyncio.run(client._call_with_fallback({"contents": []}))

        self.assertEqual(used, "gemini-3.5-flash-lite")
        # Первый кандидат не должен ретраиться при таймауте и должен получить укороченный timeout_override <= 50.0
        self.assertEqual(
            post_calls,
            [("gemini-4-hydrogen", 50.0), ("gemini-3.5-flash-lite", None)],
        )

    def test_cron_secret_loaded_from_env_and_hidden_in_repr(self) -> None:
        with patch.dict(
            os.environ,
            {
                "TELEGRAM_BOT_TOKEN": "123456:TESTTOKEN",
                "ALLOWED_USER_IDS": "111",
                "CRON_SECRET": "super-secret-cron-xyz",
            },
            clear=False,
        ):
            cfg_loaded = BotConfig.from_env()
        self.assertEqual(cfg_loaded.CRON_SECRET, "super-secret-cron-xyz")
        self.assertNotIn("super-secret-cron-xyz", repr(cfg_loaded))

    def test_html_safe_splitting_balances_multiline_tags(self) -> None:
        from unittest.mock import AsyncMock

        long_body = "\n".join(
            f"Пункт {i}: подробное описание события в городе и <a href=\"https://t.me/chan/{i}\">источник</a>."
            for i in range(1, 70)
        )
        text = f"<b>Главное за день</b>\n<i>{long_body}</i>"
        self.assertGreater(len(text), 4096)

        chunks = bot._split_text_for_telegram(text, max_len=3900, html_safe=True)
        self.assertGreaterEqual(len(chunks), 2)
        for chunk in chunks:
            self.assertLessEqual(len(chunk), 4096)
            stack: list[tuple[str, str]] = []
            bot._update_html_tag_stack(chunk, stack)
            self.assertEqual(stack, [], f"Unbalanced HTML tags in chunk: {chunk[:120]}")

        sent_texts: list[str] = []

        async def _fake_send(**kwargs):
            sent_texts.append(kwargs["text"])
            return SimpleNamespace(message_id=len(sent_texts))

        fake_bot = SimpleNamespace(send_message=AsyncMock(side_effect=_fake_send))
        asyncio.run(bot.send_safe_message(fake_bot, 123, text))
        self.assertEqual(len(sent_texts), len(chunks))
        for sent in sent_texts:
            self.assertLessEqual(len(sent), 4096)
            stack = []
            bot._update_html_tag_stack(sent, stack)
            self.assertEqual(stack, [])

    def test_build_digest_panel_view_truncates_long_instructions(self) -> None:
        from src.bot_views import build_digest_panel_view
        from src.digest_store import DigestSettings
        from src.scheduler import ScheduleSettings

        long_instr = "А" * 450
        dummy_cfg = BotConfig(TELEGRAM_BOT_TOKEN="tok")
        text_long, _ = build_digest_panel_view(
            DigestSettings(custom_instructions=long_instr),
            ScheduleSettings(),
            [],
            bot_cfg=dummy_cfg,
        )
        self.assertIn("(всего 450 симв.)", text_long)
        self.assertNotIn("А" * 401, text_long)

        exact_instr = "Б" * 400
        text_exact, _ = build_digest_panel_view(
            DigestSettings(custom_instructions=exact_instr),
            ScheduleSettings(),
            [],
            bot_cfg=dummy_cfg,
        )
        self.assertIn(exact_instr, text_exact)
        self.assertNotIn("всего", text_exact)

    def test_build_digest_panel_view_includes_republish_button(self) -> None:
        from src.bot_views import build_digest_panel_view
        from src.digest_store import DigestSettings
        from src.scheduler import ScheduleSettings

        _, keyboard = build_digest_panel_view(
            DigestSettings(),
            ScheduleSettings(),
            [],
            bot_cfg=BotConfig(TELEGRAM_BOT_TOKEN="tok"),
        )
        row = next(
            row for row in keyboard.inline_keyboard
            if any(button.callback_data == "digest:toggle_source_names" for button in row)
        )
        self.assertEqual(
            [button.text for button in row if button.callback_data == "digest:republish"],
            ["♻️ Перевыпустить за окно"],
        )

    def test_fsm_digest_instructions_accepts_txt_document(self) -> None:
        from unittest.mock import AsyncMock
        from src.digest_store import DigestStore

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ds = DigestStore(root / "digest.json")
            ss = ScheduleStore(root / "schedule.json")
            seed = root / "chats.txt"
            seed.write_text("", encoding="utf-8")
            cs = ChatListStore(root / "chats.json", root / "chats", seed)

            async def _fake_download(doc, destination):
                destination.write("Инструкция из текстового файла\nСтрока 2".encode("utf-8"))

            fake_bot = SimpleNamespace(
                download=AsyncMock(side_effect=_fake_download),
                send_message=AsyncMock(return_value=SimpleNamespace(message_id=1)),
            )
            fake_msg = SimpleNamespace(
                from_user=SimpleNamespace(id=111),
                chat=SimpleNamespace(id=111),
                bot=fake_bot,
                text=None,
                document=SimpleNamespace(
                    file_id="doc-1",
                    file_name="instructions.txt",
                    mime_type="text/plain",
                    file_size=64,
                ),
            )
            fake_state = SimpleNamespace(clear=AsyncMock())

            with (
                patch.object(bot, "digest_store", ds),
                patch.object(bot, "schedule_store", ss),
                patch.object(bot, "chat_store", cs),
                patch.object(bot, "is_user_allowed", return_value=True),
            ):
                asyncio.run(bot.fsm_digest_instructions(fake_msg, fake_state))

            self.assertEqual(ds.load().custom_instructions, "Инструкция из текстового файла\nСтрока 2")
            fake_state.clear.assert_awaited_once()

    def test_perform_digest_generation_records_dedup_model_in_model_used(self) -> None:
        from unittest.mock import AsyncMock
        from src.digest_store import DigestStore

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            storage = root / "storage"
            archive_dir = storage / "chats"
            cfg_local = BotConfig(
                TELEGRAM_BOT_TOKEN="123456:TESTTOKEN",
                ALLOWED_USER_IDS=[111],
                GEMINI_API_KEY="fake-gemini-key",
                DIGEST_MODEL="gemini-4-hydrogen",
                STORAGE_DIR=storage,
                CHATS_SEED_PATH=root / "chats.txt",
                CHATS_LIST_PATH=storage / "chats_list.json",
                CHATS_ARCHIVE_DIR=archive_dir,
                EXPORTS_DIR=storage / "exports",
                TELETHON_SESSION_FILE=storage / "telethon_session.txt",
                GDRIVE_TOKEN_PATH=storage / "gdrive_token.json",
                GDRIVE_CONFIG_PATH=storage / "gdrive_config.json",
                SCHEDULE_CONFIG_PATH=storage / "schedule.json",
                DIGEST_CONFIG_PATH=storage / "digest_settings.json",
            )
            cfg_local.ensure_dirs()
            cfg_local.CHATS_SEED_PATH.write_text("", encoding="utf-8")
            cs = ChatListStore(cfg_local.CHATS_LIST_PATH, cfg_local.CHATS_ARCHIVE_DIR, cfg_local.CHATS_SEED_PATH)
            cs.add_chat("@chan_a")
            cs.add_chat("@chan_b")
            ds = DigestStore(cfg_local.DIGEST_CONFIG_PATH)
            ds.set_target_channel(-100555444, username="target_chan", title="Target")
            ds.update(enabled=True, max_messages=5)
            ss = ScheduleStore(cfg_local.SCHEDULE_FILE if hasattr(cfg_local, "SCHEDULE_FILE") else cfg_local.SCHEDULE_CONFIG_PATH)

            now_dt = datetime(2026, 11, 27, 12, 0, tzinfo=timezone.utc)
            now_ts = int(now_dt.timestamp())
            for slug, title, msg_id in [("chan_a", "Chan A", 10), ("chan_b", "Chan B", 20)]:
                (archive_dir / f"{slug}.json").write_text(
                    json.dumps(
                        {
                            "name": title,
                            "username": slug,
                            "messages": [
                                {
                                    "id": msg_id,
                                    "date_unixtime": str(now_ts - 300),
                                    "from": title,
                                    "text": f"Общая городская новость про транспорт #{msg_id}.",
                                }
                            ],
                        },
                        ensure_ascii=False,
                    ),
                    encoding="utf-8",
                )

            from src.digest_llm import DigestGenerationResult

            class TwoModelLlm:
                primary_model = "gemini-4-hydrogen"
                fallback_model = "gemini-3.5-flash-lite"
                used_primary_key = True
                used_fallback_key = False

                def has_api_key(self) -> bool:
                    return True

                async def generate_digest(self, sources, **kwargs):
                    raw_sources = []
                    for src in sources:
                        raw_sources.append(
                            {
                                "source_key": src.username,
                                "items": [
                                    {
                                        "category": "general",
                                        "text": f"Новость из {src.username}",
                                        "source_ids": ["M1"],
                                        "importance": 3,
                                    }
                                ],
                            }
                        )
                    return DigestGenerationResult(
                        raw_sources=raw_sources,
                        input_tokens=100,
                        output_tokens=30,
                        api_calls=1,
                        models_used=["gemini-4-hydrogen"],
                    )

                async def deduplicate_items(self, items, **kwargs):
                    return (
                        [
                            {
                                "item_ids": [str(x.get("id")) for x in items if x.get("id")],
                                "merged_text": "Объединённая новость про транспорт",
                            }
                        ],
                        "gemini-3.5-flash-lite",
                        60,
                        20,
                    )

            fake_bot = SimpleNamespace(
                send_message=AsyncMock(return_value=SimpleNamespace(message_id=100))
            )
            outcome = asyncio.run(
                bot.perform_digest_generation(
                    fake_bot,
                    active_chat_store=cs,
                    active_digest_store=ds,
                    active_schedule_store=ss,
                    active_cfg=cfg_local,
                    active_llm_client=TwoModelLlm(),
                    now_utc=now_dt,
                )
            )
            self.assertEqual(outcome.status, "ok")
            self.assertIn("gemini-4-hydrogen", outcome.model_used)
            self.assertIn("gemini-3.5-flash-lite", outcome.model_used)

    def test_internal_run_schedule_endpoint_auth_and_status_codes(self) -> None:
        from unittest.mock import AsyncMock

        async def _run_checks() -> None:
            # 1) Без cron_secret -> 404
            app_unconfigured = web.Application()
            register_public_routes(app_unconfigured)
            async with TestClient(TestServer(app_unconfigured)) as client:
                r404 = await client.post("/internal/run-schedule")
                self.assertEqual(r404.status, 404)

            # 2) С cron_secret -> 403 при отсутствии/неверном секрете, 202 при верном
            trigger_mock = AsyncMock(return_value=True)
            app_cfg = web.Application()
            register_public_routes(
                app_cfg,
                cron_secret="cron-secret-999",
                on_cron_trigger=trigger_mock,
            )
            async with TestClient(TestServer(app_cfg)) as client:
                r_missing = await client.post("/internal/run-schedule")
                self.assertEqual(r_missing.status, 403)

                r_wrong = await client.post(
                    "/internal/run-schedule",
                    headers={"X-Cron-Secret": "wrong-secret"},
                )
                self.assertEqual(r_wrong.status, 403)

                r_ok_hdr = await client.post(
                    "/internal/run-schedule",
                    headers={"X-Cron-Secret": "cron-secret-999"},
                )
                self.assertEqual(r_ok_hdr.status, 202)
                self.assertEqual(await r_ok_hdr.json(), {"status": "accepted", "triggered": True})

                r_ok_bearer = await client.post(
                    "/internal/run-schedule",
                    headers={"Authorization": "Bearer cron-secret-999"},
                )
                self.assertEqual(r_ok_bearer.status, 202)
                self.assertEqual(await r_ok_bearer.json(), {"status": "accepted", "triggered": True})

            self.assertEqual(trigger_mock.await_count, 2)

        asyncio.run(_run_checks())

    def test_html_safe_split_respects_max_len_with_nested_tags_and_entities(self) -> None:
        nested = (
            '<b><i><u><s><code><a href="https://example.com?a=1&b=2">'
            + "длинное слово &amp; текст " * 12
            + "</a></code></s></u></i></b>"
        )
        chunks = bot._split_text_for_telegram(nested, max_len=140, html_safe=True)
        self.assertGreaterEqual(len(chunks), 2)
        for chunk in chunks:
            self.assertLessEqual(len(chunk), 140)
            stack: list[tuple[str, str]] = []
            bot._update_html_tag_stack(chunk, stack)
            self.assertEqual(stack, [])

    def test_generate_digest_preserves_post_fallback_last_call_ts_for_pacing(self) -> None:
        from src.digest_llm import GeminiDigestClient
        from src.digest_prep import IndexedMessage, PreparedSource

        client = GeminiDigestClient(
            api_key="test-key",
            primary_model="gemini-4-hydrogen",
            fallback_models=["gemini-3.5-flash-lite"],
        )

        # Две пачки (одна сверхкрупная + одна обычная), чтобы проверить _summarize_oversized_source_map_reduce и межбатчевую паузу
        big_msg = IndexedMessage(
            tag="M1",
            msg_id=1,
            chat_username="big_chat",
            url="https://t.me/big_chat/1",
            author="user",
            date_str="2026-11-27 12:00",
            unixtime=1795780800,
            text="A" * 1000,
        )
        small_msg = IndexedMessage(
            tag="M1",
            msg_id=2,
            chat_username="small_chat",
            url="https://t.me/small_chat/2",
            author="user",
            date_str="2026-11-27 12:05",
            unixtime=1795781100,
            text="B" * 100,
        )
        src_big = PreparedSource(
            username="big_chat",
            title="Big Chat",
            chat_type="public_chat",
            is_channel=False,
            total_new_messages=1,
            kept_messages=1,
            max_msg_id=1,
            min_unixtime=1795780800,
            max_unixtime=1795780800,
            index_map={"M1": big_msg},
            messages=[big_msg],
            formatted_block="big",
            estimated_tokens=90_000,
        )
        src_small = PreparedSource(
            username="small_chat",
            title="Small Chat",
            chat_type="public_chat",
            is_channel=False,
            total_new_messages=1,
            kept_messages=1,
            max_msg_id=2,
            min_unixtime=1795781100,
            max_unixtime=1795781100,
            index_map={"M1": small_msg},
            messages=[small_msg],
            formatted_block="small",
            estimated_tokens=100,
        )

        sleep_calls: list[float] = []
        clock = [100.0]

        async def fake_post(model: str, payload: dict, *, timeout_override=None):
            # Симулируем, что реальный HTTP-вызов с фоллбэком занял 20с и обновил _last_call_ts на отметке 120.0
            if clock[0] < 120.0:
                clock[0] = 120.0
                client._last_call_ts = 120.0
            else:
                client._last_call_ts = clock[0]
            if "facts" in json.dumps(payload):
                body = json.dumps({"candidates": [{"content": {"parts": [{"text": json.dumps({"facts": [{"text": "Факт", "source_ids": ["M1"]}]})}]}}]})
            else:
                src_key = "big_chat" if "big_chat" in json.dumps(payload) else "small_chat"
                body = json.dumps({"candidates": [{"content": {"parts": [{"text": json.dumps({"sources": [{"source_key": src_key, "items": []}]})}]}}]})
            clock[0] += 5.0
            return 200, body, None

        async def fake_sleep(sec: float) -> None:
            sleep_calls.append(sec)
            clock[0] += sec

        with (
            patch.object(client, "_post_generate_content", side_effect=fake_post),
            patch("src.digest_llm.time.monotonic", side_effect=lambda: clock[0]),
            patch("src.digest_llm.asyncio.sleep", side_effect=fake_sleep),
        ):
            asyncio.run(
                client.generate_digest(
                    [src_big, src_small],
                    inter_batch_delay_seconds=13.0,
                )
            )

        self.assertGreaterEqual(client._last_call_ts, 120.0)
        # После реального вызова в t=120 и 5с задержки до t=125 пауза должна быть ровно 8с (а не 0с от старого t=100)
        self.assertTrue(any(abs(s - 8.0) < 0.01 for s in sleep_calls), f"Unexpected sleeps: {sleep_calls}")

    def test_fsm_digest_instructions_rejects_binary_mime_without_filename(self) -> None:
        from unittest.mock import AsyncMock
        from src.digest_store import DigestStore

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ds = DigestStore(root / "digest.json")
            ds.update(custom_instructions="исходные")

            fake_bot = SimpleNamespace(
                download=AsyncMock(),
                send_message=AsyncMock(return_value=SimpleNamespace(message_id=1)),
            )
            fake_msg = SimpleNamespace(
                from_user=SimpleNamespace(id=111),
                chat=SimpleNamespace(id=111),
                bot=fake_bot,
                text=None,
                document=SimpleNamespace(
                    file_id="doc-pdf",
                    file_name="",
                    mime_type="application/pdf",
                    file_size=128,
                ),
            )
            fake_state = SimpleNamespace(clear=AsyncMock())

            with (
                patch.object(bot, "digest_store", ds),
                patch.object(bot, "is_user_allowed", return_value=True),
            ):
                asyncio.run(bot.fsm_digest_instructions(fake_msg, fake_state))

            fake_bot.download.assert_not_called()
            self.assertEqual(ds.load().custom_instructions, "исходные")
            fake_state.clear.assert_not_called()

    def test_compact_source_links_cap_and_panel_toggle(self) -> None:
        from unittest.mock import AsyncMock
        from src.digest_prep import IndexedMessage, PreparedSource
        from src.digest_render import MAX_CITATIONS_PER_ITEM, render_digest_messages, verify_digest_sources
        from src.digest_store import DigestStore
        from src.scheduler import ScheduleStore

        self.assertEqual(MAX_CITATIONS_PER_ITEM, 3)

        # 1. Ограничение до 3 ссылок как для одного источника, так и при склейке нескольких источников
        def _make_src(uname: str, title: str, base_id: int) -> PreparedSource:
            return PreparedSource(
                username=uname,
                title=title,
                chat_type="public_supergroup",
                is_channel=False,
                total_new_messages=5,
                kept_messages=5,
                max_msg_id=base_id + 5,
                min_unixtime=1_795_340_000,
                max_unixtime=1_795_368_800,
                index_map={
                    f"M{i}": IndexedMessage(
                        f"M{i}",
                        base_id + i,
                        uname,
                        f"https://t.me/{uname}/{base_id + i}",
                        "User",
                        "2026-11-27 10:00",
                        1_795_340_000,
                        f"Msg {i}",
                    )
                    for i in range(1, 6)
                },
            )

        s1 = _make_src("chat_one", "Очень длинное название чата номер один", 100)
        s2 = _make_src("chat_two", "Очень длинное название чата номер два", 200)
        raw_llm = [
            {
                "source_key": "chat_one",
                "items": [
                    {
                        "text": "В чатах обсуждают новые правила подачи документов в DNM.",
                        "category": "docs_laws",
                        "source_ids": ["M1", "M2", "M3", "M4", "M5"],
                    }
                ],
            },
            {
                "source_key": "chat_two",
                "items": [
                    {
                        "text": "В чатах обсуждают новые правила подачи документов в DNM.",
                        "category": "docs_laws",
                        "source_ids": ["M1", "M2", "M3"],
                    }
                ],
            },
        ]
        verified = verify_digest_sources(raw_llm, [s1, s2])
        self.assertEqual(len(verified[0].items[0].citations), 3)
        self.assertEqual(len(verified[1].items[0].citations), 3)

        # Склеенный пункт тоже получает не более 3 ссылок, причём представлены оба источника
        posts_compact = render_digest_messages(
            verified,
            total_public_sources=2,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
        )
        self.assertEqual(len(posts_compact), 1)
        out_compact = posts_compact[0]
        self.assertNotIn("Очень длинное название", out_compact)
        self.assertNotIn(" — ", out_compact)
        links = re.findall(r'<a href="(https://t\.me/[^"]+)">\[(\d+)\]</a>', out_compact)
        self.assertEqual(len(links), 3)
        self.assertEqual([int(num) for _, num in links], [1, 2, 3])
        self.assertTrue(any("chat_one" in url for url, _ in links))
        self.assertTrue(any("chat_two" in url for url, _ in links))

        # При show_source_names=True названия возвращаются, но лимит 3 ссылки всё равно действует
        posts_named = render_digest_messages(
            verified,
            total_public_sources=2,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            show_source_names=True,
        )
        out_named = posts_named[0]
        self.assertIn("<i>Очень длинное название чата номер один</i>", out_named)
        self.assertIn("<i>Очень длинное название чата номер два</i>", out_named)
        self.assertEqual(len(re.findall(r'<a href="https://t\.me/[^"]+">\[\d+\]</a>', out_named)), 3)

        # 2. Персистентность настройки show_source_names и тумблер в /digest
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            storage = root / "storage"
            cfg_local = BotConfig(
                TELEGRAM_BOT_TOKEN="123456:TESTTOKEN",
                ALLOWED_USER_IDS=[111],
                STORAGE_DIR=storage,
                CHATS_SEED_PATH=root / "chats.txt",
                CHATS_LIST_PATH=storage / "chats_list.json",
                CHATS_ARCHIVE_DIR=storage / "chats",
                EXPORTS_DIR=storage / "exports",
                TELETHON_SESSION_FILE=storage / "telethon_session.txt",
                GDRIVE_TOKEN_PATH=storage / "gdrive_token.json",
                GDRIVE_CONFIG_PATH=storage / "gdrive_config.json",
                SCHEDULE_CONFIG_PATH=storage / "schedule.json",
                DIGEST_CONFIG_PATH=storage / "digest_settings.json",
            )
            cfg_local.ensure_dirs()
            cfg_local.CHATS_SEED_PATH.write_text("", encoding="utf-8")
            ds = DigestStore(cfg_local.DIGEST_CONFIG_PATH)
            ss = ScheduleStore(cfg_local.SCHEDULE_CONFIG_PATH)
            cs = ChatListStore(cfg_local.CHATS_LIST_PATH, cfg_local.CHATS_ARCHIVE_DIR, cfg_local.CHATS_SEED_PATH)

            self.assertFalse(ds.load().show_source_names)
            panel_text, panel_kb = bot.build_digest_panel_view(ds.load(), ss.load(), cs.list_chats(), bot_cfg=cfg_local)
            self.assertIn("Названия чатов: <b>скрыты (только [1])</b>", panel_text)
            flat_btns = {btn.callback_data: btn.text for row in panel_kb.inline_keyboard for btn in row}
            self.assertEqual(flat_btns.get("digest:toggle_source_names"), "🏷 Названия чатов: выкл")

            shown_panels: list[str] = []

            async def _fake_show(_b, _cid, edit_target=None):
                txt, _ = bot.build_digest_panel_view(ds.load(), ss.load(), cs.list_chats(), bot_cfg=cfg_local)
                shown_panels.append(txt)

            fake_cb = SimpleNamespace(
                from_user=SimpleNamespace(id=111),
                message=SimpleNamespace(bot=object(), chat=SimpleNamespace(id=111)),
                answer=AsyncMock(),
            )
            with (
                patch.object(bot, "digest_store", ds),
                patch.object(bot, "is_user_allowed", return_value=True),
                patch.object(bot, "_show_digest_panel", AsyncMock(side_effect=_fake_show)),
            ):
                asyncio.run(bot.cb_digest_toggle_source_names(fake_cb))
                self.assertTrue(ds.load().show_source_names)
                self.assertIn("Названия чатов: <b>показывать</b>", shown_panels[-1])
                fake_cb.answer.assert_awaited_with(text="Названия чатов в ссылках включены", show_alert=False)

                asyncio.run(bot.cb_digest_toggle_source_names(fake_cb))
                self.assertFalse(ds.load().show_source_names)
                self.assertIn("Названия чатов: <b>скрыты (только [1])</b>", shown_panels[-1])
                fake_cb.answer.assert_awaited_with(text="Названия чатов в ссылках скрыты", show_alert=False)

    def test_new_categories_prompt_recent_memory_and_empty_drop_category(self) -> None:
        from src.digest_llm import GeminiDigestClient, build_digest_system_instruction
        from src.digest_prep import IndexedMessage, PreparedSource
        from src.digest_render import (
            DIGEST_CATEGORIES,
            MAX_ITEMS_PER_SOURCE,
            _strip_redundant_category_prefix,
            build_dedup_prompt_items,
            render_digest_messages,
            verify_digest_sources,
        )
        from src.digest_store import MAX_GLOBAL_RECENT_ITEMS, MAX_RECENT_ITEMS_PER_SOURCE

        # 1. Новый порядок и заголовки рубрик + MAX_ITEMS_PER_SOURCE = 4
        self.assertEqual(MAX_ITEMS_PER_SOURCE, 4)
        self.assertEqual(
            DIGEST_CATEGORIES,
            (
                ("docs_laws", "🛂", "Документы, визы и перелёты"),
                ("finance", "🏦", "Деньги, банки и налоги"),
                ("housing", "🏠", "Жильё и рынок"),
                ("general", "💬", "Жизнь и опыт в Уругвае"),
                ("events", "📅", "Афиша и встречи"),
                ("services", "🛠", "Услуги"),
            ),
        )
        for sample, expected in (
            ("**Документы, визы и перелёты:** Ввели новые правила.", "Ввели новые правила."),
            ("Деньги, банки и налоги: курс вырос.", "Курс вырос."),
            ("**Жильё и рынок:** Аренда в Поситос.", "Аренда в Поситос."),
            ("Жизнь и опыт в Уругвае: транспорт ходит реже.", "Транспорт ходит реже."),
            ("**Афиша и встречи:** Джаз в пятницу.", "Джаз в пятницу."),
            ("Услуги: мастер по ремонту.", "Мастер по ремонту."),
        ):
            self.assertEqual(_strip_redundant_category_prefix(sample), expected)

        # 2. Полное опустошение рубрики через drop_ids: рубрика должна исчезнуть из вывода
        src = PreparedSource(
            username="news_uy",
            title="Новости",
            chat_type="public_channel",
            is_channel=True,
            total_new_messages=2,
            kept_messages=2,
            max_msg_id=10,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 1, "news_uy", "https://t.me/news_uy/1", "A", "2026-11-23 12:00", 1_795_350_000, "m1"),
                "M2": IndexedMessage("M2", 2, "news_uy", "https://t.me/news_uy/2", "A", "2026-11-23 12:05", 1_795_350_300, "m2"),
            },
        )
        verified = verify_digest_sources(
            [
                {
                    "source_key": "news_uy",
                    "items": [
                        {"text": "**Повтор:** старая новость про жильё.", "category": "housing", "source_ids": ["M1"]},
                        {"text": "**Itaú:** обновлены тарифы на переводы.", "category": "finance", "source_ids": ["M2"]},
                    ],
                }
            ],
            [src],
        )
        dedup_items = build_dedup_prompt_items(verified)
        housing_ids = [x["id"] for x in dedup_items if x["category"] == "housing"]
        rendered = render_digest_messages(
            verified,
            total_public_sources=1,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            dedup_clusters=[{"item_ids": housing_ids, "merged_text": "", "drop": True}],
        )
        self.assertEqual(len(rendered), 1)
        self.assertNotIn("Жильё и рынок", rendered[0])
        self.assertNotIn("старая новость про жильё", rendered[0])
        self.assertIn("Деньги, банки и налоги", rendered[0])

        # 3. Увеличенные лимиты памяти и передача global_recent_items в generate_digest / deduplicate_items
        self.assertEqual(MAX_GLOBAL_RECENT_ITEMS, 80)
        self.assertEqual(MAX_RECENT_ITEMS_PER_SOURCE, 10)

        captured_gen_prompts: list[str] = []
        captured_dedup_prompts: list[str] = []

        async def fake_request(model: str, payload: dict) -> tuple[int, str]:
            txt = payload["contents"][0]["parts"][0]["text"]
            if "Найди и объедини дубли" in txt:
                captured_dedup_prompts.append(txt)
                body = '{"clusters": [], "drop_ids": []}'
            else:
                captured_gen_prompts.append(txt)
                body = '{"sources": [{"source_key": "news_uy", "items": []}]}'
            return 200, json.dumps(
                {
                    "candidates": [{"finishReason": "STOP", "content": {"parts": [{"text": body}]}}],
                    "usageMetadata": {"promptTokenCount": 50, "candidatesTokenCount": 10},
                }
            )

        client = GeminiDigestClient("fake-key", max_retries=0, request_fn=fake_request)
        recent_50 = [f"Тема {i}" for i in range(1, 51)]
        asyncio.run(client.generate_digest([src], global_recent_items=recent_50))
        self.assertEqual(len(captured_gen_prompts), 1)
        self.assertIn("Тема 50", captured_gen_prompts[0])
        self.assertIn("Тема 26", captured_gen_prompts[0])
        self.assertNotIn("Тема 25\n", captured_gen_prompts[0])

        asyncio.run(
            client.deduplicate_items(
                [
                    {"id": "I1", "category": "finance", "source_key": "news_uy", "text": "Новость 1"},
                    {"id": "I2", "category": "general", "source_key": "news_uy", "text": "Новость 2"},
                ],
                global_recent_items=recent_50,
            )
        )
        self.assertEqual(len(captured_dedup_prompts), 1)
        self.assertIn("Тема 50", captured_dedup_prompts[0])
        self.assertIn("Тема 11", captured_dedup_prompts[0])
        self.assertNotIn("Тема 10\n", captured_dedup_prompts[0])

        # 4. Ключевые правила нового системного промпта
        sys_prompt = build_digest_system_instruction()
        self.assertIn("до 4 пунктов на активный источник", sys_prompt)
        self.assertIn("частных обменников", sys_prompt)
        self.assertIn("ультравыгодный или редкий вариант", sys_prompt)
        self.assertIn("отдаче б/у вещей", sys_prompt)
        self.assertIn("отдают даром", sys_prompt)
        self.assertIn("Городские декреты и правила про транспорт, такси/Uber, дороги, парковки и ЖКХ — это general (НЕ docs_laws)", sys_prompt)
        self.assertIn("городские декреты и регулирование транспорта (такси/Uber", sys_prompt)
        self.assertIn("разовую продажу личных б/у вещей с барахолок", sys_prompt)
        self.assertIn("полностью отсеивай её, не включай ни в general, ни в services", sys_prompt)
        self.assertIn("регулярные кружки", sys_prompt)

    def test_perform_digest_generation_republish_uses_window_and_older_history(self) -> None:
        from unittest.mock import AsyncMock
        from src.digest_llm import DigestGenerationResult
        from src.digest_store import DigestStore

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            storage = root / "storage"
            cfg_local = BotConfig(
                TELEGRAM_BOT_TOKEN="123456:TESTTOKEN",
                ALLOWED_USER_IDS=[111],
                GEMINI_API_KEY="k",
                STORAGE_DIR=storage,
                CHATS_SEED_PATH=root / "seed.txt",
                CHATS_LIST_PATH=storage / "chats.json",
                CHATS_ARCHIVE_DIR=root / "chats",
                EXPORTS_DIR=storage / "exports",
                TELETHON_SESSION_FILE=storage / "telethon_session.txt",
                GDRIVE_TOKEN_PATH=storage / "gdrive_token.json",
                GDRIVE_CONFIG_PATH=storage / "gdrive_config.json",
                SCHEDULE_CONFIG_PATH=storage / "schedule.json",
                DIGEST_CONFIG_PATH=storage / "digest_settings.json",
            )
            cfg_local.ensure_dirs()
            cfg_local.CHATS_SEED_PATH.write_text("", encoding="utf-8")
            cs = ChatListStore(cfg_local.CHATS_LIST_PATH, cfg_local.CHATS_ARCHIVE_DIR, cfg_local.CHATS_SEED_PATH)
            cs.add_chat("@news_uy")
            now_dt = datetime.now(timezone.utc)
            recent_ts = int(now_dt.timestamp()) - 300
            (cfg_local.CHATS_ARCHIVE_DIR / "news_uy.json").write_text(
                json.dumps(
                    {
                        "name": "Новости",
                        "username": "news_uy",
                        "messages": [
                            {"id": 1, "date_unixtime": str(recent_ts), "from": "Новости", "text": "Новость 1 про банки в Уругвае"},
                            {"id": 2, "date_unixtime": str(recent_ts + 10), "from": "Новости", "text": "Новость 2 про документы в Уругвае"},
                        ],
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            ds = DigestStore(cfg_local.DIGEST_CONFIG_PATH)
            ds.set_target_channel(-100999111, title="Дайджест", username="digest_uy")
            ds.update(enabled=True, auto_react=False)
            ds.commit_digest_run(
                new_cursors={},
                new_recent_items={"news_uy": ["Прошлая тема"]},
                status="ok",
                summary="ok",
            )
            ss = ScheduleStore(cfg_local.SCHEDULE_CONFIG_PATH)
            schedule = ss.update(enabled=True, interval_hours=8, now_utc=now_dt)

            seen_gen_recent: list[object] = []
            seen_dedup_recent: list[object] = []
            seen_sources = []

            class SpyLlm:
                primary_model = "gemini-4-hydrogen"
                fallback_model = "gemini-3.5-flash-lite"
                used_primary_key = True
                used_fallback_key = False

                def has_api_key(self) -> bool:
                    return True

                async def generate_digest(self, sources, **kwargs):
                    seen_sources.append(sources)
                    seen_gen_recent.append(kwargs.get("global_recent_items"))
                    return DigestGenerationResult(
                        raw_sources=[
                            {
                                "source_key": "news_uy",
                                "items": [
                                    {"category": "finance", "text": "**Банки:** новость 1.", "source_ids": ["M1"]},
                                    {"category": "docs_laws", "text": "**Документы:** новость 2.", "source_ids": ["M2"]},
                                ],
                            }
                        ],
                        input_tokens=40,
                        output_tokens=20,
                        api_calls=1,
                        models_used=["gemini-4-hydrogen"],
                    )

                async def deduplicate_items(self, items, **kwargs):
                    seen_dedup_recent.append(kwargs.get("global_recent_items"))
                    return [], "gemini-3.5-flash-lite", 10, 5

            fake_bot = SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=100)))

            def generate(*, ignore_cursors: bool = False) -> bot.DigestRunOutcome:
                return asyncio.run(
                    bot.perform_digest_generation(
                        fake_bot,
                        dry_run=False,
                        ignore_cursors=ignore_cursors,
                        active_chat_store=cs,
                        active_digest_store=ds,
                        active_schedule_store=ss,
                        active_cfg=cfg_local,
                        active_llm_client=SpyLlm(),
                        now_utc=now_dt,
                    )
                )

            outcome = generate()
            self.assertEqual(outcome.status, "ok")
            self.assertEqual(seen_gen_recent, [["Прошлая тема"]])
            self.assertEqual(seen_dedup_recent, [["Прошлая тема"]])
            previous_run = ds.load()
            self.assertEqual(previous_run.cursors, {"news_uy": 2})
            self.assertEqual(len(previous_run.recent_items["news_uy"]), 2)
            self.assertEqual(len(previous_run.global_recent_items), 3)
            fake_bot.send_message.reset_mock()

            outcome = generate(ignore_cursors=True)

            self.assertEqual(outcome.status, "ok")
            self.assertGreater(outcome.published_messages, 0)
            self.assertEqual(fake_bot.send_message.await_count, outcome.published_messages)
            for call in fake_bot.send_message.await_args_list:
                self.assertEqual(call.kwargs["chat_id"], -100999111)
            self.assertEqual(seen_gen_recent[1], ["Прошлая тема"])
            self.assertEqual(seen_dedup_recent[1], ["Прошлая тема"])
            self.assertEqual([msg.msg_id for msg in seen_sources[1][0].messages], [1, 2])
            self.assertEqual(seen_sources[1][0].recent_items, [])
            self.assertNotIn("Уже было в прошлом выпуске", seen_sources[1][0].formatted_block)
            committed = ds.load()
            self.assertEqual(committed.cursors, previous_run.cursors)
            self.assertEqual(committed.global_recent_items, previous_run.global_recent_items)
            self.assertEqual(committed.last_run_status, "ok")
            self.assertEqual(committed.total_runs, previous_run.total_runs + 1)
            self.assertEqual(ss.load(), schedule)

    def test_sync_public_chats_local_only_runs_without_name_error(self) -> None:
        from unittest.mock import AsyncMock
        from src.digest_store import DigestStore

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            storage = root / "storage"
            cfg_local = BotConfig(
                TELEGRAM_BOT_TOKEN="123456:TESTTOKEN",
                ALLOWED_USER_IDS=[111],
                STORAGE_DIR=storage,
                CHATS_SEED_PATH=root / "chats.txt",
                CHATS_LIST_PATH=storage / "chats_list.json",
                CHATS_ARCHIVE_DIR=storage / "chats",
                EXPORTS_DIR=storage / "exports",
                TELETHON_SESSION_FILE=storage / "telethon_session.txt",
                GDRIVE_TOKEN_PATH=storage / "gdrive_token.json",
                GDRIVE_CONFIG_PATH=storage / "gdrive_config.json",
                SCHEDULE_CONFIG_PATH=storage / "schedule.json",
                DIGEST_CONFIG_PATH=storage / "digest_settings.json",
            )
            cfg_local.ensure_dirs()
            cfg_local.CHATS_SEED_PATH.write_text("", encoding="utf-8")
            cs = ChatListStore(cfg_local.CHATS_LIST_PATH, cfg_local.CHATS_ARCHIVE_DIR, cfg_local.CHATS_SEED_PATH)
            cs.add_chat("@uruguays")
            ds = DigestStore(cfg_local.DIGEST_CONFIG_PATH)

            fake_tm = SimpleNamespace(
                has_credentials=lambda: True,
                has_saved_session=lambda: True,
                sync_chat=AsyncMock(
                    return_value={
                        "username": "uruguays",
                        "title": "Уругвай",
                        "new_messages": 2,
                        "total_messages": 10,
                        "last_message_id": 10,
                        "last_sync_at": "2026-11-27T22:00:00Z",
                    }
                ),
            )
            synced = asyncio.run(
                bot._sync_public_chats_local_only(
                    active_telethon=fake_tm,
                    active_chat_store=cs,
                    active_digest_store=ds,
                    active_cfg=cfg_local,
                )
            )
            self.assertEqual(synced, 1)
            fake_tm.sync_chat.assert_awaited_once()

    def test_render_digest_messages_ignores_drop_ids_when_all_sections_dropped(self) -> None:
        from src.digest_prep import IndexedMessage, PreparedSource
        from src.digest_render import build_dedup_prompt_items, render_digest_messages, verify_digest_sources

        src1 = PreparedSource(
            username="news_uy",
            title="Новости",
            chat_type="public_channel",
            is_channel=True,
            total_new_messages=2,
            kept_messages=2,
            max_msg_id=10,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 1, "news_uy", "https://t.me/news_uy/1", "A", "2026-11-23 12:00", 1_795_350_000, "m1"),
                "M2": IndexedMessage("M2", 2, "news_uy", "https://t.me/news_uy/2", "A", "2026-11-23 12:05", 1_795_350_300, "m2"),
            },
        )
        src2 = PreparedSource(
            username="chat_uy",
            title="Чат",
            chat_type="public_supergroup",
            is_channel=False,
            total_new_messages=1,
            kept_messages=1,
            max_msg_id=5,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 5, "chat_uy", "https://t.me/chat_uy/5", "B", "2026-11-23 12:10", 1_795_350_600, "m3"),
            },
        )
        verified = verify_digest_sources(
            [
                {
                    "source_key": "news_uy",
                    "items": [
                        {"text": "**Itaú:** обновил условия переводов.", "category": "finance", "source_ids": ["M1"]},
                        {"text": "**Монтевидео:** открылась выставка.", "category": "events", "source_ids": ["M2"]},
                    ],
                },
                {
                    "source_key": "chat_uy",
                    "items": [
                        {"text": "В банке Itaú поменяли лимиты на переводы.", "category": "finance", "source_ids": ["M1"]},
                    ],
                },
            ],
            [src1, src2],
        )
        dedup_items = build_dedup_prompt_items(verified)
        all_ids = [x["id"] for x in dedup_items]
        finance_ids = [x["id"] for x in dedup_items if x["category"] == "finance"]

        # 1. Все пункты всех рубрик в drop_ids -> срабатывает предохранитель: drop_ids игнорируется, склейка сохраняется
        with self.assertLogs("src.digest_render", level="WARNING"):
            rendered_all_dropped = render_digest_messages(
                verified,
                total_public_sources=2,
                window_start_ts=1_795_340_000,
                window_end_ts=1_795_368_800,
                dedup_clusters=[
                    {"item_ids": all_ids, "merged_text": "", "drop": True},
                    {"item_ids": finance_ids, "merged_text": "**Itaú:** склеенное обновление лимитов и условий."},
                ],
            )
        self.assertEqual(len(rendered_all_dropped), 1)
        self.assertIn("склеенное обновление лимитов и условий", rendered_all_dropped[0])
        self.assertIn("открылась выставка", rendered_all_dropped[0])

        # 2. Удаление только одной рубрики из двух по-прежнему её убирает
        rendered_one_dropped = render_digest_messages(
            verified,
            total_public_sources=2,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            dedup_clusters=[{"item_ids": finance_ids, "merged_text": "", "drop": True}],
        )
        self.assertEqual(len(rendered_one_dropped), 1)
        self.assertNotIn("Деньги, банки и налоги", rendered_one_dropped[0])
        self.assertIn("Афиша и встречи", rendered_one_dropped[0])

    def test_render_digest_messages_ignores_drop_ids_when_only_one_bullet_remains(self) -> None:
        from src.digest_render import (
            VerifiedItem,
            VerifiedSourceDigest,
            build_dedup_prompt_items,
            render_digest_messages,
        )

        items = [
            VerifiedItem(
                text=f"Новость номер {idx}.",
                citations=[(idx, f"https://t.me/news_uy/{idx}")],
            )
            for idx in range(1, 13)
        ]
        verified = [VerifiedSourceDigest("news_uy", "Новости", True, len(items), items)]
        item_ids = [item["id"] for item in build_dedup_prompt_items(verified)]
        self.assertEqual(len(item_ids), 12)

        with self.assertLogs("src.digest_render", level="WARNING") as logs:
            messages = render_digest_messages(
                verified,
                total_public_sources=1,
                window_start_ts=1_795_340_000,
                window_end_ts=1_795_368_800,
                dedup_clusters=[
                    {"item_ids": item_ids[:-1], "merged_text": "", "drop": True},
                    {"item_ids": item_ids[:2], "merged_text": "Объединённая новость."},
                ],
            )

        self.assertIn("drop_ids оставил 1 из 11", logs.output[0])
        rendered = "\n".join(messages)
        self.assertIn("Объединённая новость.", rendered)
        for item in items[:2]:
            self.assertNotIn(item.text, rendered)
        for item in items[2:]:
            self.assertIn(item.text, rendered)
        for item in items:
            self.assertIn(f'href="{item.citations[0][1]}"', rendered)

    def test_render_digest_messages_respects_drop_ids_when_merges_leave_one_bullet(self) -> None:
        from src.digest_render import (
            VerifiedItem,
            VerifiedSourceDigest,
            build_dedup_prompt_items,
            render_digest_messages,
        )

        items = [
            VerifiedItem(
                text=f"Новость номер {idx}.",
                citations=[(idx, f"https://t.me/news_uy/{idx}")],
            )
            for idx in range(1, 7)
        ]
        verified = [VerifiedSourceDigest("news_uy", "Новости", True, len(items), items)]
        item_ids = [item["id"] for item in build_dedup_prompt_items(verified)]

        with self.assertNoLogs("src.digest_render", level="WARNING"):
            messages = render_digest_messages(
                verified,
                total_public_sources=1,
                window_start_ts=1_795_340_000,
                window_end_ts=1_795_368_800,
                dedup_clusters=[
                    {"item_ids": item_ids[:5], "merged_text": "Объединённая новость."},
                    {"item_ids": item_ids[5:], "merged_text": "", "drop": True},
                ],
            )

        rendered = "\n".join(messages)
        bullets = [line for line in rendered.splitlines() if line.startswith("• ")]
        self.assertEqual(len(bullets), 1)
        self.assertIn("Объединённая новость.", bullets[0])
        self.assertNotIn(items[-1].text, rendered)
        self.assertNotIn(items[-1].citations[0][1], rendered)

    def test_render_digest_messages_dedups_cross_category_llm_cluster(self) -> None:
        from src.digest_prep import IndexedMessage, PreparedSource
        from src.digest_render import build_dedup_prompt_items, render_digest_messages, verify_digest_sources

        src = PreparedSource(
            username="uruguays_chat",
            title="Чат Уругвай",
            chat_type="public_supergroup",
            is_channel=False,
            total_new_messages=4,
            kept_messages=4,
            max_msg_id=97515,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 97508, "uruguays_chat", "https://t.me/uruguays_chat/97508", "A", "2026-12-09 10:00", 1_795_350_000, "m1"),
                "M2": IndexedMessage("M2", 97510, "uruguays_chat", "https://t.me/uruguays_chat/97510", "B", "2026-12-09 10:01", 1_795_350_100, "m2"),
                "M3": IndexedMessage("M3", 97514, "uruguays_chat", "https://t.me/uruguays_chat/97514", "A", "2026-12-09 10:02", 1_795_350_200, "m3"),
                "M4": IndexedMessage("M4", 97515, "uruguays_chat", "https://t.me/uruguays_chat/97515", "B", "2026-12-09 10:03", 1_795_350_300, "m4"),
            },
        )
        verified = verify_digest_sources(
            [
                {
                    "source_key": "uruguays_chat",
                    "items": [
                        {
                            "text": "**Отказ и Unipersonal Rural:** владение землёй без дохода грозит отказом в гражданстве.",
                            "category": "docs_laws",
                            "source_ids": ["M1", "M2"],
                        },
                        {
                            "text": "**Отказ и Unipersonal Rural:** открытие такого ИП влечёт повышенные взносы в BPS.",
                            "category": "finance",
                            "source_ids": ["M3", "M4"],
                        },
                    ],
                }
            ],
            [src],
        )
        dedup_items = build_dedup_prompt_items(verified)
        docs_id = next(x["id"] for x in dedup_items if x["category"] == "docs_laws")
        finance_id = next(x["id"] for x in dedup_items if x["category"] == "finance")
        merged_text = (
            "**Отказ и Unipersonal Rural:** владение землёй без реального производства может привести к отказу "
            "в гражданстве, а открытие такого ИП влечёт повышенные взносы в BPS."
        )

        posts = render_digest_messages(
            verified,
            total_public_sources=1,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            dedup_clusters=[{"item_ids": [docs_id, finance_id], "merged_text": merged_text}],
        )
        self.assertEqual(len(posts), 1)
        out = posts[0]
        self.assertEqual(out.count("Отказ и Unipersonal Rural"), 1)
        self.assertIn("Документы, визы и перелёты", out)
        self.assertNotIn("Деньги, банки и налоги", out)
        self.assertIn('href="https://t.me/uruguays_chat/97508"', out)
        self.assertIn('href="https://t.me/uruguays_chat/97510"', out)
        self.assertIn('href="https://t.me/uruguays_chat/97514"', out)

    def test_render_digest_messages_dedups_duplicate_merged_text_across_clusters_and_fallbacks(self) -> None:
        from src.digest_prep import IndexedMessage, PreparedSource
        from src.digest_render import build_dedup_prompt_items, render_digest_messages, verify_digest_sources

        src1 = PreparedSource(
            username="uruguays_chat",
            title="Чат 1",
            chat_type="public_supergroup",
            is_channel=False,
            total_new_messages=2,
            kept_messages=2,
            max_msg_id=102,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 101, "uruguays_chat", "https://t.me/uruguays_chat/101", "A", "2026-12-09 10:00", 1_795_350_000, "m1"),
                "M2": IndexedMessage("M2", 102, "uruguays_chat", "https://t.me/uruguays_chat/102", "B", "2026-12-09 10:01", 1_795_350_100, "m2"),
            },
        )
        src2 = PreparedSource(
            username="uru_news",
            title="Новости",
            chat_type="public_channel",
            is_channel=True,
            total_new_messages=1,
            kept_messages=1,
            max_msg_id=201,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 201, "uru_news", "https://t.me/uru_news/201", "C", "2026-12-09 10:05", 1_795_350_300, "m3"),
            },
        )

        src3 = PreparedSource(
            username="uru_chat2",
            title="Чат 2",
            chat_type="public_supergroup",
            is_channel=False,
            total_new_messages=1,
            kept_messages=1,
            max_msg_id=301,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                "M1": IndexedMessage("M1", 301, "uru_chat2", "https://t.me/uru_chat2/301", "D", "2026-12-09 10:06", 1_795_350_400, "m4"),
            },
        )

        # 1. Два отдельных кластера в разных рубриках с одинаковым merged_text -> склеиваются в один буллит
        same_text = "**Отказ и Unipersonal Rural:** владение землёй без дохода и повышенные взносы BPS."
        verified_clusters = verify_digest_sources(
            [
                {
                    "source_key": "uruguays_chat",
                    "items": [
                        {"text": "Вариант в docs_laws.", "category": "docs_laws", "source_ids": ["M1"]},
                        {"text": "Вариант в finance.", "category": "finance", "source_ids": ["M2"]},
                    ],
                }
            ],
            [src1],
        )
        items_clusters = build_dedup_prompt_items(verified_clusters)
        docs_id = next(x["id"] for x in items_clusters if x["category"] == "docs_laws")
        finance_id = next(x["id"] for x in items_clusters if x["category"] == "finance")
        posts_two_clusters = render_digest_messages(
            verified_clusters,
            total_public_sources=1,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            dedup_clusters=[
                {"item_ids": [docs_id], "merged_text": same_text},
                {"item_ids": [finance_id], "merged_text": same_text},
            ],
        )
        self.assertEqual(posts_two_clusters[0].count("Отказ и Unipersonal Rural"), 1)
        self.assertIn('href="https://t.me/uruguays_chat/101"', posts_two_clusters[0])
        self.assertIn('href="https://t.me/uruguays_chat/102"', posts_two_clusters[0])

        # 2. Точный и лексический кросс-рубричный фоллбэк без dedup_clusters
        verified_fallback = verify_digest_sources(
            [
                {
                    "source_key": "uruguays_chat",
                    "items": [
                        {"text": same_text, "category": "docs_laws", "source_ids": ["M1"]},
                    ],
                },
                {
                    "source_key": "uru_chat2",
                    "items": [
                        {"text": same_text, "category": "finance", "source_ids": ["M1"]},
                    ],
                },
                {
                    "source_key": "uru_news",
                    "items": [
                        {
                            "text": "**Отказ и Unipersonal Rural:** повышенные взносы BPS и владение землёй без дохода.",
                            "category": "general",
                            "source_ids": ["M1"],
                        },
                    ],
                },
            ],
            [src1, src2, src3],
        )
        posts_fallback = render_digest_messages(
            verified_fallback,
            total_public_sources=3,
            window_start_ts=1_795_340_000,
            window_end_ts=1_795_368_800,
            dedup_clusters=None,
        )
        self.assertEqual(posts_fallback[0].count("Отказ и Unipersonal Rural"), 1)
        self.assertIn('href="https://t.me/uruguays_chat/101"', posts_fallback[0])
        self.assertIn('href="https://t.me/uru_chat2/301"', posts_fallback[0])
        self.assertIn('href="https://t.me/uru_news/201"', posts_fallback[0])

    def test_render_digest_messages_drop_ids_safeguard_with_cross_category_cluster(self) -> None:
        from src.digest_prep import IndexedMessage, PreparedSource
        from src.digest_render import build_dedup_prompt_items, render_digest_messages, verify_digest_sources

        src = PreparedSource(
            username="uruguays_chat",
            title="Чат Уругвай",
            chat_type="public_supergroup",
            is_channel=False,
            total_new_messages=8,
            kept_messages=8,
            max_msg_id=108,
            min_unixtime=1_795_340_000,
            max_unixtime=1_795_368_800,
            index_map={
                f"M{i}": IndexedMessage(
                    f"M{i}",
                    100 + i,
                    "uruguays_chat",
                    f"https://t.me/uruguays_chat/{100 + i}",
                    "A",
                    "2026-12-09 10:00",
                    1_795_350_000 + i,
                    f"msg {i}",
                )
                for i in range(1, 9)
            },
        )
        verified = verify_digest_sources(
            [
                {
                    "source_key": "uruguays_chat",
                    "items": [
                        {"text": "**Тема 1:** факт в docs_laws.", "category": "docs_laws", "source_ids": ["M1"]},
                        {"text": "**Тема 1:** факт в finance.", "category": "finance", "source_ids": ["M2"]},
                        {"text": "**Тема 2:** факт в housing.", "category": "housing", "source_ids": ["M3"]},
                        {"text": "**Тема 3:** факт в general.", "category": "general", "source_ids": ["M4"]},
                        {"text": "**Тема 4:** факт в events.", "category": "events", "source_ids": ["M5"]},
                        {"text": "**Тема 5:** факт в services.", "category": "services", "source_ids": ["M6"]},
                        {"text": "**Тема 6:** ещё факт.", "category": "general", "source_ids": ["M7"]},
                        {"text": "**Тема 7:** ещё один факт.", "category": "general", "source_ids": ["M8"]},
                    ],
                }
            ],
            [src],
        )
        dedup_items = build_dedup_prompt_items(verified)
        docs_id = next(x["id"] for x in dedup_items if x["category"] == "docs_laws")
        finance_id = next(x["id"] for x in dedup_items if x["category"] == "finance")
        all_ids = [x["id"] for x in dedup_items]

        with self.assertLogs("src.digest_render", level="WARNING"):
            posts = render_digest_messages(
                verified,
                total_public_sources=1,
                window_start_ts=1_795_340_000,
                window_end_ts=1_795_368_800,
                dedup_clusters=[
                    {"item_ids": all_ids, "merged_text": "", "drop": True},
                    {"item_ids": [docs_id, finance_id], "merged_text": "**Тема 1:** объединённый кросс-рубричный факт."},
                ],
            )
        rendered = "\n".join(posts)
        self.assertEqual(rendered.count("объединённый кросс-рубричный факт"), 1)
        self.assertIn('href="https://t.me/uruguays_chat/101"', rendered)
        self.assertIn('href="https://t.me/uruguays_chat/102"', rendered)


class PollSupportTests(unittest.TestCase):
    def test_poll_text_with_entities_objects(self):
        class MessageMediaPoll:
            def __init__(self, poll):
                self.poll = poll

        poll = SimpleNamespace(
            question=SimpleNamespace(text="Погнали на настолки 28.11 в 17:00 в Mercado Ferrando!"),
            answers=[
                SimpleNamespace(text=SimpleNamespace(text="Иду")),
                SimpleNamespace(text=SimpleNamespace(text="Думаю")),
            ],
        )
        msg = FakeTelethonMessage(
            msg_id=501,
            text="",
            unix_ts=1_795_350_000,
            sender=SimpleNamespace(id=77, first_name="Макс", last_name="", username="max"),
            media=MessageMediaPoll(poll),
        )
        expected = (
            "📊 Опрос: Погнали на настолки 28.11 в 17:00 в Mercado Ferrando!\n"
            "Варианты: Иду | Думаю"
        )
        plain, entities = extract_text_entities(msg)
        self.assertEqual(plain, expected)
        self.assertEqual(entities, [{"type": "plain", "text": expected}])

        record = serialize_message(msg, username="boardgames_uy", chat_title="Настолки", chat_id=12345)
        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual(record["text"], expected)
        self.assertEqual(record["media_skipped"], "MessageMediaPoll")

    def test_poll_legacy_str_and_limit_and_nonempty_raw_text(self):
        answers = [SimpleNamespace(text=f"Вариант {i}") for i in range(1, 13)]
        poll = SimpleNamespace(
            question="Когда встречаемся?",
            answers=answers,
        )
        msg = FakeTelethonMessage(
            msg_id=502,
            text="",
            unix_ts=1_795_350_100,
            media=SimpleNamespace(poll=poll),
        )
        plain, entities = extract_text_entities(msg)
        expected_opts = " | ".join(f"Вариант {i}" for i in range(1, 11))
        expected = f"📊 Опрос: Когда встречаемся?\nВарианты: {expected_opts}"
        self.assertEqual(plain, expected)
        self.assertEqual(entities, [{"type": "plain", "text": expected}])
        self.assertNotIn("Вариант 11", plain)

        # Редкий случай: непустой raw_text + опрос
        msg_with_text = FakeTelethonMessage(
            msg_id=503,
            text="Голосуем!",
            unix_ts=1_795_350_200,
            entities=[MessageEntityTextUrl(offset=0, length=9, url="https://example.com")],
            media=SimpleNamespace(poll=SimpleNamespace(question="Кто за?", answers=[SimpleNamespace(text="Я")])),
        )
        plain2, entities2 = extract_text_entities(msg_with_text)
        self.assertEqual(plain2, "Голосуем!\n📊 Опрос: Кто за?\nВарианты: Я")
        self.assertEqual(entities2[-1], {"type": "plain", "text": "\n📊 Опрос: Кто за?\nВарианты: Я"})

    def test_poll_passes_digest_prep_and_prompt_rule(self):
        from src.chat_downloader import save_chat_archive_atomic
        from src.digest_llm import build_digest_system_instruction
        from src.digest_prep import prepare_public_digest_input
        from src.digest_store import DigestSettings

        now_dt = datetime.now(timezone.utc)
        now_ts = int(now_dt.timestamp())

        poll_msg = FakeTelethonMessage(
            msg_id=601,
            text="",
            unix_ts=now_ts - 600,
            sender=SimpleNamespace(id=88, first_name="Аня", last_name="", username="anya"),
            media=SimpleNamespace(
                poll=SimpleNamespace(
                    question=SimpleNamespace(text="Погнали на настолки 28.11 в 17:00 в Mercado Ferrando!"),
                    answers=[
                        SimpleNamespace(text=SimpleNamespace(text="Буду")),
                        SimpleNamespace(text=SimpleNamespace(text="Позже")),
                    ],
                )
            ),
        )
        record = serialize_message(poll_msg, username="uy_games", chat_title="Настолки Уругвай", chat_id=202)
        self.assertIsNotNone(record)
        assert record is not None

        with tempfile.TemporaryDirectory() as tmp:
            storage = Path(tmp) / "storage"
            archive_dir = storage / "chats"
            archive_dir.mkdir(parents=True)
            seed = Path(tmp) / "chats.txt"
            seed.write_text("", encoding="utf-8")

            cs = ChatListStore(storage / "chats_list.json", archive_dir, seed)
            cs.add_chats(["@uy_games"])

            save_chat_archive_atomic(
                archive_path=archive_dir / "uy_games.json",
                chat_id=202,
                chat_title="Настолки Уругвай",
                chat_type="public_supergroup",
                username="uy_games",
                last_message_id=601,
                messages=[record],
            )

            dcfg = DigestSettings(enabled=True, filter_ads=True)
            prep = prepare_public_digest_input(
                chat_store=cs,
                archive_dir=archive_dir,
                digest_settings=dcfg,
                lookback_hours=8,
                dry_run=False,
                now_utc=now_dt,
            )
            self.assertEqual(len(prep.sources), 1)
            src = prep.sources[0]
            self.assertEqual([m.msg_id for m in src.messages], [601])
            self.assertIn("📊 Опрос: Погнали на настолки 28.11 в 17:00 в Mercado Ferrando!", src.formatted_block)

        sys_prompt = build_digest_system_instruction()
        self.assertIn("Опросы-сборы", sys_prompt)
        self.assertIn("events", sys_prompt)

    def test_digest_prompts_require_self_contained_context(self):
        from src.digest_llm import (
            GeminiDigestClient,
            _build_map_system_instruction,
            build_digest_system_instruction,
        )

        digest_prompt = build_digest_system_instruction()
        self.assertIn("САМОДОСТАТОЧНОСТЬ", digest_prompt)
        self.assertIn("названия источников скрыты за ссылками [1]", digest_prompt)
        self.assertIn("Запрещены безликие отсылки вроде «офлайн-встреча чата»", digest_prompt)
        self.assertIn("формат и/или название чата/канала/сообщества", digest_prompt)
        self.assertIn("**Встреча чата «<Название>»:**", digest_prompt)
        self.assertIn(
            "указывай суть или формат события (если они есть в источнике) "
            "и организатора либо название чата/сообщества из источника",
            digest_prompt,
        )
        self.assertIn(
            "не оставляй без пояснения формулировку «встреча чата» и не додумывай отсутствующие детали",
            digest_prompt,
        )

        map_prompt = _build_map_system_instruction()
        self.assertIn("Каждый facts[].text должен быть понятен сам по себе без заголовка «Источник: ...»", map_prompt)
        self.assertIn(
            "(название чата/сообщества/ветки, тему или формат встречи, название сервиса), "
            "если они есть в тексте или заголовке",
            map_prompt,
        )
        self.assertIn("безликие фразы вроде «встреча чата»", map_prompt)

        captured_payloads = []

        async def fake_request(model: str, payload: dict) -> tuple[int, str]:
            captured_payloads.append(payload)
            return 200, json.dumps(
                {
                    "candidates": [
                        {
                            "finishReason": "STOP",
                            "content": {"parts": [{"text": '{"clusters": [], "drop_ids": []}'}]},
                        }
                    ]
                }
            )

        client = GeminiDigestClient("fake-key", max_retries=0, request_fn=fake_request)
        asyncio.run(
            client.deduplicate_items(
                [
                    {
                        "id": "I1",
                        "category": "events",
                        "source_title": "Настолки Уругвай",
                        "text": "Офлайн-встреча чата пройдёт в Mercado Ferrando.",
                    },
                    {"id": "I2", "category": "finance", "text": "**Itaú:** Банк обновил тарифы."},
                ]
            )
        )

        self.assertEqual(len(captured_payloads), 1)
        dedup_prompt = captured_payloads[0]["systemInstruction"]["parts"][0]["text"]
        self.assertIn("САМОДОСТАТОЧНОСТЬ", dedup_prompt)
        self.assertIn("полностью понятен без названия источника", dedup_prompt)
        self.assertIn(
            "отсылку к самому источнику вроде «офлайн-встреча чата», «встреча участников» "
            "или «админ канала», уточни его через кластер с одним ID "
            '{"item_ids": ["I5"], "merged_text": "..."}, раскрыв название чата/канала из source_title без домыслов',
            dedup_prompt,
        )
        self.assertIn(
            "Не подставляй source_title вместо стороннего сервиса, банка или объекта, "
            "если в тексте тезиса его название не указано, и не додумывай отсутствующие факты",
            dedup_prompt,
        )
        self.assertIn("В каждом merged_text сохраняй короткий жирный якорь", dedup_prompt)
        self.assertIn("**Тема (2–4 слова):**", dedup_prompt)


if __name__ == "__main__":
    unittest.main()
