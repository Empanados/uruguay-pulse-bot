from datetime import date, datetime, time, timezone
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from aiogram.enums import ChatType

import bot
from src.config import BotConfig
from src.passport_news import (
    PassportNewsReadError,
    _download_passport_doc,
    latest_passport_report,
    run_passport_news_tick,
)


class PassportReportTests(unittest.TestCase):
    def test_selects_last_section_and_does_not_use_date_in_body(self) -> None:
        doc = (
            "Дата отчёта: 2026-11-16\nПрежний выпуск\n\n"
            "Дата отчета: 2026-11-30\nИзменение с 2026-12-07.\n"
        )
        self.assertEqual(latest_passport_report(doc), (date(2026, 11, 30), "Изменение с 2026-12-07."))
        self.assertEqual(latest_passport_report(doc + "Дата отчёта: 2026-11-31\nЧерновик"), (None, ""))
        self.assertEqual(latest_passport_report("Обновлено 2026-11-30"), (None, ""))

    def test_google_docs_reader_preserves_hyperlinks(self) -> None:
        elements = [
            {"textRun": {"content": "Дата отчёта: 2026-11-30\n"}},
            {
                "textRun": {
                    "content": "Источник\n",
                    "textStyle": {"link": {"url": "https://example.org/report"}},
                }
            },
        ]
        with (
            patch("src.passport_news.Credentials") as credentials,
            patch("src.passport_news.AuthorizedSession") as session_class,
        ):
            session = session_class.return_value.__enter__.return_value
            response = MagicMock(status_code=200)
            response.json.return_value = {"body": {"content": [{"paragraph": {"elements": elements}}]}}
            session.get.return_value = response
            text = _download_passport_doc(
                "https://docs.google.com/document/d/doc-123/edit",
                '{"type": "service_account"}',
            )

        credentials.from_service_account_info.assert_called_once_with(
            {"type": "service_account"}, scopes=["https://www.googleapis.com/auth/documents.readonly"]
        )
        self.assertEqual(session.get.call_args.args[0], "https://docs.googleapis.com/v1/documents/doc-123")
        self.assertEqual(latest_passport_report(text)[1], "Источник (https://example.org/report)")


class PassportScheduleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        storage = self.enterContext(tempfile.TemporaryDirectory())
        self.cfg = BotConfig(STORAGE_DIR=Path(storage))
        self.start = date.fromisoformat(self.cfg.PASSPORT_NEWS_FIRST_DATE)
        self.run_time = time.fromisoformat(self.cfg.PASSPORT_NEWS_RUN_TIME)
        self.publish = AsyncMock()
        self.read = self.enterContext(patch("src.passport_news.read_latest_passport_report"))

    async def tick(self, local_date: date, hour_utc: int = 15) -> None:
        now = datetime.combine(local_date, time(hour_utc), tzinfo=timezone.utc)
        await run_passport_news_tick(self.cfg, self.start, self.run_time, self.publish, now=lambda: now)

    async def test_only_every_other_monday_after_noon_and_only_once(self) -> None:
        report_date = date(2026, 12, 14)
        self.read.return_value = (report_date, "Свежий отчёт")
        await self.tick(date(2026, 12, 7))
        await self.tick(report_date, hour_utc=14)
        self.read.assert_not_awaited()
        await self.tick(report_date)
        await self.tick(report_date)
        self.read.assert_awaited_once()
        self.publish.assert_awaited_once_with("Дата отчёта: 2026-12-14\n\nСвежий отчёт")

    async def test_stale_report_is_silently_skipped(self) -> None:
        self.read.return_value = (date(2026, 11, 29), "Вчерашний отчёт")
        await self.tick(self.start)
        await self.tick(self.start)
        self.read.assert_awaited_once()
        self.publish.assert_not_awaited()

    async def test_google_failure_can_retry_but_report_cannot_cross_midnight(self) -> None:
        self.read.side_effect = [PassportNewsReadError("unavailable"), (self.start, "Отчёт")]
        with self.assertRaises(PassportNewsReadError):
            await self.tick(self.start)
        moments = iter([
            datetime(2026, 12, 1, 2, 59, tzinfo=timezone.utc),
            datetime(2026, 12, 1, 3, 0, tzinfo=timezone.utc),
        ])
        await run_passport_news_tick(
            self.cfg, self.start, self.run_time, self.publish, now=lambda: next(moments)
        )
        self.assertEqual(self.read.await_count, 2)
        self.publish.assert_not_awaited()


class PassportDryRunTests(unittest.IsolatedAsyncioTestCase):
    async def test_only_authorized_private_chat_can_get_preview(self) -> None:
        message = SimpleNamespace(
            from_user=SimpleNamespace(id=123),
            chat=SimpleNamespace(id=123, type=ChatType.PRIVATE),
            bot=SimpleNamespace(send_message=AsyncMock()),
            answer=AsyncMock(),
        )
        config = BotConfig(ADMIN_USER_ID=123, PASSPORT_NEWS_CHANNEL_ID=-1001234567890)
        today = date(2026, 11, 30)
        with (
            patch.object(bot, "cfg", config),
            patch.object(bot, "datetime") as datetime_mock,
            patch.object(bot, "read_latest_passport_report", return_value=(today, "<отчёт>")) as read,
        ):
            datetime_mock.now.return_value.date.return_value = today
            await bot.cmd_passport_news_test(message)
            message.chat.type = ChatType.SUPERGROUP
            await bot.cmd_passport_news_test(message)
            read.assert_awaited_once_with(config)

        message.bot.send_message.assert_awaited_once()
        args, kwargs = message.bot.send_message.call_args
        self.assertEqual(args, (123, "Дата отчёта: 2026-11-30\n\n<отчёт>"))
        self.assertIsNone(kwargs["parse_mode"])
