from datetime import date, datetime, time, timedelta, timezone
from io import BytesIO
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, MagicMock, patch
from xml.etree import ElementTree
from zipfile import ZipFile

from aiogram.enums import ChatType, ParseMode
from aiogram.exceptions import TelegramBadRequest

import bot
from src.bot_views import _format_passport_status_short, build_passport_news_panel_view
from src.config import BotConfig
from src.gdrive_client import GDriveApiError, GDriveStatus, _extract_google_doc_text
from src.passport_news import (
    PASSPORT_TIMEZONE,
    PassportNewsReadError,
    PassportNewsSettings,
    _download_passport_doc,
    format_passport_news_message,
    latest_passport_report,
    load_passport_news_settings,
    next_passport_news_run,
    passport_document_title,
    passport_news_scheduler_loop,
    read_latest_passport_report,
    render_passport_news_html,
    run_passport_news_tick,
    update_passport_news_settings,
)


class PassportPublicExportTests(unittest.IsolatedAsyncioTestCase):
    async def test_public_docx_preserves_link_target(self) -> None:
        content = BytesIO()
        with ZipFile(content, "w") as archive:
            archive.writestr("word/document.xml", """
                <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"
                            xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
                  <w:body>
                    <w:p><w:r><w:t>#Паспорт Уругвая</w:t></w:r></w:p>
                    <w:p><w:r><w:t>30 нояб. 2026 г.</w:t></w:r></w:p>
                    <w:p><w:r><w:t>Источник </w:t></w:r>
                      <w:hyperlink r:id="rId1"><w:r><w:t>[1]</w:t></w:r></w:hyperlink>
                      <w:r><w:t> [</w:t></w:r>
                      <w:hyperlink r:id="rId1"><w:r><w:t>17</w:t></w:r></w:hyperlink>
                      <w:r><w:t>].</w:t></w:r>
                    </w:p>
                  </w:body>
                </w:document>""".strip())
            archive.writestr("word/_rels/document.xml.rels", """
                <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
                  <Relationship Id="rId1" TargetMode="External" Target="https://example.org/?a=1&amp;b=2"/>
                </Relationships>""".strip())
        config = BotConfig(PASSPORT_NEWS_DOC_ID="report-id")
        drive = SimpleNamespace(_docs_request=AsyncMock(side_effect=GDriveApiError("HTTP 404")))
        with patch("src.passport_news.Session") as session:
            response = session.return_value.__enter__.return_value.get.return_value.__enter__.return_value
            response.status_code = 200
            response.headers = {"Content-Type": "application/octet-stream"}
            response.iter_content.return_value = [content.getvalue()]
            report_date, report = await read_latest_passport_report(config, drive)
        telegram = SimpleNamespace(send_message=AsyncMock())
        await bot._send_passport_news(telegram, 123, bot.format_passport_news_message(report_date, report))
        self.assertEqual(
            telegram.send_message.await_args.args[1],
            "<b>#Паспорт Уругвая\n30.11.2026</b>\n\n"
            'Источник <a href="https://example.org/?a=1&amp;b=2">[1]</a> '
            '<a href="https://example.org/?a=1&amp;b=2">[17]</a>.',
        )
        self.assertEqual(telegram.send_message.await_args.kwargs["parse_mode"], ParseMode.HTML)

    async def test_public_export_supplies_report_and_title_after_oauth_404(self) -> None:
        config = BotConfig(PASSPORT_NEWS_DOC_ID="report-id")
        drive = SimpleNamespace(_docs_request=AsyncMock(side_effect=GDriveApiError("HTTP 404")))
        with patch("src.passport_news.Session") as session:
            response = session.return_value.__enter__.return_value.get.return_value.__enter__.return_value
            response.status_code = 200
            response.headers = {
                "Content-Type": "text/plain; charset=utf-8",
                "Content-Disposition": "attachment; filename=passport_news.txt",
            }
            response.iter_content.return_value = ["🪪 #Паспорт Уругвая\n\n30 нояб. 2026 г.\n\nГотовый отчёт".encode()]
            self.assertEqual(await passport_document_title(config, "report-id", drive), "passport_news")
            self.assertEqual(
                await read_latest_passport_report(config, drive),
                (date(2026, 11, 30), "🪪 #Паспорт Уругвая\n\nГотовый отчёт"),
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

    def test_reads_date_chip_and_ignores_dates_in_article_body(self) -> None:
        paragraphs = [
            [{"textRun": {"content": "Новости: #Паспорт Уругвая\n"}}],
            [
                {"dateElement": {"dateElementProperties": {"displayText": "30 нояб. 2026 г."}}},
                {"textRun": {"content": "\n"}},
            ],
            [{"textRun": {"content": "29 ноября депутат внёс предложение.\n"}}],
        ]
        payload = {"body": {"content": [{"paragraph": {"elements": items}} for items in paragraphs]}}
        text, _ = _extract_google_doc_text(payload, include_dates=True)
        report_date, report = latest_passport_report(text)
        self.assertEqual(report_date, date(2026, 11, 30))
        self.assertIn("29 ноября депутат внёс предложение.", report)
        self.assertEqual(latest_passport_report(text + "Новости: Черновик\nБез даты"), (None, ""))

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

    def test_report_marker_single_multiple_invalid_empty_and_priority(self) -> None:
        single = "=== REPORT 2026-12-01 ===\n\n🪪 #Паспорт Уругвая\n\nТекст отчёта."
        self.assertEqual(
            latest_passport_report(single),
            (date(2026, 12, 1), "🪪 #Паспорт Уругвая\n\nТекст отчёта."),
        )

        multiple = (
            "=== REPORT 2026-11-16 ===\nСтарый выпуск\n\n"
            "  === report 2026-12-01 ===  \nНовый выпуск\n"
        )
        self.assertEqual(
            latest_passport_report(multiple),
            (date(2026, 12, 1), "Новый выпуск"),
        )

        invalid_date = "=== REPORT 2026-12-01 ===\nОк\n=== REPORT 2026-11-31 ===\nБитая дата"
        self.assertEqual(latest_passport_report(invalid_date), (None, ""))

        empty_body = "=== REPORT 2026-12-01 ===\n   \n"
        self.assertEqual(latest_passport_report(empty_body), (date(2026, 12, 1), ""))

        priority = (
            "Дата отчёта: 2026-11-16\nСтарый заголовок\n\n"
            "=== REPORT 2026-12-01 ===\n"
            "Дата отчёта: 2026-11-20\nТекст внутри маркера"
        )
        self.assertEqual(
            latest_passport_report(priority),
            (date(2026, 12, 1), "Дата отчёта: 2026-11-20\nТекст внутри маркера"),
        )

    def test_format_passport_news_message_with_emoji_and_bold_headings(self) -> None:
        report_date = date(2026, 12, 1)
        self.assertEqual(
            format_passport_news_message(
                report_date,
                "🪪 #Паспорт Уругвая и графа «национальность»\n\nОсновной текст",
            ),
            "🪪 #Паспорт Уругвая и графа «национальность»\n01.12.2026\n\nОсновной текст",
        )
        self.assertEqual(
            format_passport_news_message(
                report_date,
                "**🪪 #Паспорт Уругвая**\n\nОсновной текст",
            ),
            "🪪 #Паспорт Уругвая\n01.12.2026\n\nОсновной текст",
        )
        self.assertEqual(
            format_passport_news_message(
                report_date,
                "**Просто жирный абзац**\n\nОсновной текст",
            ),
            "Паспортные новости\n01.12.2026\n\n**Просто жирный абзац**\n\nОсновной текст",
        )
        self.assertEqual(
            format_passport_news_message(
                report_date,
                "**#Паспорт** и **Уругвая**\n\nОсновной текст",
            ),
            "Паспортные новости\n01.12.2026\n\n**#Паспорт** и **Уругвая**\n\nОсновной текст",
        )


class PassportScheduleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        storage = self.enterContext(tempfile.TemporaryDirectory())
        self.cfg = BotConfig(STORAGE_DIR=Path(storage))
        self.start = date.fromisoformat(self.cfg.PASSPORT_NEWS_FIRST_DATE)
        self.run_time = time.fromisoformat(self.cfg.PASSPORT_NEWS_RUN_TIME)
        self.publish = AsyncMock()
        self.read = self.enterContext(patch("src.passport_news.read_latest_passport_report"))

    async def tick(self, local_date: date, hour_utc: int = 15, *, notify=None) -> str:
        now = datetime.combine(local_date, time(hour_utc), tzinfo=timezone.utc)
        return await run_passport_news_tick(
            self.cfg, self.start, self.run_time, self.publish, now=lambda: now, notify=notify
        )

    async def test_only_every_other_monday_after_noon_and_only_once(self) -> None:
        report_date = date(2026, 12, 14)
        self.read.return_value = (report_date, "Свежий отчёт")
        await self.tick(date(2026, 12, 7))
        await self.tick(report_date, hour_utc=14)
        self.read.assert_not_awaited()
        await self.tick(report_date)
        await self.tick(report_date)
        self.read.assert_awaited_once()
        self.publish.assert_awaited_once_with("Паспортные новости\n14.12.2026\n\nСвежий отчёт")

    async def test_late_report_within_retry_window_publishes_and_notifies(self) -> None:
        notify = AsyncMock()
        self.read.side_effect = [
            (date(2026, 11, 29), "Вчерашний отчёт"),
            (self.start, "Запоздавший отчёт"),
        ]
        first_status = await self.tick(self.start, hour_utc=15, notify=notify)
        self.assertEqual(first_status, "waiting")
        self.publish.assert_not_awaited()
        notify.assert_not_awaited()

        second_status = await self.tick(self.start, hour_utc=16, notify=notify)
        self.assertEqual(second_status, "published")
        self.publish.assert_awaited_once_with("Паспортные новости\n30.11.2026\n\nЗапоздавший отчёт")
        notify.assert_awaited_once_with("✅ <b>Паспортные новости опубликованы</b> за 30.11.2026.")

        third_status = await self.tick(self.start, hour_utc=17, notify=notify)
        self.assertEqual(third_status, "skipped")
        self.assertEqual(self.read.await_count, 2)

    async def test_missing_report_closes_slot_after_window_end_and_notifies(self) -> None:
        notify = AsyncMock()
        self.read.return_value = (date(2026, 11, 29), "Вчерашний отчёт")
        self.assertEqual(await self.tick(self.start, hour_utc=15, notify=notify), "waiting")
        notify.assert_not_awaited()

        self.assertEqual(await self.tick(self.start, hour_utc=19, notify=notify), "missed")
        self.publish.assert_not_awaited()
        notify.assert_awaited_once()
        self.assertIn("Паспортные новости не опубликованы", notify.await_args.args[0])

        self.assertEqual(await self.tick(self.start, hour_utc=20, notify=notify), "skipped")
        self.assertEqual(self.read.await_count, 2)

    async def test_notify_failure_does_not_abort_or_unclaim_slot(self) -> None:
        notify = AsyncMock(side_effect=RuntimeError("notify down"))
        self.read.return_value = (self.start, "Свежий отчёт")
        status = await self.tick(self.start, hour_utc=15, notify=notify)
        self.assertEqual(status, "published")
        self.publish.assert_awaited_once()
        self.assertTrue((self.cfg.STORAGE_DIR / "passport_news" / self.start.isoformat()).exists())

        # Also test notify failure on missed
        other_day = self.start + timedelta(days=14)
        self.read.return_value = (self.start, "Старый отчёт")
        missed_status = await self.tick(other_day, hour_utc=19, notify=notify)
        self.assertEqual(missed_status, "missed")
        self.assertTrue((self.cfg.STORAGE_DIR / "passport_news" / other_day.isoformat()).exists())

    async def test_late_run_time_closes_slot_before_midnight(self) -> None:
        notify = AsyncMock()
        self.read.return_value = (date(2026, 11, 29), "Вчерашний отчёт")
        late_run_time = time(22, 0)
        at_23_59 = datetime.combine(self.start, time(23, 59), tzinfo=PASSPORT_TIMEZONE)
        status = await run_passport_news_tick(
            self.cfg, self.start, late_run_time, self.publish, now=lambda: at_23_59, notify=notify
        )
        self.assertEqual(status, "missed")
        self.assertTrue((self.cfg.STORAGE_DIR / "passport_news" / self.start.isoformat()).exists())
        notify.assert_awaited_once()

    async def test_scheduler_throttles_retries_and_deduplicates_read_error_notifications(self) -> None:
        self.cfg.PASSPORT_NEWS_SERVICE_ACCOUNT_JSON = "test"
        update_passport_news_settings(
            self.cfg, enabled=True, channel_id=-1001234567890, doc_id="telegram-doc"
        )
        notify = AsyncMock()
        # Three iterations at t=0, t=+2m (throttled), t=+11m (retried)
        times = iter([
            datetime(2026, 11, 30, 12, 0, tzinfo=PASSPORT_TIMEZONE),
            datetime(2026, 11, 30, 12, 2, tzinfo=PASSPORT_TIMEZONE),
            datetime(2026, 11, 30, 12, 11, tzinfo=PASSPORT_TIMEZONE),
        ])
        sleeps = iter([None, None, TimeoutError("stop")])

        async def fake_sleep(_seconds):
            action = next(sleeps)
            if isinstance(action, Exception):
                raise action

        fake_dt = MagicMock(wraps=datetime)
        fake_dt.now.side_effect = lambda _tz=None: next(times)
        with (
            patch("src.passport_news.datetime", fake_dt),
            patch("src.passport_news.asyncio.sleep", side_effect=fake_sleep),
            patch("src.passport_news.run_passport_news_tick", side_effect=PassportNewsReadError("boom")) as tick_mock,
            self.assertRaisesRegex(TimeoutError, "stop"),
        ):
            await passport_news_scheduler_loop(self.cfg, self.publish, notify=notify)

        # Called at 12:00 and 12:11, skipped at 12:02 due to PASSPORT_NEWS_RETRY_INTERVAL (10m)
        self.assertEqual(tick_mock.await_count, 2)
        # Only 1 error notification per day despite 2 read errors
        notify.assert_awaited_once()
        self.assertIn("не удалось прочитать Google Документ", notify.await_args.args[0])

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

    async def test_settings_change_during_read_does_not_consume_slot(self) -> None:
        self.read.return_value = (self.start, "Свежий отчёт")
        await run_passport_news_tick(
            self.cfg, self.start, self.run_time, self.publish,
            now=lambda: datetime(2026, 11, 30, 15, tzinfo=timezone.utc),
            settings_current=lambda: False,
        )
        self.publish.assert_not_awaited()
        await self.tick(self.start)
        self.publish.assert_awaited_once()
        settings = load_passport_news_settings(self.cfg)
        next_run = next_passport_news_run(
            self.cfg, settings, datetime(2026, 11, 30, 15, tzinfo=timezone.utc)
        )
        self.assertEqual(next_run.date(), date(2026, 12, 14))

    async def test_scheduler_picks_up_settings_while_running(self) -> None:
        self.cfg.PASSPORT_NEWS_SERVICE_ACCOUNT_JSON = "test"
        channel_id = -1001234567890
        iterations = iter((True, False))

        async def sleep(_seconds):
            if next(iterations):
                update_passport_news_settings(
                    self.cfg, enabled=True, channel_id=channel_id, doc_id="telegram-doc"
                )
            else:
                raise TimeoutError("stop test loop")

        async def run_tick(config, first_date, run_time, publish, *, settings_current, drive=None):
            self.assertEqual(config.PASSPORT_NEWS_DOC_ID, "telegram-doc")
            self.assertTrue(settings_current())
            await publish("Отчёт")

        with (
            patch("src.passport_news.asyncio.sleep", side_effect=sleep),
            patch("src.passport_news.run_passport_news_tick", side_effect=run_tick),
            self.assertRaisesRegex(TimeoutError, "stop test loop"),
        ):
            await passport_news_scheduler_loop(self.cfg, self.publish)
        self.publish.assert_awaited_once_with(channel_id, "Отчёт")


class PassportPanelTests(unittest.IsolatedAsyncioTestCase):
    async def test_main_menu_and_panel_have_controls_without_google_credentials(self) -> None:
        with tempfile.TemporaryDirectory() as storage, patch.object(bot, "cfg", BotConfig(STORAGE_DIR=Path(storage))):
            keyboard = bot.build_main_menu_keyboard([])
            self.assertIn("menu:passport_news", {button.callback_data for row in keyboard.inline_keyboard for button in row})
            text, panel = bot.build_passport_news_panel()
            self.assertIn("/gdrive", text)
            self.assertIn("America/Montevideo", text)
            self.assertIn("раз в 14 дней в 12:00", text)
            self.assertEqual(
                {button.callback_data for row in panel.inline_keyboard for button in row},
                {
                    "pn:toggle",
                    "pn:doc",
                    "pn:schedule",
                    "pn:test",
                    "pn:publish_now",
                    "menu:settings",
                    "menu:refresh",
                },
            )

    def test_render_passport_news_html(self) -> None:
        raw = "#Паспорт & <тест>\n30.11.2026\n\nТекст <тег> [1](https://example.org/?a=1&b=2) и [17](https://example.org/2)."
        rendered = render_passport_news_html(raw)
        self.assertEqual(
            rendered,
            "<b>#Паспорт &amp; &lt;тест&gt;\n30.11.2026</b>\n\n"
            'Текст &lt;тег&gt; <a href="https://example.org/?a=1&amp;b=2">[1]</a> '
            'и <a href="https://example.org/2">[17]</a>.',
        )

    def test_render_passport_news_html_markdown_and_legacy_citations(self) -> None:
        raw = (
            "🪪 #Паспорт Уругвая\n01.12.2026\n\n"
            "**жирным** и *курсивом* с <тег> & знаками, "
            "[текст ссылки](https://example.com/a*b*c), "
            "[1](https://example.com), [[1]](https://example.com), "
            "старый [1] (https://legacy.org/1) и [17 (https://legacy.org/17)]."
        )
        rendered = render_passport_news_html(raw)
        self.assertEqual(
            rendered,
            "<b>🪪 #Паспорт Уругвая\n01.12.2026</b>\n\n"
            "<b>жирным</b> и <i>курсивом</i> с &lt;тег&gt; &amp; знаками, "
            '<a href="https://example.com/a*b*c">текст ссылки</a>, '
            '<a href="https://example.com">[1]</a>, <a href="https://example.com">[1]</a>, '
            'старый <a href="https://legacy.org/1">[1]</a> и <a href="https://legacy.org/17">[17]</a>.',
        )

    def test_render_passport_news_html_nested_and_overlapping_stars_valid_xml(self) -> None:
        cases = [
            ("***жирный курсив***", "<b><i>жирный курсив</i></b>"),
            ("**жирный *курсив* конец**", "<b>жирный <i>курсив</i> конец</b>"),
            ("*a **b* c**", "*a <b>b* c</b>"),
            ("**a *b**x*", "<b>a *b</b>x*"),
        ]
        for body, expected_body in cases:
            rendered = render_passport_news_html(f"#Паспорт\n01.12.2026\n\n{body}")
            self.assertEqual(rendered, f"<b>#Паспорт\n01.12.2026</b>\n\n{expected_body}")
            ElementTree.fromstring(f"<root>{rendered}</root>")

    def test_status_short_and_panel_view_states(self) -> None:
        with tempfile.TemporaryDirectory() as storage:
            config = BotConfig(STORAGE_DIR=Path(storage))
            disabled = PassportNewsSettings(False, date(2026, 11, 30), time(12, 0), "", None)
            self.assertEqual(_format_passport_status_short(disabled, config, drive_authorized=False), "⏸ выключены")

            awaiting = PassportNewsSettings(True, date(2026, 11, 30), time(12, 0), "doc-1", None)
            self.assertEqual(
                _format_passport_status_short(awaiting, config, drive_authorized=False),
                "🟡 ожидают настройки",
            )
            awaiting_text, _ = build_passport_news_panel_view(awaiting, bot_cfg=config, drive_authorized=False)
            self.assertIn("🟡 <b>Ожидают настройки</b>", awaiting_text)
            self.assertIn("🟡 <i>не подключён (/gdrive)</i>", awaiting_text)

            active = PassportNewsSettings(True, date(2026, 11, 30), time(12, 0), "doc-1", -1001234567890)
            self.assertEqual(
                _format_passport_status_short(active, config, drive_authorized=True),
                "🟢 раз в 14 дн. в 12:00",
            )
            active_text, active_kb = build_passport_news_panel_view(
                active, bot_cfg=config, drive_authorized=True, doc_title="Отчёты <2026>"
            )
            self.assertIn("🟢 <b>Активны</b>", active_text)
            self.assertIn("Отчёты &lt;2026&gt;", active_text)
            self.assertIn("ближайшая проверка:", active_text)
            self.assertEqual(active_kb.inline_keyboard[0][0].text, "⏸ Выключить автопубликацию")

    def test_main_menu_and_settings_view_show_passport_status(self) -> None:
        with tempfile.TemporaryDirectory() as storage:
            storage_dir = Path(storage)
            config = BotConfig(STORAGE_DIR=storage_dir, PASSPORT_NEWS_DOC_ID="doc-1", PASSPORT_NEWS_CHANNEL_ID=-1001234567890)
            update_passport_news_settings(config, enabled=True)
            fake_mgr = MagicMock()
            fake_mgr.has_credentials.return_value = True
            fake_mgr.has_saved_session.return_value = True
            fake_gdrive = MagicMock()
            fake_gdrive.get_cached_status.return_value = GDriveStatus(
                configured=True, authorized=True, root_folder_name="TG"
            )
            with patch.object(bot, "cfg", config):
                menu_text = bot.build_main_menu_text([], fake_mgr, gdrive=fake_gdrive)
                settings_text, settings_kb = bot.build_settings_view(fake_mgr, gdrive=fake_gdrive)
            self.assertIn("🛂 <b>Паспортные новости:</b> 🟢 раз в 14 дн. в 12:00", menu_text)
            self.assertIn("• 🛂 Паспортные новости: 🟢 раз в 14 дн. в 12:00", settings_text)
            self.assertIn(
                "menu:passport_news",
                {button.callback_data for row in settings_kb.inline_keyboard for button in row},
            )

    async def test_schedule_input_persists_without_overriding_environment_channel(self) -> None:
        message = SimpleNamespace(
            from_user=SimpleNamespace(id=123),
            chat=SimpleNamespace(id=123),
            bot=object(),
            text="2026-12-07 13:30",
        )
        state = AsyncMock()
        state.get_state.return_value = bot.BotStates.waiting_passport_schedule.state
        with tempfile.TemporaryDirectory() as storage:
            config = BotConfig(ADMIN_USER_ID=123, STORAGE_DIR=Path(storage))
            with (
                patch.object(bot, "cfg", config),
                patch.object(bot, "_show_passport_news_panel") as show_panel,
            ):
                await bot.fsm_passport_news_settings(message, state)
                show_panel.assert_awaited_once()
            config.PASSPORT_NEWS_CHANNEL_ID = -1001234567890
            settings = load_passport_news_settings(config)
            self.assertEqual(settings.first_date, date(2026, 12, 7))
            self.assertEqual(settings.run_time, time(13, 30))
            self.assertEqual(settings.channel_id, config.PASSPORT_NEWS_CHANNEL_ID)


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
            patch.object(
                bot, "read_latest_passport_report", return_value=(today, "#Паспорт Уругвая\n\n<отчёт>")
            ) as read,
        ):
            datetime_mock.now.return_value.date.return_value = today
            await bot.cmd_passport_news_test(message)
            message.chat.type = ChatType.SUPERGROUP
            await bot.cmd_passport_news_test(message)
            read.assert_awaited_once_with(config, bot.gdrive_mgr)

        message.bot.send_message.assert_awaited_once()
        args, kwargs = message.bot.send_message.call_args
        self.assertEqual(args, (123, "<b>#Паспорт Уругвая\n30.11.2026</b>\n\n&lt;отчёт&gt;"))
        self.assertEqual(kwargs["parse_mode"], ParseMode.HTML)

    async def test_publish_now_callback_publishes_to_channel_and_marks_slot(self) -> None:
        with tempfile.TemporaryDirectory() as storage:
            config = BotConfig(
                ADMIN_USER_ID=123,
                STORAGE_DIR=Path(storage),
                PASSPORT_NEWS_DOC_ID="doc-1",
                PASSPORT_NEWS_CHANNEL_ID=-1001234567890,
                PASSPORT_NEWS_SERVICE_ACCOUNT_JSON='{"type": "service_account"}',
            )
            today = date(2026, 11, 30)
            fake_bot = SimpleNamespace(send_message=AsyncMock())
            callback_message = MagicMock(spec=bot.Message)
            callback_message.chat = SimpleNamespace(id=123)
            callback = SimpleNamespace(
                data="pn:publish_now",
                from_user=SimpleNamespace(id=123),
                message=callback_message,
                bot=fake_bot,
                answer=AsyncMock(),
            )
            state = AsyncMock()
            with (
                patch.object(bot, "cfg", config),
                patch.object(bot, "datetime") as datetime_mock,
                patch.object(bot, "send_safe_message", new_callable=AsyncMock) as send_safe,
                patch.object(
                    bot, "read_latest_passport_report", return_value=(today, "#Паспорт Уругвая\n\nОтчёт")
                ),
            ):
                datetime_mock.now.return_value.date.return_value = today
                await bot.cb_passport_news_action(callback, state)

            self.assertTrue((Path(storage) / "passport_news" / today.isoformat()).exists())
            fake_bot.send_message.assert_awaited_once_with(
                -1001234567890,
                "<b>#Паспорт Уругвая\n30.11.2026</b>\n\nОтчёт",
                parse_mode=ParseMode.HTML,
                link_preview_options=bot.LinkPreviewOptions(is_disabled=True),
            )
            send_safe.assert_awaited_once_with(
                fake_bot,
                123,
                "✅ <b>Паспортные новости опубликованы в канал</b> за 30.11.2026.",
            )

    async def test_publish_now_callback_handles_telegram_and_read_errors_and_stale_date(self) -> None:
        with tempfile.TemporaryDirectory() as storage:
            config = BotConfig(
                ADMIN_USER_ID=123,
                STORAGE_DIR=Path(storage),
                PASSPORT_NEWS_DOC_ID="doc-1",
                PASSPORT_NEWS_CHANNEL_ID=-1001234567890,
                PASSPORT_NEWS_SERVICE_ACCOUNT_JSON='{"type": "service_account"}',
            )
            today = date(2026, 11, 30)
            fake_bot = SimpleNamespace(
                send_message=AsyncMock(side_effect=TelegramBadRequest(method=MagicMock(), message="chat not found"))
            )
            callback_message = MagicMock(spec=bot.Message)
            callback_message.chat = SimpleNamespace(id=123)
            callback = SimpleNamespace(
                data="pn:publish_now",
                from_user=SimpleNamespace(id=123),
                message=callback_message,
                bot=fake_bot,
                answer=AsyncMock(),
            )
            state = AsyncMock()
            with (
                patch.object(bot, "cfg", config),
                patch.object(bot, "datetime") as datetime_mock,
                patch.object(bot, "send_safe_message", new_callable=AsyncMock) as send_safe,
                patch.object(
                    bot, "read_latest_passport_report", return_value=(today, "#Паспорт Уругвая\n\nОтчёт")
                ),
            ):
                datetime_mock.now.return_value.date.return_value = today
                await bot.cb_passport_news_action(callback, state)

            self.assertFalse((Path(storage) / "passport_news" / today.isoformat()).exists())
            self.assertIn("Не удалось опубликовать паспортные новости", send_safe.await_args.args[2])

            with (
                patch.object(bot, "cfg", config),
                patch.object(bot, "datetime") as datetime_mock,
                patch.object(bot, "send_safe_message", new_callable=AsyncMock) as send_safe,
                patch.object(
                    bot, "read_latest_passport_report", side_effect=PassportNewsReadError("no access")
                ),
            ):
                datetime_mock.now.return_value.date.return_value = today
                await bot.cb_passport_news_action(callback, state)
            self.assertIn("Не удалось прочитать Google Документ", send_safe.await_args.args[2])

            with (
                patch.object(bot, "cfg", config),
                patch.object(bot, "datetime") as datetime_mock,
                patch.object(bot, "send_safe_message", new_callable=AsyncMock) as send_safe,
                patch.object(
                    bot, "read_latest_passport_report", return_value=(date(2026, 11, 29), "Старый отчёт")
                ),
            ):
                datetime_mock.now.return_value.date.return_value = today
                await bot.cb_passport_news_action(callback, state)
            self.assertIn("нет готового отчёта за <b>30.11.2026</b>", send_safe.await_args.args[2])

    async def test_shared_channel_moved_to_general_settings(self) -> None:
        from src.digest_store import DigestStore
        from src.events_store import EventsSettings
        from src.scheduler import ScheduleSettings

        with tempfile.TemporaryDirectory() as storage:
            storage_dir = Path(storage)
            config = BotConfig(
                STORAGE_DIR=storage_dir,
                DIGEST_CONFIG_PATH=storage_dir / "digest.json",
                SCHEDULE_CONFIG_PATH=storage_dir / "schedule.json",
                EVENTS_CONFIG_PATH=storage_dir / "events.json",
                ALLOWED_USER_IDS={1},
            )
            ds = DigestStore(config.DIGEST_CONFIG_PATH)
            # Legacy passport channel override should yield to shared channel in DigestStore
            update_passport_news_settings(config, channel_id=-1009999999999)
            ds.set_target_channel(chat_id=-1001112223334, title="Shared News", username="shared_news", auto_enable=True)

            loaded_pn = load_passport_news_settings(config)
            self.assertEqual(loaded_pn.channel_id, -1001112223334)

            mgr = bot.TelethonManager(config)
            gdrive = MagicMock()
            gdrive.get_cached_status.return_value = SimpleNamespace(configured=False, authorized=False, root_folder_name="")
            sched = MagicMock()
            sched.load.return_value = ScheduleSettings()
            ev = MagicMock()
            ev.load.return_value = EventsSettings()

            with (
                patch.object(bot, "cfg", config),
                patch.object(bot, "digest_store", ds),
                patch.object(bot, "gdrive_mgr", gdrive),
            ):
                settings_text, settings_kb = bot.build_settings_view(mgr, gdrive, sched, ds, ev)
                settings_cbs = {btn.callback_data for row in settings_kb.inline_keyboard for btn in row}
                self.assertIn("Канал публикаций:", settings_text)
                self.assertIn("settings:channel", settings_cbs)
                self.assertIn("settings:clear_channel", settings_cbs)

                _, digest_kb = bot.build_digest_panel_view(ds.load(), ScheduleSettings(), [], bot_cfg=config)
                digest_cbs = {btn.callback_data for row in digest_kb.inline_keyboard for btn in row}
                self.assertNotIn("digest:set_channel", digest_cbs)
                self.assertNotIn("digest:clear_channel", digest_cbs)

                pn_text, pn_kb = bot.build_passport_news_panel(loaded_pn)
                pn_cbs = {btn.callback_data for row in pn_kb.inline_keyboard for btn in row}
                self.assertIn("Shared News", pn_text)
                self.assertNotIn("pn:channel", pn_cbs)

                clear_cb = SimpleNamespace(
                    data="settings:clear_channel",
                    from_user=SimpleNamespace(id=1),
                    message=SimpleNamespace(bot=MagicMock(), chat=SimpleNamespace(id=1)),
                    answer=AsyncMock(),
                )
                with patch.object(bot, "_show_settings_panel", new_callable=AsyncMock):
                    await bot.cb_digest_clear_channel(clear_cb)
                self.assertIsNone(ds.load().target_channel_id)
                self.assertIsNone(load_passport_news_settings(config).channel_id)
