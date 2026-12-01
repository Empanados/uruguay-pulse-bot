import asyncio
from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta
from email.message import Message as HeaderMessage
import html
from io import BytesIO
import json
import logging
from pathlib import Path
import re
from typing import Awaitable, Callable
from xml.etree import ElementTree
from zipfile import BadZipFile, ZipFile
from zoneinfo import ZoneInfo

from google.auth.exceptions import GoogleAuthError
from google.auth.transport.requests import AuthorizedSession
from google.oauth2.service_account import Credentials
from requests import Session
from requests.exceptions import RequestException

from src.atomic_io import atomic_write_json
from src.config import (
    BotConfig,
    DEFAULT_BOT_TIMEZONE,
    DEFAULT_PASSPORT_NEWS_FIRST_DATE,
    DEFAULT_PASSPORT_NEWS_RUN_TIME,
)
from src.digest_store import DigestStore
from src.gdrive_client import GDriveApiError, GoogleDriveManager, _extract_google_doc_text

logger = logging.getLogger(__name__)
PASSPORT_TIMEZONE = ZoneInfo(DEFAULT_BOT_TIMEZONE)
PASSPORT_NEWS_RETRY_WINDOW = timedelta(hours=4)
PASSPORT_NEWS_RETRY_INTERVAL = timedelta(minutes=10)
_DOCX_MIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
_DOCX_NAMESPACES = {
    "w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main",
    "r": "http://schemas.openxmlformats.org/officeDocument/2006/relationships",
}
_MAX_PUBLIC_EXPORT_BYTES = 2 * 1024 * 1024
_ISO_DATE_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_TIME_HHMM_RE = re.compile(r"[0-9]{2}:[0-9]{2}")
# Google Docs can attach the hyperlink to "[1]" or to the digit inside its brackets.
_URL_PATTERN = r"https?://[^\s()]+(?:\([^\s()]*\)[^\s()]*)*"
_LINK_RE = re.compile(
    rf"\[(?P<cit_num>[0-9]+)(?P<cit_closed>\])?\s*\((?P<cit_url>{_URL_PATTERN})\)(?(cit_closed)|\])"
    rf"|\[(?P<md_label>[^\[\]\n]+|\[\d+\])\]\((?P<md_url>{_URL_PATTERN})\)"
)
_ITALIC_RE = re.compile(r"(?<!\*)\*(?=\S)([^*\n]+?)(?<=\S)\*(?!\*)")
_MARKDOWN_STYLE_RE = re.compile(
    r"\*\*\*(?=\S)(?P<bold_italic>(?:(?!\*\*).)+?)(?<=\S)\*\*\*"
    r"|\*\*(?=\S)(?P<bold>[^\n]+?)(?<=\S)\*\*"
    r"|(?<!\*)\*(?=\S)(?P<italic>[^*\n]+?)(?<=\S)\*(?!\*)"
)
_FULL_BOLD_LINE_RE = re.compile(r"\*\*(?=\S)(?:(?!\*\*).)+(?<=\S)\*\*")
_DOC_ID = re.compile(r"[A-Za-z0-9_-]+")
_DOC_URL = re.compile(r"https://docs\.google\.com/document/d/([A-Za-z0-9_-]+)(?:[/?#].*)?")
_REPORT_MARKER = re.compile(
    r"^[ \t]*===[ \t]*REPORT[ \t]+(?P<date>[0-9]{4}-[0-9]{2}-[0-9]{2})[ \t]*===[ \t]*$",
    re.IGNORECASE | re.MULTILINE,
)
_REPORT_HEADER = re.compile(
    r"^[ \t]*(?:Дата отч[её]та:[ \t]*(?P<explicit>[^\n]*)|"
    r"(?P<title>(?:Новости:|(?:🪪\ufe0f?[ \t]*)?#Паспорт)[^\n]*))$",
    re.IGNORECASE | re.MULTILINE,
)
_RUSSIAN_REPORT_DATE = re.compile(
    r"(?P<day>[0-9]{1,2})\s+(?P<month>[а-яё]+)\.?\s+(?P<year>[0-9]{4})(?:\s+г\.?)?",
    re.IGNORECASE,
)
_RUSSIAN_MONTHS = {
    name: number
    for number, names in enumerate((
        "янв января", "фев февраля", "мар марта", "апр апреля", "мая",
        "июн июня", "июл июля", "авг августа", "сен сент сентября",
        "окт октября", "ноя нояб ноября", "дек декабря",
    ), start=1)
    for name in names.split()
}


class PassportNewsReadError(Exception):
    pass


@dataclass(frozen=True)
class PassportNewsSettings:
    enabled: bool
    first_date: date
    run_time: time
    doc_id: str
    channel_id: int | None

    def is_ready(self, config: BotConfig, *, drive_authorized: bool | None = None) -> bool:
        if not self.doc_id or not self.channel_id:
            return False
        if config.PASSPORT_NEWS_SERVICE_ACCOUNT_JSON:
            return True
        if drive_authorized is not None:
            return drive_authorized
        return GoogleDriveManager(config).has_authorized_token()


def _parse_report_date(raw: str) -> date:
    if not _ISO_DATE_RE.fullmatch(raw):
        raise ValueError("Ожидается дата в формате YYYY-MM-DD.")
    return date.fromisoformat(raw)


def parse_passport_schedule(raw: str) -> tuple[date, time]:
    fields = raw.split()
    if len(fields) != 2 or not _TIME_HHMM_RE.fullmatch(fields[1]):
        raise ValueError("Ожидается дата и время в формате YYYY-MM-DD HH:MM.")
    return _parse_report_date(fields[0]), time.fromisoformat(fields[1])


def parse_passport_doc_id(raw: str) -> str:
    url_match = _DOC_URL.fullmatch(raw)
    doc_id = url_match.group(1) if url_match else raw
    if not _DOC_ID.fullmatch(doc_id):
        raise ValueError("Пришлите ссылку на Google Документ или его ID.")
    return doc_id


def _passport_settings_path(config: BotConfig) -> Path:
    return config.STORAGE_DIR / "passport_news_settings.json"


def _read_passport_overrides(config: BotConfig) -> dict:
    try:
        data = json.loads(_passport_settings_path(config).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    if not isinstance(data, dict):
        raise ValueError("Expected passport news settings.")
    return data


def load_passport_news_settings(config: BotConfig) -> PassportNewsSettings:
    try:
        first_date, run_time = parse_passport_schedule(
            f"{config.PASSPORT_NEWS_FIRST_DATE} {config.PASSPORT_NEWS_RUN_TIME}"
        )
        schedule_valid = True
    except ValueError:
        first_date, run_time = parse_passport_schedule(
            f"{DEFAULT_PASSPORT_NEWS_FIRST_DATE} {DEFAULT_PASSPORT_NEWS_RUN_TIME}"
        )
        schedule_valid = False

    try:
        doc_id = parse_passport_doc_id(config.PASSPORT_NEWS_DOC_ID)
    except ValueError:
        doc_id = ""
    shared_channel_id = DigestStore(config.DIGEST_CONFIG_PATH).load().target_channel_id
    channel_id = shared_channel_id if shared_channel_id is not None else config.PASSPORT_NEWS_CHANNEL_ID
    if not str(channel_id).startswith("-100"):
        channel_id = None
    defaults = PassportNewsSettings(
        schedule_valid and config.PASSPORT_NEWS_CHANNEL_ID is not None, first_date, run_time, doc_id, channel_id
    )

    try:
        data = _read_passport_overrides(config)
        first_date, run_time = parse_passport_schedule(
            f"{data.get('first_date', first_date)} {data.get('run_time', run_time.strftime('%H:%M'))}"
        )
        doc_id = data.get("doc_id", doc_id)
        if shared_channel_id is None:
            channel_id = data.get("channel_id", channel_id)
        return PassportNewsSettings(
            data.get("enabled", defaults.enabled) is True,
            first_date,
            run_time,
            parse_passport_doc_id(doc_id) if doc_id else "",
            int(channel_id) if str(channel_id).startswith("-100") else None,
        )
    except (OSError, TypeError, ValueError) as exc:
        logger.warning("Не удалось загрузить настройки паспортных новостей: %s", type(exc).__name__)
        return replace(defaults, enabled=False)


def update_passport_news_settings(config: BotConfig, **changes) -> PassportNewsSettings:
    settings = replace(load_passport_news_settings(config), **changes)
    try:
        overrides = _read_passport_overrides(config)
    except (OSError, ValueError):
        overrides = {}
    values = {
        "enabled": settings.enabled,
        "first_date": settings.first_date.isoformat(),
        "run_time": settings.run_time.strftime("%H:%M"),
        "doc_id": settings.doc_id,
        "channel_id": settings.channel_id,
    }
    overrides.update({key: values[key] for key in changes})
    atomic_write_json(_passport_settings_path(config), overrides)
    return settings


def _checked_path(config: BotConfig, local_date: date) -> Path:
    return config.STORAGE_DIR / "passport_news" / local_date.isoformat()


def mark_passport_news_published(config: BotConfig, local_date: date) -> None:
    state_path = _checked_path(config, local_date)
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.touch(mode=0o600, exist_ok=True)


def next_passport_news_run(
    config: BotConfig, settings: PassportNewsSettings, now: datetime
) -> datetime:
    local_date = now.astimezone(PASSPORT_TIMEZONE).date()
    elapsed = max(0, (local_date - settings.first_date).days)
    periods = (elapsed + 13) // 14
    slot = settings.first_date + timedelta(days=periods * 14)
    if _checked_path(config, slot).exists():
        slot += timedelta(days=14)
    return datetime.combine(slot, settings.run_time, tzinfo=PASSPORT_TIMEZONE)


def latest_passport_report(text: str) -> tuple[date | None, str]:
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    last_marker = None
    for marker in _REPORT_MARKER.finditer(text):
        last_marker = marker
    if last_marker is not None:
        try:
            report_date = _parse_report_date(last_marker.group("date"))
        except ValueError:
            return None, ""
        return report_date, text[last_marker.end():].strip()

    last_header = None
    for header in _REPORT_HEADER.finditer(text):
        last_header = header
    if last_header is None:
        return None, ""

    body = text[last_header.end():].strip()
    title = last_header.group("title")
    if title:
        raw_date, _, body = body.partition("\n")
    else:
        raw_date = last_header.group("explicit")
    raw_date = raw_date.strip()

    localized = _RUSSIAN_REPORT_DATE.fullmatch(raw_date)
    try:
        if localized:
            month = _RUSSIAN_MONTHS.get(localized["month"].lower(), 0)
            report_date = date(int(localized["year"]), month, int(localized["day"]))
        else:
            report_date = _parse_report_date(raw_date)
    except ValueError:
        return None, ""

    body = body.strip()
    if title and body:
        body = f"{title.strip()}\n\n{body}"
    return report_date, body


def format_passport_news_message(report_date: date, report: str) -> str:
    first_line, _, remainder = report.partition("\n")
    stripped_first = first_line.strip()
    if _FULL_BOLD_LINE_RE.fullmatch(stripped_first):
        candidate = stripped_first[2:-2].strip()
    else:
        candidate = stripped_first
    header = _REPORT_HEADER.fullmatch(candidate)
    if (
        candidate.startswith(("#", "🪪"))
        or candidate.lower().startswith("новости:")
        or (header and header.group("title"))
    ):
        title, body = candidate, remainder.strip()
    else:
        title, body = "Паспортные новости", report
    return f"{title}\n{report_date:%d.%m.%Y}\n\n{body}"


def _render_markdown_style_match(match: re.Match[str]) -> str:
    if (bold_italic := match.group("bold_italic")) is not None:
        return f"<b><i>{bold_italic}</i></b>"
    if (bold := match.group("bold")) is not None:
        return f"<b>{_ITALIC_RE.sub(r'<i>\1</i>', bold)}</b>"
    return f"<i>{match.group('italic')}</i>"


def _render_markdown_text(text: str) -> str:
    return _MARKDOWN_STYLE_RE.sub(_render_markdown_style_match, html.escape(text))


def render_passport_news_html(text: str) -> str:
    heading, separator, body = text.partition("\n\n")
    parts = [f"<b>{html.escape(heading)}</b>{separator}"]
    cursor = 0
    for match in _LINK_RE.finditer(body):
        parts.append(_render_markdown_text(body[cursor:match.start()]))
        if match.group("cit_num") is not None:
            url = match.group("cit_url")
            label = f"[{match.group('cit_num')}]"
        else:
            url = match.group("md_url")
            raw_label = match.group("md_label")
            if raw_label.isdigit():
                label = f"[{raw_label}]"
            elif re.fullmatch(r"\[\d+\]", raw_label):
                label = raw_label
            else:
                label = html.escape(raw_label)
        parts.append(f'<a href="{html.escape(url, quote=True)}">{label}</a>')
        cursor = match.end()
    parts.append(_render_markdown_text(body[cursor:]))
    return "".join(parts)


def _download_passport_doc(doc_ref: str, service_account_json: str, *, title_only: bool = False) -> str:
    try:
        doc_id = parse_passport_doc_id(doc_ref)
    except ValueError as exc:
        raise PassportNewsReadError("Укажите ссылку на Google Документ.") from exc
    if not service_account_json:
        raise PassportNewsReadError("Укажите Google Документ и сервисный аккаунт в настройках бота.")

    try:
        info = json.loads(service_account_json)
        if not isinstance(info, dict) or info.get("type") != "service_account":
            raise ValueError("Expected a Google service account.")
        credentials = Credentials.from_service_account_info(
            info, scopes=["https://www.googleapis.com/auth/documents.readonly"]
        )
    except (ValueError, GoogleAuthError) as exc:
        raise PassportNewsReadError("Некорректный JSON сервисного аккаунта Google.") from exc

    try:
        with AuthorizedSession(credentials, refresh_timeout=20) as session:
            response = session.get(
                f"https://docs.googleapis.com/v1/documents/{doc_id}",
                params={"fields": "title"} if title_only else {"suggestionsViewMode": "PREVIEW_WITHOUT_SUGGESTIONS"},
                timeout=25,
                allow_redirects=False,
            )
            if response.status_code != 200:
                raise PassportNewsReadError(f"Google Docs API вернул HTTP {response.status_code}.")
            payload = response.json()
    except (GoogleAuthError, RequestException, ValueError) as exc:
        raise PassportNewsReadError("Не удалось прочитать Google Doc.") from exc
    if title_only:
        return payload.get("title", "")
    return _extract_google_doc_text(payload, include_links=True, include_dates=True)[0]


def _passport_docx_text(content: bytes) -> str:
    def read_xml(archive: ZipFile, path: str) -> ElementTree.Element:
        if archive.getinfo(path).file_size > _MAX_PUBLIC_EXPORT_BYTES:
            raise PassportNewsReadError("Раздел экспорта Google Docs превышает 2 МБ.")
        return ElementTree.fromstring(archive.read(path))

    with ZipFile(BytesIO(content)) as archive:
        document = read_xml(archive, "word/document.xml")
        targets = {}
        if "word/_rels/document.xml.rels" in archive.namelist():
            for relationship in read_xml(archive, "word/_rels/document.xml.rels"):
                target = relationship.get("Target", "")
                if relationship.get("TargetMode") == "External" and target.startswith(("https://", "http://")):
                    targets[relationship.get("Id")] = target

    namespaces = _DOCX_NAMESPACES
    text_tag = f"{{{namespaces['w']}}}t"
    link_tag = f"{{{namespaces['w']}}}hyperlink"
    link_id = f"{{{namespaces['r']}}}id"
    control_tag = f"{{{namespaces['w']}}}sdt"
    full_date = f"{{{namespaces['w']}}}fullDate"

    def extract(element: ElementTree.Element) -> str:
        if element.tag == text_tag:
            return element.text or ""
        if element.tag == control_tag:
            date_field = element.find("w:sdtPr/w:date", namespaces)
            if date_field is not None:
                value = date_field.get(full_date, "")[:10]
                if _ISO_DATE_RE.fullmatch(value):
                    return value
        text = "".join(extract(child) for child in element)
        if element.tag == link_tag:
            url = targets.get(element.get(link_id))
            if url and text.strip() and url not in text:
                label = text.rstrip()
                return f"{label} ({url}){text[len(label):]}"
        return text

    return "\n".join(extract(paragraph) for paragraph in document.findall(".//w:body//w:p", namespaces))


def _download_public_passport_doc(doc_id: str, *, export_format: str = "txt") -> tuple[str, str]:
    doc_id = parse_passport_doc_id(doc_id)
    try:
        with Session() as session:
            session.trust_env = False
            with session.get(
                f"https://docs.google.com/document/d/{doc_id}/export",
                params={"format": export_format},
                timeout=(5, 15),
                stream=True,
            ) as response:
                media_type = response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
                expected = {_DOCX_MIME, "application/octet-stream"} if export_format == "docx" else {"text/plain"}
                if response.status_code != 200 or media_type not in expected:
                    raise PassportNewsReadError(
                        "Google не отдаёт публичный экспорт. Проверьте, что документ открывается "
                        "и скачивается по ссылке без входа в аккаунт."
                    )
                headers = HeaderMessage()
                headers["Content-Disposition"] = response.headers.get("Content-Disposition", "")
                filename = headers.get_filename() or ""
                content = bytearray()
                for chunk in response.iter_content(chunk_size=65536):
                    content.extend(chunk)
                    if len(content) > _MAX_PUBLIC_EXPORT_BYTES:
                        raise PassportNewsReadError("Публичный экспорт документа превышает 2 МБ.")
                text = _passport_docx_text(content) if export_format == "docx" else content.decode("utf-8-sig")
                return filename.removesuffix(f".{export_format}"), text
    except (RequestException, UnicodeError, BadZipFile, KeyError, ElementTree.ParseError) as exc:
        raise PassportNewsReadError("Не удалось прочитать публичный экспорт Google Docs.") from exc


def _read_public_passport_report(doc_id: str) -> tuple[date | None, str]:
    try:
        _, text = _download_public_passport_doc(doc_id, export_format="docx")
        report_date, report = latest_passport_report(text)
        if report_date and report:
            return report_date, report
    except PassportNewsReadError:
        logger.info("Публичный экспорт паспортного отчёта в DOCX недоступен.")
    _, text = _download_public_passport_doc(doc_id)
    return latest_passport_report(text)


async def passport_document_title(config: BotConfig, doc_id: str, drive: GoogleDriveManager) -> str:
    if config.PASSPORT_NEWS_SERVICE_ACCOUNT_JSON:
        return await asyncio.to_thread(
            _download_passport_doc, doc_id, config.PASSPORT_NEWS_SERVICE_ACCOUNT_JSON, title_only=True
        )
    try:
        response = await drive._docs_request("GET", f"/documents/{doc_id}", params={"fields": "title"})
        return response.json().get("title", "")
    except GDriveApiError as exc:
        if not str(exc).startswith("HTTP 404"):
            raise
        title, _ = await asyncio.to_thread(_download_public_passport_doc, doc_id)
        return title


async def read_latest_passport_report(config: BotConfig, drive: GoogleDriveManager | None = None) -> tuple[date | None, str]:
    if not config.PASSPORT_NEWS_SERVICE_ACCOUNT_JSON:
        manager = drive or GoogleDriveManager(config)
        try:
            doc_id = parse_passport_doc_id(config.PASSPORT_NEWS_DOC_ID)
            response = await manager._docs_request("GET", f"/documents/{doc_id}", params={"suggestionsViewMode": "PREVIEW_WITHOUT_SUGGESTIONS"})
            return latest_passport_report(_extract_google_doc_text(response.json(), include_links=True, include_dates=True)[0])
        except (RuntimeError, ValueError) as exc:
            if isinstance(exc, GDriveApiError) and str(exc).startswith("HTTP 404"):
                return await asyncio.to_thread(_read_public_passport_report, doc_id)
            raise PassportNewsReadError(f"Чтение через /gdrive: {exc}") from exc
        finally:
            if drive is None:
                await manager.close()
    text = await asyncio.to_thread(
        _download_passport_doc,
        config.PASSPORT_NEWS_DOC_ID,
        config.PASSPORT_NEWS_SERVICE_ACCOUNT_JSON,
    )
    return latest_passport_report(text)


async def _safe_notify(notify: Callable[[str], Awaitable[None]] | None, text: str) -> None:
    if notify is None:
        return
    try:
        await notify(text)
    except Exception:
        logger.exception("Не удалось отправить уведомление о паспортных новостях.")


async def run_passport_news_tick(
    config: BotConfig,
    first_date: date,
    run_time: time,
    publish: Callable[[str], Awaitable[None]],
    *,
    now: Callable[[], datetime] = lambda: datetime.now(PASSPORT_TIMEZONE),
    drive: GoogleDriveManager | None = None,
    settings_current: Callable[[], bool] = lambda: True,
    notify: Callable[[str], Awaitable[None]] | None = None,
    retry_window: timedelta = PASSPORT_NEWS_RETRY_WINDOW,
) -> str:
    local = now().astimezone(PASSPORT_TIMEZONE)
    today = local.date()
    elapsed_days = (today - first_date).days
    if elapsed_days < 0 or elapsed_days % 14 or local.time() < run_time:
        return "skipped"

    state_path = _checked_path(config, today)
    if state_path.exists():
        return "skipped"

    scheduled_at = datetime.combine(today, run_time, tzinfo=PASSPORT_TIMEZONE)
    window_end = min(
        scheduled_at + retry_window,
        datetime.combine(today, time(23, 59), tzinfo=PASSPORT_TIMEZONE),
    )

    report_date, report = await read_latest_passport_report(config, drive)
    current_local = now().astimezone(PASSPORT_TIMEZONE)
    if current_local.date() != today or not settings_current():
        return "skipped"

    if report_date == today and report:
        # Claim the slot before sending. A Telegram timeout can leave delivery uncertain.
        state_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            state_path.touch(mode=0o600, exist_ok=False)
        except FileExistsError:
            return "skipped"
        await publish(format_passport_news_message(report_date, report))
        await _safe_notify(notify, f"✅ <b>Паспортные новости опубликованы</b> за {today:%d.%m.%Y}.")
        return "published"

    if current_local >= window_end:
        state_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            state_path.touch(mode=0o600, exist_ok=False)
        except FileExistsError:
            return "skipped"
        await _safe_notify(
            notify,
            f"⚠️ <b>Паспортные новости не опубликованы:</b> за {today:%d.%m.%Y} "
            "отчёт не появился в Google Документе за отведённое время.",
        )
        return "missed"
    return "waiting"


async def passport_news_scheduler_loop(
    config: BotConfig,
    publish: Callable[[int, str], Awaitable[None]],
    drive: GoogleDriveManager | None = None,
    notify: Callable[[str], Awaitable[None]] | None = None,
) -> None:
    last_attempt_at: datetime | None = None
    error_notified_date: date | None = None
    while True:
        now_local = datetime.now(PASSPORT_TIMEZONE)
        today = now_local.date()
        try:
            settings = load_passport_news_settings(config)
            channel_id = settings.channel_id
            should_attempt = (
                last_attempt_at is None
                or last_attempt_at.date() != today
                or (now_local - last_attempt_at) >= PASSPORT_NEWS_RETRY_INTERVAL
            )
            if settings.enabled and settings.is_ready(config) and channel_id is not None and should_attempt:
                tick_kwargs: dict = {
                    "drive": drive,
                    "settings_current": lambda: load_passport_news_settings(config) == settings,
                }
                if notify is not None:
                    tick_kwargs["notify"] = notify
                result = await run_passport_news_tick(
                    replace(config, PASSPORT_NEWS_DOC_ID=settings.doc_id),
                    settings.first_date,
                    settings.run_time,
                    lambda text: publish(channel_id, text),
                    **tick_kwargs,
                )
                if result in ("waiting", "published", "missed"):
                    last_attempt_at = now_local
        except PassportNewsReadError as exc:
            last_attempt_at = now_local
            logger.warning("Паспортные новости: %s", exc)
            if error_notified_date != today:
                error_notified_date = today
                await _safe_notify(
                    notify,
                    f"⚠️ <b>Паспортные новости:</b> не удалось прочитать Google Документ "
                    f"({html.escape(str(exc))}). Повторю проверку позже.",
                )
        except Exception:
            logger.exception("Ошибка при обработке выпуска паспортных новостей.")
        await asyncio.sleep(60)
