import asyncio
from datetime import date, datetime, time
import json
import logging
import re
from typing import Awaitable, Callable
from zoneinfo import ZoneInfo

from google.auth.exceptions import GoogleAuthError
from google.auth.transport.requests import AuthorizedSession
from google.oauth2.service_account import Credentials
from requests.exceptions import RequestException

from src.config import BotConfig, DEFAULT_BOT_TIMEZONE
from src.gdrive_client import _extract_google_doc_text

logger = logging.getLogger(__name__)
PASSPORT_TIMEZONE = ZoneInfo(DEFAULT_BOT_TIMEZONE)
_DOC_ID = re.compile(r"[A-Za-z0-9_-]+")
_DOC_URL = re.compile(r"https://docs\.google\.com/document/d/([A-Za-z0-9_-]+)(?:[/?#].*)?")
_REPORT_HEADER = re.compile(r"^[ \t]*Дата отч[её]та:[ \t]*([^\n]*)$", re.IGNORECASE | re.MULTILINE)


class PassportNewsReadError(Exception):
    pass


def _parse_report_date(raw: str) -> date:
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", raw):
        raise ValueError("Ожидается дата в формате YYYY-MM-DD.")
    return date.fromisoformat(raw)


def latest_passport_report(text: str) -> tuple[date | None, str]:
    last_header = None
    for header in _REPORT_HEADER.finditer(text):
        last_header = header
    if last_header is None:
        return None, ""
    try:
        report_date = _parse_report_date(last_header.group(1).strip())
    except ValueError:
        return None, ""
    return report_date, text[last_header.end():].strip()


def _download_passport_doc(doc_ref: str, service_account_json: str) -> str:
    url_match = _DOC_URL.fullmatch(doc_ref)
    doc_id = url_match.group(1) if url_match else doc_ref
    if not _DOC_ID.fullmatch(doc_id) or not service_account_json:
        raise PassportNewsReadError("Укажи Google Doc и сервисный аккаунт в настройках бота.")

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
                params={"suggestionsViewMode": "PREVIEW_WITHOUT_SUGGESTIONS"},
                timeout=25,
                allow_redirects=False,
            )
            if response.status_code != 200:
                raise PassportNewsReadError(f"Google Docs API вернул HTTP {response.status_code}.")
            payload = response.json()
    except (GoogleAuthError, RequestException, ValueError) as exc:
        raise PassportNewsReadError("Не удалось прочитать Google Doc.") from exc
    return _extract_google_doc_text(payload, include_links=True)[0]


async def read_latest_passport_report(config: BotConfig) -> tuple[date | None, str]:
    text = await asyncio.to_thread(
        _download_passport_doc,
        config.PASSPORT_NEWS_DOC_ID,
        config.PASSPORT_NEWS_SERVICE_ACCOUNT_JSON,
    )
    return latest_passport_report(text)


async def run_passport_news_tick(
    config: BotConfig,
    first_date: date,
    run_time: time,
    publish: Callable[[str], Awaitable[None]],
    *,
    now: Callable[[], datetime] = lambda: datetime.now(PASSPORT_TIMEZONE),
) -> None:
    local = now().astimezone(PASSPORT_TIMEZONE)
    today = local.date()
    elapsed_days = (today - first_date).days
    if elapsed_days < 0 or elapsed_days % 14 or local.time() < run_time:
        return

    state_path = config.STORAGE_DIR / "passport_news" / today.isoformat()
    if state_path.exists():
        return

    report_date, report = await read_latest_passport_report(config)
    if now().astimezone(PASSPORT_TIMEZONE).date() != today:
        return

    # Claim the slot before sending. A Telegram timeout can leave delivery uncertain.
    state_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        state_path.touch(mode=0o600, exist_ok=False)
    except FileExistsError:
        return
    if report_date != today or not report:
        return
    await publish(f"Дата отчёта: {today.isoformat()}\n\n{report}")


async def passport_news_scheduler_loop(
    config: BotConfig, publish: Callable[[str], Awaitable[None]]
) -> None:
    if config.PASSPORT_NEWS_CHANNEL_ID is None:
        return
    if not config.PASSPORT_NEWS_DOC_ID or not config.PASSPORT_NEWS_SERVICE_ACCOUNT_JSON:
        logger.error("Паспортные новости отключены: укажите Google Doc и сервисный аккаунт.")
        return
    try:
        first_date = _parse_report_date(config.PASSPORT_NEWS_FIRST_DATE)
        if not re.fullmatch(r"[0-9]{2}:[0-9]{2}", config.PASSPORT_NEWS_RUN_TIME):
            raise ValueError("Ожидается время в формате HH:MM.")
        run_time = time.fromisoformat(config.PASSPORT_NEWS_RUN_TIME)
    except ValueError:
        logger.error("Паспортные новости отключены: проверьте дату и время первого выпуска.")
        return
    if not str(config.PASSPORT_NEWS_CHANNEL_ID).startswith("-100"):
        logger.error("Паспортные новости отключены: укажите ID канала в PASSPORT_NEWS_CHANNEL_ID.")
        return

    while True:
        try:
            await run_passport_news_tick(config, first_date, run_time, publish)
        except PassportNewsReadError as exc:
            logger.warning("Паспортные новости: %s", exc)
        except Exception:
            logger.exception("Ошибка при обработке выпуска паспортных новостей.")
        await asyncio.sleep(60)
