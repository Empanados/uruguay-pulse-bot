import asyncio
import base64
from dataclasses import dataclass, field
from email.generator import _make_boundary
import hashlib
import hmac
import inspect
import json
import logging
from pathlib import Path
import random
import re
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, quote, urlencode, urlparse

import aiohttp

from src.atomic_io import atomic_write_json
from src.config import BotConfig
from src.notebook_export import LiveDocEntry, render_live_doc_header

logger = logging.getLogger(__name__)

GOOGLE_OAUTH_AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
GOOGLE_OAUTH_TOKEN_URL = "https://oauth2.googleapis.com/token"
GOOGLE_OAUTH_REVOKE_URL = "https://oauth2.googleapis.com/revoke"
GOOGLE_DRIVE_API_BASE = "https://www.googleapis.com/drive/v3"
GOOGLE_DRIVE_UPLOAD_BASE = "https://www.googleapis.com/upload/drive/v3"
GOOGLE_DOCS_API_BASE = "https://docs.googleapis.com/v1"
GOOGLE_DOC_MIME = "application/vnd.google-apps.document"
GOOGLE_DOC_HARD_CHAR_CAP = 1_000_000
GOOGLE_DOC_INSERT_CHUNK_CHARS = 150_000
GOOGLE_DESKTOP_REDIRECT_URI = "http://localhost"
DRIVE_FOLDER_MIME = "application/vnd.google-apps.folder"
MARKDOWN_MIME = "text/markdown"
MULTIPART_THRESHOLD_BYTES = 4 * 1024 * 1024  # 4 MiB
RESUMABLE_CHUNK_SIZE = 4 * 1024 * 1024       # 4 MiB (кратно 256 KiB, как требует Drive API)
PENDING_OAUTH_TTL_SECONDS = 900.0            # 15 минут на подтверждение OAuth
FOLDER_META_CACHE_TTL_SECONDS = 300.0        # 5 минут кэш валидации папок Drive
_DOCS_METRICS_FIELDS = (
    "body/content(endIndex,paragraph/elements/textRun/content,"
    "table/tableRows/tableCells/content,tableOfContents/content)"
)
_RANGE_HEADER_RE = re.compile(r"bytes=(\d+)-(\d+)", re.IGNORECASE)
_SAFE_DRIVE_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")


def _safe_drive_id(raw_id: str) -> str:
    cleaned = str(raw_id or "").strip()
    if not cleaned or not _SAFE_DRIVE_ID_RE.fullmatch(cleaned) or cleaned in (".", ".."):
        raise GDriveApiError(f"Некорректный идентификатор файла Google Drive: {raw_id!r}")
    return quote(cleaned, safe="")


def _parse_retry_after(headers: Dict[str, str], default_delay: float) -> float:
    raw = (headers.get("retry-after") or "").strip()
    if raw:
        try:
            val = float(raw)
            if val > 0:
                return min(60.0, val)
        except ValueError:
            pass
    return default_delay


class GDriveNotConfiguredError(RuntimeError):
    """Не заданы GOOGLE_CLIENT_ID или GOOGLE_CLIENT_SECRET."""


class GDriveNotAuthorizedError(RuntimeError):
    """Аккаунт Google Диска не подключён или токен отозван."""


class GDriveApiError(RuntimeError):
    """Ошибка взаимодействия с Google Drive / OAuth API."""


class GDocsApiDisabledError(GDriveApiError):
    """Google Docs API не включён в проекте Google Cloud."""


@dataclass
class HttpResponse:
    status: int
    headers: Dict[str, str]
    body: bytes

    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")

    def json(self) -> Dict[str, Any]:
        if not self.body:
            return {}
        try:
            parsed = json.loads(self.body.decode("utf-8"))
            return parsed if isinstance(parsed, dict) else {"data": parsed}
        except (ValueError, UnicodeDecodeError):
            return {"raw": self.text()}


class AiohttpTransport:
    """Асинхронный HTTP-клиент поверх aiohttp с переиспользованием пула соединений и таймаутами."""

    def __init__(self, timeout_seconds: float = 180.0) -> None:
        self._timeout = aiohttp.ClientTimeout(total=timeout_seconds)
        self._session: Optional[aiohttp.ClientSession] = None
        self._session_loop: Optional[asyncio.AbstractEventLoop] = None
        self._lock: Optional[asyncio.Lock] = None
        self._lock_loop: Optional[asyncio.AbstractEventLoop] = None

    def _get_lock(self, running_loop: asyncio.AbstractEventLoop) -> asyncio.Lock:
        if self._lock is None or self._lock_loop is not running_loop:
            self._lock = asyncio.Lock()
            self._lock_loop = running_loop
        return self._lock

    async def _get_session(self) -> aiohttp.ClientSession:
        running_loop = asyncio.get_running_loop()
        if (
            self._session is not None
            and not self._session.closed
            and self._session_loop is running_loop
        ):
            return self._session
        async with self._get_lock(running_loop):
            if (
                self._session is None
                or self._session.closed
                or self._session_loop is not running_loop
            ):
                if (
                    self._session is not None
                    and not self._session.closed
                    and self._session_loop is running_loop
                ):
                    try:
                        await self._session.close()
                    except Exception:
                        pass
                connector = aiohttp.TCPConnector(
                    limit=4,
                    keepalive_timeout=30.0,
                    enable_cleanup_closed=True,
                )
                self._session = aiohttp.ClientSession(timeout=self._timeout, connector=connector)
                self._session_loop = running_loop
            return self._session

    async def close(self) -> None:
        if self._session is not None and not self._session.closed:
            try:
                await self._session.close()
            except Exception:
                pass
        self._session = None
        self._session_loop = None

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, str]] = None,
        data: Optional[bytes] = None,
        json_data: Optional[Dict[str, Any]] = None,
    ) -> HttpResponse:
        session = await self._get_session()
        async with session.request(
            method=method,
            url=url,
            headers=headers,
            params=params,
            data=data,
            json=json_data,
        ) as resp:
            body = await resp.read()
            lower_headers = {str(k).lower(): str(v) for k, v in resp.headers.items()}
            return HttpResponse(status=resp.status, headers=lower_headers, body=body)


@dataclass
class PendingOAuthSession:
    user_id: int
    state: str
    code_verifier: str
    created_at: float


@dataclass
class GDriveStatus:
    configured: bool
    authorized: bool
    owner_email: Optional[str] = None
    root_folder_id: Optional[str] = None
    root_folder_name: Optional[str] = None
    root_folder_url: Optional[str] = None
    scopes: str = ""
    error: Optional[str] = None


@dataclass
class GDriveUploadedFile:
    name: str
    file_id: str
    url: str
    size_bytes: int
    action: str  # "created" | "updated"


@dataclass
class GDriveUploadResult:
    username: str
    root_folder_id: str
    root_folder_name: str
    root_folder_url: str
    chat_folder_id: str
    chat_folder_url: str
    files: List[GDriveUploadedFile] = field(default_factory=list)
    trashed_stale_count: int = 0


@dataclass
class GDriveLiveDoc:
    file_id: str
    name: str
    url: str
    part_number: int
    created: bool = True
    added_entries: int = 0
    added_chars: int = 0
    added_words: int = 0
    first_msg_id: int = 0
    last_msg_id: int = 0
    doc_chars: int = 0
    doc_words: int = 0


@dataclass
class GDriveLiveSyncResult:
    root_folder_id: str
    root_folder_name: str
    root_folder_url: str
    chat_folder_id: str
    chat_folder_url: str
    active_doc_id: str
    active_doc_name: str
    active_doc_url: str
    active_doc_part: int
    last_committed_msg_id: int
    appended_entries: int
    appended_words: int
    docs_touched: List[GDriveLiveDoc] = field(default_factory=list)
    active_doc_chars: int = 0
    active_doc_words: int = 0


def _google_doc_char_len(text: str) -> int:
    """Количество UTF-16 кодовых единиц (как в индексации Google Docs)."""
    if not text:
        return 0
    return len(text.encode("utf-16-le")) // 2


def _is_docs_api_disabled_message(text: str) -> bool:
    low = (text or "").lower()
    return (
        "docs.googleapis.com" in low
        or "accessnotconfigured" in low
        or "service_disabled" in low
        or ("google docs api" in low and ("disabled" in low or "not been used" in low))
    )


def _extract_google_doc_metrics(doc_payload: Dict[str, Any]) -> Tuple[int, int]:
    """Потоково вычисляет (utf16_chars, word_count) Google Документа без склейки всего текста в RAM."""
    max_end_index = 1
    utf16_total = 0
    word_count = 0
    in_word = False

    def _consume_text(content: str) -> None:
        nonlocal utf16_total, word_count, in_word
        if not content:
            return
        utf16_total += _google_doc_char_len(content)
        words = content.split()
        if not words:
            in_word = False
            return
        starts_space = content[0].isspace()
        ends_space = content[-1].isspace()
        if in_word and not starts_space:
            # Продолжение предыдущего слова через границу textRun
            word_count += len(words) - 1
        else:
            word_count += len(words)
        in_word = not ends_space

    def _walk_elements(elements: Any) -> None:
        nonlocal max_end_index
        if not isinstance(elements, list):
            return
        for el in elements:
            if not isinstance(el, dict):
                continue
            end_idx = el.get("endIndex")
            if isinstance(end_idx, int) and end_idx > max_end_index:
                max_end_index = end_idx
            para = el.get("paragraph")
            if isinstance(para, dict):
                for pe in para.get("elements") or []:
                    if isinstance(pe, dict):
                        text_run = pe.get("textRun")
                        if isinstance(text_run, dict):
                            content = text_run.get("content")
                            if isinstance(content, str):
                                _consume_text(content)
            table = el.get("table")
            if isinstance(table, dict):
                for row in table.get("tableRows") or []:
                    if isinstance(row, dict):
                        for cell in row.get("tableCells") or []:
                            if isinstance(cell, dict):
                                _walk_elements(cell.get("content"))
            toc = el.get("tableOfContents")
            if isinstance(toc, dict):
                _walk_elements(toc.get("content"))

    body = doc_payload.get("body")
    if isinstance(body, dict):
        _walk_elements(body.get("content"))

    utf16_len = max(utf16_total, max(0, max_end_index - 1))
    return utf16_len, word_count


def _extract_google_doc_text(
    doc_payload: Dict[str, Any], *, include_links: bool = False, include_dates: bool = False
) -> Tuple[str, int]:
    """Извлекает текст тела Google Документа и оценивает его UTF-16 длину."""
    parts: List[str] = []
    link_suffixes: Dict[int, Tuple[str, str]] = {}
    max_end_index = 1

    def _walk_elements(elements: Any) -> None:
        nonlocal max_end_index
        if not isinstance(elements, list):
            return
        for el in elements:
            if not isinstance(el, dict):
                continue
            end_idx = el.get("endIndex")
            if isinstance(end_idx, int) and end_idx > max_end_index:
                max_end_index = end_idx
            para = el.get("paragraph")
            if isinstance(para, dict):
                for pe in para.get("elements") or []:
                    if isinstance(pe, dict):
                        if include_dates:
                            date_element = pe.get("dateElement") or {}
                            date_properties = date_element.get("dateElementProperties") or {}
                            display_date = date_properties.get("displayText")
                            if isinstance(display_date, str):
                                parts.append(display_date)
                        text_run = pe.get("textRun")
                        if isinstance(text_run, dict):
                            content = text_run.get("content")
                            if isinstance(content, str):
                                if include_links:
                                    style = text_run.get("textStyle") or {}
                                    link = style.get("link") or {}
                                    url = link.get("url")
                                    if isinstance(url, str) and url.startswith(("https://", "http://")):
                                        link_suffixes[len(parts)] = (content, url)
                                parts.append(content)
            table = el.get("table")
            if isinstance(table, dict):
                for row in table.get("tableRows") or []:
                    if isinstance(row, dict):
                        for cell in row.get("tableCells") or []:
                            if isinstance(cell, dict):
                                _walk_elements(cell.get("content"))
            toc = el.get("tableOfContents")
            if isinstance(toc, dict):
                _walk_elements(toc.get("content"))

    body = doc_payload.get("body")
    if isinstance(body, dict):
        _walk_elements(body.get("content"))

    full_text = "".join(parts)
    utf16_len = max(_google_doc_char_len(full_text), max(0, max_end_index - 1))
    if link_suffixes:
        for index, (content, url) in link_suffixes.items():
            label = content.rstrip()
            if label and url not in label:
                parts[index] = f"{label} ({url}){content[len(label):]}"
        full_text = "".join(parts)
    return full_text, utf16_len


def _split_text_chunks(text: str, max_chars: int = GOOGLE_DOC_INSERT_CHUNK_CHARS) -> List[str]:
    """Режет большой текст по границам строк на безопасные части для batchUpdate."""
    if not text:
        return []
    if _google_doc_char_len(text) <= max_chars:
        return [text]

    chunks: List[str] = []
    buf: List[str] = []
    buf_len = 0
    for line in text.splitlines(keepends=True):
        line_len = _google_doc_char_len(line)
        if line_len > max_chars:
            if buf:
                chunks.append("".join(buf))
                buf = []
                buf_len = 0
            start = 0
            while start < len(line):
                step = max(1, max_chars // 2)
                chunks.append(line[start : start + step])
                start += step
            continue
        if buf and (buf_len + line_len) > max_chars:
            chunks.append("".join(buf))
            buf = [line]
            buf_len = line_len
        else:
            buf.append(line)
            buf_len += line_len
    if buf:
        chunks.append("".join(buf))
    return chunks


def _drive_escape_q(value: str) -> str:
    return value.replace("\\", "\\\\").replace("'", "\\'")


def _extract_drive_error_message(resp: HttpResponse) -> str:
    payload = resp.json()
    err = payload.get("error")
    if isinstance(err, dict):
        msg = err.get("message") or err.get("status") or json.dumps(err, ensure_ascii=False)
        return f"HTTP {resp.status}: {msg}"
    if isinstance(err, str):
        desc = payload.get("error_description")
        return f"{err}: {desc}" if desc else err
    raw = resp.text().strip()
    return f"HTTP {resp.status}: {raw[:300]}" if raw else f"HTTP {resp.status}"


def _build_pkce_pair() -> Tuple[str, str]:
    import secrets

    verifier = secrets.token_urlsafe(48)
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return verifier, challenge


def parse_oauth_callback_input(raw_input: str, expected_state: Optional[str] = None) -> str:
    """Извлекает authorization code из вставленного redirect URL или сырой строки кода."""
    cleaned = (raw_input or "").strip()
    if not cleaned:
        raise ValueError("Пустой ввод. Вставьте полную ссылку из адресной строки (http://localhost/?code=...) или сам код.")

    if (
        cleaned.startswith(("http://", "https://", "localhost"))
        or "code=" in cleaned
        or "error=" in cleaned
    ):
        url_str = cleaned
        if not url_str.startswith(("http://", "https://")):
            if url_str.startswith("localhost"):
                url_str = f"http://{url_str}"
            elif "?" in url_str:
                url_str = f"http://localhost/?{url_str.split('?', 1)[1]}"
            else:
                url_str = f"http://localhost/?{url_str.lstrip('/?')}"

        parsed = urlparse(url_str)
        qs = parse_qs(parsed.query)
        if "error" in qs and qs["error"]:
            err_code = qs["error"][0]
            err_desc = (qs.get("error_description") or [""])[0]
            detail = f" ({err_desc})" if err_desc else ""
            raise GDriveApiError(f"Google отклонил доступ: {err_code}{detail}.")

        if expected_state:
            actual_state = (qs.get("state") or [""])[0]
            if not actual_state or not hmac.compare_digest(actual_state, expected_state):
                raise GDriveApiError(
                    "Неверный или отсутствующий параметр state у ссылки авторизации. Запустите подключение Google Диска заново."
                )

        code = (qs.get("code") or [""])[0].strip()
        if not code:
            raise ValueError(
                "В этой ссылке не найден параметр code=. Скопируйте адресную строку целиком после редиректа на localhost."
            )
        return code

    if any(ch.isspace() for ch in cleaned):
        raise ValueError(
            "Похоже, это не ссылка и не OAuth-код. Скопируйте полную ссылку вида http://localhost/?code=... или сам код."
        )
    return cleaned


class GoogleDriveManager:
    """Управляет OAuth 2.0 токенами и идемпотентной выгрузкой .md в подпапки Google Диска."""

    def __init__(
        self,
        config: BotConfig,
        transport: Optional[Any] = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.config = config
        self._transport = transport or AiohttpTransport()
        self._clock = clock
        self._token_lock = asyncio.Lock()
        self._config_lock = asyncio.Lock()
        self._pending: Dict[int, PendingOAuthSession] = {}
        self._json_cache: Dict[Path, Tuple[Tuple[int, int, int], Dict[str, Any]]] = {}
        self._verified_root_ts: float = 0.0
        self._verified_root_meta: Optional[Dict[str, Any]] = None
        self._verified_subfolders: Dict[str, Tuple[float, Dict[str, Any]]] = {}

    async def close(self) -> None:
        self._verified_root_ts = 0.0
        self._verified_root_meta = None
        self._verified_subfolders.clear()
        close_fn = getattr(self._transport, "close", None)
        if callable(close_fn):
            res = close_fn()
            if inspect.isawaitable(res):
                await res

    def has_credentials(self) -> bool:
        return bool(self.config.GOOGLE_CLIENT_ID and self.config.GOOGLE_CLIENT_SECRET)

    def _require_credentials(self) -> Tuple[str, str]:
        if not self.has_credentials():
            raise GDriveNotConfiguredError(
                "Не заданы GOOGLE_CLIENT_ID и GOOGLE_CLIENT_SECRET в переменных окружения."
            )
        return self.config.GOOGLE_CLIENT_ID, self.config.GOOGLE_CLIENT_SECRET

    def _load_json_file(self, path: Path) -> Dict[str, Any]:
        if not path.exists():
            self._json_cache.pop(path, None)
            return {}
        try:
            st = path.stat()
            stat_key = (st.st_mtime_ns, st.st_size, st.st_ino)
        except OSError:
            stat_key = None
        cached = self._json_cache.get(path)
        if stat_key is not None and cached is not None and cached[0] == stat_key:
            return json.loads(json.dumps(cached[1]))
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            result = data if isinstance(data, dict) else {}
            if stat_key is not None:
                self._json_cache[path] = (stat_key, json.loads(json.dumps(result)))
            return result
        except Exception as e:
            logger.warning("Не удалось прочитать %s: %s", path, e)
            return {}

    def _save_json_file(self, path: Path, payload: Dict[str, Any]) -> None:
        atomic_write_json(path, payload, mode=0o600)
        try:
            st = path.stat()
            self._json_cache[path] = ((st.st_mtime_ns, st.st_size, st.st_ino), json.loads(json.dumps(payload)))
        except OSError:
            self._json_cache.pop(path, None)

    def _save_token_data(self, payload: Dict[str, Any]) -> None:
        self._save_json_file(self.config.GDRIVE_TOKEN_PATH, payload)

    def _load_token_data(self) -> Dict[str, Any]:
        return self._load_json_file(self.config.GDRIVE_TOKEN_PATH)

    def _save_drive_config(self, payload: Dict[str, Any]) -> None:
        self._save_json_file(self.config.GDRIVE_CONFIG_PATH, payload)

    def _load_drive_config(self) -> Dict[str, Any]:
        return self._load_json_file(self.config.GDRIVE_CONFIG_PATH)

    def has_authorized_token(self) -> bool:
        data = self._load_token_data()
        return bool(data.get("refresh_token")) and not bool(data.get("revoked"))

    def get_cached_status(self) -> GDriveStatus:
        drive_cfg = self._load_drive_config()
        token_data = self._load_token_data()
        authorized = bool(token_data.get("refresh_token")) and not bool(token_data.get("revoked"))
        return GDriveStatus(
            configured=self.has_credentials(),
            authorized=authorized,
            owner_email=drive_cfg.get("owner_email") or token_data.get("owner_email"),
            root_folder_id=drive_cfg.get("root_folder_id"),
            root_folder_name=drive_cfg.get("root_folder_name") or self.config.GOOGLE_DRIVE_FOLDER_NAME,
            root_folder_url=drive_cfg.get("root_folder_url"),
            scopes=token_data.get("scope") or self.config.GOOGLE_DRIVE_SCOPES,
            error=token_data.get("error"),
        )

    def start_oauth(self, user_id: int) -> str:
        import secrets

        client_id, _ = self._require_credentials()
        state = secrets.token_urlsafe(16)
        verifier, challenge = _build_pkce_pair()
        self._pending[user_id] = PendingOAuthSession(
            user_id=user_id,
            state=state,
            code_verifier=verifier,
            created_at=self._clock(),
        )
        params = {
            "client_id": client_id,
            "redirect_uri": GOOGLE_DESKTOP_REDIRECT_URI,
            "response_type": "code",
            "scope": self.config.GOOGLE_DRIVE_SCOPES,
            "access_type": "offline",
            "prompt": "consent",
            "include_granted_scopes": "true",
            "state": state,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
        }
        return f"{GOOGLE_OAUTH_AUTH_URL}?{urlencode(params)}"

    def cancel_pending_oauth(self, user_id: int) -> None:
        self._pending.pop(user_id, None)

    def has_pending_oauth(self, user_id: int) -> bool:
        pending = self._pending.get(user_id)
        if pending is None:
            return False
        if (self._clock() - pending.created_at) > PENDING_OAUTH_TTL_SECONDS:
            self._pending.pop(user_id, None)
            return False
        return True

    async def complete_oauth(self, user_id: int, raw_input: str) -> GDriveStatus:
        client_id, client_secret = self._require_credentials()
        pending = self._pending.get(user_id)
        if pending is None or (self._clock() - pending.created_at) > PENDING_OAUTH_TTL_SECONDS:
            self._pending.pop(user_id, None)
            raise GDriveNotAuthorizedError(
                "Сессия авторизации Google устарела или не найдена. Нажмите «Подключить Google Диск» заново."
            )

        code = parse_oauth_callback_input(raw_input, expected_state=pending.state)
        form = urlencode(
            {
                "client_id": client_id,
                "client_secret": client_secret,
                "code": code,
                "code_verifier": pending.code_verifier,
                "redirect_uri": GOOGLE_DESKTOP_REDIRECT_URI,
                "grant_type": "authorization_code",
            }
        ).encode("utf-8")

        resp = await self._transport.request(
            "POST",
            GOOGLE_OAUTH_TOKEN_URL,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            data=form,
        )
        if resp.status >= 400:
            raise GDriveApiError(f"Не удалось получить токен Google OAuth ({_extract_drive_error_message(resp)})")

        payload = resp.json()
        async with self._token_lock:
            existing = self._load_token_data()
            refresh_token = str(payload.get("refresh_token") or existing.get("refresh_token") or "").strip()
            access_token = str(payload.get("access_token") or "").strip()
            if not refresh_token or not access_token:
                raise GDriveApiError(
                    "Google не вернул refresh_token. Повторите вход, нажав «Разрешить» на экране доступа."
                )

            expires_in = int(payload.get("expires_in") or 3600)
            token_record = {
                "refresh_token": refresh_token,
                "access_token": access_token,
                "expires_at": self._clock() + max(60, expires_in),
                "token_type": str(payload.get("token_type") or "Bearer"),
                "scope": str(payload.get("scope") or self.config.GOOGLE_DRIVE_SCOPES),
                "revoked": False,
                "error": None,
            }
            self._save_token_data(token_record)
            self._pending.pop(user_id, None)

        self._verified_root_ts = 0.0
        self._verified_root_meta = None
        self._verified_subfolders.clear()
        await self.ensure_root_folder()
        return self.get_cached_status()

    async def disconnect(self, revoke_remote: bool = True) -> bool:
        async with self._token_lock:
            token_data = self._load_token_data()
            refresh_token = str(token_data.get("refresh_token") or "").strip()
            had_file = self.config.GDRIVE_TOKEN_PATH.exists()

            if revoke_remote and refresh_token:
                try:
                    await self._transport.request(
                        "POST",
                        GOOGLE_OAUTH_REVOKE_URL,
                        headers={"Content-Type": "application/x-www-form-urlencoded"},
                        data=urlencode({"token": refresh_token}).encode("utf-8"),
                    )
                except Exception as e:
                    logger.warning("Не удалось отозвать токен Google удалённо: %s", e)

            self.config.GDRIVE_TOKEN_PATH.unlink(missing_ok=True)
            self._json_cache.pop(self.config.GDRIVE_TOKEN_PATH, None)
            self._verified_root_ts = 0.0
            self._verified_root_meta = None
            self._verified_subfolders.clear()
            return had_file

    async def _refresh_access_token_locked(self) -> str:
        client_id, client_secret = self._require_credentials()
        token_data = self._load_token_data()
        refresh_token = str(token_data.get("refresh_token") or "").strip()
        if not refresh_token or token_data.get("revoked"):
            raise GDriveNotAuthorizedError(
                "Google Диск не подключён. Откройте /gdrive и авторизуйтесь."
            )

        form = urlencode(
            {
                "client_id": client_id,
                "client_secret": client_secret,
                "refresh_token": refresh_token,
                "grant_type": "refresh_token",
            }
        ).encode("utf-8")

        resp = await self._transport.request(
            "POST",
            GOOGLE_OAUTH_TOKEN_URL,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            data=form,
        )
        if resp.status >= 400:
            payload = resp.json()
            err = str(payload.get("error") or "")
            msg = _extract_drive_error_message(resp)
            if err == "invalid_grant":
                token_data["revoked"] = True
                token_data["access_token"] = ""
                token_data["expires_at"] = 0
                token_data["error"] = "Токен доступа Google отозван или истёк"
                self._save_token_data(token_data)
                raise GDriveNotAuthorizedError(
                    "Доступ к Google Диску истёк или был отозван (invalid_grant). "
                    "Переподключите аккаунт через /gdrive."
                )
            raise GDriveApiError(f"Ошибка обновления токена Google: {msg}")

        payload = resp.json()
        access_token = str(payload.get("access_token") or "").strip()
        if not access_token:
            raise GDriveApiError("Google OAuth вернул пустой access_token при обновлении.")

        expires_in = int(payload.get("expires_in") or 3600)
        token_data["access_token"] = access_token
        token_data["expires_at"] = self._clock() + max(60, expires_in)
        if payload.get("scope"):
            token_data["scope"] = str(payload["scope"])
        token_data["revoked"] = False
        token_data["error"] = None
        self._save_token_data(token_data)
        return access_token

    async def get_access_token(self, force_refresh: bool = False) -> str:
        async with self._token_lock:
            token_data = self._load_token_data()
            refresh_token = str(token_data.get("refresh_token") or "").strip()
            if not refresh_token or token_data.get("revoked"):
                raise GDriveNotAuthorizedError(
                    "Google Диск не подключён. Откройте /gdrive и авторизуйтесь."
                )
            cached = str(token_data.get("access_token") or "").strip()
            expires_at = float(token_data.get("expires_at") or 0.0)
            if not force_refresh and cached and expires_at > (self._clock() + 60.0):
                return cached
            return await self._refresh_access_token_locked()

    async def _drive_request(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, str]] = None,
        data: Optional[bytes] = None,
        json_data: Optional[Dict[str, Any]] = None,
        expected_statuses: Tuple[int, ...] = (200, 201),
    ) -> HttpResponse:
        already_refreshed = False
        force_refresh_next = False
        last_exc: Optional[Exception] = None
        max_attempts = 4

        for attempt in range(max_attempts):
            token = await self.get_access_token(force_refresh=force_refresh_next)
            force_refresh_next = False
            req_headers = dict(headers or {})
            req_headers["Authorization"] = f"Bearer {token}"

            try:
                resp = await self._transport.request(
                    method,
                    url,
                    headers=req_headers,
                    params=params,
                    data=data,
                    json_data=json_data,
                )
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                err_desc = str(exc) or type(exc).__name__
                last_exc = GDriveApiError(f"Сетевая ошибка Google API: {err_desc}")
                if attempt + 1 < max_attempts:
                    delay = min(16.0, (0.75 * (2**attempt)) + random.uniform(0.0, 0.3))
                    await asyncio.sleep(delay)
                    continue
                raise last_exc from exc

            if resp.status == 401 and not already_refreshed:
                already_refreshed = True
                force_refresh_next = True
                continue

            if resp.status in (429, 500, 502, 503, 504) and attempt + 1 < max_attempts:
                last_exc = GDriveApiError(_extract_drive_error_message(resp))
                base_delay = (1.0 * (2**attempt)) + random.uniform(0.0, 0.4)
                await asyncio.sleep(_parse_retry_after(resp.headers, min(20.0, base_delay)))
                continue

            if resp.status in expected_statuses:
                return resp

            raise GDriveApiError(_extract_drive_error_message(resp))

        if last_exc is not None:
            raise last_exc
        raise GDriveApiError("Не удалось выполнить запрос к Google Drive API.")

    def _folder_url(self, folder_id: str, web_view_link: Optional[str] = None) -> str:
        return (web_view_link or "").strip() or f"https://drive.google.com/drive/folders/{folder_id}"

    async def _get_file_metadata(self, file_id: str, fields: str) -> Optional[Dict[str, Any]]:
        safe_id = _safe_drive_id(file_id)
        try:
            resp = await self._drive_request(
                "GET",
                f"{GOOGLE_DRIVE_API_BASE}/files/{safe_id}",
                params={"fields": fields, "supportsAllDrives": "true"},
                expected_statuses=(200,),
            )
            return resp.json()
        except GDriveApiError as e:
            if "HTTP 404:" in str(e):
                return None
            raise

    async def _query_files(self, q: str, fields: str, order_by: str = "createdTime asc") -> List[Dict[str, Any]]:
        collected: List[Dict[str, Any]] = []
        page_token: Optional[str] = None
        while True:
            params: Dict[str, str] = {
                "q": q,
                "fields": f"nextPageToken,files({fields})",
                "pageSize": "100",
                "orderBy": order_by,
                "supportsAllDrives": "true",
                "includeItemsFromAllDrives": "true",
            }
            if page_token:
                params["pageToken"] = page_token
            resp = await self._drive_request(
                "GET",
                f"{GOOGLE_DRIVE_API_BASE}/files",
                params=params,
                expected_statuses=(200,),
            )
            payload = resp.json()
            for item in payload.get("files") or []:
                if isinstance(item, dict):
                    collected.append(item)
            page_token = payload.get("nextPageToken")
            if not page_token:
                break
        return collected

    async def ensure_root_folder(self, *, force_verify: bool = False) -> Dict[str, Any]:
        """Находит или создаёт корневую папку бота в Google Drive (безопасный scope drive.file)."""
        now = self._clock()
        if (
            not force_verify
            and self._verified_root_meta is not None
            and (now - self._verified_root_ts) < FOLDER_META_CACHE_TTL_SECONDS
        ):
            return dict(self._verified_root_meta)

        async with self._config_lock:
            now = self._clock()
            if (
                not force_verify
                and self._verified_root_meta is not None
                and (now - self._verified_root_ts) < FOLDER_META_CACHE_TTL_SECONDS
            ):
                return dict(self._verified_root_meta)

            drive_cfg = self._load_drive_config()
            stored_id = str(drive_cfg.get("root_folder_id") or "").strip()

            if stored_id:
                meta = await self._get_file_metadata(
                    stored_id,
                    fields="id,name,mimeType,trashed,webViewLink,owners(emailAddress,displayName)",
                )
                if meta and not meta.get("trashed") and meta.get("mimeType") == DRIVE_FOLDER_MIME:
                    self._cache_root_metadata(drive_cfg, meta)
                    self._verified_root_meta = dict(meta)
                    self._verified_root_ts = self._clock()
                    return meta
                drive_cfg.pop("root_folder_id", None)
                drive_cfg.pop("root_folder_url", None)
                drive_cfg["chat_folders"] = {}
                self._verified_subfolders.clear()

            # Сначала ищем папку по appProperties (работает даже если пользователь переименовал или переместил папку в chats/)
            matches = await self._query_files(
                q=(
                    "appProperties has { key='tg_sum_bot_root' and value='1' } "
                    f"and mimeType = '{DRIVE_FOLDER_MIME}' and trashed = false"
                ),
                fields="id,name,mimeType,trashed,webViewLink,owners(emailAddress,displayName)",
            )
            if not matches:
                escaped_name = _drive_escape_q(self.config.GOOGLE_DRIVE_FOLDER_NAME)
                matches = await self._query_files(
                    q=(
                        f"name = '{escaped_name}' and mimeType = '{DRIVE_FOLDER_MIME}' "
                        "and trashed = false"
                    ),
                    fields="id,name,mimeType,trashed,webViewLink,owners(emailAddress,displayName)",
                )

            if matches:
                meta = matches[0]
                self._cache_root_metadata(drive_cfg, meta)
                self._verified_root_meta = dict(meta)
                self._verified_root_ts = self._clock()
                return meta

            created = await self._drive_request(
                "POST",
                f"{GOOGLE_DRIVE_API_BASE}/files",
                params={
                    "fields": "id,name,mimeType,trashed,webViewLink,owners(emailAddress,displayName)",
                    "supportsAllDrives": "true",
                },
                json_data={
                    "name": self.config.GOOGLE_DRIVE_FOLDER_NAME,
                    "mimeType": DRIVE_FOLDER_MIME,
                    "appProperties": {"tg_sum_bot_root": "1"},
                },
                expected_statuses=(200, 201),
            )
            meta = created.json()
            self._cache_root_metadata(drive_cfg, meta)
            self._verified_root_meta = dict(meta)
            self._verified_root_ts = self._clock()
            return meta

    def _cache_root_metadata(self, drive_cfg: Dict[str, Any], meta: Dict[str, Any]) -> None:
        folder_id = str(meta.get("id") or "")
        folder_name = str(meta.get("name") or self.config.GOOGLE_DRIVE_FOLDER_NAME)
        folder_url = self._folder_url(folder_id, meta.get("webViewLink"))
        owners = meta.get("owners")
        new_email = (
            owners[0].get("emailAddress")
            if isinstance(owners, list) and owners and isinstance(owners[0], dict)
            else None
        )
        changed = (
            drive_cfg.get("root_folder_id") != folder_id
            or drive_cfg.get("root_folder_name") != folder_name
            or drive_cfg.get("root_folder_url") != folder_url
            or (bool(new_email) and drive_cfg.get("owner_email") != new_email)
            or not isinstance(drive_cfg.get("chat_folders"), dict)
        )
        drive_cfg["root_folder_id"] = folder_id
        drive_cfg["root_folder_name"] = folder_name
        drive_cfg["root_folder_url"] = folder_url
        if new_email:
            drive_cfg["owner_email"] = new_email
        if "chat_folders" not in drive_cfg or not isinstance(drive_cfg["chat_folders"], dict):
            drive_cfg["chat_folders"] = {}
        if changed or not self.config.GDRIVE_CONFIG_PATH.exists():
            self._save_drive_config(drive_cfg)

    async def check_status(self) -> GDriveStatus:
        if not self.has_credentials():
            return GDriveStatus(configured=False, authorized=False)
        if not self.has_authorized_token():
            return self.get_cached_status()
        try:
            await self.ensure_root_folder(force_verify=True)
            return self.get_cached_status()
        except Exception as e:
            status = self.get_cached_status()
            status.authorized = False if isinstance(e, GDriveNotAuthorizedError) else status.authorized
            status.error = str(e)
            return status

    async def ensure_chat_subfolder(self, root_folder_id: str, username: str) -> Dict[str, Any]:
        """Возвращает подпапку <username> внутри корневой папки бота (создаёт при отсутствии)."""
        clean_name = username.lstrip("@").strip().lower()
        cache_key = f"{root_folder_id}:{clean_name}"
        cached_entry = self._verified_subfolders.get(cache_key)
        if cached_entry is not None and (self._clock() - cached_entry[0]) < FOLDER_META_CACHE_TTL_SECONDS:
            return dict(cached_entry[1])

        async with self._config_lock:
            cached_entry = self._verified_subfolders.get(cache_key)
            if cached_entry is not None and (self._clock() - cached_entry[0]) < FOLDER_META_CACHE_TTL_SECONDS:
                return dict(cached_entry[1])

            drive_cfg = self._load_drive_config()
            chat_folders = drive_cfg.get("chat_folders")
            if not isinstance(chat_folders, dict):
                chat_folders = {}

            cached = chat_folders.get(clean_name)
            if isinstance(cached, dict) and cached.get("id"):
                meta = await self._get_file_metadata(
                    str(cached["id"]),
                    fields="id,name,mimeType,trashed,parents,webViewLink",
                )
                parents = (meta or {}).get("parents") or []
                if (
                    meta
                    and not meta.get("trashed")
                    and meta.get("mimeType") == DRIVE_FOLDER_MIME
                    and (not parents or root_folder_id in parents)
                ):
                    new_rec = {
                        "id": meta["id"],
                        "url": self._folder_url(str(meta["id"]), meta.get("webViewLink")),
                    }
                    if chat_folders.get(clean_name) != new_rec:
                        chat_folders[clean_name] = new_rec
                        drive_cfg["chat_folders"] = chat_folders
                        self._save_drive_config(drive_cfg)
                    self._verified_subfolders[cache_key] = (self._clock(), dict(meta))
                    return meta

            escaped_root = _drive_escape_q(root_folder_id)
            escaped_name = _drive_escape_q(clean_name)
            matches = await self._query_files(
                q=(
                    f"'{escaped_root}' in parents and name = '{escaped_name}' "
                    f"and mimeType = '{DRIVE_FOLDER_MIME}' and trashed = false"
                ),
                fields="id,name,mimeType,trashed,parents,webViewLink",
            )
            if matches:
                meta = matches[0]
            else:
                resp = await self._drive_request(
                    "POST",
                    f"{GOOGLE_DRIVE_API_BASE}/files",
                    params={"fields": "id,name,mimeType,trashed,parents,webViewLink", "supportsAllDrives": "true"},
                    json_data={
                        "name": clean_name,
                        "mimeType": DRIVE_FOLDER_MIME,
                        "parents": [root_folder_id],
                        "appProperties": {"tg_sum_bot_chat": clean_name},
                    },
                    expected_statuses=(200, 201),
                )
                meta = resp.json()

            new_rec = {
                "id": meta["id"],
                "url": self._folder_url(str(meta["id"]), meta.get("webViewLink")),
            }
            if chat_folders.get(clean_name) != new_rec:
                chat_folders[clean_name] = new_rec
                drive_cfg["chat_folders"] = chat_folders
                self._save_drive_config(drive_cfg)
            self._verified_subfolders[cache_key] = (self._clock(), dict(meta))
            return meta

    def _validate_upload_uri(self, upload_uri: str) -> str:
        parsed = urlparse(upload_uri)
        host = (parsed.hostname or "").lower()
        if parsed.scheme != "https" or not host:
            raise GDriveApiError(f"Недопустимый URL сессии загрузки Google Drive: {upload_uri!r}")
        if isinstance(self._transport, AiohttpTransport) and not (
            host == "googleapis.com" or host.endswith(".googleapis.com")
        ):
            raise GDriveApiError(f"Недоверенный хост сессии загрузки Google Drive: {host!r}")
        return upload_uri

    async def _upload_multipart_file(
        self,
        file_path: Path,
        parent_folder_id: str,
        existing_file_id: Optional[str],
    ) -> Dict[str, Any]:
        metadata: Dict[str, Any] = {"name": file_path.name, "mimeType": MARKDOWN_MIME}
        if existing_file_id is None:
            metadata["parents"] = [parent_folder_id]

        boundary = _make_boundary()
        content_bytes = await asyncio.to_thread(file_path.read_bytes)
        meta_bytes = json.dumps(metadata, ensure_ascii=False).encode("utf-8")

        body = b"".join(
            [
                f"--{boundary}\r\n".encode("ascii"),
                b"Content-Type: application/json; charset=UTF-8\r\n\r\n",
                meta_bytes,
                b"\r\n",
                f"--{boundary}\r\n".encode("ascii"),
                f"Content-Type: {MARKDOWN_MIME}; charset=UTF-8\r\n\r\n".encode("ascii"),
                content_bytes,
                b"\r\n",
                f"--{boundary}--\r\n".encode("ascii"),
            ]
        )
        del content_bytes

        method = "PATCH" if existing_file_id else "POST"
        url = (
            f"{GOOGLE_DRIVE_UPLOAD_BASE}/files/{_safe_drive_id(existing_file_id)}"
            if existing_file_id
            else f"{GOOGLE_DRIVE_UPLOAD_BASE}/files"
        )
        resp = await self._drive_request(
            method,
            url,
            params={
                "uploadType": "multipart",
                "fields": "id,name,size,webViewLink",
                "supportsAllDrives": "true",
            },
            headers={"Content-Type": f"multipart/related; boundary={boundary}"},
            data=body,
            expected_statuses=(200, 201),
        )
        return resp.json()

    async def _upload_resumable_file(
        self,
        file_path: Path,
        parent_folder_id: str,
        existing_file_id: Optional[str],
    ) -> Dict[str, Any]:
        total_size = (await asyncio.to_thread(file_path.stat)).st_size
        metadata: Dict[str, Any] = {"name": file_path.name, "mimeType": MARKDOWN_MIME}
        if existing_file_id is None:
            metadata["parents"] = [parent_folder_id]

        method = "PATCH" if existing_file_id else "POST"
        url = (
            f"{GOOGLE_DRIVE_UPLOAD_BASE}/files/{_safe_drive_id(existing_file_id)}"
            if existing_file_id
            else f"{GOOGLE_DRIVE_UPLOAD_BASE}/files"
        )

        init_resp = await self._drive_request(
            method,
            url,
            params={
                "uploadType": "resumable",
                "fields": "id,name,size,webViewLink",
                "supportsAllDrives": "true",
            },
            headers={
                "X-Upload-Content-Type": MARKDOWN_MIME,
                "X-Upload-Content-Length": str(total_size),
            },
            json_data=metadata,
            expected_statuses=(200, 201),
        )
        raw_upload_uri = init_resp.headers.get("location")
        if not raw_upload_uri:
            raise GDriveApiError(f"Google Drive не вернул заголовок Location для загрузки {file_path.name}.")
        upload_uri = self._validate_upload_uri(raw_upload_uri)

        if total_size == 0:
            fin_resp = await self._transport.request(
                "PUT",
                upload_uri,
                headers={"Content-Length": "0", "Content-Type": f"{MARKDOWN_MIME}; charset=UTF-8"},
                data=b"",
            )
            if fin_resp.status not in (200, 201):
                raise GDriveApiError(_extract_drive_error_message(fin_resp))
            return fin_resp.json()

        def _read_chunk_at(pos: int, size: int) -> bytes:
            with file_path.open("rb") as fh:
                fh.seek(pos)
                return fh.read(size)

        offset = 0
        while offset < total_size:
            chunk = await asyncio.to_thread(_read_chunk_at, offset, RESUMABLE_CHUNK_SIZE)
            if not chunk:
                break
            end = offset + len(chunk) - 1
            put_resp: Optional[HttpResponse] = None
            last_err: Optional[Exception] = None
            for attempt in range(3):
                try:
                    put_resp = await self._transport.request(
                        "PUT",
                        upload_uri,
                        headers={
                            "Content-Type": f"{MARKDOWN_MIME}; charset=UTF-8",
                            "Content-Length": str(len(chunk)),
                            "Content-Range": f"bytes {offset}-{end}/{total_size}",
                        },
                        data=chunk,
                    )
                except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                    err_desc = str(exc) or type(exc).__name__
                    last_err = GDriveApiError(f"Сетевая ошибка загрузки чанка {file_path.name}: {err_desc}")
                    if attempt < 2:
                        await asyncio.sleep(1.0 * (2**attempt))
                        continue
                    raise last_err from exc
                if put_resp.status in (429, 500, 502, 503, 504) and attempt < 2:
                    last_err = GDriveApiError(_extract_drive_error_message(put_resp))
                    await asyncio.sleep(_parse_retry_after(put_resp.headers, 1.0 * (2**attempt)))
                    continue
                break

            assert put_resp is not None
            if put_resp.status in (200, 201):
                return put_resp.json()
            if put_resp.status == 308:
                range_hdr = put_resp.headers.get("range") or ""
                range_match = _RANGE_HEADER_RE.search(range_hdr)
                if range_match:
                    offset = int(range_match.group(2)) + 1
                else:
                    offset += len(chunk)
                continue
            raise GDriveApiError(_extract_drive_error_message(put_resp))

        raise GDriveApiError(f"Неожиданный конец загрузки файла {file_path.name}.")

    async def _docs_request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, str]] = None,
        json_data: Optional[Dict[str, Any]] = None,
        expected_statuses: Tuple[int, ...] = (200,),
    ) -> HttpResponse:
        url = f"{GOOGLE_DOCS_API_BASE}{path}"
        try:
            return await self._drive_request(
                method,
                url,
                params=params,
                json_data=json_data,
                expected_statuses=expected_statuses,
            )
        except GDriveApiError as exc:
            if _is_docs_api_disabled_message(str(exc)):
                raise GDocsApiDisabledError(
                    "Google Docs API отключён в вашем проекте Google Cloud. "
                    "Откройте https://console.cloud.google.com/apis/library/docs.googleapis.com и нажмите Enable."
                ) from exc
            raise

    async def _get_live_doc_metrics(self, doc_id: str) -> Tuple[int, int]:
        """Возвращает (utf16_chars, words) текущего содержимого Google Документа (минимальный fields + streaming)."""
        safe_id = _safe_drive_id(doc_id)
        resp = await self._docs_request(
            "GET",
            f"/documents/{safe_id}",
            params={"fields": _DOCS_METRICS_FIELDS},
        )
        payload = resp.json()
        return _extract_google_doc_metrics(payload)

    async def _append_text_to_doc(self, doc_id: str, text: str) -> None:
        """Последовательно дописывает текст в конец тела Google Документа."""
        safe_id = _safe_drive_id(doc_id)
        for chunk in _split_text_chunks(text, GOOGLE_DOC_INSERT_CHUNK_CHARS):
            if not chunk:
                continue
            await self._docs_request(
                "POST",
                f"/documents/{safe_id}:batchUpdate",
                json_data={
                    "requests": [
                        {
                            "insertText": {
                                "text": chunk,
                                "endOfSegmentLocation": {"segmentId": ""},
                            }
                        }
                    ]
                },
            )

    @staticmethod
    def live_doc_name_for_part(username: str, part_number: int) -> str:
        clean_name = username.lstrip("@").strip().lower() or "chat"
        return f"{clean_name}_live" if part_number <= 1 else f"{clean_name}_live_part{part_number}"

    @staticmethod
    def live_doc_url(doc_id: str, web_view_link: Optional[str] = None) -> str:
        return web_view_link or f"https://docs.google.com/document/d/{doc_id}/edit"

    async def _create_live_doc_in_folder(
        self,
        *,
        chat_folder_id: str,
        doc_name: str,
        header_text: str,
        part_number: int,
    ) -> GDriveLiveDoc:
        """Создаёт нативный Google Документ в папке чата и записывает в него шапку."""
        create_resp = await self._drive_request(
            "POST",
            f"{GOOGLE_DRIVE_API_BASE}/files",
            params={"fields": "id, name, webViewLink", "supportsAllDrives": "true"},
            json_data={
                "name": doc_name,
                "mimeType": GOOGLE_DOC_MIME,
                "parents": [chat_folder_id],
            },
        )
        created = create_resp.json()
        doc_id = str(created.get("id") or "").strip()
        if not doc_id:
            raise GDriveApiError("Google Drive не вернул ID созданного Google Документа.")
        doc_url = self.live_doc_url(doc_id, created.get("webViewLink"))
        try:
            if header_text:
                await self._append_text_to_doc(doc_id, header_text)
        except Exception:
            try:
                await self._drive_request(
                    "PATCH",
                    f"{GOOGLE_DRIVE_API_BASE}/files/{_safe_drive_id(doc_id)}",
                    params={"supportsAllDrives": "true"},
                    json_data={"trashed": True},
                    expected_statuses=(200, 204, 404),
                )
            except Exception:
                pass
            raise

        hdr_chars = _google_doc_char_len(header_text) + 1
        hdr_words = len(header_text.split())
        return GDriveLiveDoc(
            file_id=doc_id,
            name=str(created.get("name") or doc_name),
            url=doc_url,
            part_number=part_number,
            created=True,
            doc_chars=hdr_chars,
            doc_words=hdr_words,
        )

    async def create_initial_live_doc(
        self,
        *,
        username: str,
        title: str,
        baseline_msg_id: int = 0,
        part_number: int = 1,
        prev_doc_name: str = "",
    ) -> GDriveLiveSyncResult:
        """Создаёт стартовый (или новый) live Google Документ в папке чата на Диске."""
        clean_name = username.lstrip("@").strip().lower() or "chat"
        root_meta = await self.ensure_root_folder()
        root_id = str(root_meta["id"])
        root_name = str(root_meta.get("name") or self.config.GOOGLE_DRIVE_FOLDER_NAME)
        root_url = self._folder_url(root_id, root_meta.get("webViewLink"))

        chat_folder_meta = await self.ensure_chat_subfolder(root_id, clean_name)
        chat_folder_id = str(chat_folder_meta["id"])
        chat_folder_url = self._folder_url(chat_folder_id, chat_folder_meta.get("webViewLink"))

        doc_name = self.live_doc_name_for_part(clean_name, part_number)
        header_text = render_live_doc_header(
            clean_name,
            title,
            part_number=part_number,
            baseline_msg_id=baseline_msg_id,
            prev_doc_name=prev_doc_name,
        )
        doc_info = await self._create_live_doc_in_folder(
            chat_folder_id=chat_folder_id,
            doc_name=doc_name,
            header_text=header_text,
            part_number=part_number,
        )
        return GDriveLiveSyncResult(
            root_folder_id=root_id,
            root_folder_name=root_name,
            root_folder_url=root_url,
            chat_folder_id=chat_folder_id,
            chat_folder_url=chat_folder_url,
            active_doc_id=doc_info.file_id,
            active_doc_name=doc_info.name,
            active_doc_url=doc_info.url,
            active_doc_part=part_number,
            last_committed_msg_id=baseline_msg_id,
            appended_entries=0,
            appended_words=0,
            docs_touched=[doc_info],
            active_doc_chars=doc_info.doc_chars,
            active_doc_words=doc_info.doc_words,
        )

    async def append_entries_to_live_docs(
        self,
        *,
        username: str,
        title: str,
        entries: List[LiveDocEntry],
        current_doc_id: Optional[str],
        current_doc_name: Optional[str] = None,
        current_doc_url: Optional[str] = None,
        current_doc_part: int = 1,
        prev_last_msg_id: int = 0,
        max_chars: Optional[int] = None,
        max_words: Optional[int] = None,
        on_doc_committed: Optional[Callable[[GDriveLiveDoc, int], Any]] = None,
    ) -> GDriveLiveSyncResult:
        """Дописывает новые сообщения в активный Google Документ и ротирует его при переполнении."""
        clean_name = username.lstrip("@").strip().lower() or "chat"
        char_limit = max_chars if max_chars is not None else self.config.GOOGLE_DOC_MAX_CHARS
        word_limit = max_words if max_words is not None else self.config.GOOGLE_DOC_MAX_WORDS

        root_meta = await self.ensure_root_folder()
        root_id = str(root_meta["id"])
        root_name = str(root_meta.get("name") or self.config.GOOGLE_DRIVE_FOLDER_NAME)
        root_url = self._folder_url(root_id, root_meta.get("webViewLink"))

        chat_folder_meta = await self.ensure_chat_subfolder(root_id, clean_name)
        chat_folder_id = str(chat_folder_meta["id"])
        chat_folder_url = self._folder_url(chat_folder_id, chat_folder_meta.get("webViewLink"))

        async def _notify_commit(doc_info: GDriveLiveDoc, committed_id: int) -> None:
            if on_doc_committed is None:
                return
            res = on_doc_committed(doc_info, committed_id)
            if inspect.isawaitable(res):
                await res

        docs_touched: List[GDriveLiveDoc] = []
        active_part = max(1, int(current_doc_part or 1))
        active_doc: Optional[GDriveLiveDoc] = None
        last_committed_id = int(prev_last_msg_id or 0)

        if current_doc_id:
            meta = await self._get_file_metadata(
                current_doc_id,
                fields="id, name, trashed, mimeType, webViewLink",
            )
            if meta and not meta.get("trashed") and meta.get("mimeType") == GOOGLE_DOC_MIME:
                doc_chars, doc_words = await self._get_live_doc_metrics(str(meta["id"]))
                active_doc = GDriveLiveDoc(
                    file_id=str(meta["id"]),
                    name=str(meta.get("name") or current_doc_name or self.live_doc_name_for_part(clean_name, active_part)),
                    url=self.live_doc_url(str(meta["id"]), meta.get("webViewLink") or current_doc_url),
                    part_number=active_part,
                    created=False,
                    doc_chars=doc_chars,
                    doc_words=doc_words,
                )
            else:
                # Предыдущий live-документ был удалён/перемещён в корзину — создаём новый том.
                active_part = active_part + 1

        if active_doc is None:
            next_name = self.live_doc_name_for_part(clean_name, active_part)
            header_text = render_live_doc_header(
                clean_name,
                title,
                part_number=active_part,
                baseline_msg_id=last_committed_id,
                prev_doc_name=current_doc_name or "",
            )
            active_doc = await self._create_live_doc_in_folder(
                chat_folder_id=chat_folder_id,
                doc_name=next_name,
                header_text=header_text,
                part_number=active_part,
            )
            docs_touched.append(active_doc)
            await _notify_commit(active_doc, last_committed_id)

        remaining = list(entries)
        total_appended = 0
        total_words = 0

        while remaining:
            batch: List[LiveDocEntry] = []
            batch_chars = 0
            batch_words = 0
            just_created_empty = active_doc.created and active_doc.added_entries == 0

            for entry in remaining:
                e_chars = _google_doc_char_len(entry.text)
                e_words = entry.word_count
                next_chars = active_doc.doc_chars + batch_chars + e_chars
                next_words = active_doc.doc_words + batch_words + e_words

                exceeds_soft = (next_chars > char_limit) or (next_words > word_limit)
                exceeds_hard = next_chars > GOOGLE_DOC_HARD_CHAR_CAP
                if exceeds_hard or (exceeds_soft and (batch or not just_created_empty)):
                    break

                batch.append(entry)
                batch_chars += e_chars
                batch_words += e_words

            if not batch and just_created_empty:
                raise GDriveApiError(
                    f"Запись #{remaining[0].msg_id} превышает жёсткий лимит Google Docs "
                    f"({GOOGLE_DOC_HARD_CHAR_CAP} UTF-16 символов) и не помещается даже в новый документ."
                )

            if batch:
                # Коммитим чанками по границам записей <= GOOGLE_DOC_INSERT_CHUNK_CHARS,
                # чтобы при обрыве на середине не дублировать уже дописанные сообщения.
                sub_start = 0
                while sub_start < len(batch):
                    sub_batch: List[LiveDocEntry] = []
                    sub_chars = 0
                    sub_words = 0
                    while sub_start < len(batch):
                        ent = batch[sub_start]
                        ec = _google_doc_char_len(ent.text)
                        if sub_batch and (sub_chars + ec) > GOOGLE_DOC_INSERT_CHUNK_CHARS:
                            break
                        sub_batch.append(ent)
                        sub_chars += ec
                        sub_words += ent.word_count
                        sub_start += 1

                    chunk_text = "".join(e.text for e in sub_batch)
                    await self._append_text_to_doc(active_doc.file_id, chunk_text)
                    active_doc.doc_chars += sub_chars
                    active_doc.doc_words += sub_words
                    active_doc.added_entries += len(sub_batch)
                    active_doc.added_chars += sub_chars
                    active_doc.added_words += sub_words
                    if active_doc.first_msg_id == 0:
                        active_doc.first_msg_id = sub_batch[0].msg_id
                    active_doc.last_msg_id = sub_batch[-1].msg_id

                    if not any(d.file_id == active_doc.file_id for d in docs_touched):
                        docs_touched.append(active_doc)

                    last_committed_id = sub_batch[-1].msg_id
                    total_appended += len(sub_batch)
                    total_words += sub_words
                    await _notify_commit(active_doc, last_committed_id)

                remaining = remaining[len(batch) :]

            if remaining:
                prev_name = active_doc.name
                active_part += 1
                next_name = self.live_doc_name_for_part(clean_name, active_part)
                header_text = render_live_doc_header(
                    clean_name,
                    title,
                    part_number=active_part,
                    baseline_msg_id=last_committed_id,
                    prev_doc_name=prev_name,
                )
                active_doc = await self._create_live_doc_in_folder(
                    chat_folder_id=chat_folder_id,
                    doc_name=next_name,
                    header_text=header_text,
                    part_number=active_part,
                )
                docs_touched.append(active_doc)
                await _notify_commit(active_doc, last_committed_id)

        if not docs_touched:
            docs_touched.append(active_doc)

        return GDriveLiveSyncResult(
            root_folder_id=root_id,
            root_folder_name=root_name,
            root_folder_url=root_url,
            chat_folder_id=chat_folder_id,
            chat_folder_url=chat_folder_url,
            active_doc_id=active_doc.file_id,
            active_doc_name=active_doc.name,
            active_doc_url=active_doc.url,
            active_doc_part=active_part,
            last_committed_msg_id=last_committed_id,
            appended_entries=total_appended,
            appended_words=total_words,
            docs_touched=docs_touched,
            active_doc_chars=active_doc.doc_chars,
            active_doc_words=active_doc.doc_words,
        )

    async def sync_chat_markdown_files(
        self,
        username: str,
        files: List[Path],
    ) -> GDriveUploadResult:
        """Загружает .md файлы чата в <папка_бота>/<username>/, обновляя существующие без дублей."""
        clean_name = username.lstrip("@").strip().lower()
        root_meta = await self.ensure_root_folder()
        root_id = str(root_meta["id"])
        root_name = str(root_meta.get("name") or self.config.GOOGLE_DRIVE_FOLDER_NAME)
        root_url = self._folder_url(root_id, root_meta.get("webViewLink"))

        sub_meta = await self.ensure_chat_subfolder(root_id, clean_name)
        sub_id = str(sub_meta["id"])
        sub_url = self._folder_url(sub_id, sub_meta.get("webViewLink"))

        escaped_sub = _drive_escape_q(sub_id)
        existing_items = await self._query_files(
            q=f"'{escaped_sub}' in parents and trashed = false",
            fields="id,name,mimeType,size,webViewLink",
            order_by="name asc",
        )
        existing_by_name: Dict[str, Dict[str, Any]] = {}
        for item in existing_items:
            if item.get("mimeType") == DRIVE_FOLDER_MIME:
                continue
            item_name = str(item.get("name") or "")
            if item_name and item_name not in existing_by_name:
                existing_by_name[item_name] = item

        uploaded: List[GDriveUploadedFile] = []
        active_file_ids = set()

        for file_path in files:
            existing = existing_by_name.get(file_path.name)
            existing_id = str(existing["id"]) if existing else None
            file_size = (await asyncio.to_thread(file_path.stat)).st_size

            if file_size <= MULTIPART_THRESHOLD_BYTES:
                meta = await self._upload_multipart_file(file_path, sub_id, existing_id)
            else:
                meta = await self._upload_resumable_file(file_path, sub_id, existing_id)

            uploaded_id = str(meta.get("id") or existing_id or "")
            if uploaded_id:
                active_file_ids.add(uploaded_id)
            uploaded_url = (meta.get("webViewLink") or "").strip() or (
                f"https://drive.google.com/file/d/{uploaded_id}/view" if uploaded_id else sub_url
            )
            uploaded.append(
                GDriveUploadedFile(
                    name=file_path.name,
                    file_id=uploaded_id,
                    url=uploaded_url,
                    size_bytes=file_size,
                    action="updated" if existing_id else "created",
                )
            )

        # Переносим устаревшие и дублирующиеся .md части этого чата в корзину (по file_id, а не только по имени)
        trashed_count = 0
        for item in existing_items:
            if item.get("mimeType") == DRIVE_FOLDER_MIME:
                continue
            fname = str(item.get("name") or "")
            fid = str(item.get("id") or "")
            is_chat_export = fname == f"{clean_name}.md" or (
                fname.startswith(f"{clean_name}_part") and fname.endswith(".md")
            )
            if is_chat_export and fid and fid not in active_file_ids:
                await self._drive_request(
                    "PATCH",
                    f"{GOOGLE_DRIVE_API_BASE}/files/{_safe_drive_id(fid)}",
                    params={"supportsAllDrives": "true"},
                    json_data={"trashed": True},
                    expected_statuses=(200,),
                )
                trashed_count += 1

        return GDriveUploadResult(
            username=clean_name,
            root_folder_id=root_id,
            root_folder_name=root_name,
            root_folder_url=root_url,
            chat_folder_id=sub_id,
            chat_folder_url=sub_url,
            files=uploaded,
            trashed_stale_count=trashed_count,
        )

    async def delete_chat_artifacts(self, username: str, *, live_doc_id: Optional[str] = None) -> bool:
        """
        Переносит в корзину Google Drive папку чата и связанный Google Doc при отмене добавления чата.
        Возвращает True, если хотя бы один объект был перемещён в корзину.
        """
        clean_name = username.lstrip("@").strip().lower()
        if not self.has_authorized_token():
            return False

        trashed_any = False
        if live_doc_id:
            try:
                await self._drive_request(
                    "PATCH",
                    f"{GOOGLE_DRIVE_API_BASE}/files/{_safe_drive_id(live_doc_id)}",
                    params={"supportsAllDrives": "true"},
                    json_data={"trashed": True},
                    expected_statuses=(200, 204, 404),
                )
                trashed_any = True
            except Exception as e:
                logger.warning("Не удалось удалить Google Документ %s чата @%s: %s", live_doc_id, clean_name, e)

        drive_cfg = self._load_drive_config()
        chat_folders = drive_cfg.get("chat_folders")
        folder_id = ""
        if isinstance(chat_folders, dict) and clean_name in chat_folders:
            folder_rec = chat_folders.get(clean_name)
            folder_id = str(folder_rec.get("id") or "") if isinstance(folder_rec, dict) else ""
            chat_folders.pop(clean_name, None)
            drive_cfg["chat_folders"] = chat_folders
            self._save_drive_config(drive_cfg)

        if not folder_id:
            try:
                root_meta = await self.ensure_root_folder()
                root_id = str(root_meta["id"])
                escaped_root = _drive_escape_q(root_id)
                escaped_name = _drive_escape_q(clean_name)
                matches = await self._query_files(
                    q=(
                        f"'{escaped_root}' in parents and name = '{escaped_name}' "
                        f"and mimeType = '{DRIVE_FOLDER_MIME}' and trashed = false"
                    ),
                    fields="id,name,mimeType,trashed",
                )
                if matches and matches[0].get("id"):
                    folder_id = str(matches[0]["id"])
            except Exception as e:
                logger.warning("Не удалось найти папку чата @%s на Google Диске через поиск: %s", clean_name, e)

        if folder_id:
            try:
                await self._drive_request(
                    "PATCH",
                    f"{GOOGLE_DRIVE_API_BASE}/files/{_safe_drive_id(folder_id)}",
                    params={"supportsAllDrives": "true"},
                    json_data={"trashed": True},
                    expected_statuses=(200, 204, 404),
                )
                trashed_any = True
            except Exception as e:
                logger.warning("Не удалось удалить папку чата @%s на Google Диске: %s", clean_name, e)

        self._verified_subfolders = {
            k: v for k, v in self._verified_subfolders.items() if not k.endswith(f":{clean_name}")
        }
        return trashed_any

