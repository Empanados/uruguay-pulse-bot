import asyncio
import base64
from dataclasses import dataclass, field
from email.generator import _make_boundary
import hashlib
import hmac
import json
import logging
from pathlib import Path
import time
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlencode, urlparse

import aiohttp

from src.atomic_io import atomic_write_json
from src.config import BotConfig

logger = logging.getLogger(__name__)

GOOGLE_OAUTH_AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
GOOGLE_OAUTH_TOKEN_URL = "https://oauth2.googleapis.com/token"
GOOGLE_OAUTH_REVOKE_URL = "https://oauth2.googleapis.com/revoke"
GOOGLE_DRIVE_API_BASE = "https://www.googleapis.com/drive/v3"
GOOGLE_DRIVE_UPLOAD_BASE = "https://www.googleapis.com/upload/drive/v3"
GOOGLE_DESKTOP_REDIRECT_URI = "http://localhost"
DRIVE_FOLDER_MIME = "application/vnd.google-apps.folder"
MARKDOWN_MIME = "text/markdown"
MULTIPART_THRESHOLD_BYTES = 4 * 1024 * 1024  # 4 MiB
RESUMABLE_CHUNK_SIZE = 4 * 1024 * 1024       # 4 MiB (кратно 256 KiB, как требует Drive API)
PENDING_OAUTH_TTL_SECONDS = 900.0            # 15 минут на подтверждение OAuth


class GDriveNotConfiguredError(RuntimeError):
    """Не заданы GOOGLE_CLIENT_ID или GOOGLE_CLIENT_SECRET."""


class GDriveNotAuthorizedError(RuntimeError):
    """Аккаунт Google Диска не подключён или токен отозван."""


class GDriveApiError(RuntimeError):
    """Ошибка взаимодействия с Google Drive / OAuth API."""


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
    """Асинхронный HTTP-клиент поверх aiohttp с таймаутами."""

    def __init__(self, timeout_seconds: float = 180.0) -> None:
        self._timeout = aiohttp.ClientTimeout(total=timeout_seconds)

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
        async with aiohttp.ClientSession(timeout=self._timeout) as session:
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

        if expected_state and "state" in qs and qs["state"]:
            actual_state = qs["state"][0]
            if not hmac.compare_digest(actual_state, expected_state):
                raise GDriveApiError(
                    "Неверный параметр state у ссылки авторизации. Запустите подключение Google Диска заново."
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
        self._pending: Dict[int, PendingOAuthSession] = {}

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
            return {}
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {}
        except Exception as e:
            logger.warning("Не удалось прочитать %s: %s", path, e)
            return {}

    def _save_token_data(self, payload: Dict[str, Any]) -> None:
        atomic_write_json(self.config.GDRIVE_TOKEN_PATH, payload, mode=0o600)

    def _load_token_data(self) -> Dict[str, Any]:
        return self._load_json_file(self.config.GDRIVE_TOKEN_PATH)

    def _save_drive_config(self, payload: Dict[str, Any]) -> None:
        atomic_write_json(self.config.GDRIVE_CONFIG_PATH, payload, mode=0o600)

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

        await self.ensure_root_folder()
        return self.get_cached_status()

    async def disconnect(self, revoke_remote: bool = True) -> bool:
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
        refreshed = False
        last_exc: Optional[Exception] = None

        for attempt in range(3):
            token = await self.get_access_token(force_refresh=refreshed)
            req_headers = dict(headers or {})
            req_headers["Authorization"] = f"Bearer {token}"

            resp = await self._transport.request(
                method,
                url,
                headers=req_headers,
                params=params,
                data=data,
                json_data=json_data,
            )

            if resp.status == 401 and not refreshed:
                refreshed = True
                continue

            if resp.status in (429, 500, 502, 503, 504) and attempt < 2:
                last_exc = GDriveApiError(_extract_drive_error_message(resp))
                await asyncio.sleep(0.5 * (attempt + 1))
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
        try:
            resp = await self._drive_request(
                "GET",
                f"{GOOGLE_DRIVE_API_BASE}/files/{file_id}",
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

    async def ensure_root_folder(self) -> Dict[str, Any]:
        """Находит или создаёт корневую папку бота в Google Drive (безопасный scope drive.file)."""
        drive_cfg = self._load_drive_config()
        stored_id = str(drive_cfg.get("root_folder_id") or "").strip()

        if stored_id:
            meta = await self._get_file_metadata(
                stored_id,
                fields="id,name,mimeType,trashed,webViewLink,owners(emailAddress,displayName)",
            )
            if meta and not meta.get("trashed") and meta.get("mimeType") == DRIVE_FOLDER_MIME:
                self._cache_root_metadata(drive_cfg, meta)
                return meta
            drive_cfg.pop("root_folder_id", None)
            drive_cfg.pop("root_folder_url", None)
            drive_cfg["chat_folders"] = {}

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
        return meta

    def _cache_root_metadata(self, drive_cfg: Dict[str, Any], meta: Dict[str, Any]) -> None:
        folder_id = str(meta.get("id") or "")
        folder_name = str(meta.get("name") or self.config.GOOGLE_DRIVE_FOLDER_NAME)
        folder_url = self._folder_url(folder_id, meta.get("webViewLink"))
        drive_cfg["root_folder_id"] = folder_id
        drive_cfg["root_folder_name"] = folder_name
        drive_cfg["root_folder_url"] = folder_url
        owners = meta.get("owners")
        if isinstance(owners, list) and owners:
            email = owners[0].get("emailAddress")
            if email:
                drive_cfg["owner_email"] = email
        if "chat_folders" not in drive_cfg or not isinstance(drive_cfg["chat_folders"], dict):
            drive_cfg["chat_folders"] = {}
        self._save_drive_config(drive_cfg)

    async def check_status(self) -> GDriveStatus:
        if not self.has_credentials():
            return GDriveStatus(configured=False, authorized=False)
        if not self.has_authorized_token():
            return self.get_cached_status()
        try:
            await self.ensure_root_folder()
            return self.get_cached_status()
        except Exception as e:
            status = self.get_cached_status()
            status.authorized = False if isinstance(e, GDriveNotAuthorizedError) else status.authorized
            status.error = str(e)
            return status

    async def ensure_chat_subfolder(self, root_folder_id: str, username: str) -> Dict[str, Any]:
        """Возвращает подпапку <username> внутри корневой папки бота (создаёт при отсутствии)."""
        clean_name = username.lstrip("@").strip().lower()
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
                chat_folders[clean_name] = {
                    "id": meta["id"],
                    "url": self._folder_url(str(meta["id"]), meta.get("webViewLink")),
                }
                drive_cfg["chat_folders"] = chat_folders
                self._save_drive_config(drive_cfg)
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

        chat_folders[clean_name] = {
            "id": meta["id"],
            "url": self._folder_url(str(meta["id"]), meta.get("webViewLink")),
        }
        drive_cfg["chat_folders"] = chat_folders
        self._save_drive_config(drive_cfg)
        return meta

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
        content_bytes = file_path.read_bytes()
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

        method = "PATCH" if existing_file_id else "POST"
        url = (
            f"{GOOGLE_DRIVE_UPLOAD_BASE}/files/{existing_file_id}"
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
        total_size = file_path.stat().st_size
        metadata: Dict[str, Any] = {"name": file_path.name, "mimeType": MARKDOWN_MIME}
        if existing_file_id is None:
            metadata["parents"] = [parent_folder_id]

        method = "PATCH" if existing_file_id else "POST"
        url = (
            f"{GOOGLE_DRIVE_UPLOAD_BASE}/files/{existing_file_id}"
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
        upload_uri = init_resp.headers.get("location")
        if not upload_uri:
            raise GDriveApiError(f"Google Drive не вернул заголовок Location для загрузки {file_path.name}.")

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

        offset = 0
        with file_path.open("rb") as fh:
            while offset < total_size:
                chunk = fh.read(RESUMABLE_CHUNK_SIZE)
                if not chunk:
                    break
                end = offset + len(chunk) - 1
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
                if put_resp.status in (200, 201):
                    return put_resp.json()
                if put_resp.status == 308:
                    offset += len(chunk)
                    continue
                raise GDriveApiError(_extract_drive_error_message(put_resp))

        raise GDriveApiError(f"Неожиданный конец загрузки файла {file_path.name}.")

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
        target_names = set()

        for file_path in files:
            target_names.add(file_path.name)
            existing = existing_by_name.get(file_path.name)
            existing_id = str(existing["id"]) if existing else None
            file_size = file_path.stat().st_size

            if file_size <= MULTIPART_THRESHOLD_BYTES:
                meta = await self._upload_multipart_file(file_path, sub_id, existing_id)
            else:
                meta = await self._upload_resumable_file(file_path, sub_id, existing_id)

            uploaded_id = str(meta.get("id") or existing_id or "")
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

        # Если количество частей изменилось, переносим устаревшие .md части этого чата в корзину
        trashed_count = 0
        for item in existing_items:
            if item.get("mimeType") == DRIVE_FOLDER_MIME:
                continue
            fname = str(item.get("name") or "")
            is_chat_export = fname == f"{clean_name}.md" or (
                fname.startswith(f"{clean_name}_part") and fname.endswith(".md")
            )
            if is_chat_export and fname not in target_names:
                await self._drive_request(
                    "PATCH",
                    f"{GOOGLE_DRIVE_API_BASE}/files/{item['id']}",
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
