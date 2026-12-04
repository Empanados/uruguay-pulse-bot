import asyncio
from contextlib import asynccontextmanager
import contextvars
from dataclasses import dataclass, field
import io
import logging
from pathlib import Path
import re
import time
from typing import Any, AsyncIterator, Callable, Dict, List, Optional, Sequence, Tuple

import segno

from src.atomic_io import atomic_write_text as _atomic_write_text
from src.chat_downloader import _detect_chat_type, resolve_chat_entity, sync_single_chat
from src.config import BotConfig

logger = logging.getLogger(__name__)
PENDING_AUTH_TTL_SECONDS = 600.0  # 10 минут на завершение phone/QR-входа
_ACTIVE_BATCH_CLIENT: contextvars.ContextVar[Optional[Any]] = contextvars.ContextVar(
    "_telethon_active_batch_client", default=None
)


class TelethonNotConfiguredError(RuntimeError):
    """Не заданы TG_API_ID или TG_API_HASH."""


class TelethonNotAuthorizedError(RuntimeError):
    """Пользовательская сессия Telethon не авторизована."""


class PendingAuthNotFoundError(RuntimeError):
    """Активный процесс авторизации не найден или истёк."""


@dataclass
class AuthStatus:
    configured_creds: bool
    has_session: bool
    authorized: bool
    source: str = "none"  # "file" | "env" | "none"
    user_id: Optional[int] = None
    username: Optional[str] = None
    full_name: Optional[str] = None
    phone: Optional[str] = None
    error: Optional[str] = None


@dataclass
class PhoneCodeChallenge:
    phone: str
    code_length: int
    delivery: str
    dc_id: Optional[int] = None


@dataclass
class PendingAuthSession:
    user_id: int
    mode: str  # "phone" | "qr"
    client: Any
    phone: str = ""
    phone_code_hash: str = ""
    code_length: int = 5
    delivery: str = ""
    entered_digits: str = ""
    submitting: bool = False
    qr_login: Any = None
    needs_2fa: bool = False
    created_at: float = field(default_factory=time.monotonic)


def render_qr_png(url: str) -> bytes:
    """Рендерит QR-код в PNG байты в памяти без тяжёлых внешних зависимостей."""
    buf = io.BytesIO()
    segno.make(url).save(buf, kind="png", scale=10, border=4)
    return buf.getvalue()


def _me_to_dict(me: Any) -> Dict[str, Any]:
    first = getattr(me, "first_name", None) or ""
    last = getattr(me, "last_name", None) or ""
    full_name = " ".join(p for p in (first, last) if p).strip()
    return {
        "user_id": getattr(me, "id", None),
        "username": getattr(me, "username", None),
        "full_name": full_name or getattr(me, "username", None) or str(getattr(me, "id", "")),
        "phone": getattr(me, "phone", None),
    }


class TelethonManager:
    """Управляет StringSession Telethon, интерактивным входом из бота и выгрузкой чатов."""

    def __init__(
        self,
        config: BotConfig,
        client_factory: Optional[Callable[[str], Any]] = None,
    ) -> None:
        self.config = config
        self._client_factory = client_factory
        self._op_lock = asyncio.Lock()
        self._pending: Dict[int, PendingAuthSession] = {}
        self._cached_profile: Optional[Dict[str, Any]] = None
        self._last_auth_ok: Optional[bool] = None
        self._logging_out: bool = False
        self._batch_client: Optional[Any] = None

    async def _evict_expired_pending(self) -> None:
        now = time.monotonic()
        expired_ids = [
            uid
            for uid, sess in list(self._pending.items())
            if (now - sess.created_at) > PENDING_AUTH_TTL_SECONDS
        ]
        for uid in expired_ids:
            await self.cancel_pending_auth(uid)

    async def close_all_pending_auth(self) -> None:
        for uid in list(self._pending.keys()):
            await self.cancel_pending_auth(uid)

    def has_credentials(self) -> bool:
        return bool(self.config.TG_API_ID and self.config.TG_API_HASH)

    def _require_credentials(self) -> Tuple[int, str]:
        if not self.config.TG_API_ID or not self.config.TG_API_HASH:
            raise TelethonNotConfiguredError(
                "Не заданы TG_API_ID / TG_API_HASH в переменных окружения."
            )
        return int(self.config.TG_API_ID), self.config.TG_API_HASH

    def get_session_string(self) -> Tuple[str, str]:
        session_file = self.config.TELETHON_SESSION_FILE
        if session_file.exists():
            saved = session_file.read_text(encoding="utf-8").strip()
            if saved:
                return saved, "file"
        if self.config.TG_SESSION_STRING:
            return self.config.TG_SESSION_STRING.strip(), "env"
        return "", "none"

    def has_saved_session(self) -> bool:
        session_str, _ = self.get_session_string()
        return bool(session_str)

    def save_session_string(self, session_str: str) -> None:
        cleaned = session_str.strip()
        if not cleaned:
            raise ValueError("Пустая строка сессии Telethon.")
        _atomic_write_text(self.config.TELETHON_SESSION_FILE, cleaned)

    def clear_session(self) -> None:
        self._cached_profile = None
        self.config.TELETHON_SESSION_FILE.unlink(missing_ok=True)

    def _build_client(self, session_str: str = "") -> Any:
        if self._client_factory is not None:
            return self._client_factory(session_str)

        api_id, api_hash = self._require_credentials()
        from telethon import TelegramClient
        from telethon.sessions import StringSession

        return TelegramClient(
            StringSession(session_str),
            api_id,
            api_hash,
            device_model="uruguay-pulse-bot",
            system_version="Railway",
            app_version="1.0.0",
            receive_updates=False,
            entity_cache_limit=500,
        )

    def is_locked(self) -> bool:
        return self._op_lock.locked()

    async def check_status(self) -> AuthStatus:
        if not self.has_credentials():
            return AuthStatus(
                configured_creds=False,
                has_session=False,
                authorized=False,
                source="none",
                error="Не заданы TG_API_ID / TG_API_HASH",
            )

        session_str, source = self.get_session_string()
        if not session_str:
            self._cached_profile = None
            return AuthStatus(
                configured_creds=True,
                has_session=False,
                authorized=False,
                source="none",
            )

        if self._op_lock.locked():
            if self._logging_out:
                return AuthStatus(
                    configured_creds=True,
                    has_session=False,
                    authorized=False,
                    source="none",
                    error="Выполняется выход из аккаунта...",
                )
            cached = self._cached_profile or {}
            return AuthStatus(
                configured_creds=True,
                has_session=True,
                authorized=bool(self._last_auth_ok is not False),
                source=source,
                user_id=cached.get("user_id"),
                username=cached.get("username"),
                full_name=cached.get("full_name") or "Аккаунт (идёт синхронизация)",
                phone=cached.get("phone"),
            )

        async with self._op_lock:
            client = self._build_client(session_str)
            try:
                await client.connect()
                authorized = await client.is_user_authorized()
                if not authorized:
                    self._cached_profile = None
                    self._last_auth_ok = False
                    return AuthStatus(
                        configured_creds=True,
                        has_session=True,
                        authorized=False,
                        source=source,
                        error="Сессия истекла или была завершена",
                    )
                me = await client.get_me()
                info = _me_to_dict(me)
                self._cached_profile = dict(info)
                self._last_auth_ok = True
                return AuthStatus(
                    configured_creds=True,
                    has_session=True,
                    authorized=True,
                    source=source,
                    user_id=info["user_id"],
                    username=info["username"],
                    full_name=info["full_name"],
                    phone=info["phone"],
                )
            except Exception as e:
                self._last_auth_ok = False
                return AuthStatus(
                    configured_creds=True,
                    has_session=True,
                    authorized=False,
                    source=source,
                    error=str(e),
                )
            finally:
                try:
                    await client.disconnect()
                except Exception:
                    pass

    @asynccontextmanager
    async def batch_session(self) -> AsyncIterator[None]:
        """
        Удерживает одно MTProto-соединение Telethon на время пакетной синхронизации всех чатов,
        избегая повторных подключений/авторизаций для каждого чата.
        """
        self._require_credentials()
        session_str, _ = self.get_session_string()
        if not session_str:
            raise TelethonNotAuthorizedError(
                "Telegram-аккаунт для выгрузки не авторизован. Выполните вход через /auth."
            )

        async with self._op_lock:
            client = self._build_client(session_str)
            token: Optional[contextvars.Token[Optional[Any]]] = None
            try:
                await client.connect()
                if not await client.is_user_authorized():
                    self._last_auth_ok = False
                    raise TelethonNotAuthorizedError(
                        "Сессия Telegram недействительна. Выполните повторный вход через /auth."
                    )
                self._last_auth_ok = True
                self._batch_client = client
                token = _ACTIVE_BATCH_CLIENT.set(client)
                yield
            finally:
                if token is not None:
                    _ACTIVE_BATCH_CLIENT.reset(token)
                self._batch_client = None
                try:
                    await client.disconnect()
                except Exception:
                    pass

    async def sync_chat(
        self,
        username: str,
        archive_dir: Optional[Path] = None,
        limit: Optional[int] = None,
        progress_callback: Optional[Callable[[int, int], Any]] = None,
        access_hash: Optional[int] = None,
        chat_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        self._require_credentials()
        session_str, _ = self.get_session_string()
        if not session_str:
            raise TelethonNotAuthorizedError(
                "Telegram-аккаунт для выгрузки не авторизован. Выполните вход через /auth."
            )

        target_dir = Path(archive_dir) if archive_dir else self.config.CHATS_ARCHIVE_DIR
        ctx_client = _ACTIVE_BATCH_CLIENT.get()
        if ctx_client is not None and ctx_client is self._batch_client:
            return await sync_single_chat(
                client=ctx_client,
                username=username,
                out_dir=target_dir,
                limit=limit,
                progress_callback=progress_callback,
                access_hash=access_hash,
                chat_id=chat_id,
            )

        async with self._op_lock:
            client = self._build_client(session_str)
            try:
                await client.connect()
                if not await client.is_user_authorized():
                    raise TelethonNotAuthorizedError(
                        "Сессия Telegram недействительна. Выполните повторный вход через /auth."
                    )
                return await sync_single_chat(
                    client=client,
                    username=username,
                    out_dir=target_dir,
                    limit=limit,
                    progress_callback=progress_callback,
                    access_hash=access_hash,
                    chat_id=chat_id,
                )
            finally:
                try:
                    await client.disconnect()
                except Exception:
                    pass

    async def verify_public_chats(
        self,
        usernames: Sequence[str],
    ) -> Tuple[List[str], List[Tuple[str, str]]]:
        """
        Проверяет через подключённую сессию Telegram, что каждый переданный @username
        реально существует и является публичным каналом или публичным чатом (супергруппой),
        а не приватным чатом, личным аккаунтом или ботом.
        Возвращает (verified_usernames, rejected[(username, reason)]).
        """
        self._require_credentials()
        session_str, _ = self.get_session_string()
        if not session_str:
            raise TelethonNotAuthorizedError(
                "Telegram-аккаунт для выгрузки не авторизован. Выполните вход через /auth."
            )
        if self._op_lock.locked():
            raise RuntimeError("Сейчас выполняется другая операция с Telegram-сессией, подождите...")

        verified: List[str] = []
        rejected: List[Tuple[str, str]] = []

        async with self._op_lock:
            client = self._build_client(session_str)
            try:
                await client.connect()
                if not await client.is_user_authorized():
                    raise TelethonNotAuthorizedError(
                        "Сессия Telegram недействительна. Выполните повторный вход через /auth."
                    )

                for raw_uname in usernames:
                    uname = str(raw_uname or "").lstrip("@").strip().lower()
                    if not uname:
                        continue
                    try:
                        entity = await resolve_chat_entity(client, uname)
                    except Exception as exc:
                        ename = type(exc).__name__
                        if ename in ("UsernameNotOccupiedError", "UsernameInvalidError"):
                            rejected.append((uname, "публичный чат или канал с таким @username не найден в Telegram"))
                        elif ename in ("ChannelPrivateError", "ChatAdminRequiredError"):
                            rejected.append((uname, "чат/канал приватный или доступ к нему закрыт"))
                        elif ename == "FloodWaitError":
                            sec = getattr(exc, "seconds", 60)
                            rejected.append((uname, f"Telegram ограничил частоту проверок (повторите через {sec} сек.)"))
                        else:
                            rejected.append((uname, f"не удалось проверить публичность ({exc})"))
                        continue

                    cls_name = type(entity).__name__
                    chat_type = _detect_chat_type(entity)
                    if cls_name == "User" or chat_type == "personal_chat":
                        rejected.append((uname, "это личный аккаунт или бот, а не публичный чат/канал"))
                        continue
                    if cls_name == "Chat" or chat_type == "private_group":
                        rejected.append((uname, "это приватная группа без публичного @username"))
                        continue

                    raw_public = getattr(entity, "username", None)
                    if not raw_public:
                        active_unames = [
                            u
                            for u in (getattr(entity, "usernames", None) or [])
                            if getattr(u, "active", True) and getattr(u, "username", None)
                        ]
                        if active_unames:
                            raw_public = getattr(active_unames[0], "username", None)
                    if not raw_public or not str(raw_public).strip():
                        rejected.append((uname, "чат/канал приватный (отсутствует публичный @username)"))
                        continue

                    verified.append(uname)
            finally:
                try:
                    await client.disconnect()
                except Exception:
                    pass

        return verified, rejected

    async def cancel_pending_auth(self, user_id: int) -> None:
        pending = self._pending.pop(user_id, None)
        if pending is not None:
            try:
                await pending.client.disconnect()
            except Exception:
                pass

    async def _finalize_pending_auth(self, user_id: int, pending: PendingAuthSession) -> Dict[str, Any]:
        me = await pending.client.get_me()
        session_str = pending.client.session.save()
        self.save_session_string(session_str)
        self._pending.pop(user_id, None)
        try:
            await pending.client.disconnect()
        except Exception:
            pass
        info = _me_to_dict(me)
        self._cached_profile = dict(info)
        return info

    async def start_phone_auth(self, user_id: int, raw_phone: str) -> PhoneCodeChallenge:
        self._require_credentials()
        phone = re.sub(r"[\s\-()]", "", raw_phone.strip())
        if not phone.startswith("+"):
            phone = f"+{phone}"
        if not re.fullmatch(r"\+\d{7,16}", phone):
            raise ValueError(
                "Некорректный формат номера. Укажите номер в международном формате, например: +59899123456"
            )

        await self._evict_expired_pending()
        await self.cancel_pending_auth(user_id)
        client = self._build_client("")
        try:
            await client.connect()
            sent = await client.send_code_request(phone)
        except Exception as e:
            logger.warning("send_code_request failed for user_id=%s (%s): %s", user_id, type(e).__name__, e)
            try:
                await client.disconnect()
            except Exception:
                pass
            raise

        phone_code_hash = getattr(sent, "phone_code_hash", "") or ""
        if not phone_code_hash:
            try:
                await client.disconnect()
            except Exception:
                pass
            raise RuntimeError("Telegram не вернул phone_code_hash. Попробуйте ещё раз через минуту.")

        sent_type = getattr(sent, "type", None)
        sent_type_name = type(sent_type).__name__ if sent_type is not None else "Unknown"
        raw_len = getattr(sent_type, "length", 5)
        code_length = max(4, min(8, int(raw_len))) if raw_len else 5
        delivery_map = {
            "SentCodeTypeApp": "в приложение Telegram (служебный чат «Telegram»)",
            "SentCodeTypeSms": "по SMS на номер телефона",
            "SentCodeTypeCall": "голосовым звонком",
            "SentCodeTypeFlashCall": "входящим звонком",
            "SentCodeTypeMissedCall": "пропущенным звонком",
            "SentCodeTypeFragmentSms": "через Fragment / SMS",
            "SentCodeTypeEmailCode": "на привязанный e-mail",
        }
        delivery = delivery_map.get(sent_type_name, f"через {sent_type_name}")
        dc_id = getattr(getattr(client, "session", None), "dc_id", None)
        logger.info(
            "send_code_request ok user_id=%s dc=%s type=%s code_len=%s",
            user_id,
            dc_id,
            sent_type_name,
            code_length,
        )

        self._pending[user_id] = PendingAuthSession(
            user_id=user_id,
            mode="phone",
            client=client,
            phone=phone,
            phone_code_hash=phone_code_hash,
            code_length=code_length,
            delivery=delivery,
        )
        return PhoneCodeChallenge(
            phone=phone,
            code_length=code_length,
            delivery=delivery,
            dc_id=dc_id,
        )

    def get_phone_pad_state(self, user_id: int) -> Tuple[int, int, str, str]:
        pending = self._pending.get(user_id)
        if pending is None or pending.mode != "phone":
            raise PendingAuthNotFoundError("Активный запрос кода не найден. Запросите новый код.")
        return len(pending.entered_digits), pending.code_length, pending.delivery, pending.phone

    def press_code_digit(self, user_id: int, digit: str) -> Tuple[int, int, str]:
        pending = self._pending.get(user_id)
        if pending is None or pending.mode != "phone":
            raise PendingAuthNotFoundError("Активный запрос кода не найден. Запросите новый код.")
        if len(digit) == 1 and "0" <= digit <= "9":
            max_len = max(pending.code_length, 8)
            if len(pending.entered_digits) < max_len:
                pending.entered_digits += digit
        return len(pending.entered_digits), pending.code_length, pending.delivery

    def backspace_code_digit(self, user_id: int) -> Tuple[int, int, str]:
        pending = self._pending.get(user_id)
        if pending is None or pending.mode != "phone":
            raise PendingAuthNotFoundError("Активный запрос кода не найден. Запросите новый код.")
        pending.entered_digits = pending.entered_digits[:-1]
        return len(pending.entered_digits), pending.code_length, pending.delivery

    def clear_code_digits(self, user_id: int) -> Tuple[int, int, str]:
        pending = self._pending.get(user_id)
        if pending is None or pending.mode != "phone":
            raise PendingAuthNotFoundError("Активный запрос кода не найден. Запросите новый код.")
        pending.entered_digits = ""
        return 0, pending.code_length, pending.delivery

    async def submit_entered_phone_code(
        self, user_id: int
    ) -> Tuple[str, Optional[Dict[str, Any]]]:
        pending = self._pending.get(user_id)
        if pending is None or pending.mode != "phone":
            raise PendingAuthNotFoundError("Активный запрос кода не найден. Запросите новый код.")
        if not pending.entered_digits:
            raise ValueError("Сначала наберите цифры кода кнопками.")
        return await self.submit_phone_code(user_id, pending.entered_digits)

    async def submit_phone_code(
        self, user_id: int, raw_code: str
    ) -> Tuple[str, Optional[Dict[str, Any]]]:
        from telethon.errors import (
            PhoneCodeExpiredError,
            PhoneCodeInvalidError,
            SessionPasswordNeededError,
        )

        pending = self._pending.get(user_id)
        if pending is None or pending.mode != "phone":
            raise PendingAuthNotFoundError("Активный запрос кода не найден. Начните вход заново через /auth.")
        if pending.submitting:
            raise RuntimeError("Проверка кода уже выполняется, подождите...")

        code = re.sub(r"\D", "", raw_code)
        if not code:
            raise ValueError("Не удалось распознать цифры кода. Наберите код кнопками или отправьте /auth.")

        pending.submitting = True
        try:
            if hasattr(pending.client, "is_connected") and not pending.client.is_connected():
                await pending.client.connect()
            await pending.client.sign_in(
                phone=pending.phone,
                code=code,
                phone_code_hash=pending.phone_code_hash,
            )
        except SessionPasswordNeededError:
            logger.info("Telethon sign_in requires 2FA for user_id=%s", user_id)
            pending.needs_2fa = True
            pending.entered_digits = ""
            return "2fa_required", None
        except PhoneCodeInvalidError:
            logger.warning("PhoneCodeInvalidError for user_id=%s (len=%s)", user_id, len(code))
            pending.entered_digits = ""
            raise
        except PhoneCodeExpiredError:
            logger.warning("PhoneCodeExpiredError for user_id=%s (len=%s)", user_id, len(code))
            pending.entered_digits = ""
            raise
        except Exception as e:
            logger.warning("sign_in failed for user_id=%s (%s): %s", user_id, type(e).__name__, e)
            raise
        finally:
            pending.submitting = False

        logger.info("Telethon sign_in succeeded for user_id=%s", user_id)
        info = await self._finalize_pending_auth(user_id, pending)
        return "ok", info

    async def submit_2fa_password(self, user_id: int, password: str) -> Dict[str, Any]:
        await self._evict_expired_pending()
        pending = self._pending.get(user_id)
        if pending is None or not pending.needs_2fa:
            raise PendingAuthNotFoundError("Запрос 2FA-пароля не найден. Начните вход заново через /auth.")
        if pending.submitting:
            raise RuntimeError("Проверка 2FA-пароля уже выполняется, подождите...")

        pending.submitting = True
        try:
            if hasattr(pending.client, "is_connected") and not pending.client.is_connected():
                await pending.client.connect()
            await pending.client.sign_in(password=password)
        finally:
            pending.submitting = False

        logger.info("Telethon 2FA sign_in succeeded for user_id=%s", user_id)
        return await self._finalize_pending_auth(user_id, pending)

    async def start_qr_auth(self, user_id: int) -> Tuple[bytes, str]:
        self._require_credentials()
        await self._evict_expired_pending()
        await self.cancel_pending_auth(user_id)
        client = self._build_client("")
        try:
            await client.connect()
            qr = await client.qr_login()
            png_bytes = await asyncio.to_thread(render_qr_png, qr.url)
        except Exception:
            try:
                await client.disconnect()
            except Exception:
                pass
            raise

        self._pending[user_id] = PendingAuthSession(
            user_id=user_id,
            mode="qr",
            client=client,
            qr_login=qr,
        )
        return png_bytes, qr.url

    async def wait_qr_auth(
        self, user_id: int, timeout: float = 28.0
    ) -> Tuple[str, Optional[Dict[str, Any]]]:
        from telethon.errors import SessionPasswordNeededError

        pending = self._pending.get(user_id)
        if pending is None or pending.mode != "qr" or pending.qr_login is None:
            raise PendingAuthNotFoundError("QR-сессия не найдена. Запустите /auth заново.")

        try:
            await pending.qr_login.wait(timeout=timeout)
        except asyncio.TimeoutError:
            return "timeout", None
        except SessionPasswordNeededError:
            pending.needs_2fa = True
            return "2fa_required", None
        except Exception:
            await self.cancel_pending_auth(user_id)
            raise

        info = await self._finalize_pending_auth(user_id, pending)
        return "ok", info

    async def logout(self, revoke_remote: bool = False) -> bool:
        had_file = self.config.TELETHON_SESSION_FILE.exists()
        self._logging_out = True
        try:
            if revoke_remote and self.has_credentials():
                session_str, _ = self.get_session_string()
                if session_str:
                    async with self._op_lock:
                        client = self._build_client(session_str)
                        try:
                            await client.connect()
                            if await client.is_user_authorized():
                                await client.log_out()
                        except Exception:
                            pass
                        finally:
                            try:
                                await client.disconnect()
                            except Exception:
                                pass
            self.clear_session()
            self._last_auth_ok = False
        finally:
            self._logging_out = False
        return had_file
