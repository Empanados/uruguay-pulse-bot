import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional, Set
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_BOT_TIMEZONE = "America/Montevideo"
DEFAULT_GDRIVE_SCOPES = "https://www.googleapis.com/auth/drive.file"
DEFAULT_DIGEST_MODEL = "gemini-flash-latest"
DEFAULT_DIGEST_FALLBACK_MODEL = "gemini-3.5-flash-lite"
DEFAULT_DIGEST_FALLBACK_MODELS = ("gemini-3.7-flash", "gemini-3.6-flash", "gemini-3.5-flash-lite")


def _parse_str_list(raw: str) -> List[str]:
    seen = set()
    result: List[str] = []
    for item in (raw or "").split(","):
        cleaned = item.strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            result.append(cleaned)
    return result


def normalize_timezone_name(raw: str, default: str = DEFAULT_BOT_TIMEZONE) -> str:
    """Проверяет IANA-название часового пояса и возвращает валидное имя."""
    candidate = (raw or "").strip() or default
    try:
        ZoneInfo(candidate)
        return candidate
    except ZoneInfoNotFoundError:
        if candidate != default:
            try:
                ZoneInfo(default)
                return default
            except ZoneInfoNotFoundError:
                pass
        return "UTC"


def _resolve_path(raw: str, base_dir: Path = BASE_DIR) -> Path:
    path = Path(raw)
    return path if path.is_absolute() else (base_dir / path)


def _parse_int(raw: str, default: int) -> int:
    try:
        return int(raw.strip())
    except (ValueError, AttributeError):
        return default


def _parse_optional_int(raw: str) -> Optional[int]:
    cleaned = raw.strip()
    if not cleaned:
        return None
    try:
        return int(cleaned)
    except ValueError:
        return None


def _parse_int_list(raw: str) -> List[int]:
    result: List[int] = []
    for item in raw.split(","):
        cleaned = item.strip()
        if not cleaned:
            continue
        try:
            result.append(int(cleaned))
        except ValueError:
            continue
    return result


@dataclass
class BotConfig:
    """Настройки Telegram-бота для инкрементальной выгрузки чатов в .md."""

    base_dir: Path = BASE_DIR
    TELEGRAM_BOT_TOKEN: str = ""
    ALLOWED_USER_IDS: List[int] = field(default_factory=list)
    ADMIN_USER_ID: Optional[int] = None
    NOTIFY_ON_STARTUP: bool = True

    TG_API_ID: Optional[int] = None
    TG_API_HASH: str = ""
    TG_SESSION_STRING: str = ""

    STORAGE_DIR: Path = field(default_factory=lambda: BASE_DIR / "storage")
    CHATS_SEED_PATH: Path = field(default_factory=lambda: BASE_DIR / "chats.txt")
    CHATS_LIST_PATH: Path = field(default_factory=lambda: BASE_DIR / "storage" / "chats_list.json")
    CHATS_ARCHIVE_DIR: Path = field(default_factory=lambda: BASE_DIR / "storage" / "chats")
    EXPORTS_DIR: Path = field(default_factory=lambda: BASE_DIR / "storage" / "exports")
    TELETHON_SESSION_FILE: Path = field(
        default_factory=lambda: BASE_DIR / "storage" / "telethon_session.txt"
    )
    GDRIVE_TOKEN_PATH: Path = field(
        default_factory=lambda: BASE_DIR / "storage" / "gdrive_token.json"
    )
    GDRIVE_CONFIG_PATH: Path = field(
        default_factory=lambda: BASE_DIR / "storage" / "gdrive_config.json"
    )
    SCHEDULE_CONFIG_PATH: Path = field(
        default_factory=lambda: BASE_DIR / "storage" / "schedule_settings.json"
    )
    DIGEST_CONFIG_PATH: Path = field(
        default_factory=lambda: BASE_DIR / "storage" / "digest_settings.json"
    )

    GEMINI_API_KEY: str = ""
    DIGEST_MODEL: str = DEFAULT_DIGEST_MODEL
    DIGEST_FALLBACK_MODEL: str = DEFAULT_DIGEST_FALLBACK_MODEL
    DIGEST_FALLBACK_MODELS: List[str] = field(
        default_factory=lambda: list(DEFAULT_DIGEST_FALLBACK_MODELS)
    )
    DIGEST_DEFAULT_HOURS: int = 8
    DIGEST_RETENTION_HOURS: int = 48

    GOOGLE_CLIENT_ID: str = ""
    GOOGLE_CLIENT_SECRET: str = ""
    GOOGLE_DRIVE_SCOPES: str = DEFAULT_GDRIVE_SCOPES
    GOOGLE_DRIVE_FOLDER_NAME: str = "tg-sum-bot"
    GOOGLE_SITE_VERIFICATION: str = ""
    PRIVACY_CONTACT_EMAIL: str = ""
    BOT_TIMEZONE: str = DEFAULT_BOT_TIMEZONE

    NOTEBOOKLM_MAX_WORDS: int = 350_000
    NOTEBOOKLM_MAX_BYTES: int = 30 * 1024 * 1024  # 30 MiB (безопасно для NotebookLM и загрузки в Drive)
    GOOGLE_DOC_MAX_CHARS: int = 900_000  # Безопасно ниже жёсткого лимита Google Docs API (~1.02M символов)
    GOOGLE_DOC_MAX_WORDS: int = 400_000  # Безопасно ниже лимита NotebookLM (500k слов на один источник)

    BOT_MODE: str = ""
    WEBHOOK_URL: str = ""
    WEBHOOK_PATH: str = "/webhook"
    WEBHOOK_SECRET: str = ""
    PORT: int = 8080
    POLLING_TIMEOUT: int = 30

    @classmethod
    def from_env(cls, env_file: Optional[Path] = BASE_DIR / ".env") -> "BotConfig":
        if env_file is not None and env_file.exists():
            load_dotenv(env_file, override=False)
        else:
            load_dotenv(override=False)

        storage_dir = _resolve_path(os.getenv("STORAGE_DIR", "storage"))
        chats_seed = _resolve_path(os.getenv("TG_CHATS_CONFIG", "chats.txt"))
        raw_archive_dir = os.getenv("TG_CHATS_OUTPUT_DIR", "").strip()
        archive_dir = _resolve_path(raw_archive_dir) if raw_archive_dir else (storage_dir / "chats")

        webhook_path = os.getenv("WEBHOOK_PATH", "/webhook").strip() or "/webhook"
        if not webhook_path.startswith("/"):
            webhook_path = f"/{webhook_path}"

        return cls(
            base_dir=BASE_DIR,
            TELEGRAM_BOT_TOKEN=os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
            ALLOWED_USER_IDS=_parse_int_list(os.getenv("ALLOWED_USER_IDS", "")),
            ADMIN_USER_ID=_parse_optional_int(os.getenv("ADMIN_USER_ID", "")),
            NOTIFY_ON_STARTUP=os.getenv("NOTIFY_ON_STARTUP", "true").strip().lower() == "true",
            TG_API_ID=_parse_optional_int(os.getenv("TG_API_ID", "")),
            TG_API_HASH=os.getenv("TG_API_HASH", "").strip(),
            TG_SESSION_STRING=os.getenv("TG_SESSION_STRING", "").strip(),
            STORAGE_DIR=storage_dir,
            CHATS_SEED_PATH=chats_seed,
            CHATS_LIST_PATH=storage_dir / "chats_list.json",
            CHATS_ARCHIVE_DIR=archive_dir,
            EXPORTS_DIR=storage_dir / "exports",
            TELETHON_SESSION_FILE=storage_dir / "telethon_session.txt",
            GDRIVE_TOKEN_PATH=storage_dir / "gdrive_token.json",
            GDRIVE_CONFIG_PATH=storage_dir / "gdrive_config.json",
            SCHEDULE_CONFIG_PATH=storage_dir / "schedule_settings.json",
            DIGEST_CONFIG_PATH=storage_dir / "digest_settings.json",
            GEMINI_API_KEY=(
                os.getenv("GEMINI_API_KEY", "").strip()
                or os.getenv("GOOGLE_API_KEY", "").strip()
            ),
            DIGEST_MODEL=(
                os.getenv("DIGEST_MODEL", DEFAULT_DIGEST_MODEL).strip()
                or DEFAULT_DIGEST_MODEL
            ),
            DIGEST_FALLBACK_MODEL=(
                os.getenv("DIGEST_FALLBACK_MODEL", DEFAULT_DIGEST_FALLBACK_MODEL).strip()
                or DEFAULT_DIGEST_FALLBACK_MODEL
            ),
            DIGEST_FALLBACK_MODELS=(
                _parse_str_list(os.getenv("DIGEST_FALLBACK_MODELS", ""))
                or list(DEFAULT_DIGEST_FALLBACK_MODELS)
            ),
            DIGEST_DEFAULT_HOURS=max(1, _parse_int(os.getenv("DIGEST_DEFAULT_HOURS", ""), 8)),
            DIGEST_RETENTION_HOURS=max(8, _parse_int(os.getenv("DIGEST_RETENTION_HOURS", ""), 48)),
            GOOGLE_CLIENT_ID=os.getenv("GOOGLE_CLIENT_ID", "").strip(),
            GOOGLE_CLIENT_SECRET=os.getenv("GOOGLE_CLIENT_SECRET", "").strip(),
            GOOGLE_DRIVE_SCOPES=os.getenv("GOOGLE_DRIVE_SCOPES", DEFAULT_GDRIVE_SCOPES).strip()
            or DEFAULT_GDRIVE_SCOPES,
            GOOGLE_DRIVE_FOLDER_NAME=os.getenv("GOOGLE_DRIVE_FOLDER_NAME", "tg-sum-bot").strip()
            or "tg-sum-bot",
            GOOGLE_SITE_VERIFICATION=os.getenv("GOOGLE_SITE_VERIFICATION", "").strip(),
            PRIVACY_CONTACT_EMAIL=os.getenv("PRIVACY_CONTACT_EMAIL", "").strip(),
            BOT_TIMEZONE=normalize_timezone_name(os.getenv("BOT_TIMEZONE", DEFAULT_BOT_TIMEZONE)),
            NOTEBOOKLM_MAX_WORDS=max(1_000, _parse_int(os.getenv("NOTEBOOKLM_MAX_WORDS", ""), 350_000)),
            NOTEBOOKLM_MAX_BYTES=max(
                100_000, _parse_int(os.getenv("NOTEBOOKLM_MAX_BYTES", ""), 30 * 1024 * 1024)
            ),
            GOOGLE_DOC_MAX_CHARS=max(
                100, _parse_int(os.getenv("GOOGLE_DOC_MAX_CHARS", ""), 900_000)
            ),
            GOOGLE_DOC_MAX_WORDS=max(
                100, _parse_int(os.getenv("GOOGLE_DOC_MAX_WORDS", ""), 400_000)
            ),
            BOT_MODE=os.getenv("BOT_MODE", "").strip().lower(),
            WEBHOOK_URL=os.getenv("WEBHOOK_URL", "").strip(),
            WEBHOOK_PATH=webhook_path,
            WEBHOOK_SECRET=os.getenv("WEBHOOK_SECRET", "").strip(),
            PORT=_parse_int(os.getenv("PORT", ""), 8080),
            POLLING_TIMEOUT=max(5, _parse_int(os.getenv("POLLING_TIMEOUT", ""), 30)),
        )

    def get_allowed_user_ids(self) -> Set[int]:
        allowed = set(self.ALLOWED_USER_IDS)
        if self.ADMIN_USER_ID is not None:
            allowed.add(self.ADMIN_USER_ID)
        return allowed

    def get_digest_model_chain(self, custom_chain: Optional[List[str]] = None) -> List[str]:
        candidates: List[str] = []
        if custom_chain:
            candidates.extend(custom_chain)
        else:
            candidates.append(self.DIGEST_MODEL)
            candidates.extend(self.DIGEST_FALLBACK_MODELS)
            candidates.append(self.DIGEST_FALLBACK_MODEL)
        seen = set()
        chain: List[str] = []
        for m in candidates:
            cleaned = str(m or "").strip()
            if cleaned and cleaned not in seen:
                seen.add(cleaned)
                chain.append(cleaned)
        return chain or [DEFAULT_DIGEST_MODEL, DEFAULT_DIGEST_FALLBACK_MODEL]

    def ensure_dirs(self) -> None:
        for directory in (self.STORAGE_DIR, self.CHATS_ARCHIVE_DIR, self.EXPORTS_DIR):
            directory.mkdir(parents=True, exist_ok=True)
            try:
                os.chmod(directory, 0o700)
            except OSError:
                pass
        for sensitive_file in (
            self.TELETHON_SESSION_FILE,
            self.GDRIVE_TOKEN_PATH,
            self.GDRIVE_CONFIG_PATH,
            self.SCHEDULE_CONFIG_PATH,
            self.DIGEST_CONFIG_PATH,
        ):
            if sensitive_file.exists():
                try:
                    os.chmod(sensitive_file, 0o600)
                except OSError:
                    pass

    def validate(self) -> None:
        if not self.TELEGRAM_BOT_TOKEN:
            raise ValueError("Не задан TELEGRAM_BOT_TOKEN.")


config = BotConfig.from_env()
