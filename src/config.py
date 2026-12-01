import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Set
from urllib.parse import urlparse
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_BOT_TIMEZONE = "America/Montevideo"
DEFAULT_COMMUNITY_EVENTS_LOOKBACK_DAYS = 7
DEFAULT_PASSPORT_NEWS_FIRST_DATE = "2026-11-30"
DEFAULT_PASSPORT_NEWS_RUN_TIME = "12:00"
DEFAULT_GDRIVE_SCOPES = "https://www.googleapis.com/auth/drive.file"
DEFAULT_GEMINI_API_BASE = "https://generativelanguage.googleapis.com/v1beta/models"
DEFAULT_OPENAI_API_BASE = "https://api.openai.com/v1"
DEFAULT_OPENROUTER_API_BASE = "https://openrouter.ai/api/v1"
DEFAULT_ANTHROPIC_API_BASE = "https://api.anthropic.com/v1"
DEFAULT_OPENAI_MODEL = "gpt-4o-mini"
DEFAULT_ANTHROPIC_MODEL = "claude-sonnet-4-20250514"
DEFAULT_URUGUAY_API_BASE = "https://uruguayapi.onrender.com"
DEFAULT_URUGUAY_API_TIMEOUT = 60.0
DEFAULT_URUGUAY_API_MAX_RETRIES = 2
DEFAULT_DIGEST_MODEL = "gemini-4-hydrogen"
DEFAULT_DIGEST_FALLBACK_MODEL = "gemini-3.5-flash-lite"
DEFAULT_DIGEST_FALLBACK_MODELS = (
    "gemini-flash-latest",
    "gemini-3.8-flash",
    "gemini-3.7-flash",
    "gemini-3.6-flash",
    "gemini-3.5-flash",
    "gemini-3.5-flash-lite",
    "gemini-3.1-flash-lite",
)
VALID_LLM_MODEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$")
VALID_GEMINI_MODEL_RE = VALID_LLM_MODEL_RE


def is_valid_llm_model_id(raw: str) -> bool:
    cleaned = str(raw or "").strip()
    if not cleaned or ".." in cleaned or "//" in cleaned or cleaned.endswith("/"):
        return False
    return bool(VALID_LLM_MODEL_RE.fullmatch(cleaned))


def is_valid_gemini_model_id(raw: str) -> bool:
    return is_valid_llm_model_id(raw)


def _normalize_http_url(raw: str) -> str:
    cleaned = str(raw or "").strip().rstrip("/")
    if not cleaned:
        return ""
    parsed = urlparse(cleaned)
    if parsed.scheme.lower() not in ("http", "https") or not parsed.netloc:
        return ""
    return cleaned


def _parse_headers_json(raw: str) -> Dict[str, str]:
    cleaned = str(raw or "").strip()
    if not cleaned:
        return {}
    try:
        parsed = json.loads(cleaned)
    except (json.JSONDecodeError, TypeError, ValueError):
        return {}
    if not isinstance(parsed, dict):
        return {}
    out: Dict[str, str] = {}
    for k, v in parsed.items():
        key = str(k or "").strip()
        val = str(v if v is not None else "").strip()
        if key and val and "\n" not in key and "\r" not in key and "\n" not in val and "\r" not in val:
            out[key] = val
    return out


def _parse_float(raw: str, default: float) -> float:
    try:
        return float(str(raw).strip())
    except (ValueError, TypeError, AttributeError):
        return default


def _normalize_llm_provider(raw: str) -> str:
    cleaned = str(raw or "").strip().lower()
    if not cleaned or cleaned == "auto":
        return "auto"
    if cleaned in ("gemini", "google", "google-ai", "google_ai"):
        return "gemini"
    if cleaned in ("openai", "openai-compatible", "openai_compatible", "openrouter", "deepseek", "groq", "ollama", "vllm", "litellm"):
        return "openai"
    if cleaned in ("anthropic", "claude"):
        return "anthropic"
    return "auto"


def _parse_bool(raw: str, default: bool = True) -> bool:
    cleaned = (raw or "").strip().lower()
    if not cleaned:
        return default
    if cleaned in ("1", "true", "yes", "on"):
        return True
    if cleaned in ("0", "false", "no", "off"):
        return False
    return default


def _parse_str_list(raw: str) -> List[str]:
    seen = set()
    result: List[str] = []
    for item in (raw or "").split(","):
        cleaned = item.strip()
        if cleaned and is_valid_gemini_model_id(cleaned) and cleaned not in seen:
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
    TELEGRAM_BOT_TOKEN: str = field(default="", repr=False)
    ALLOWED_USER_IDS: List[int] = field(default_factory=list)
    ADMIN_USER_ID: Optional[int] = None
    NOTIFY_ON_STARTUP: bool = True

    TG_API_ID: Optional[int] = None
    TG_API_HASH: str = field(default="", repr=False)
    TG_SESSION_STRING: str = field(default="", repr=False)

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
    EVENTS_CONFIG_PATH: Path = field(
        default_factory=lambda: BASE_DIR / "storage" / "events_settings.json"
    )
    URUGUAY_API_BASE_URL: str = DEFAULT_URUGUAY_API_BASE
    URUGUAY_API_TIMEOUT: float = DEFAULT_URUGUAY_API_TIMEOUT
    URUGUAY_API_MAX_RETRIES: int = DEFAULT_URUGUAY_API_MAX_RETRIES
    URUGUAY_API_REDTICKETS_DETAILS: bool = False

    GEMINI_API_KEY: str = field(default="", repr=False)
    GEMINI_FREE_API_KEY: str = field(default="", repr=False)
    GEMINI_FALLBACK_API_KEY: str = field(default="", repr=False)
    GEMINI_DRY_RUN_API_KEY: str = field(default="", repr=False)
    LLM_PROVIDER: str = "gemini"
    LLM_API_URL: str = DEFAULT_GEMINI_API_BASE
    LLM_API_KEY: str = field(default="", repr=False)
    LLM_FREE_API_KEY: str = field(default="", repr=False)
    LLM_FALLBACK_API_KEY: str = field(default="", repr=False)
    LLM_DRY_RUN_API_KEY: str = field(default="", repr=False)
    LLM_AUTH_HEADER: str = ""
    LLM_AUTH_PREFIX: Optional[str] = None
    LLM_EXTRA_HEADERS: Dict[str, str] = field(default_factory=dict, repr=False)
    LLM_ALLOW_EMPTY_API_KEY: bool = False
    LLM_INTER_BATCH_DELAY: float = 13.0
    DIGEST_MODEL: str = DEFAULT_DIGEST_MODEL
    DIGEST_FALLBACK_MODEL: str = DEFAULT_DIGEST_FALLBACK_MODEL
    DIGEST_FALLBACK_MODELS: List[str] = field(
        default_factory=lambda: list(DEFAULT_DIGEST_FALLBACK_MODELS)
    )
    DIGEST_DEFAULT_HOURS: int = 8
    DIGEST_RETENTION_HOURS: int = 48
    COMMUNITY_EVENTS_LOOKBACK_DAYS: int = DEFAULT_COMMUNITY_EVENTS_LOOKBACK_DAYS

    GOOGLE_CLIENT_ID: str = ""
    GOOGLE_CLIENT_SECRET: str = field(default="", repr=False)
    GOOGLE_DRIVE_SCOPES: str = DEFAULT_GDRIVE_SCOPES
    GOOGLE_DRIVE_FOLDER_NAME: str = "tg-sum-bot"
    GOOGLE_SITE_VERIFICATION: str = ""
    PRIVACY_CONTACT_EMAIL: str = ""
    BOT_TIMEZONE: str = DEFAULT_BOT_TIMEZONE
    PASSPORT_NEWS_DOC_ID: str = ""
    PASSPORT_NEWS_SERVICE_ACCOUNT_JSON: str = field(default="", repr=False)
    PASSPORT_NEWS_FIRST_DATE: str = DEFAULT_PASSPORT_NEWS_FIRST_DATE
    PASSPORT_NEWS_RUN_TIME: str = DEFAULT_PASSPORT_NEWS_RUN_TIME
    PASSPORT_NEWS_CHANNEL_ID: Optional[int] = None

    NOTEBOOKLM_MAX_WORDS: int = 350_000
    NOTEBOOKLM_MAX_BYTES: int = 30 * 1024 * 1024  # 30 MiB (безопасно для NotebookLM и загрузки в Drive)
    GOOGLE_DOC_MAX_CHARS: int = 900_000  # Безопасно ниже жёсткого лимита Google Docs API (~1.02M символов)
    GOOGLE_DOC_MAX_WORDS: int = 400_000  # Безопасно ниже лимита NotebookLM (500k слов на один источник)

    BOT_MODE: str = ""
    WEBHOOK_URL: str = ""
    WEBHOOK_PATH: str = "/webhook"
    WEBHOOK_SECRET: str = field(default="", repr=False)
    CRON_SECRET: str = field(default="", repr=False)
    PORT: int = 8080
    POLLING_TIMEOUT: int = 30

    @classmethod
    def from_env(cls, env_file: Optional[Path] = BASE_DIR / ".env") -> "BotConfig":
        if env_file is not None and env_file.exists():
            load_dotenv(env_file, override=False)

        storage_dir = _resolve_path(os.getenv("STORAGE_DIR", "storage"))
        chats_seed = _resolve_path(os.getenv("TG_CHATS_CONFIG", "chats.txt"))
        raw_archive_dir = os.getenv("TG_CHATS_OUTPUT_DIR", "").strip()
        archive_dir = _resolve_path(raw_archive_dir) if raw_archive_dir else (storage_dir / "chats")

        webhook_path = os.getenv("WEBHOOK_PATH", "/webhook").strip() or "/webhook"
        if not webhook_path.startswith("/"):
            webhook_path = f"/{webhook_path}"

        gemini_api_key = (
            os.getenv("GEMINI_API_KEY", "").strip()
            or os.getenv("GOOGLE_API_KEY", "").strip()
        )
        gemini_free_key = (
            os.getenv("GEMINI_FREE_API_KEY", "").strip()
            or os.getenv("GEMINI_API_KEY_FREE", "").strip()
        )
        gemini_fallback_key = (
            os.getenv("GEMINI_FALLBACK_API_KEY", "").strip()
            or os.getenv("GEMINI_PAID_API_KEY", "").strip()
        )
        gemini_dry_run_key = (
            os.getenv("GEMINI_DRY_RUN_API_KEY", "").strip()
            or os.getenv("GEMINI_API_KEY_DRY_RUN", "").strip()
        )
        has_any_gemini_key = bool(
            gemini_api_key or gemini_free_key or gemini_fallback_key or gemini_dry_run_key
        )

        openai_api_key = os.getenv("OPENAI_API_KEY", "").strip()
        openrouter_api_key = os.getenv("OPENROUTER_API_KEY", "").strip()
        anthropic_api_key = os.getenv("ANTHROPIC_API_KEY", "").strip()

        raw_llm_api_key = os.getenv("LLM_API_KEY", "").strip()
        raw_llm_free_key = os.getenv("LLM_FREE_API_KEY", "").strip()
        raw_llm_fallback_key = os.getenv("LLM_FALLBACK_API_KEY", "").strip()
        raw_llm_dry_run_key = os.getenv("LLM_DRY_RUN_API_KEY", "").strip()

        generic_api_url = _normalize_http_url(
            os.getenv("LLM_API_URL", "").strip() or os.getenv("LLM_BASE_URL", "").strip()
        )
        gemini_base_url = _normalize_http_url(os.getenv("GEMINI_API_BASE", "").strip())
        openai_base_url = _normalize_http_url(
            os.getenv("OPENAI_BASE_URL", "").strip() or os.getenv("OPENAI_API_BASE", "").strip()
        )
        anthropic_base_url = _normalize_http_url(os.getenv("ANTHROPIC_BASE_URL", "").strip())

        explicit_provider = _normalize_llm_provider(os.getenv("LLM_PROVIDER", ""))
        if explicit_provider != "auto":
            llm_provider = explicit_provider
        elif generic_api_url:
            low_u = generic_api_url.lower()
            if "anthropic" in low_u:
                llm_provider = "anthropic"
            elif "generativelanguage.googleapis.com" in low_u or ":generatecontent" in low_u:
                llm_provider = "gemini"
            else:
                llm_provider = "openai"
        elif openai_base_url:
            llm_provider = "openai"
        elif anthropic_base_url:
            llm_provider = "anthropic"
        elif (raw_llm_api_key or raw_llm_free_key or openai_api_key or openrouter_api_key) and not has_any_gemini_key:
            llm_provider = "openai"
        elif anthropic_api_key and not has_any_gemini_key:
            llm_provider = "anthropic"
        else:
            llm_provider = "gemini"

        if llm_provider == "gemini":
            llm_api_url = generic_api_url or gemini_base_url or DEFAULT_GEMINI_API_BASE
            llm_api_key = raw_llm_api_key or gemini_api_key
            llm_free_key = raw_llm_free_key or gemini_free_key
            llm_fallback_key = raw_llm_fallback_key or gemini_fallback_key
            llm_dry_run_key = raw_llm_dry_run_key or gemini_dry_run_key
            default_model = DEFAULT_DIGEST_MODEL
            default_fb_single = DEFAULT_DIGEST_FALLBACK_MODEL
        elif llm_provider == "anthropic":
            llm_api_url = generic_api_url or anthropic_base_url or DEFAULT_ANTHROPIC_API_BASE
            llm_api_key = raw_llm_api_key or anthropic_api_key
            llm_free_key = raw_llm_free_key
            llm_fallback_key = raw_llm_fallback_key
            llm_dry_run_key = raw_llm_dry_run_key
            default_model = DEFAULT_ANTHROPIC_MODEL
            default_fb_single = ""
        else:
            default_openai_url = (
                DEFAULT_OPENROUTER_API_BASE
                if (openrouter_api_key and not openai_api_key and not raw_llm_api_key)
                else DEFAULT_OPENAI_API_BASE
            )
            llm_api_url = generic_api_url or openai_base_url or default_openai_url
            llm_api_key = raw_llm_api_key or openai_api_key or openrouter_api_key
            llm_free_key = raw_llm_free_key
            llm_fallback_key = raw_llm_fallback_key
            llm_dry_run_key = raw_llm_dry_run_key
            default_model = DEFAULT_OPENAI_MODEL
            default_fb_single = ""

        allow_empty_key = _parse_bool(os.getenv("LLM_ALLOW_EMPTY_API_KEY", ""), default=False)
        if llm_api_key.lower() in ("none", "no-key", "no_key", "empty"):
            llm_api_key = ""
            allow_empty_key = True
        if not allow_empty_key and generic_api_url:
            host = (urlparse(generic_api_url).hostname or "").lower()
            if host in ("localhost", "127.0.0.1", "::1", "ollama", "vllm", "host.docker.internal"):
                allow_empty_key = True

        raw_auth_prefix = os.getenv("LLM_AUTH_PREFIX", None)
        auth_prefix = raw_auth_prefix if raw_auth_prefix is not None else None
        extra_headers = _parse_headers_json(os.getenv("LLM_EXTRA_HEADERS_JSON", ""))

        default_delay = 13.0 if llm_provider == "gemini" else 1.0
        raw_delay = os.getenv("LLM_INTER_BATCH_DELAY", "").strip()
        inter_batch_delay = max(0.0, _parse_float(raw_delay, default_delay)) if raw_delay else default_delay

        raw_digest_model = (
            os.getenv("LLM_MODEL", "").strip()
            or os.getenv("DIGEST_MODEL", "").strip()
            or default_model
        )
        if not is_valid_llm_model_id(raw_digest_model):
            raw_digest_model = default_model

        raw_fallback_single = (
            os.getenv("LLM_FALLBACK_MODEL", "").strip()
            or os.getenv("DIGEST_FALLBACK_MODEL", "").strip()
        )
        if raw_fallback_single and not is_valid_llm_model_id(raw_fallback_single):
            raw_fallback_single = ""
        fallback_single = raw_fallback_single or default_fb_single

        parsed_fallbacks = _parse_str_list(
            os.getenv("LLM_FALLBACK_MODELS", "").strip()
            or os.getenv("DIGEST_FALLBACK_MODELS", "").strip()
        )
        if parsed_fallbacks:
            fallback_models = parsed_fallbacks
        elif raw_fallback_single:
            fallback_models = [raw_fallback_single]
        elif llm_provider == "gemini":
            fallback_models = list(DEFAULT_DIGEST_FALLBACK_MODELS)
        else:
            fallback_models = []

        raw_port = _parse_int(os.getenv("PORT", ""), 8080)
        port = raw_port if 1 <= raw_port <= 65535 else 8080

        uruguay_api_base = (
            _normalize_http_url(os.getenv("URUGUAY_API_BASE_URL", "").strip())
            or DEFAULT_URUGUAY_API_BASE
        )
        uruguay_api_timeout = max(
            10.0,
            min(
                120.0,
                _parse_float(os.getenv("URUGUAY_API_TIMEOUT", ""), DEFAULT_URUGUAY_API_TIMEOUT),
            ),
        )
        uruguay_api_max_retries = max(
            0,
            min(
                5,
                _parse_int(
                    os.getenv("URUGUAY_API_MAX_RETRIES", ""), DEFAULT_URUGUAY_API_MAX_RETRIES
                ),
            ),
        )
        uruguay_api_redtickets_details = _parse_bool(
            os.getenv("URUGUAY_API_REDTICKETS_DETAILS", ""), default=False
        )

        return cls(
            base_dir=BASE_DIR,
            TELEGRAM_BOT_TOKEN=os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
            ALLOWED_USER_IDS=_parse_int_list(os.getenv("ALLOWED_USER_IDS", "")),
            ADMIN_USER_ID=_parse_optional_int(os.getenv("ADMIN_USER_ID", "")),
            NOTIFY_ON_STARTUP=_parse_bool(os.getenv("NOTIFY_ON_STARTUP", "true"), default=True),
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
            EVENTS_CONFIG_PATH=storage_dir / "events_settings.json",
            URUGUAY_API_BASE_URL=uruguay_api_base,
            URUGUAY_API_TIMEOUT=uruguay_api_timeout,
            URUGUAY_API_MAX_RETRIES=uruguay_api_max_retries,
            URUGUAY_API_REDTICKETS_DETAILS=uruguay_api_redtickets_details,
            GEMINI_API_KEY=gemini_api_key,
            GEMINI_FREE_API_KEY=gemini_free_key,
            GEMINI_FALLBACK_API_KEY=gemini_fallback_key,
            GEMINI_DRY_RUN_API_KEY=gemini_dry_run_key,
            LLM_PROVIDER=llm_provider,
            LLM_API_URL=llm_api_url,
            LLM_API_KEY=llm_api_key,
            LLM_FREE_API_KEY=llm_free_key,
            LLM_FALLBACK_API_KEY=llm_fallback_key,
            LLM_DRY_RUN_API_KEY=llm_dry_run_key,
            LLM_AUTH_HEADER=os.getenv("LLM_AUTH_HEADER", "").strip(),
            LLM_AUTH_PREFIX=auth_prefix,
            LLM_EXTRA_HEADERS=extra_headers,
            LLM_ALLOW_EMPTY_API_KEY=allow_empty_key,
            LLM_INTER_BATCH_DELAY=inter_batch_delay,
            DIGEST_MODEL=raw_digest_model,
            DIGEST_FALLBACK_MODEL=fallback_single,
            DIGEST_FALLBACK_MODELS=fallback_models,
            DIGEST_DEFAULT_HOURS=max(1, _parse_int(os.getenv("DIGEST_DEFAULT_HOURS", ""), 8)),
            DIGEST_RETENTION_HOURS=max(8, _parse_int(os.getenv("DIGEST_RETENTION_HOURS", ""), 48)),
            COMMUNITY_EVENTS_LOOKBACK_DAYS=max(
                1,
                min(
                    DEFAULT_COMMUNITY_EVENTS_LOOKBACK_DAYS,
                    _parse_int(
                        os.getenv("COMMUNITY_EVENTS_LOOKBACK_DAYS", ""),
                        DEFAULT_COMMUNITY_EVENTS_LOOKBACK_DAYS,
                    ),
                ),
            ),
            GOOGLE_CLIENT_ID=os.getenv("GOOGLE_CLIENT_ID", "").strip(),
            GOOGLE_CLIENT_SECRET=os.getenv("GOOGLE_CLIENT_SECRET", "").strip(),
            GOOGLE_DRIVE_SCOPES=os.getenv("GOOGLE_DRIVE_SCOPES", DEFAULT_GDRIVE_SCOPES).strip()
            or DEFAULT_GDRIVE_SCOPES,
            GOOGLE_DRIVE_FOLDER_NAME=os.getenv("GOOGLE_DRIVE_FOLDER_NAME", "tg-sum-bot").strip()
            or "tg-sum-bot",
            GOOGLE_SITE_VERIFICATION=os.getenv("GOOGLE_SITE_VERIFICATION", "").strip(),
            PRIVACY_CONTACT_EMAIL=os.getenv("PRIVACY_CONTACT_EMAIL", "").strip(),
            BOT_TIMEZONE=normalize_timezone_name(os.getenv("BOT_TIMEZONE", DEFAULT_BOT_TIMEZONE)),
            PASSPORT_NEWS_DOC_ID=os.getenv("PASSPORT_NEWS_DOC_ID", "").strip(),
            PASSPORT_NEWS_SERVICE_ACCOUNT_JSON=os.getenv("PASSPORT_NEWS_SERVICE_ACCOUNT_JSON", "").strip(),
            PASSPORT_NEWS_FIRST_DATE=os.getenv(
                "PASSPORT_NEWS_FIRST_DATE", DEFAULT_PASSPORT_NEWS_FIRST_DATE
            ).strip(),
            PASSPORT_NEWS_RUN_TIME=os.getenv(
                "PASSPORT_NEWS_RUN_TIME", DEFAULT_PASSPORT_NEWS_RUN_TIME
            ).strip(),
            PASSPORT_NEWS_CHANNEL_ID=_parse_optional_int(os.getenv("PASSPORT_NEWS_CHANNEL_ID", "")),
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
            CRON_SECRET=os.getenv("CRON_SECRET", "").strip(),
            PORT=port,
            POLLING_TIMEOUT=max(5, _parse_int(os.getenv("POLLING_TIMEOUT", ""), 30)),
        )

    def get_allowed_user_ids(self) -> Set[int]:
        allowed = set(self.ALLOWED_USER_IDS)
        if self.ADMIN_USER_ID is not None:
            allowed.add(self.ADMIN_USER_ID)
        return allowed

    def is_gemini_provider(self) -> bool:
        return (self.LLM_PROVIDER or "gemini").strip().lower() == "gemini"

    def get_llm_provider_label(self) -> str:
        prov = (self.LLM_PROVIDER or "gemini").strip().lower()
        if prov == "gemini":
            return "Gemini"
        if prov == "anthropic":
            return "Anthropic"
        return "OpenAI-compatible"

    def get_gemini_api_key(self, *, dry_run: bool = False) -> str:
        """
        Возвращает основной API-ключ Gemini.
        - В dry_run=True: GEMINI_DRY_RUN_API_KEY -> GEMINI_FREE_API_KEY -> GEMINI_API_KEY.
        - В боевом режиме (dry_run=False): приоритет у GEMINI_FREE_API_KEY (Free Tier $0),
          затем GEMINI_API_KEY.
        """
        if dry_run:
            return self.GEMINI_DRY_RUN_API_KEY or self.GEMINI_FREE_API_KEY or self.GEMINI_API_KEY
        return self.GEMINI_FREE_API_KEY or self.GEMINI_API_KEY

    def get_gemini_fallback_api_keys(self, *, dry_run: bool = False) -> List[str]:
        """
        Возвращает упорядоченный список резервных API-ключей для текущего режима.
        - В dry_run=True резервные ключи не используются (тест никогда не трогает боевой/платный ключ).
        - В боевом режиме при заданном GEMINI_FREE_API_KEY резервом служат
          GEMINI_FALLBACK_API_KEY и GEMINI_API_KEY (платный резерв на случай исчерпания Free Tier).
        """
        if dry_run:
            return []
        primary = self.get_gemini_api_key(dry_run=False)
        if self.GEMINI_FREE_API_KEY:
            raw_candidates = [self.GEMINI_FALLBACK_API_KEY, self.GEMINI_API_KEY]
        else:
            raw_candidates = [self.GEMINI_FALLBACK_API_KEY, self.GEMINI_DRY_RUN_API_KEY]
        result: List[str] = []
        seen = {primary} if primary else set()
        for key in raw_candidates:
            clean = (key or "").strip()
            if clean and clean not in seen:
                seen.add(clean)
                result.append(clean)
        return result

    def get_llm_api_key(self, *, dry_run: bool = False) -> str:
        """Возвращает основной API-ключ активного LLM-провайдера."""
        if self.is_gemini_provider():
            gem = self.get_gemini_api_key(dry_run=dry_run)
            if gem:
                return gem
        if dry_run:
            return self.LLM_DRY_RUN_API_KEY or self.LLM_FREE_API_KEY or self.LLM_API_KEY
        return self.LLM_FREE_API_KEY or self.LLM_API_KEY

    def get_llm_fallback_api_keys(self, *, dry_run: bool = False) -> List[str]:
        """Возвращает список резервных API-ключей активного LLM-провайдера."""
        if self.is_gemini_provider():
            gem_fb = self.get_gemini_fallback_api_keys(dry_run=dry_run)
            if gem_fb or self.get_gemini_api_key(dry_run=dry_run):
                return gem_fb
        if dry_run:
            return []
        primary = self.get_llm_api_key(dry_run=False)
        if self.LLM_FREE_API_KEY:
            raw_candidates = [self.LLM_FALLBACK_API_KEY, self.LLM_API_KEY]
        else:
            raw_candidates = [self.LLM_FALLBACK_API_KEY, self.LLM_DRY_RUN_API_KEY]
        result: List[str] = []
        seen = {primary} if primary else set()
        for key in raw_candidates:
            clean = (key or "").strip()
            if clean and clean not in seen:
                seen.add(clean)
                result.append(clean)
        return result

    def has_llm_credentials(self, *, dry_run: bool = False) -> bool:
        return bool(self.get_llm_api_key(dry_run=dry_run)) or bool(self.LLM_ALLOW_EMPTY_API_KEY)

    def get_digest_model_chain(self, custom_chain: Optional[List[str]] = None) -> List[str]:
        candidates: List[str] = []
        if custom_chain:
            candidates.extend(custom_chain)
        candidates.append(self.DIGEST_MODEL)
        candidates.extend(self.DIGEST_FALLBACK_MODELS)
        if self.DIGEST_FALLBACK_MODEL:
            candidates.append(self.DIGEST_FALLBACK_MODEL)
        seen = set()
        chain: List[str] = []
        for m in candidates:
            cleaned = str(m or "").strip()
            if cleaned and is_valid_llm_model_id(cleaned) and cleaned not in seen:
                seen.add(cleaned)
                chain.append(cleaned)
        if chain:
            return chain
        if self.is_gemini_provider():
            return [DEFAULT_DIGEST_MODEL, DEFAULT_DIGEST_FALLBACK_MODEL]
        if (self.LLM_PROVIDER or "").lower() == "anthropic":
            return [DEFAULT_ANTHROPIC_MODEL]
        return [DEFAULT_OPENAI_MODEL]

    def ensure_dirs(self) -> None:
        for directory in (self.STORAGE_DIR, self.CHATS_ARCHIVE_DIR, self.EXPORTS_DIR):
            directory.mkdir(parents=True, exist_ok=True)
            try:
                os.chmod(directory, 0o700)
            except OSError:
                pass
        for sensitive_file in (
            self.CHATS_LIST_PATH,
            self.TELETHON_SESSION_FILE,
            self.GDRIVE_TOKEN_PATH,
            self.GDRIVE_CONFIG_PATH,
            self.SCHEDULE_CONFIG_PATH,
            self.DIGEST_CONFIG_PATH,
            self.EVENTS_CONFIG_PATH,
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
