import os
from datetime import timedelta
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent.parent

# Telegram Bot settings
TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
_raw_allowed = os.getenv("ALLOWED_USER_IDS", "").strip()
ALLOWED_USER_IDS: set[int] = {
    int(uid.strip()) for uid in _raw_allowed.split(",") if uid.strip().isdigit()
}
_raw_admin = os.getenv("ADMIN_USER_ID", "").strip()
ADMIN_USER_ID: int | None = int(_raw_admin) if _raw_admin.isdigit() else None
NOTIFY_ON_STARTUP: bool = os.getenv("NOTIFY_ON_STARTUP", "true").strip().lower() in ("1", "true", "yes")

# Local Hybrid Store settings (Railway volume friendly)
STORAGE_DIR = Path(os.getenv("STORAGE_DIR", str(BASE_DIR / "storage")))
STORAGE_DIR.mkdir(parents=True, exist_ok=True)
SQLITE_DB_PATH = STORAGE_DIR / "hybrid_index.db"
VECTORS_NPZ_PATH = STORAGE_DIR / "embeddings.npz"

# Data directory for uploaded dumps (inside STORAGE_DIR by default so 1 volume persists both index and dumps)
DATA_DIR = Path(os.getenv("DATA_DIR", str(STORAGE_DIR / "data")))
DATA_DIR.mkdir(parents=True, exist_ok=True)

# Dump & Channel settings (compatible with DmitriiK/telegram_rag_search/src/config.py)
_default_dump = DATA_DIR / "result.json"
if not _default_dump.exists() and (BASE_DIR / "data" / "result.json").exists():
    _default_dump = BASE_DIR / "data" / "result.json"
messages_dump_path: str = os.getenv("DUMP_FILE_PATH", str(_default_dump))
chat_description: str = os.getenv("CHANNEL_DESCRIPTION", "Информационный Telegram-канал")
channel_username: str = os.getenv("CHANNEL_USERNAME", "").strip().lstrip("@")
telegram_group_id: int | None = None

# Grouping & Topic Tree settings (from DmitriiK/telegram_rag_search)
# Distance in timedelta for topic candidate messages around a matched post
near_messages_time_delta = timedelta(hours=2)
# Number of adjacent messages before and after to consider as topic family candidates
near_messages_number_of_messages_delta = 3

# Consecutive short posts merging interval (< 3 minutes by default)
merge_consecutive_seconds: int = int(os.getenv("MERGE_CONSECUTIVE_SECONDS", "180"))
merge_max_chars: int = int(os.getenv("MERGE_MAX_CHARS", "2500"))

# Local Multilingual Embedding Model (FastEmbed)
EMBEDDING_MODEL: str = os.getenv(
    "EMBEDDING_MODEL",
    "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2",
)
# Auto-unload ONNX embedder after idle seconds (0 disables auto-unload)
EMBEDDER_IDLE_TTL_SECONDS: int = int(os.getenv("EMBEDDER_IDLE_TTL_SECONDS", "300"))

# Bot transport mode: "" (auto: webhook if WEBHOOK_URL is set, else polling), "polling", or "webhook"
BOT_MODE: str = os.getenv("BOT_MODE", "").strip().lower()
WEBHOOK_URL: str = os.getenv("WEBHOOK_URL", "").strip().rstrip("/")
_raw_wh_path = os.getenv("WEBHOOK_PATH", "/webhook").strip() or "/webhook"
WEBHOOK_PATH: str = _raw_wh_path if _raw_wh_path.startswith("/") else f"/{_raw_wh_path}"
WEBHOOK_SECRET: str = os.getenv("WEBHOOK_SECRET", "").strip()
PORT: int = int(os.getenv("PORT", "8080"))
POLLING_TIMEOUT: int = int(os.getenv("POLLING_TIMEOUT", "30"))

# LLM Provider settings ("gemini" or "ollama")
LLM_PROVIDER: str = os.getenv("LLM_PROVIDER", "gemini").strip().lower()

# Google Gemini API settings
GEMINI_API_KEY: str = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL: str = os.getenv("GEMINI_MODEL", "gemini-3-flash-preview").strip()

# Ollama settings
OLLAMA_BASE_URL: str = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434").strip().rstrip("/")
OLLAMA_MODEL: str = os.getenv("OLLAMA_MODEL", "qwen2.5:7b").strip()
