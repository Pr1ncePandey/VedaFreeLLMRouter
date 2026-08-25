from pathlib import Path
import os

_SCRIPT_DIR = Path(__file__).resolve().parent.parent
_CONFIG_PATH = _SCRIPT_DIR / "preferred_models.json"
_ENV_PATH = _SCRIPT_DIR / ".env"

def _load_dotenv(path: Path):
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip().strip("\"'")
        if k and k not in os.environ:
            os.environ[k] = v

_load_dotenv(_ENV_PATH)

# Core
FREELLM_API_BASE = os.getenv("FREELLM_API_BASE", "").rstrip("/")
FREELLM_API_KEY = os.getenv("FREELLM_API_KEY", "")
VEDA_HOST = os.getenv("VEDA_HOST", "127.0.0.1")
VEDA_PORT = int(os.getenv("VEDA_PORT", "3000"))
VEDA_LOG_LEVEL = os.getenv("VEDA_LOG_LEVEL", "info")

# Tuning
MAX_RETRIES = int(os.getenv("VEDA_MAX_RETRIES", "3"))
RETRY_BACKOFF_MS = int(os.getenv("VEDA_RETRY_BACKOFF_MS", "150"))
COOLDOWN_SEC = int(os.getenv("VEDA_COOLDOWN_SEC", "300"))
VALIDATE_CONCURRENCY = int(os.getenv("VEDA_VALIDATE_CONCURRENCY", "10"))
REQUEST_TIMEOUT_CONNECT = float(os.getenv("VEDA_TIMEOUT_CONNECT", "8"))
REQUEST_TIMEOUT_READ = float(os.getenv("VEDA_TIMEOUT_READ", "90"))
MAX_BODY_BYTES = int(os.getenv("VEDA_MAX_BODY_BYTES", str(10 * 1024 * 1024)))

SCRIPT_DIR = _SCRIPT_DIR
CONFIG_PATH = _CONFIG_PATH

RETRYABLE_STATUS = {429, 500, 502, 503, 504}
FATAL_STATUS = {400, 401, 402, 404, 408, 422}

HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-connection",
    "transfer-encoding", "te", "trailer", "proxy-authenticate",
    "proxy-authorization", "upgrade", "content-length", "content-encoding"
}
