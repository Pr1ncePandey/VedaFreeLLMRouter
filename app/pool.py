import asyncio
import itertools
import json
import time
import httpx
from pathlib import Path
from . import config

try:
    import orjson as _json
    def _loads(b): return _json.loads(b)
    def _dumps(o): return _json.dumps(o)
    HAS_ORJSON = True
except ImportError:
    HAS_ORJSON = False
    def _loads(b): return json.loads(b)
    def _dumps(o): return json.dumps(o, separators=(",", ":")).encode()

class ModelPool:
    def __init__(self):
        self._lock = asyncio.Lock()
        self._pool: list[str] = []
        self._cycle = None
        self._counter = 0
        # model -> {fails, disabled_until, last_error, latency_ms}
        self._status: dict[str, dict] = {}
        self._total_requests = 0
        self._total_failovers = 0

    def _rebuild_cycle(self):
        self._cycle = itertools.cycle(self._pool) if self._pool else None
        self._counter = 0

    async def load_from_file(self) -> bool:
        p = config.CONFIG_PATH
        if not p.is_file():
            return False
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(data, list) and all(isinstance(x, str) for x in data):
                cleaned = [m.strip() for m in data if m.strip()]
                if cleaned:
                    async with self._lock:
                        self._pool = cleaned
                        for m in cleaned:
                            self._status.setdefault(m, {"fails":0, "disabled_until":0, "last_error":None, "latency_ms":None})
                        self._rebuild_cycle()
                    return True
        except Exception as e:
            print(f"[pool] invalid preferred_models.json: {e}")
        return False

    async def save(self):
        async with self._lock:
            snapshot = list(self._pool)
        config.CONFIG_PATH.write_text(json.dumps(snapshot, indent=2, ensure_ascii=False), encoding="utf-8")

    async def set_pool(self, models: list[str]):
        async with self._lock:
            self._pool = models
            for m in models:
                self._status.setdefault(m, {"fails":0, "disabled_until":0, "last_error":None, "latency_ms":None})
            # remove stale status?
            self._rebuild_cycle()

    def size(self) -> int:
        return len(self._pool)

    def snapshot(self) -> list[str]:
        return list(self._pool)

    def next_model(self) -> str | None:
        # lock-free fast path: atomic counter
        if not self._pool:
            return None
        # try cycle first (still need to handle disabled)
        # use counter modulo for lock-free selection with skip of disabled
        for _ in range(len(self._pool)):
            idx = self._counter % len(self._pool) if self._pool else 0
            self._counter += 1
            m = self._pool[idx]
            st = self._status.get(m, {})
            if st.get("disabled_until", 0) > time.time():
                continue
            return m
        # all disabled -> return least-recently disabled
        return self._pool[self._counter % len(self._pool)] if self._pool else None

    def mark_success(self, model: str, latency_ms: float):
        s = self._status.setdefault(model, {"fails":0, "disabled_until":0, "last_error":None, "latency_ms":None})
        s["fails"] = 0
        s["disabled_until"] = 0
        s["last_error"] = None
        s["latency_ms"] = round(latency_ms, 1)

    def mark_failure(self, model: str, status_code: int, err: str):
        s = self._status.setdefault(model, {"fails":0, "disabled_until":0, "last_error":None, "latency_ms":None})
        s["fails"] += 1
        s["last_error"] = f"{status_code}:{err}"[:200]
        if status_code in config.FATAL_STATUS:
            # longer cooldown for fatal (payment required etc)
            s["disabled_until"] = time.time() + config.COOLDOWN_SEC * 2
        elif status_code in config.RETRYABLE_STATUS:
            # short cooldown, but not disabled for retryable (429 etc) -> just backoff
            s["disabled_until"] = time.time() + 15
        else:
            s["disabled_until"] = time.time() + 30

    def get_status(self):
        now = time.time()
        out = []
        for m in self._pool:
            s = self._status.get(m, {})
            disabled = s.get("disabled_until", 0) > now
            out.append({
                "id": m,
                "enabled": not disabled,
                "fails": s.get("fails", 0),
                "cooldown_remaining": max(0, int(s.get("disabled_until", 0) - now)),
                "last_error": s.get("last_error"),
                "latency_ms": s.get("latency_ms"),
            })
        return out

    def get_failed(self):
        now = time.time()
        return [m for m, s in self._status.items() if s.get("disabled_until", 0) > now]

    def all_status_dict(self):
        return self._status

pool = ModelPool()
