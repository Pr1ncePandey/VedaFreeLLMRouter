# || श्री ||
"""
Veda - FreeLLM Router v2
Ultra-fast, zero-copy routing + live dashboard + circuit breaker
"""
from contextlib import asynccontextmanager
import asyncio
import json
import re
import sys
import time
import uuid
from collections import deque
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse, JSONResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware

import httpx

from app import config
from app.pool import pool

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

try:
    import uvloop
    asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
except ImportError:
    pass

try:
    import orjson as _orjson
    def _loads(b): return _orjson.loads(b)
    def _dumps(o): return _orjson.dumps(o)
    HAS_ORJSON = True
except ImportError:
    HAS_ORJSON = False
    def _loads(b): return json.loads(b)
    def _dumps(o): return json.dumps(o, separators=(",", ":")).encode()

# --- Pre-compiled ---
_MODEL_QUOTED_RE = re.compile(rb'"model"\s*:\s*"([^"]*)"')
_MODEL_UNQUOTED_RE = re.compile(rb'"model"\s*:\s*([^,\s}\]]+)')

# --- Globals ---
async_client: httpx.AsyncClient | None = None
_start_ts = time.time()
_stats = {
    "total_requests": 0,
    "total_failovers": 0,
    "total_errors": 0,
    "avg_latency_ms": 0.0,
}
_latency_window = deque(maxlen=200)
_log_ring = deque(maxlen=200)
_log_subscribers: list[asyncio.Queue] = []

def _log(msg: str, level="info", extra=None):
    entry = {"ts": time.time(), "level": level, "msg": msg, **(extra or {})}
    _log_ring.append(entry)
    for q in list(_log_subscribers):
        try:
            q.put_nowait(entry)
        except Exception:
            pass
    # also print
    print(f"[{level}] {msg}")

def _sanitize_headers(headers) -> dict:
    out = {}
    for k, v in headers.items():
        kl = k.lower()
        if kl in config.HOP_BY_HOP:
            continue
        if kl == "host":
            continue
        out[k] = v
    return out

def _patch_model(body: bytes, new_model: str) -> tuple[bytes, str]:
    """Zero-copy-ish: try regex on bytes, fallback to json."""
    if not body:
        return body, "<empty>"
    # fast path: regex on bytes
    m = _MODEL_QUOTED_RE.search(body)
    if m:
        orig = m.group(1).decode(errors="ignore")
        # replace count=1 using re.sub on bytes
        patched = _MODEL_QUOTED_RE.sub(b'"model":"' + new_model.encode() + b'"', body, count=1)
        return patched, orig
    m2 = _MODEL_UNQUOTED_RE.search(body)
    if m2:
        orig = m2.group(1).decode(errors="ignore").strip(b'"').decode(errors="ignore")
        patched = _MODEL_UNQUOTED_RE.sub(b'"model":"' + new_model.encode() + b'"', body, count=1)
        return patched, orig
    # no model field -> inject
    try:
        obj = _loads(body)
        orig = obj.get("model", "<none>")
        obj["model"] = new_model
        return _dumps(obj), str(orig)
    except Exception:
        # try to inject naively by adding to json object
        try:
            s = body.strip()
            if s.startswith(b"{"):
                # insert model field after {
                # careful: if empty {}
                if s == b"{}":
                    return b'{"model":"' + new_model.encode() + b'"}', "<none>"
                patched = b'{"model":"' + new_model.encode() + b'",' + s[1:]
                return patched, "<none>"
        except Exception:
            pass
        return body, "<unknown>"

# --- Model validation ---
# Keywords that indicate a dead/billing model even if HTTP 200 (Freellm sometimes returns 200 with error body)
_DEAD_PHRASES = ("payment required", "no longer", "not available", "not found", "no longer works", "insufficient", "exhausted", "quota exceeded", "billing")

async def _probe_model(model_id: str) -> bool:
    try:
        r = await async_client.post(
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {config.FREELLM_API_KEY}"},
            json={"model": model_id, "messages": [{"role": "user", "content": "hi"}], "max_tokens": 1},
            timeout=httpx.Timeout(10.0, read=15.0),
        )
        if r.status_code == 429:
            return True  # rate-limited but model exists → keep
        if r.status_code == 200:
            # Freellm sometimes returns 200 with error JSON for dead models (esp. Google/DeepSeek)
            try:
                body = r.text.lower()
                if any(p in body for p in _DEAD_PHRASES):
                    return False
                # also check structured error
                j = r.json()
                if isinstance(j, dict) and j.get("error"):
                    err = str(j["error"]).lower()
                    if any(p in err for p in _DEAD_PHRASES):
                        return False
            except Exception:
                pass
            return True
        # 400/402/404/422 = payment/billing/dead → filter out (your 1.6B illusion)
        return False
    except Exception:
        return False

async def _validate_all(models):
    sem = asyncio.Semaphore(config.VALIDATE_CONCURRENCY)
    async def _check(m):
        async with sem:
            ok = await _probe_model(m)
            return m, ok
    results = await asyncio.gather(*[_check(m) for m in models])
    return [m for m, ok in results if ok]

async def _background_revalidate_loaded_pool():
    """After loading cached preferred_models.json, re-validate in background to evict stale dead models (Google/DeepSeek etc)."""
    try:
        await asyncio.sleep(2)  # let server become ready
        current = pool.snapshot()
        if not current:
            return
        _log(f"Background re-checking {len(current)} cached models...")
        working = await _validate_all(current)
        if len(working) != len(current):
            removed = [m for m in current if m not in working]
            _log(f"Filtered {len(removed)} dead models from cache: {', '.join(removed[:5])}{'...' if len(removed)>5 else ''}", level="warn")
            await pool.set_pool(working)
            await pool.save()
            _log(f"Cache cleaned: {len(working)} working models saved")
        else:
            _log(f"Cache verified: all {len(working)} models still working")
    except Exception as e:
        _log(f"Background re-validate failed: {e}", level="warn")

async def initialize_model_pool():
    # Case 1: preferred file exists → load it (fast startup) then background re-validate
    if await pool.load_from_file():
        _log(f"Loaded {pool.size()} models from preferred_models.json (will re-validate in background)")
        # don't block startup; clean dead models async (handles your 1.6B → real working case)
        asyncio.create_task(_background_revalidate_loaded_pool())
        return
    # Case 2: first run - no cache → discover ALL models from FreeLLM, probe each, keep only working
    _log("First run: discovering ALL models from FreeLLM API and probing each...", level="info")
    if not config.FREELLM_API_BASE or not config.FREELLM_API_KEY:
        _log("Missing FREELLM_API_BASE/KEY - using fallback", level="warn")
        fallback = ["mistral-large-3","codestral","devstral","ministral-14b","magistral-medium"]
        await pool.set_pool(fallback)
        return
    try:
        r = await async_client.get("/v1/models", headers={"Authorization": f"Bearer {config.FREELLM_API_KEY}"})
        r.raise_for_status()
        available = [m["id"] for m in r.json().get("data", [])]
        _log(f"FreeLLM reports {len(available)} models (includes dead Google/DeepSeek etc). Validating each with live probe...")
        working = await _validate_all(available)
        filtered = len(available) - len(working)
        if not working:
            raise RuntimeError("No working models")
        await pool.set_pool(working)
        await pool.save()
        _log(f"Saved {len(working)} verified working models to preferred_models.json ({filtered} dead/filtered - payment/no longer available)")
    except Exception as e:
        _log(f"Discovery failed ({e}) - using minimal fallback", level="warn")
        fallback = ["mistral-large-3","codestral","devstral","ministral-14b","magistral-medium"]
        await pool.set_pool(fallback)
        # don't overwrite file if discovery failed due to network; only if file missing

async def _periodic_retry_failed():
    while True:
        try:
            await asyncio.sleep(60)
            failed = pool.get_failed()
            if not failed:
                continue
            # re-validate only failed ones (up to 10 at a time to avoid hammer)
            to_check = failed[:20]
            _log(f"Re-checking {len(to_check)} failed models...")
            working = await _validate_all(to_check)
            # re-enable working ones by resetting their cooldown
            for m in working:
                # reset status so it becomes enabled
                st = pool.all_status_dict().get(m)
                if st:
                    st["fails"] = 0
                    st["disabled_until"] = 0
                    st["last_error"] = None
            if working:
                _log(f"Recovered {len(working)} models: {', '.join(working[:5])}")
        except asyncio.CancelledError:
            break
        except Exception as e:
            _log(f"periodic retry error: {e}", level="warn")

@asynccontextmanager
async def lifespan(app: FastAPI):
    global async_client
    if not config.FREELLM_API_BASE:
        _log("WARNING: FREELLM_API_BASE not set - check .env", level="warn")
    if not config.FREELLM_API_KEY:
        _log("WARNING: FREELLM_API_KEY not set - check .env", level="warn")
    async_client = httpx.AsyncClient(
        base_url=config.FREELLM_API_BASE or "http://127.0.0.1:31415",
        timeout=httpx.Timeout(config.REQUEST_TIMEOUT_CONNECT, read=config.REQUEST_TIMEOUT_READ),
        limits=httpx.Limits(max_connections=100, max_keepalive_connections=20),
        http2=False,
        headers={"Authorization": f"Bearer {config.FREELLM_API_KEY}"} if config.FREELLM_API_KEY else {},
    )
    await initialize_model_pool()
    task = asyncio.create_task(_periodic_retry_failed())
    _log(f"Veda v2 ready on http://{config.VEDA_HOST}:{config.VEDA_PORT}  |  pool={pool.size()}  orjson={HAS_ORJSON}")
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        await async_client.aclose()
        _log("Shutdown complete")

app = FastAPI(title="Veda Router v2", lifespan=lifespan, docs_url="/docs", redoc_url="/redoc")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ---- Dashboard static ----
STATIC_DIR = config.SCRIPT_DIR / "static"
if STATIC_DIR.is_dir():
    # mount at /static for assets, but root / serves index.html
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

@app.get("/")
async def dashboard():
    idx = STATIC_DIR / "index.html"
    if idx.is_file():
        return FileResponse(str(idx))
    return JSONResponse({"message": "Veda Router v2", "dashboard": "static/index.html not found - run setup", "pool": pool.size()})

@app.get("/landing")
async def landing():
    idx = config.SCRIPT_DIR / "landing" / "index.html"
    if idx.is_file():
        return FileResponse(str(idx))
    return JSONResponse({"message": "Landing not found", "hint": "landing/index.html missing"}, status_code=404)

@app.get("/health")
async def health():
    return {
        "status": "ok" if pool.size() > 0 else "degraded",
        "pool_size": pool.size(),
        "uptime_sec": int(time.time() - _start_ts),
        "orjson": HAS_ORJSON,
        "version": "2.0",
    }

@app.get("/api/models")
async def api_models():
    return {"models": pool.get_status(), "total": pool.size()}

@app.post("/api/models/refresh")
async def api_refresh():
    _log("Manual refresh triggered - fetching latest catalog from FreeLLM and probing each model...", level="info")
    # re-discover: fetch ALL models FreeLLM reports (like 1.6B illusion), then keep only live ones
    try:
        before = set(pool.snapshot())
        r = await async_client.get("/v1/models", headers={"Authorization": f"Bearer {config.FREELLM_API_KEY}"})
        r.raise_for_status()
        available = [m["id"] for m in r.json().get("data", [])]
        _log(f"FreeLLM catalog: {len(available)} models. Probing...")
        working = await _validate_all(available)
        if not working:
            return JSONResponse({"ok": False, "error": "No working models found - all reported models are dead/payment required"}, status_code=502)
        after = set(working)
        added = sorted(after - before)
        removed = sorted(before - after)
        filtered = len(available) - len(working)
        await pool.set_pool(working)
        await pool.save()
        _log(f"Refresh done: {len(working)} working ({filtered} filtered), +{len(added)} added, -{len(removed)} removed")
        return {
            "ok": True,
            "discovered": len(available),
            "working": len(working),
            "filtered": filtered,
            "count": len(working),
            "added": added,
            "removed": removed,
            "models": working
        }
    except Exception as e:
        _log(f"Refresh failed: {e}", level="error")
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)

@app.get("/api/stats")
async def api_stats():
    avg = sum(_latency_window)/len(_latency_window) if _latency_window else 0
    return {
        "pool_size": pool.size(),
        "uptime_sec": int(time.time() - _start_ts),
        "total_requests": _stats["total_requests"],
        "total_failovers": _stats["total_failovers"],
        "total_errors": _stats["total_errors"],
        "avg_latency_ms": round(avg, 1),
        "p50_latency_ms": round(sorted(_latency_window)[len(_latency_window)//2], 1) if _latency_window else 0,
        "orjson": HAS_ORJSON,
        "host": f"{config.VEDA_HOST}:{config.VEDA_PORT}",
        "upstream": config.FREELLM_API_BASE,
    }

@app.get("/api/logs")
async def api_logs(limit: int = 50):
    return {"logs": list(_log_ring)[-limit:]}

@app.get("/api/logs/stream")
async def api_logs_stream(request: Request):
    from fastapi.responses import StreamingResponse
    import json as _j
    q = asyncio.Queue()
    _log_subscribers.append(q)
    async def gen():
        try:
            # send recent
            for e in list(_log_ring)[-20:]:
                yield f"data: {_j.dumps(e)}\n\n"
            while True:
                if await request.is_disconnected():
                    break
                try:
                    e = await asyncio.wait_for(q.get(), timeout=15)
                    yield f"data: {_j.dumps(e)}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            if q in _log_subscribers:
                _log_subscribers.remove(q)
    return StreamingResponse(gen(), media_type="text/event-stream", headers={"Cache-Control":"no-cache","X-Accel-Buffering":"no"})

# ---- Core routing ----
@app.post("/v1/chat/completions")
async def rotate_chat_completions(request: Request):
    t0 = time.perf_counter()
    req_id = uuid.uuid4().hex[:8]

    if not pool.size():
        _stats["total_errors"] += 1
        _log(f"[{req_id}] No models available", level="error")
        return JSONResponse({"error":{"message":"No models available","type":"no_models"}}, status_code=503)

    body = await request.body()
    if len(body) > config.MAX_BODY_BYTES:
        return JSONResponse({"error":{"message":"Payload too large","type":"payload_too_large"}}, status_code=413)

    # track original model for logging
    # We will attempt up to MAX_RETRIES distinct models
    last_status = 502
    last_err = "upstream_error"
    attempted = []

    # Prepare headers once
    base_headers = _sanitize_headers(request.headers)
    # ensure auth
    if not any(k.lower() == "authorization" for k in base_headers.keys()):
        # case-insensitive check already done via sanitize lower; check original
        has_auth = any(k.lower() == "authorization" for k in request.headers.keys())
        if not has_auth and config.FREELLM_API_KEY:
            base_headers["Authorization"] = f"Bearer {config.FREELLM_API_KEY}"

    # also preserve content-type
    if "content-type" not in {k.lower():v for k,v in base_headers.items()}:
        base_headers["content-type"] = "application/json"

    for attempt in range(config.MAX_RETRIES):
        model = pool.next_model()
        if not model:
            break
        if model in attempted:
            # all models tried?
            if len(attempted) >= pool.size():
                break
            continue
        attempted.append(model)
        patched_body, original_model = _patch_model(body, model)

        # per-attempt headers with correct content-length removed (let httpx set)
        headers = dict(base_headers)
        # httpx will set content-length automatically; remove if present
        headers.pop("content-length", None)
        headers.pop("Content-Length", None)

        req = async_client.build_request("POST", "/v1/chat/completions", headers=headers, content=patched_body)

        try:
            t_up = time.perf_counter()
            r = await async_client.send(req, stream=True)
            latency_ms = (time.perf_counter() - t_up) * 1000

            # success path
            if r.status_code < 400:
                pool.mark_success(model, latency_ms)
                _stats["total_requests"] += 1
                _latency_window.append(latency_ms)
                if attempt > 0:
                    _stats["total_failovers"] += 1
                _log(f"[{req_id}] {original_model} -> {model}  {r.status_code}  {latency_ms:.0f}ms" + (f" (retry {attempt})" if attempt else ""), extra={"model":model,"status":r.status_code,"latency":round(latency_ms)})
                # filter hop-by-hop from upstream response
                resp_headers = {k:v for k,v in r.headers.items() if k.lower() not in config.HOP_BY_HOP}
                resp_headers["X-Veda-Model"] = model
                resp_headers["X-Veda-Attempt"] = str(attempt)
                resp_headers["X-Request-ID"] = req_id
                # don't forward content-encoding/length - let StreamingResponse handle
                return StreamingResponse(r.aiter_bytes(), status_code=r.status_code, headers=resp_headers, media_type=r.headers.get("content-type","text/event-stream"))
            else:
                # error status
                # read small error body for logging (not streaming)
                err_body = b""
                try:
                    # read up to 4k without consuming huge stream
                    async for chunk in r.aiter_bytes():
                        err_body += chunk
                        if len(err_body) > 4096:
                            break
                    await r.aclose()
                except Exception:
                    pass
                err_text = err_body[:500].decode(errors="ignore")
                last_status = r.status_code
                last_err = err_text[:200]

                if r.status_code in config.FATAL_STATUS:
                    pool.mark_failure(model, r.status_code, err_text[:100])
                    _log(f"[{req_id}] FATAL {model} {r.status_code} {err_text[:120]}", level="warn", extra={"model":model,"status":r.status_code})
                    # try next model immediately
                    if attempt < config.MAX_RETRIES - 1:
                        await asyncio.sleep(config.RETRY_BACKOFF_MS/1000 * (attempt+1))
                        continue
                    else:
                        # return the error from last attempt
                        return JSONResponse({"error":{"message":err_text[:500] or "upstream error","type":"upstream","model":model}}, status_code=r.status_code)

                elif r.status_code in config.RETRYABLE_STATUS:
                    pool.mark_failure(model, r.status_code, err_text[:100])
                    _log(f"[{req_id}] RETRYABLE {model} {r.status_code}", level="warn", extra={"model":model,"status":r.status_code})
                    if attempt < config.MAX_RETRIES - 1:
                        await asyncio.sleep(config.RETRY_BACKOFF_MS/1000 * (attempt+1))
                        continue
                    # last attempt -> return
                    return JSONResponse({"error":{"message":err_text[:500] or "upstream error","type":"upstream","model":model}}, status_code=r.status_code)
                else:
                    # other 4xx -> retry once but don't ban long
                    pool.mark_failure(model, r.status_code, err_text[:100])
                    if attempt < config.MAX_RETRIES - 1:
                        continue
                    return JSONResponse({"error":{"message":err_text[:500] or "upstream error","type":"upstream","model":model}}, status_code=r.status_code)

        except (httpx.TimeoutException, httpx.ConnectError, httpx.ReadTimeout) as e:
            pool.mark_failure(model, 504, str(e)[:100])
            last_status = 504
            last_err = str(e)[:200]
            _log(f"[{req_id}] TIMEOUT {model} {type(e).__name__}", level="warn", extra={"model":model})
            if attempt < config.MAX_RETRIES - 1:
                await asyncio.sleep(config.RETRY_BACKOFF_MS/1000 * (attempt+1))
                continue
        except Exception as e:
            pool.mark_failure(model, 502, str(e)[:100])
            last_status = 502
            last_err = str(e)[:200]
            _log(f"[{req_id}] EXCEPTION {model} {e}", level="error", extra={"model":model})
            if attempt < config.MAX_RETRIES - 1:
                await asyncio.sleep(0.05)
                continue

    _stats["total_errors"] += 1
    _stats["total_failovers"] += 1
    _log(f"[{req_id}] All {len(attempted)} models failed last={last_status} {last_err[:100]}", level="error")
    return JSONResponse({"error":{"message": last_err or "All models failed","type":"all_failed","attempted":attempted}}, status_code=last_status if last_status else 502)

# catch-all proxy (must be last)
@app.api_route("/{path:path}", methods=["GET", "POST", "PUT", "DELETE", "OPTIONS", "HEAD", "PATCH"])
async def catch_all_proxy(request: Request, path: str):
    # don't intercept dashboard / health / api / docs
    if path in ("", "health", "docs", "redoc", "openapi.json") or path.startswith("api/") or path.startswith("static/"):
        # let FastAPI handle 404
        return JSONResponse({"error":{"message":"Not found","type":"not_found"}}, status_code=404)

    headers = _sanitize_headers(request.headers)
    has_auth = any(k.lower() == "authorization" for k in request.headers.keys())
    if not has_auth and config.FREELLM_API_KEY:
        headers["Authorization"] = f"Bearer {config.FREELLM_API_KEY}"

    body = await request.body()
    if len(body) > config.MAX_BODY_BYTES:
        return JSONResponse({"error":{"message":"Payload too large"}}, status_code=413)

    # remove content-length so httpx recalculates
    headers.pop("content-length", None)
    headers.pop("Content-Length", None)

    req = async_client.build_request(
        method=request.method,
        url=f"/{path}",
        headers=headers,
        params=request.query_params,
        content=body,
    )
    try:
        r = await async_client.send(req, stream=True)
        rh = {k:v for k,v in r.headers.items() if k.lower() not in config.HOP_BY_HOP}
        return StreamingResponse(r.aiter_bytes(), status_code=r.status_code, headers=rh, media_type=r.headers.get("content-type"))
    except httpx.TimeoutException:
        return JSONResponse({"error":{"message":"Upstream timeout","type":"upstream_timeout"}}, status_code=504)
    except Exception as e:
        return JSONResponse({"error":{"message":str(e),"type":"proxy_error"}}, status_code=502)

if __name__ == "__main__":
    import uvicorn
    print(f"Veda v2 starting on http://{config.VEDA_HOST}:{config.VEDA_PORT} ...")
    uvicorn.run("veda:app", host=config.VEDA_HOST, port=config.VEDA_PORT, log_level=config.VEDA_LOG_LEVEL, access_log=False, loop="uvloop" if "uvloop" in sys.modules else "auto")
