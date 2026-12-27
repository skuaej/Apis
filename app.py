from contextlib import asynccontextmanager, contextmanager
from concurrent.futures import ThreadPoolExecutor
from queue import Empty, Queue
import threading
from fastapi import FastAPI, HTTPException, Header, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
import asyncio
import ctypes
import gc
import hashlib
import os
import time
import shutil
import re
import glob
import secrets
import json
import sys
import urllib.parse
import urllib.request
import requests
from typing import Dict, Optional
import yt_dlp

try:
    from yt_dlp.extractor.youtube.jsc._builtin.ejs import EJSBaseJCP
    EJSBaseJCP._ENABLE_PREPROCESSED_PLAYER_CACHE = True
except Exception:
    pass

async def _warmup_player_cache():
    """Pre-populate preprocessed YouTube player solver cache on startup."""
    try:
        await run_ydl(
            "https://youtu.be/9bZkp7q19f0",
            download=False,
            extra_opts={"skip_download": True},
            timeout=INFO_TIMEOUT,
        )
        log("⚡ Preprocessed YouTube player cache warmed")
    except Exception as exc:
        log(f"⚠️ Player cache warmup skipped: {str(exc)[:120]}")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    asyncio.create_task(_warmup_player_cache())
    asyncio.create_task(_storage_janitor_loop())
    yield


app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def log(msg):
    print(msg, flush=True)



# =========================================================
# CONFIG
# =========================================================

APP_DIR = os.path.dirname(os.path.abspath(__file__))
BASE_DIR = os.getenv("APP_DIR", "/tmp")
CACHE_DIR = os.getenv("CACHE_DIR", os.path.join(BASE_DIR, "cache"))
YTDLP_CACHE_DIR = os.path.join(CACHE_DIR, "ytdlp_cache")
os.makedirs(CACHE_DIR, exist_ok=True)
os.makedirs(YTDLP_CACHE_DIR, exist_ok=True)

# High-concurrency async limits tuned for 512MB-1GB RAM / 1 CPU containers (20+ concurrent streams).
DOWNLOAD_WORKERS = asyncio.Semaphore(max(1, int(os.getenv("DOWNLOAD_WORKERS", "4"))))
YTDLP_CONCURRENCY = max(1, int(os.getenv("YTDLP_CONCURRENCY", os.getenv("DOWNLOAD_WORKERS", "4"))))
YTDLP_SEMAPHORE = asyncio.Semaphore(YTDLP_CONCURRENCY)
SEARCH_SEMAPHORE = asyncio.Semaphore(max(1, int(os.getenv("SEARCH_CONCURRENCY", "4"))))
MAX_FFMPEG_STREAMS = max(1, int(os.getenv("MAX_FFMPEG_STREAMS", "4")))
MAX_YTDLP_PIPE_STREAMS = max(1, int(os.getenv("MAX_YTDLP_PIPE_STREAMS", "2")))
MAX_SUBPROC_STREAMS = MAX_FFMPEG_STREAMS
MAX_PROXY_STREAMS = max(16, int(os.getenv("MAX_PROXY_STREAMS", "64")))
FFMPEG_STREAM_SEMAPHORE = asyncio.Semaphore(MAX_FFMPEG_STREAMS)
YTDLP_PIPE_SEMAPHORE = asyncio.Semaphore(MAX_YTDLP_PIPE_STREAMS)
PROXY_STREAM_SEMAPHORE = asyncio.Semaphore(MAX_PROXY_STREAMS)
ACTIVE_STREAM_SLOTS = {"proxy": 0, "ffmpeg": 0, "ytdlp_pipe": 0}
IO_EXECUTOR = ThreadPoolExecutor(max_workers=min(64, max(36, MAX_PROXY_STREAMS)))
INFO_TIMEOUT = max(10, int(os.getenv("INFO_TIMEOUT", "45")))
DOWNLOAD_TIMEOUT = max(20, int(os.getenv("DOWNLOAD_TIMEOUT", "120")))
STREAM_WAIT_TIMEOUT = max(15, int(os.getenv("STREAM_WAIT_TIMEOUT", "95")))
MAX_CACHE_MB = max(50, int(os.getenv("MAX_CACHE_MB", "180")))
MAX_DISK_FILE_MB = max(30, int(os.getenv("MAX_DISK_FILE_MB", "120")))
MAX_DISK_DURATION_SEC = max(120, int(os.getenv("MAX_DISK_DURATION_SEC", "1200")))
MAX_DISK_USAGE_PCT = float(os.getenv("MAX_DISK_USAGE_PCT", "75"))
DISK_TRIM_TO_PCT = float(os.getenv("DISK_TRIM_TO_PCT", "55"))
RAM_TRIM_MB = float(os.getenv("RAM_TRIM_MB", "380"))
HIGH_LOAD_CPU = float(os.getenv("HIGH_LOAD_CPU", "1.6"))
_STORAGE_STATS = {"auto_cleared_files": 0, "auto_cleared_mb": 0.0, "last_cleared_at": 0.0}
VIDEO_ZERO_DISK = os.getenv("VIDEO_ZERO_DISK", "1") == "1"
ZERO_DISK = os.getenv("ZERO_DISK", "1") == "1"
AUDIO_ZERO_DISK = os.getenv("AUDIO_ZERO_DISK", "1" if ZERO_DISK else "0") == "1"
LISTEN_PORT = int(os.getenv("PORT", "10000"))
MAX_INFO_CACHE = 600
JS_RUNTIMES = os.getenv("YTDLP_JS_RUNTIMES", "node,deno")
URL_CACHE_TTL = 14400  # 4 hours

RAM_CACHE = {
    "audio": {},
    "video": {},
    "info": {},
    "details": {},
    "urls": {},
    "live_streams": {},
    "search": {},
}

ACTIVE_DOWNLOADS: Dict[str, asyncio.Lock] = {}
ACTIVE_INFO_LOCKS: Dict[str, asyncio.Lock] = {}
ACTIVE_DETAILS_LOCKS: Dict[str, asyncio.Lock] = {}
PREWARM_TASKS: Dict[str, asyncio.Task] = {}
FAILED_DOWNLOADS: Dict[str, tuple] = {}
FEED_STREAMS: Dict[str, tuple] = {}
LAST_YDL_TRACE = []

TOKENS = {}

TOKEN_EXPIRY = 1200  # 20 minutes




# =========================================================
# YT-DLP COMMON OPTIONS
# =========================================================

YTDLP_JS_RUNTIMES_MAP = {
    rt.strip(): {}
    for rt in JS_RUNTIMES.split(",")
    if rt.strip()
}


COOKIES_DIR = os.getenv("COOKIES_DIR", os.path.join(APP_DIR, "cookies"))
PROXIES_DIR = os.getenv("PROXIES_DIR", os.path.join(APP_DIR, "proxies"))
os.makedirs(COOKIES_DIR, exist_ok=True)
os.makedirs(PROXIES_DIR, exist_ok=True)
COOLDOWN_SEC = max(30, int(os.getenv("POOL_COOLDOWN_SEC", "180")))
DEAD_RETRY_SEC = max(120, int(os.getenv("POOL_DEAD_RETRY_SEC", "600")))
PROXY_DIRECT_FALLBACK = os.getenv("PROXY_DIRECT_FALLBACK", "1") == "1"

_POOL_LOCK = threading.Lock()
_POOL = {
    "cookies": [],
    "proxies": [],
    "pair_index": 0,
    "active_cookie_id": None,
    "active_proxy_id": None,
    "last_rotation": None,
}
MASTER_COOKIES: Optional[str] = None
ACTIVE_PROXY_URL: Optional[str] = None


def _natural_key(name: str):
    return [int(p) if p.isdigit() else p.lower() for p in re.split(r"(\d+)", name or "")]


def _mask_proxy(url: str) -> str:
    try:
        u = urllib.parse.urlparse(url)
        if u.password:
            auth = f"{u.username or ''}:****@"
            host = u.hostname or ""
            port = f":{u.port}" if u.port else ""
            return f"{u.scheme}://{auth}{host}{port}"
    except Exception:
        pass
    return url


def _normalize_proxy_line(line: str) -> Optional[str]:
    raw = (line or "").replace("\ufeff", "").strip()
    if not raw or raw.startswith("#"):
        return None
    if "://" in raw:
        return raw
    parts = raw.split(":")
    if len(parts) == 4:
        host, port, user, pwd = parts
        return f"http://{user}:{pwd}@{host}:{port}"
    if len(parts) == 2 and parts[1].isdigit():
        return f"http://{raw}"
    return f"http://{raw}"


def _parse_cookie_meta(path: str) -> dict:
    cookie_lines = []
    domains = set()
    try:
        with open(path, "r", encoding="utf-8-sig", errors="ignore") as f:
            raw_text = f.read()
        raw_sha = hashlib.sha256(raw_text.encode("utf-8", "ignore")).hexdigest()
        for ln in raw_text.splitlines():
            s = ln.lstrip("\ufeff").strip()
            if not s:
                continue
            if s.startswith("#") and not s.startswith("#HttpOnly_"):
                continue
            cols = s.split("\t")
            if len(cols) >= 6:
                cookie_lines.append(s)
                dom = cols[0].replace("#HttpOnly_", "").lstrip(".")
                if dom:
                    domains.add(dom)
    except Exception:
        raw_text = ""
        raw_sha = ""
    usable = len(cookie_lines) > 0
    preview_lines = []
    for ln in cookie_lines[:15]:
        cols = ln.split("\t")
        cname = cols[5] if len(cols) > 5 else ""
        cval = cols[6] if len(cols) > 6 else ""
        cdom = cols[0]
        masked_v = (cval[:4] + "..." + cval[-4:]) if len(cval) > 10 else ("***" if cval else "")
        preview_lines.append(f"{cdom}\t{cname}={masked_v}")
    return {
        "usable": usable,
        "cookie_count": len(cookie_lines),
        "domains": sorted(domains),
        "sha256": raw_sha,
        "preview": "\n".join(preview_lines) if usable else "(empty or placeholder file)",
        "value": raw_text.strip()[:4000] if usable else (raw_text.strip()[:500] or "(empty)"),
    }


def _discover_cookie_files() -> list:
    candidates = []
    for folder in (COOKIES_DIR, os.path.join(BASE_DIR, "cookies")):
        if os.path.isdir(folder):
            for fn in sorted(os.listdir(folder), key=_natural_key):
                if fn.lower().endswith(".txt"):
                    candidates.append(os.path.join(folder, fn))
    for folder in (APP_DIR, BASE_DIR):
        if os.path.isdir(folder):
            for fn in sorted(os.listdir(folder), key=_natural_key):
                if re.fullmatch(r"cookies\d*\.txt", fn.lower()):
                    candidates.append(os.path.join(folder, fn))
    for extra in (os.getenv("COOKIES_FILE"), "/etc/secrets/cookies.txt"):
        if extra and os.path.isfile(extra):
            candidates.append(extra)

    seen_abs = set()
    seen_usable_sha = set()
    entries = []
    for path in candidates:
        ap = os.path.abspath(path)
        if ap in seen_abs or not os.path.isfile(ap):
            continue
        seen_abs.add(ap)
        meta = _parse_cookie_meta(ap)
        # Avoid counting root cookies.txt twice when cookies/cookies1.txt has identical bytes.
        if meta["usable"] and meta["sha256"] in seen_usable_sha:
            continue
        if meta["usable"]:
            seen_usable_sha.add(meta["sha256"])
        name = os.path.basename(ap)
        cid = f"cookie:{len(entries)}:{name}"
        entries.append({
            "id": cid,
            "name": name,
            "path": ap,
            "filesize": os.path.getsize(ap),
            "usable": meta["usable"],
            "status": "standby" if meta["usable"] else "empty",
            "cookie_count": meta["cookie_count"],
            "domains": meta["domains"],
            "sha256": meta["sha256"],
            "preview": meta["preview"],
            "value": meta["value"],
            "success_count": 0,
            "fail_count": 0,
            "consecutive_fails": 0,
            "cooldown_until": 0.0,
            "dead_at": 0.0,
            "last_used_at": 0.0,
            "last_error": "",
        })
    return entries


def _discover_proxy_files() -> list:
    candidates = []
    for folder in (PROXIES_DIR, os.path.join(BASE_DIR, "proxies")):
        if os.path.isdir(folder):
            for fn in sorted(os.listdir(folder), key=_natural_key):
                if fn.lower().endswith(".txt"):
                    candidates.append(os.path.join(folder, fn))
    for folder in (APP_DIR, BASE_DIR):
        if os.path.isdir(folder):
            for fn in sorted(os.listdir(folder), key=_natural_key):
                if re.fullmatch(r"prox(?:y|ies)\d*\.txt", fn.lower()):
                    candidates.append(os.path.join(folder, fn))
    for extra in (os.getenv("PROXY_FILE"), os.getenv("PROXIES_FILE")):
        if extra and os.path.isfile(extra):
            candidates.append(extra)

    seen_abs = set()
    entries = []
    for path in candidates:
        ap = os.path.abspath(path)
        if ap in seen_abs or not os.path.isfile(ap):
            continue
        seen_abs.add(ap)
        name = os.path.basename(ap)
        lines = []
        raw_text = ""
        try:
            with open(ap, "r", encoding="utf-8-sig", errors="ignore") as f:
                raw_text = f.read()
            for ln in raw_text.splitlines():
                norm = _normalize_proxy_line(ln)
                if norm:
                    lines.append(norm)
        except Exception:
            pass
        if not lines:
            entries.append({
                "id": f"proxy:{len(entries)}:{name}",
                "name": name,
                "path": ap,
                "usable": False,
                "status": "empty",
                "value": raw_text.strip()[:300] or "(empty)",
                "masked_value": "(empty)",
                "success_count": 0,
                "fail_count": 0,
                "consecutive_fails": 0,
                "cooldown_until": 0.0,
                "dead_at": 0.0,
                "last_used_at": 0.0,
                "last_error": "",
            })
        else:
            for idx, pval in enumerate(lines, 1):
                label = name if len(lines) == 1 else f"{name}#{idx}"
                entries.append({
                    "id": f"proxy:{len(entries)}:{label}",
                    "name": label,
                    "path": ap,
                    "usable": True,
                    "status": "standby",
                    "value": pval,
                    "masked_value": _mask_proxy(pval),
                    "success_count": 0,
                    "fail_count": 0,
                    "consecutive_fails": 0,
                    "cooldown_until": 0.0,
                    "dead_at": 0.0,
                    "last_used_at": 0.0,
                    "last_error": "",
                })
    return entries


def _reload_pool_unlocked(preserve_stats: bool = True):
    old_c = {e["path"]: e for e in _POOL["cookies"]} if preserve_stats else {}
    old_p = {(e["path"], e["value"]): e for e in _POOL["proxies"]} if preserve_stats else {}
    new_c = _discover_cookie_files()
    new_p = _discover_proxy_files()
    if preserve_stats:
        for e in new_c:
            prev = old_c.get(e["path"])
            if prev and prev.get("sha256") == e.get("sha256") and e["usable"]:
                for k in ("status", "success_count", "fail_count", "consecutive_fails", "cooldown_until", "dead_at", "last_used_at", "last_error"):
                    e[k] = prev[k]
        for e in new_p:
            prev = old_p.get((e["path"], e["value"]))
            if prev and e["usable"]:
                for k in ("status", "success_count", "fail_count", "consecutive_fails", "cooldown_until", "dead_at", "last_used_at", "last_error"):
                    e[k] = prev[k]
    _POOL["cookies"] = new_c
    _POOL["proxies"] = new_p
    _select_pair_unlocked(0 if not preserve_stats else _POOL["pair_index"])


def _recover_expired_unlocked(now: float) -> bool:
    recovered = False
    for lst in (_POOL["cookies"], _POOL["proxies"]):
        for e in lst:
            if not e["usable"]:
                continue
            if e["status"] == "cooldown" and e["cooldown_until"] and now >= e["cooldown_until"]:
                e["status"] = "standby"
                e["cooldown_until"] = 0.0
                recovered = True
            elif e["status"] == "dead" and e["dead_at"] and (now - e["dead_at"]) >= DEAD_RETRY_SEC:
                e["status"] = "standby"
                e["dead_at"] = 0.0
                e["consecutive_fails"] = 0
                recovered = True
    return recovered


def _sync_master_cookie_unlocked(cookie_entry: Optional[dict], proxy_entry: Optional[dict]):
    global MASTER_COOKIES, ACTIVE_PROXY_URL
    if cookie_entry and os.path.isfile(cookie_entry["path"]):
        _master_path = os.path.join(CACHE_DIR, "master_cookies.txt")
        try:
            shutil.copy2(cookie_entry["path"], _master_path)
            MASTER_COOKIES = _master_path
        except Exception as e:
            log(f"⚠️ Cookies copy failed ({cookie_entry['name']}): {e}")
            MASTER_COOKIES = cookie_entry["path"]
        _POOL["active_cookie_id"] = cookie_entry["id"]
    else:
        MASTER_COOKIES = None
        _POOL["active_cookie_id"] = None

    if proxy_entry and proxy_entry.get("usable"):
        ACTIVE_PROXY_URL = proxy_entry["value"]
        _POOL["active_proxy_id"] = proxy_entry["id"]
    else:
        ACTIVE_PROXY_URL = None
        _POOL["active_proxy_id"] = None


def _select_pair_unlocked(target_index: int = 0) -> tuple[Optional[dict], Optional[dict]]:
    now = time.time()
    _recover_expired_unlocked(now)
    usable_c = [c for c in _POOL["cookies"] if c["usable"]]
    usable_p = [p for p in _POOL["proxies"] if p["usable"]]

    chosen_p = None
    chosen_c = None

    if usable_p:
        healthy_p = [p for p in usable_p if p["status"] in ("standby", "active")]
        if not healthy_p:
            # Wrap back to first: revive cooled-down proxies; if all permanently dead and direct fallback allowed, go direct.
            cooled = [p for p in usable_p if p["status"] == "cooldown"]
            if cooled:
                for p in cooled:
                    p["status"] = "standby"
                    p["cooldown_until"] = 0.0
                healthy_p = [p for p in usable_p if p["status"] == "standby"]
                target_index = 0
        if healthy_p:
            idx = target_index % len(healthy_p)
            chosen_p = healthy_p[idx]
            slot = usable_p.index(chosen_p)
            _POOL["pair_index"] = slot
            if usable_c:
                # Pair proxy[slot] with cookies[slot % len(usable_c)] when healthy.
                pref_c = usable_c[slot % len(usable_c)]
                if pref_c["status"] in ("standby", "active"):
                    chosen_c = pref_c
                else:
                    healthy_c = [c for c in usable_c if c["status"] in ("standby", "active")]
                    if not healthy_c:
                        for c in usable_c:
                            if c["status"] == "cooldown":
                                c["status"] = "standby"
                                c["cooldown_until"] = 0.0
                        healthy_c = [c for c in usable_c if c["status"] in ("standby", "active")]
                    chosen_c = healthy_c[slot % len(healthy_c)] if healthy_c else None
        elif PROXY_DIRECT_FALLBACK and usable_c:
            chosen_p = None
    if chosen_p is None and usable_c:
        healthy_c = [c for c in usable_c if c["status"] in ("standby", "active")]
        if not healthy_c:
            for c in usable_c:
                if c["status"] == "cooldown":
                    c["status"] = "standby"
                    c["cooldown_until"] = 0.0
            healthy_c = [c for c in usable_c if c["status"] in ("standby", "active")]
            target_index = 0
        if not healthy_c:
            # Last resort wrap back to first cookie if all marked dead
            for c in usable_c:
                c["status"] = "standby"
                c["dead_at"] = 0.0
                c["consecutive_fails"] = 0
            healthy_c = usable_c
            target_index = 0
        idx = target_index % len(healthy_c)
        chosen_c = healthy_c[idx]
        _POOL["pair_index"] = usable_c.index(chosen_c)

    for c in _POOL["cookies"]:
        if c["usable"] and c["status"] == "active":
            c["status"] = "standby"
    for p in _POOL["proxies"]:
        if p["usable"] and p["status"] == "active":
            p["status"] = "standby"
    if chosen_c:
        chosen_c["status"] = "active"
    if chosen_p:
        chosen_p["status"] = "active"

    _sync_master_cookie_unlocked(chosen_c, chosen_p)
    return chosen_c, chosen_p


def _classify_ydl_error(err: str) -> tuple[bool, bool, bool]:
    """Return (is_rate_or_cookie, is_proxy_err, is_permanent_cookie_dead)."""
    low = (err or "").lower()
    proxy_err = any(k in low for k in (
        "proxy", "407", "tunnel connection failed", "socks",
        "connection refused", "cannot connect to proxy", "network is unreachable",
    ))
    perm_cookie = any(k in low for k in (
        "cookies are no longer valid", "account has been terminated", "login_required",
    ))
    rate_or_cookie = perm_cookie or any(k in low for k in (
        "429", "too many requests", "sign in to confirm", "not a bot",
        "http error 403", "bot", "rate limit",
    ))
    return rate_or_cookie, proxy_err, perm_cookie


def _mark_pair_result(cookie_id: Optional[str], proxy_id: Optional[str], ok: bool, err: str = "") -> bool:
    """Update health stats and rotate to next slot (wrapping back to first) when needed. Returns True if rotated."""
    global _FAST_YDL
    now = time.time()
    with _POOL_LOCK:
        c_obj = next((c for c in _POOL["cookies"] if c["id"] == cookie_id), None)
        p_obj = next((p for p in _POOL["proxies"] if p["id"] == proxy_id), None)
        if ok:
            if c_obj:
                c_obj["success_count"] += 1
                c_obj["consecutive_fails"] = 0
                c_obj["last_used_at"] = now
                c_obj["last_error"] = ""
            if p_obj:
                p_obj["success_count"] += 1
                p_obj["consecutive_fails"] = 0
                p_obj["last_used_at"] = now
                p_obj["last_error"] = ""
            return False

        rate_err, proxy_err, perm_cookie = _classify_ydl_error(err)
        if not (rate_err or proxy_err):
            return False

        if proxy_err and p_obj:
            p_obj["fail_count"] += 1
            p_obj["consecutive_fails"] += 1
            p_obj["last_error"] = err[:180]
            p_obj["last_used_at"] = now
            if p_obj["consecutive_fails"] >= 2:
                p_obj["status"] = "dead"
                p_obj["dead_at"] = now
            else:
                p_obj["status"] = "cooldown"
                p_obj["cooldown_until"] = now + COOLDOWN_SEC

        if rate_err and c_obj:
            c_obj["fail_count"] += 1
            c_obj["consecutive_fails"] += 1
            c_obj["last_error"] = err[:180]
            c_obj["last_used_at"] = now
            if perm_cookie or c_obj["consecutive_fails"] >= 3:
                c_obj["status"] = "dead"
                c_obj["dead_at"] = now
            else:
                c_obj["status"] = "cooldown"
                c_obj["cooldown_until"] = now + COOLDOWN_SEC

        prev_c = c_obj["name"] if c_obj else "none"
        prev_p = p_obj["name"] if p_obj else "direct"
        next_idx = _POOL["pair_index"] + 1
        new_c, new_p = _select_pair_unlocked(next_idx)
        _FAST_YDL = None
        _POOL["last_rotation"] = {
            "at": now,
            "reason": err[:140],
            "from": f"{prev_c}+{prev_p}",
            "to": f"{new_c['name'] if new_c else 'none'}+{new_p['name'] if new_p else 'direct'}",
        }
        log(f"🔄 Pool rotated: {_POOL['last_rotation']['from']} -> {_POOL['last_rotation']['to']} ({err[:80]})")
        return True


def _current_pair_snapshot() -> tuple[Optional[str], Optional[str], Optional[str], Optional[str]]:
    """Return (cookie_id, cookie_name, proxy_id, proxy_url)."""
    with _POOL_LOCK:
        c_obj, p_obj = _select_pair_unlocked(_POOL["pair_index"])
        return (
            c_obj["id"] if c_obj else None,
            c_obj["name"] if c_obj else None,
            p_obj["id"] if p_obj else None,
            p_obj["value"] if p_obj else None,
        )


def _pool_status_payload() -> dict:
    now = time.time()
    with _POOL_LOCK:
        _recover_expired_unlocked(now)
        usable_c = [c for c in _POOL["cookies"] if c["usable"]]
        usable_p = [p for p in _POOL["proxies"] if p["usable"]]
        act_c = next((c for c in _POOL["cookies"] if c["id"] == _POOL["active_cookie_id"]), None)
        act_p = next((p for p in _POOL["proxies"] if p["id"] == _POOL["active_proxy_id"]), None)

        cookies_out = []
        for idx, c in enumerate(_POOL["cookies"]):
            paired = None
            if c["usable"] and usable_p and c in usable_c:
                c_pos = usable_c.index(c)
                if c_pos < len(usable_p):
                    paired = usable_p[c_pos]["name"]
            rem = max(0, int(c["cooldown_until"] - now)) if c["status"] == "cooldown" else 0
            cookies_out.append({
                "id": c["id"],
                "name": c["name"],
                "path": c["path"],
                "status": c["status"],
                "usable": c["usable"],
                "is_current": c["id"] == _POOL["active_cookie_id"],
                "cookie_count": c["cookie_count"],
                "domains": c["domains"],
                "filesize": c["filesize"],
                "success_count": c["success_count"],
                "fail_count": c["fail_count"],
                "consecutive_fails": c["consecutive_fails"],
                "cooldown_remaining": rem,
                "last_error": c["last_error"],
                "paired_with": paired or ("direct" if c["usable"] else None),
                "preview": c["preview"],
                "value": c["value"],
            })

        proxies_out = []
        for p in _POOL["proxies"]:
            paired = None
            if p["usable"] and usable_c and p in usable_p:
                p_pos = usable_p.index(p)
                paired = usable_c[p_pos % len(usable_c)]["name"]
            rem = max(0, int(p["cooldown_until"] - now)) if p["status"] == "cooldown" else 0
            proxies_out.append({
                "id": p["id"],
                "name": p["name"],
                "path": p["path"],
                "status": p["status"],
                "usable": p["usable"],
                "is_current": p["id"] == _POOL["active_proxy_id"],
                "value": p["value"],
                "masked_value": p["masked_value"],
                "success_count": p["success_count"],
                "fail_count": p["fail_count"],
                "consecutive_fails": p["consecutive_fails"],
                "cooldown_remaining": rem,
                "last_error": p["last_error"],
                "paired_with": paired,
            })

        return {
            "status": "ok",
            "mode": "paired-proxy-cookie" if usable_p else "direct-multi-cookie",
            "cookies_dir": COOKIES_DIR,
            "proxies_dir": PROXIES_DIR,
            "total_cookies": len(_POOL["cookies"]),
            "usable_cookies": len(usable_c),
            "active_cookies": sum(1 for c in _POOL["cookies"] if c["status"] in ("active", "standby")),
            "cooldown_cookies": sum(1 for c in _POOL["cookies"] if c["status"] == "cooldown"),
            "dead_cookies": sum(1 for c in _POOL["cookies"] if c["status"] == "dead"),
            "empty_cookies": sum(1 for c in _POOL["cookies"] if c["status"] == "empty"),
            "total_proxies": len(_POOL["proxies"]),
            "usable_proxies": len(usable_p),
            "active_proxies": sum(1 for p in _POOL["proxies"] if p["status"] in ("active", "standby")),
            "cooldown_proxies": sum(1 for p in _POOL["proxies"] if p["status"] == "cooldown"),
            "dead_proxies": sum(1 for p in _POOL["proxies"] if p["status"] == "dead"),
            "empty_proxies": sum(1 for p in _POOL["proxies"] if p["status"] == "empty"),
            "current": {
                "slot": _POOL["pair_index"],
                "cookie": act_c["name"] if act_c else None,
                "cookie_id": act_c["id"] if act_c else None,
                "proxy": act_p["name"] if act_p else "direct",
                "proxy_id": act_p["id"] if act_p else None,
                "proxy_value": act_p["value"] if act_p else None,
            },
            "last_rotation": _POOL["last_rotation"],
            "cookies": cookies_out,
            "proxies": proxies_out,
        }


with _POOL_LOCK:
    _reload_pool_unlocked(preserve_stats=False)
if MASTER_COOKIES:
    log(f"🍪 Active pool initialized: cookie={_POOL['active_cookie_id']} proxy={_POOL['active_proxy_id'] or 'direct'}")


@contextmanager
def ytdlp_cookie_file():
    """Provide an isolated per-request cookies copy so concurrent yt-dlp runs cannot corrupt it."""
    if not MASTER_COOKIES or not os.path.isfile(MASTER_COOKIES):
        yield None
        return

    temp_cookie = os.path.join(CACHE_DIR, f"cookies_{secrets.token_hex(6)}.txt")
    try:
        shutil.copy2(MASTER_COOKIES, temp_cookie)
        yield temp_cookie
    finally:
        try:
            if os.path.exists(temp_cookie):
                os.remove(temp_cookie)
        except Exception:
            pass


# =========================================================
# UTIL
# =========================================================

VIDEO_ID_RE = re.compile(r"^[a-zA-Z0-9_-]{11}$")
FORMAT_ID_RE = re.compile(r"^[a-zA-Z0-9._-]{1,32}$")


def validate_format_id(format_id: Optional[str]) -> Optional[str]:
    if format_id is None:
        return None
    cleaned = format_id.strip()
    if not cleaned:
        return None
    if not FORMAT_ID_RE.match(cleaned):
        raise HTTPException(status_code=400, detail="Invalid format_id")
    return cleaned


def extract_video_id(text: str):
    text = (text or "").strip()

    if VIDEO_ID_RE.match(text):
        return text

    match = re.search(
        r"(?:v=|youtu\.be/|shorts/|live/|embed/|v/)([a-zA-Z0-9_-]{11})",
        text
    )

    return match.group(1) if match else text


def cleanup_tokens():

    now = time.time()

    expired = [
        token
        for token, data in TOKENS.items()
        if now - data.get("time", 0) > TOKEN_EXPIRY
    ]

    for token in expired:
        TOKENS.pop(token, None)


def validate_token(
    token: Optional[str],
    video_id: str,
    media_type: str
):

    cleanup_tokens()

    if not token:
        raise HTTPException(
            status_code=403,
            detail="Invalid token"
        )

    data = TOKENS.get(token)

    if not data:
        raise HTTPException(
            status_code=403,
            detail="Invalid or expired token"
        )

    if data.get("video_id") != video_id:
        raise HTTPException(
            status_code=403,
            detail="Token mismatch"
        )

    if data.get("type") != media_type:
        raise HTTPException(
            status_code=403,
            detail="Token mismatch"
        )

    if time.time() - data.get("time", 0) > TOKEN_EXPIRY:

        TOKENS.pop(token, None)

        raise HTTPException(
            status_code=403,
            detail="Token expired"
        )

    return data


def format_duration(seconds):

    if not seconds or seconds == 0:
        return "0:00"

    try:

        seconds = int(seconds)

        hours = seconds // 3600

        minutes = (
            seconds % 3600
        ) // 60

        secs = seconds % 60

        if hours > 0:
            return (
                f"{hours}:"
                f"{minutes:02d}:"
                f"{secs:02d}"
            )

        return (
            f"{minutes}:"
            f"{secs:02d}"
        )

    except Exception:
        return "0:00"


def _build_ydl_opts(
    cookie_file: Optional[str],
    extra_opts: Optional[dict] = None,
    remote_ejs: bool = False,
    fast_client: bool = False,
) -> dict:
    opts = {
        "quiet": True,
        "no_warnings": True,
        "noprogress": True,
        "noplaylist": True,
        "cachedir": YTDLP_CACHE_DIR,
        "source_address": "0.0.0.0",
        "socket_timeout": 15,
        "retries": 2,
        "js_runtimes": YTDLP_JS_RUNTIMES_MAP,
    }
    if cookie_file:
        opts["cookiefile"] = cookie_file
    if ACTIVE_PROXY_URL:
        opts["proxy"] = ACTIVE_PROXY_URL
    if fast_client:
        opts["extractor_args"] = {"youtube": {"player_client": ["tv_downgraded"]}}
    if remote_ejs:
        opts["remote_components"] = ["ejs:github"]
    if extra_opts:
        opts.update(extra_opts)
    return opts


def _release_memory():
    """Reclaim Python and glibc heap arenas after heavy yt-dlp/JS runs."""
    gc.collect()
    if os.name == "posix":
        try:
            ctypes.CDLL("libc.so.6").malloc_trim(0)
        except Exception:
            pass


_FAST_YDL = None
_FAST_YDL_LOCK = threading.Lock()
_SEARCH_YDL_POOL: Queue = Queue()


def _search_ydl_opts() -> dict:
    return {
        "quiet": True,
        "no_warnings": True,
        "noprogress": True,
        "noplaylist": True,
        "cachedir": YTDLP_CACHE_DIR,
        "source_address": "0.0.0.0",
        "socket_timeout": 12,
        "retries": 1,
        "extract_flat": True,
        "skip_download": True,
        "check_formats": False,
    }


def _search_extract_sync(query_expr: str):
    """Run flat YouTube search with a pooled cookie-free YoutubeDL instance."""
    ydl = None
    try:
        ydl = _SEARCH_YDL_POOL.get_nowait()
    except Empty:
        ydl = yt_dlp.YoutubeDL(_search_ydl_opts())
    try:
        return ydl.extract_info(query_expr, download=False)
    except Exception:
        ydl = None
        raise
    finally:
        if ydl is not None:
            if _SEARCH_YDL_POOL.qsize() < 2:
                _SEARCH_YDL_POOL.put(ydl)


def _get_fast_ydl() -> yt_dlp.YoutubeDL:
    global _FAST_YDL
    if _FAST_YDL is None:
        cookie_src = MASTER_COOKIES if (MASTER_COOKIES and os.path.isfile(MASTER_COOKIES)) else None
        opts = _build_ydl_opts(cookie_src, extra_opts={"skip_download": True, "check_formats": False}, fast_client=True)
        _FAST_YDL = yt_dlp.YoutubeDL(opts)
    return _FAST_YDL


def _extract_fast_sync(url: str, extra_opts: Optional[dict]):
    global _FAST_YDL
    with _FAST_YDL_LOCK:
        ydl = _get_fast_ydl()
        prev_fmt = ydl.params.get("format")
        prev_sel = ydl.format_selector
        fmt = (extra_opts or {}).get("format")
        ydl.params["format"] = fmt
        if fmt:
            ydl.format_selector = ydl.build_format_selector(fmt)
        else:
            ydl.format_selector = None
        try:
            return ydl.extract_info(url, download=False)
        except Exception:
            _FAST_YDL = None
            raise
        finally:
            if _FAST_YDL is ydl:
                ydl.params["format"] = prev_fmt
                ydl.format_selector = prev_sel
            _release_memory()


def _extract_sync(url: str, extra_opts: Optional[dict], remote_ejs: bool, fast_client: bool, download: bool):
    if fast_client and not remote_ejs and not download:
        keys = set((extra_opts or {}).keys())
        if keys <= {"skip_download", "format"}:
            return _extract_fast_sync(url, extra_opts)
    with ytdlp_cookie_file() as cookie_file:
        opts = _build_ydl_opts(
            cookie_file,
            extra_opts=extra_opts,
            remote_ejs=remote_ejs,
            fast_client=fast_client,
        )
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                return ydl.extract_info(url, download=download)
        finally:
            _release_memory()


async def run_ydl(
    url: str,
    *,
    download: bool = False,
    extra_opts: Optional[dict] = None,
    timeout: int = INFO_TIMEOUT,
):
    """Run yt-dlp with active (cookie, proxy) pair, auto-rotating on rate-limit or proxy failures."""
    last_error = ""
    skip_fast = bool(extra_opts and (extra_opts.get("extract_flat") or extra_opts.get("extractor_args")))
    max_rotations = max(1, min(4, max(len(_POOL["cookies"]), len(_POOL["proxies"]), 1)))
    async with YTDLP_SEMAPHORE:
        for rot in range(max_rotations):
            cookie_id, _, proxy_id, _ = _current_pair_snapshot()
            attempts = [(False, False), (False, True)] if skip_fast else [(True, False), (False, False), (False, True)]
            rotated = False
            for fast_client, remote_ejs in attempts:
                t_try = time.perf_counter()
                try:
                    info = await asyncio.wait_for(
                        asyncio.to_thread(_extract_sync, url, extra_opts, remote_ejs, fast_client, download),
                        timeout=timeout,
                    )
                    _mark_pair_result(cookie_id, proxy_id, True)
                    LAST_YDL_TRACE.append({
                        "fast": fast_client,
                        "remote": remote_ejs,
                        "dl": download,
                        "ok": True,
                        "sec": round(time.perf_counter() - t_try, 2),
                    })
                    if len(LAST_YDL_TRACE) > 10:
                        del LAST_YDL_TRACE[:-10]
                    return True, info, ""
                except asyncio.TimeoutError:
                    last_error = f"Timed out after {timeout}s"
                    LAST_YDL_TRACE.append({
                        "fast": fast_client,
                        "remote": remote_ejs,
                        "dl": download,
                        "ok": False,
                        "sec": round(time.perf_counter() - t_try, 2),
                        "err": "timeout",
                    })
                    if len(LAST_YDL_TRACE) > 10:
                        del LAST_YDL_TRACE[:-10]
                    if ACTIVE_PROXY_URL and _mark_pair_result(cookie_id, proxy_id, False, "proxy timed out"):
                        rotated = True
                        break
                    return False, None, last_error
                except Exception as exc:
                    last_error = str(exc)
                    LAST_YDL_TRACE.append({
                        "fast": fast_client,
                        "remote": remote_ejs,
                        "dl": download,
                        "ok": False,
                        "sec": round(time.perf_counter() - t_try, 2),
                        "err": last_error[:120],
                    })
                    if len(LAST_YDL_TRACE) > 10:
                        del LAST_YDL_TRACE[:-10]
                    log(f"⚠️ yt-dlp attempt (fast={fast_client}, remote={remote_ejs}) failed: {last_error[:140]}")
                    if _mark_pair_result(cookie_id, proxy_id, False, last_error):
                        rotated = True
                        break
            if not rotated:
                break
    return False, None, last_error


def calc_speed(size_mb, seconds):

    if seconds < 0.01:
        return "instant"

    return (
        f"{size_mb / seconds:.2f} MB/s"
    )


def _safe_loadavg1() -> float:
    try:
        if hasattr(os, "getloadavg"):
            return round(float(os.getloadavg()[0]), 2)
    except Exception:
        pass
    return 0.0


def _get_process_rss_mb() -> float:
    try:
        if os.path.isfile("/proc/self/statm"):
            with open("/proc/self/statm", "r", encoding="utf-8") as f:
                parts = f.read().split()
            if len(parts) >= 2:
                pages = int(parts[1])
                page_sz = os.sysconf("SC_PAGE_SIZE") if hasattr(os, "sysconf") else 4096
                return round((pages * page_sz) / (1024 * 1024), 1)
    except Exception:
        pass
    return 0.0


def _get_load_state() -> dict:
    """Assess server load & RAM to lower VC/stream video quality before audio cuts out."""
    ffmpeg_n = ACTIVE_STREAM_SLOTS.get("ffmpeg", 0)
    pipe_n = ACTIVE_STREAM_SLOTS.get("ytdlp_pipe", 0)
    proxy_n = ACTIVE_STREAM_SLOTS.get("proxy", 0)
    inflight_n = len(PREWARM_TASKS)
    cpu_load = _safe_loadavg1()
    rss_mb = _get_process_rss_mb()

    if (
        ffmpeg_n >= max(2, MAX_FFMPEG_STREAMS - 1)
        or proxy_n >= max(40, int(MAX_PROXY_STREAMS * 0.65))
        or inflight_n >= 8
        or (rss_mb >= RAM_TRIM_MB)
        or (cpu_load >= HIGH_LOAD_CPU and (ffmpeg_n + pipe_n) >= 1)
    ):
        level = "high"
        auto_cap = "360p"
    elif (ffmpeg_n >= 1 and inflight_n >= 4) or proxy_n >= max(24, int(MAX_PROXY_STREAMS * 0.4)):
        level = "elevated"
        auto_cap = "480p"
    else:
        level = "normal"
        auto_cap = "720p"

    return {
        "level": level,
        "auto_video_cap": auto_cap,
        "cpu_load1": cpu_load,
        "rss_mb": rss_mb,
        "inflight_tasks": inflight_n,
        "active_slots": dict(ACTIVE_STREAM_SLOTS),
    }


def _apply_load_video_cap(format_id: Optional[str], dl: int = 0) -> tuple[Optional[str], bool]:
    """Step down auto/high video presets under heavy load so VC audio stays smooth."""
    if dl:
        return format_id, False
    load = _get_load_state()
    level = load["level"]
    if level == "normal":
        return format_id, False
    cap_preset = load["auto_video_cap"]  # 360p (high) or 480p (elevated)
    cap_h = _preset_height(cap_preset) or 480
    if not format_id:
        return cap_preset, True
    req_h = _preset_height(format_id)
    if req_h and req_h > cap_h:
        return cap_preset, True
    if format_id.isdigit() and level == "high":
        # Prefer lightweight progressive/360p under severe load if client asked for auto/high ID.
        return format_id, False
    return format_id, False


def _disk_stats_raw() -> dict:
    try:
        du = shutil.disk_usage(CACHE_DIR)
        used = du.total - du.free
        used_pct = round((used / du.total) * 100.0, 2) if du.total > 0 else 0.0
        return {
            "total": du.total,
            "used": used,
            "free": du.free,
            "used_pct": used_pct,
        }
    except Exception:
        return {"total": 0, "used": 0, "free": 0, "used_pct": 0.0}


def get_storage_stats() -> dict:
    du = _disk_stats_raw()
    cache_bytes = 0
    try:
        for root, _dirs, files in os.walk(CACHE_DIR):
            for fn in files:
                try:
                    cache_bytes += os.path.getsize(os.path.join(root, fn))
                except OSError:
                    pass
    except Exception:
        pass
    return {
        "disk_used_pct": du["used_pct"],
        "disk_free_mb": round(du["free"] / (1024 * 1024), 1),
        "disk_total_gb": round(du["total"] / (1024 * 1024 * 1024), 2),
        "threshold_pct": MAX_DISK_USAGE_PCT,
        "cache_mb": round(cache_bytes / (1024 * 1024), 2),
        "auto_cleared_files": _STORAGE_STATS["auto_cleared_files"],
        "auto_cleared_mb": round(_STORAGE_STATS["auto_cleared_mb"], 2),
    }


def enforce_cache_limit(protect_path: Optional[str] = None):
    """Evict oldest cached media/info files when CACHE_DIR exceeds MAX_CACHE_MB or disk >= 78%."""
    max_bytes = MAX_CACHE_MB * 1024 * 1024
    target_bytes = int(max_bytes * 0.75)
    patterns = (
        glob.glob(f"{CACHE_DIR}/*.audio.*")
        + glob.glob(f"{CACHE_DIR}/*.mp4")
        + glob.glob(f"{CACHE_DIR}/*.mkv")
        + glob.glob(f"{CACHE_DIR}/*.webm")
        + glob.glob(f"{CACHE_DIR}/*_temp*")
        + glob.glob(f"{CACHE_DIR}/*_info.json")
        + glob.glob(f"{CACHE_DIR}/*_details.json")
    )
    entries = []
    total_bytes = 0
    protect_abs = os.path.abspath(protect_path) if protect_path else None
    now = time.time()
    du = _disk_stats_raw()
    low_free = du["free"] > 0 and du["free"] < 200 * 1024 * 1024
    cache_trigger_bytes = int(max_bytes * (MAX_DISK_USAGE_PCT / 100.0))
    high_disk = du["used_pct"] >= MAX_DISK_USAGE_PCT

    for path in set(patterns):
        try:
            st = os.stat(path)
        except OSError:
            continue
        total_bytes += st.st_size
        if protect_abs and os.path.abspath(path) == protect_abs:
            continue
        if not low_free and now - st.st_mtime < 120:
            continue
        entries.append((st.st_mtime, st.st_size, path))

    if total_bytes <= cache_trigger_bytes and not high_disk and not low_free:
        return

    # Intelligent eviction: clear temp leftovers & large unused media first, then oldest JSON.
    def _evict_priority(item):
        mtime, size, path = item
        is_media = 0 if (path.endswith(("_temp", ".mp4", ".mkv", ".webm", ".m4a")) or "_temp" in path) else 1
        return (is_media, mtime, -size)

    entries.sort(key=_evict_priority)
    freed_now = 0
    cleared_cnt = 0
    for _, size, path in entries:
        cur_pct = ((du["used"] - freed_now) / du["total"] * 100.0) if du["total"] > 0 else 0.0
        if total_bytes <= target_bytes and not low_free and (not high_disk or cur_pct <= DISK_TRIM_TO_PCT or total_bytes <= target_bytes):
            break
        try:
            os.remove(path)
            total_bytes -= size
            freed_now += size
            cleared_cnt += 1
            name = os.path.basename(path)
            vid = name.split(".")[0].split("_fmt_")[0].replace("_info", "").replace("_details", "")
            for k in [k for k in RAM_CACHE["audio"] if k == vid or k.startswith(f"{vid}:")]:
                RAM_CACHE["audio"].pop(k, None)
            for k in [k for k in RAM_CACHE["video"] if k == vid or k.startswith(f"{vid}:")]:
                RAM_CACHE["video"].pop(k, None)
            RAM_CACHE["info"].pop(vid, None)
            RAM_CACHE["details"].pop(vid, None)
        except Exception:
            pass

    if cleared_cnt:
        _STORAGE_STATS["auto_cleared_files"] += cleared_cnt
        _STORAGE_STATS["auto_cleared_mb"] += freed_now / (1024 * 1024)
        _STORAGE_STATS["last_cleared_at"] = now
        log(f"🧹 Storage guard cleared {cleared_cnt} file(s), freed {freed_now / (1024 * 1024):.1f}MB")

    # Keep preprocessed player solver cache bounded to newest 5 player versions.
    solver_files = sorted(
        glob.glob(os.path.join(YTDLP_CACHE_DIR, "challenge-solver", "player*")),
        key=lambda p: os.path.getmtime(p) if os.path.exists(p) else 0,
        reverse=True,
    )
    for old_solver in solver_files[3 if high_disk else 5:]:
        try:
            os.remove(old_solver)
        except Exception:
            pass


def _trim_ram_caches_if_needed():
    rss_mb = _get_process_rss_mb()
    if rss_mb and rss_mb >= RAM_TRIM_MB:
        for bucket in ("search", "details", "info", "live_streams", "urls"):
            store = RAM_CACHE.get(bucket) or {}
            if len(store) > 40:
                oldest = sorted(store.items(), key=lambda kv: kv[1][0])[: len(store) // 2]
                for k, _ in oldest:
                    store.pop(k, None)
        cleanup_tokens()
        gc.collect()
        try:
            ctypes.CDLL("libc.so.6").malloc_trim(0)
        except Exception:
            pass


async def _storage_janitor_loop():
    """Periodically enforce <75% cache/disk usage and trim RAM on 512MB-1GB containers."""
    while True:
        try:
            await asyncio.sleep(30)
            enforce_cache_limit()
            _trim_ram_caches_if_needed()
        except asyncio.CancelledError:
            raise
        except Exception:
            pass


def _store_ram_bucket(bucket: str, video_id: str, timestamp: float, data: dict):
    store = RAM_CACHE[bucket]
    if len(store) >= MAX_INFO_CACHE and video_id not in store:
        oldest_key = min(store, key=lambda k: store[k][0])
        store.pop(oldest_key, None)
    store[video_id] = (timestamp, data)


def _cache_extracted_urls(video_id: str, info_data: dict, proxy_url: Optional[str] = None):
    """Save solved direct CDN URLs so follow-up /download calls skip yt-dlp extraction."""
    if not info_data:
        return
    now = time.time()
    used_proxy = ACTIVE_PROXY_URL if proxy_url is None else proxy_url
    duration = int(info_data.get("duration") or 0)
    formats_map = {}
    best_m4a = None
    best_any_audio = None
    lowest_audio = None
    best_720p_mp4 = None
    best_720p_any = None

    for fmt in info_data.get("formats") or []:
        fmt_id = str(fmt.get("format_id") or "").strip()
        direct_url = fmt.get("url")
        ext = (fmt.get("ext") or "").lower()
        if not fmt_id or not direct_url or ext == "mhtml":
            continue
        vcodec = fmt.get("vcodec") or "none"
        acodec = fmt.get("acodec") or "none"
        # Skip HLS/DASH manifests so direct HTTP GET downloads a standalone media file.
        proto = (fmt.get("protocol") or "").lower()
        if "m3u8" in proto or "dash" in proto:
            continue
        height = int(fmt.get("height") or 0)
        entry = {
            "format_id": fmt_id,
            "url": direct_url,
            "ext": ext or ("m4a" if vcodec == "none" else "mp4"),
            "protocol": proto,
            "filesize": fmt.get("filesize") or fmt.get("filesize_approx") or None,
            "http_headers": dict(fmt.get("http_headers") or {}),
            "vcodec": vcodec,
            "acodec": acodec,
            "height": height,
            "abr": float(fmt.get("abr") or fmt.get("tbr") or 0),
            "tbr": float(fmt.get("tbr") or 0),
            "extracted_at": now,
            "proxy": used_proxy,
        }
        formats_map[fmt_id] = entry
        if vcodec == "none" and acodec != "none":
            if ext == "m4a" and (best_m4a is None or entry["abr"] > best_m4a["abr"]):
                best_m4a = entry
            if best_any_audio is None or entry["abr"] > best_any_audio["abr"]:
                best_any_audio = entry
            if lowest_audio is None:
                lowest_audio = entry
            else:
                cur_ok = 1 if lowest_audio["abr"] >= 40 else 0
                new_ok = 1 if entry["abr"] >= 40 else 0
                if (new_ok, -entry["abr"] if entry["abr"] > 0 else -9999) > (cur_ok, -lowest_audio["abr"] if lowest_audio["abr"] > 0 else -9999):
                    lowest_audio = entry
        elif vcodec != "none" and (height == 0 or height <= 720):
            score = (height, entry["tbr"])
            if ext == "mp4" and (best_720p_mp4 is None or score > (best_720p_mp4["height"], best_720p_mp4["tbr"])):
                best_720p_mp4 = entry
            if best_720p_any is None or score > (best_720p_any["height"], best_720p_any["tbr"]):
                best_720p_any = entry

    if formats_map:
        _store_ram_bucket(
            "urls",
            video_id,
            now,
            {
                "duration": duration,
                "extracted_at": now,
                "formats": formats_map,
                "best_audio": best_m4a or best_any_audio,
                "lowest_audio": lowest_audio or best_m4a or best_any_audio,
                "best_720p_video": best_720p_mp4 or best_720p_any,
            },
        )


def _preset_height(format_id: Optional[str]) -> Optional[int]:
    if not format_id:
        return None
    m = re.fullmatch(r"(\d{3,4})p", format_id.strip().lower())
    return int(m.group(1)) if m else None


def _audio_format_expr(format_id: Optional[str]) -> str:
    if format_id and format_id.strip().lower() in ("low", "lowest", "eco"):
        return "worstaudio[abr>=40]/worstaudio/bestaudio[abr<=64]/bestaudio[ext=m4a]/bestaudio"
    if format_id:
        return f"{format_id}/bestaudio[ext=m4a]/bestaudio"
    return "bestaudio[ext=m4a]/bestaudio"


def _video_format_expr(format_id: Optional[str]) -> str:
    cap_h = _preset_height(format_id)
    if cap_h:
        if cap_h <= 360:
            return (
                f"best[height<={cap_h}][ext=mp4][acodec!=none]/"
                f"bestvideo[height<={cap_h}][ext=mp4][vcodec^=avc1]+bestaudio[ext=m4a]/"
                f"bestvideo[height<={cap_h}]+bestaudio/best[height<={cap_h}]"
            )
        return (
            f"bestvideo[height<={cap_h}][ext=mp4][vcodec^=avc1]+bestaudio[ext=m4a]/"
            f"bestvideo[height<={cap_h}][ext=mp4]+bestaudio[ext=m4a]/"
            f"bestvideo[height<={cap_h}]+bestaudio/best[height<={cap_h}]"
        )
    if format_id:
        return f"{format_id}+bestaudio[ext=m4a]/{format_id}+bestaudio/{format_id}/best"
    return "bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/bestvideo[height<=720]+bestaudio/best[height<=720]"


def _live_plan_from_cached_urls(video_id: str, media_type: str, format_id: Optional[str]) -> Optional[dict]:
    """Build a zero-disk live_streams plan from RAM_CACHE['urls'] without spawning yt-dlp."""
    cached = RAM_CACHE["urls"].get(video_id)
    if not cached:
        return None
    ts, payload = cached
    if time.time() - ts > URL_CACHE_TTL:
        RAM_CACHE["urls"].pop(video_id, None)
        return None

    formats = payload.get("formats") or {}
    best_audio = payload.get("best_audio")
    inputs = []

    def _as_input(entry: dict) -> dict:
        return {
            "url": entry["url"],
            "headers": dict(entry.get("http_headers") or {}),
            "ext": (entry.get("ext") or ("m4a" if media_type == "audio" else "mp4")).lower(),
            "protocol": (entry.get("protocol") or "").lower(),
            "filesize": entry.get("filesize"),
            "extracted_at": entry.get("extracted_at") or payload.get("extracted_at") or ts,
            "proxy": entry.get("proxy"),
        }

    if media_type == "audio":
        if format_id and format_id.strip().lower() in ("low", "lowest", "eco"):
            target = payload.get("lowest_audio") or best_audio
        else:
            target = formats.get(format_id) if format_id else best_audio
        if not target or not target.get("url"):
            return None
        inputs = [_as_input(target)]
    else:
        cap_h = _preset_height(format_id)
        if cap_h:
            candidates = [
                f for f in formats.values()
                if f.get("url") and f.get("vcodec") != "none" and 0 < int(f.get("height") or 0) <= cap_h
            ]
            if candidates:
                v_target = max(
                    candidates,
                    key=lambda f: (
                        int(f.get("height") or 0) == cap_h,
                        int(f.get("height") or 0),
                        1 if str(f.get("vcodec") or "").lower().startswith(("avc", "h264")) else 0,
                        1 if f.get("ext") == "mp4" else 0,
                        float(f.get("tbr") or 0),
                    ),
                )
            else:
                v_target = None
        else:
            v_target = formats.get(format_id) if format_id else payload.get("best_720p_video")
        if not v_target or not v_target.get("url"):
            return None
        if (v_target.get("acodec") or "none") != "none":
            inputs = [_as_input(v_target)]
        elif best_audio and best_audio.get("url"):
            inputs = [_as_input(v_target), _as_input(best_audio)]
        else:
            return None

    est_bytes = sum((inp.get("filesize") or 0) for inp in inputs)
    return {
        "inputs": inputs,
        "est_bytes": est_bytes or None,
        "duration": int(payload.get("duration") or 0),
        "is_webm": all(inp["ext"] == "webm" for inp in inputs),
        "media_type": media_type,
    }


def _download_direct_sync(url: str, headers: dict, dest_path: str):
    """Download with 1MB Range chunks to bypass googlevideo stream pacing."""
    chunk_sz = 1024 * 1024
    start = 0
    total = 0
    with open(dest_path, "wb") as out:
        while True:
            end = start + chunk_sz - 1
            req = urllib.request.Request(url)
            for k, v in (headers or {}).items():
                if k.lower() != "range":
                    req.add_header(k, v)
            req.add_header("Range", f"bytes={start}-{end}")
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = resp.read()
                if not data:
                    break
                out.write(data)
                total += len(data)
                cr = resp.headers.get("Content-Range", "")
                tot_len = int(cr.split("/")[-1]) if "/" in cr and cr.split("/")[-1].isdigit() else None
                if (tot_len and total >= tot_len) or len(data) < chunk_sz:
                    break
                start += len(data)


async def _try_direct_audio_download(video_id: str, format_id: Optional[str], file_prefix: str) -> Optional[str]:
    cached = RAM_CACHE["urls"].get(video_id)
    if not cached:
        return None
    ts, payload = cached
    if time.time() - ts > URL_CACHE_TTL:
        RAM_CACHE["urls"].pop(video_id, None)
        return None

    target = payload["formats"].get(format_id) if format_id else payload.get("best_audio")
    if not target or target.get("vcodec") != "none":
        return None

    ext = target.get("ext") or "m4a"
    temp_path = f"{CACHE_DIR}/{video_id}_temp_direct.{ext}"
    final_path = f"{CACHE_DIR}/{file_prefix}.audio.{ext}"
    try:
        await asyncio.to_thread(_download_direct_sync, target["url"], target.get("http_headers") or {}, temp_path)
        if os.path.isfile(temp_path) and os.path.getsize(temp_path) > 0:
            if os.path.exists(final_path):
                os.remove(final_path)
            shutil.move(temp_path, final_path)
            return final_path
    except Exception as exc:
        log(f"⚠️ Direct CDN audio shortcut failed, falling back to yt-dlp: {str(exc)[:120]}")
        RAM_CACHE["urls"].pop(video_id, None)
    finally:
        if os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except Exception:
                pass
    return None


def _store_info_ram_cache(video_id: str, timestamp: float, data: dict):
    _store_ram_bucket("info", video_id, timestamp, data)


def _media_cache_key(video_id: str, format_id: Optional[str] = None) -> str:
    return f"{video_id}:{format_id}" if format_id else video_id


def _media_file_prefix(video_id: str, format_id: Optional[str] = None) -> str:
    return f"{video_id}_fmt_{format_id}" if format_id else video_id


LIVE_STREAM_SENTINEL = "__LIVE_STREAM__"


def _get_live_stream_plan(video_id: str, media_type: str, format_id: Optional[str] = None) -> Optional[dict]:
    plan_key = f"{video_id}:{media_type}:{format_id or 'auto'}"
    entry = RAM_CACHE["live_streams"].get(plan_key)
    if not entry:
        return None
    ts, plan = entry
    if time.time() - ts > URL_CACHE_TTL:
        RAM_CACHE["live_streams"].pop(plan_key, None)
        return None
    return plan


def _set_failed_download(task_key: str, error_msg: str):
    if len(FAILED_DOWNLOADS) > 200:
        cutoff = time.time() - 600
        for k in [k for k, (ts, _) in FAILED_DOWNLOADS.items() if ts < cutoff]:
            FAILED_DOWNLOADS.pop(k, None)
    FAILED_DOWNLOADS[task_key] = (time.time(), error_msg[:240])


def _get_failed_download(task_key: str) -> Optional[str]:
    entry = FAILED_DOWNLOADS.get(task_key)
    if not entry:
        return None
    ts, msg = entry
    if time.time() - ts > 600:
        FAILED_DOWNLOADS.pop(task_key, None)
        return None
    return msg


def _get_cached_media_path(video_id: str, media_type: str, format_id: Optional[str] = None) -> Optional[str]:
    cache_key = _media_cache_key(video_id, format_id)
    prefix = _media_file_prefix(video_id, format_id)
    if media_type == "audio":
        cached_path = RAM_CACHE["audio"].get(cache_key)
        if cached_path and os.path.isfile(cached_path) and os.path.getsize(cached_path) > 0:
            return cached_path
        RAM_CACHE["audio"].pop(cache_key, None)
        files = [
            p for p in glob.glob(f"{CACHE_DIR}/{prefix}.audio.*")
            if os.path.isfile(p) and os.path.getsize(p) > 0
        ]
        if files:
            path = max(files, key=os.path.getsize)
            RAM_CACHE["audio"][cache_key] = path
            return path
        return None

    cached_path = RAM_CACHE["video"].get(cache_key)
    if cached_path and os.path.isfile(cached_path) and os.path.getsize(cached_path) > 0:
        return cached_path
    RAM_CACHE["video"].pop(cache_key, None)
    file_path = f"{CACHE_DIR}/{prefix}.mp4"
    if os.path.isfile(file_path) and os.path.getsize(file_path) > 0:
        RAM_CACHE["video"][cache_key] = file_path
        return file_path
    return None


def cleanup_temp_files(video_id):

    patterns = [
        f"{CACHE_DIR}/{video_id}_temp.*",
        f"{CACHE_DIR}/{video_id}_temp*",
    ]

    removed = set()

    for pattern in patterns:

        for path in glob.glob(pattern):

            if path in removed:
                continue

            removed.add(path)

            try:

                if os.path.isfile(path):

                    os.remove(path)

                    log(
                        f"🧹 Removed temp: {path}"
                    )

            except Exception as e:

                log(
                    f"⚠️ Temp cleanup failed: {e}"
                )


def _build_info_payload(video_id: str, info_data: dict) -> dict:
    duration_seconds = info_data.get("duration", 0) or 0
    duration_str = format_duration(duration_seconds)
    thumbnail = info_data.get("thumbnail", "")
    if not thumbnail:
        thumbnails = info_data.get("thumbnails", [])
        if thumbnails:
            thumbnail = thumbnails[-1].get("url", "")
    if not thumbnail:
        thumbnail = f"https://img.youtube.com/vi/{video_id}/maxresdefault.jpg"

    return {
        "success": True,
        "title": info_data.get("title", "Unknown"),
        "duration": duration_str,
        "duration_seconds": duration_seconds,
        "thumbnail": thumbnail,
        "video_id": video_id,
        "channel": info_data.get("channel") or info_data.get("uploader") or "Unknown",
        "channel_id": info_data.get("channel_id", ""),
        "views": info_data.get("view_count", 0) or 0,
        "likes": info_data.get("like_count", 0) or 0,
        "is_live": info_data.get("is_live", False),
        "upload_date": info_data.get("upload_date", ""),
        "description": (
            info_data.get("description", "")[:500]
            if info_data.get("description")
            else ""
        ),
        "tags": (
            info_data.get("tags", [])[:10]
            if info_data.get("tags")
            else []
        ),
    }


def _format_quality_lists(info_data: dict):
    """Extract all audio and video qualities sorted strictly from lowest to highest."""
    audio_map = {}
    video_map = {}

    for fmt in info_data.get("formats") or []:
        fmt_id = str(fmt.get("format_id") or "").strip()
        ext = (fmt.get("ext") or "").lower()
        if not fmt_id or not ext or ext == "mhtml":
            continue

        vcodec = fmt.get("vcodec") or "none"
        acodec = fmt.get("acodec") or "none"
        size_bytes = fmt.get("filesize") or fmt.get("filesize_approx") or 0
        size_mb = round(size_bytes / (1024 * 1024), 2) if size_bytes else None
        note = (fmt.get("format_note") or "").strip()
        lang = (fmt.get("language") or "").strip()

        if vcodec == "none" and acodec != "none":
            abr = float(fmt.get("abr") or fmt.get("tbr") or 0)
            kbps = int(round(abr)) if abr else 0
            extra_tags = " ".join(p for p in (lang, note) if p)
            tag_suffix = f" ({extra_tags})" if extra_tags else ""
            audio_map[fmt_id] = {
                "format_id": fmt_id,
                "ext": ext,
                "acodec": acodec,
                "abr_kbps": round(abr, 1) if abr else 0,
                "asr_hz": fmt.get("asr") or 0,
                "language": lang,
                "filesize": size_bytes or None,
                "filesize_mb": size_mb,
                "quality_note": note,
                "label": (f"{kbps} kbps · {ext}{tag_suffix}" if kbps else f"{ext} · {acodec}{tag_suffix}"),
            }

        elif vcodec != "none" and fmt.get("height"):
            height = int(fmt.get("height") or 0)
            width = int(fmt.get("width") or 0)
            fps = int(round(fmt.get("fps") or 0))
            tbr = float(fmt.get("tbr") or fmt.get("vbr") or 0)
            has_audio = acodec != "none"
            vcodec_short = vcodec.split(".")[0]
            fps_tag = f" {fps}fps" if fps > 30 else ""
            audio_tag = " +audio" if has_audio else ""
            video_map[fmt_id] = {
                "format_id": fmt_id,
                "ext": ext,
                "height": height,
                "width": width,
                "resolution": f"{height}p",
                "fps": fps,
                "vcodec": vcodec,
                "acodec": acodec,
                "has_audio": has_audio,
                "tbr_kbps": round(tbr, 1) if tbr else 0,
                "filesize": size_bytes or None,
                "filesize_mb": size_mb,
                "quality_note": note or f"{height}p",
                "label": f"{height}p{fps_tag} · {ext} ({vcodec_short}){audio_tag}",
            }

    audio_formats = sorted(
        audio_map.values(),
        key=lambda x: (x["abr_kbps"], x["filesize"] or 0, x["format_id"]),
    )
    video_formats = sorted(
        video_map.values(),
        key=lambda x: (x["height"], x["fps"], x["has_audio"], x["tbr_kbps"], x["format_id"]),
    )
    return audio_formats, video_formats


# =========================================================
# SEARCH
# =========================================================

ACTIVE_SEARCH_LOCKS = {}


def _trigger_search_prewarm(results: list, prewarm: Optional[str], prewarm_fmt: Optional[str]):
    if not prewarm or not results:
        return
    p_kind = "video" if str(prewarm).strip().lower() in ("video", "v") else "audio"
    top_vid = results[0].get("video_id")
    if not top_vid or not VIDEO_ID_RE.match(top_vid):
        return
    fmt_id = validate_format_id(prewarm_fmt)
    if not _get_cached_media_path(top_vid, p_kind, fmt_id) and not _get_live_stream_plan(top_vid, p_kind, fmt_id):
        _ensure_download_task(top_vid, p_kind, fmt_id)


@app.get("/search")
async def search_youtube(
    q: str = Query(..., min_length=1),
    limit: int = Query(8, ge=1, le=20),
    prewarm: Optional[str] = Query(None),
    prewarm_fmt: Optional[str] = Query(None),
):
    query = q.strip()
    if not query:
        raise HTTPException(status_code=400, detail="Search query is required")

    cache_key = f"{query.lower()}:{limit}"
    if cache_key in RAM_CACHE["search"]:
        ts, cached_res = RAM_CACHE["search"][cache_key]
        if time.time() - ts < 600:
            _trigger_search_prewarm(cached_res.get("results") or [], prewarm, prewarm_fmt)
            return cached_res
        RAM_CACHE["search"].pop(cache_key, None)

    if len(ACTIVE_SEARCH_LOCKS) > 400:
        for k in [k for k, v in ACTIVE_SEARCH_LOCKS.items() if not v.locked()]:
            ACTIVE_SEARCH_LOCKS.pop(k, None)
    s_lock = ACTIVE_SEARCH_LOCKS.setdefault(cache_key, asyncio.Lock())
    async with s_lock:
        if cache_key in RAM_CACHE["search"]:
            ts, cached_res = RAM_CACHE["search"][cache_key]
            if time.time() - ts < 600:
                return cached_res
            RAM_CACHE["search"].pop(cache_key, None)

        log(f"🔎 Search request: {query[:60]} (limit={limit})")
        loop = asyncio.get_running_loop()
        async with SEARCH_SEMAPHORE:
            try:
                data = await asyncio.wait_for(
                    loop.run_in_executor(
                        IO_EXECUTOR,
                        _search_extract_sync,
                        f"ytsearch{limit}:{query}",
                    ),
                    timeout=INFO_TIMEOUT,
                )
                ok, err = True, ""
            except Exception as exc:
                ok, data, err = False, None, str(exc)

        if not ok or not data:
            log(f"❌ Search failed: {err[:200]}")
            return {"success": False, "query": query, "results": [], "error": "Search failed"}

        results = []
        for entry in (data.get("entries") or []):
            vid = entry.get("id") or extract_video_id(entry.get("url") or "")
            if not vid or not VIDEO_ID_RE.match(vid):
                continue
            dur = entry.get("duration") or 0
            thumbs = entry.get("thumbnails") or []
            thumb = entry.get("thumbnail") or (thumbs[-1].get("url") if thumbs else "") or f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg"
            results.append({
                "video_id": vid,
                "title": entry.get("title") or "Unknown",
                "channel": entry.get("channel") or entry.get("uploader") or "Unknown",
                "duration": format_duration(dur),
                "duration_seconds": dur,
                "views": entry.get("view_count") or 0,
                "thumbnail": thumb,
                "url": f"https://youtu.be/{vid}",
            })

        payload = {
            "success": True,
            "query": query,
            "count": len(results),
            "results": results,
        }
        if len(RAM_CACHE["search"]) >= 400:
            oldest = min(RAM_CACHE["search"], key=lambda k: RAM_CACHE["search"][k][0])
            RAM_CACHE["search"].pop(oldest, None)
        RAM_CACHE["search"][cache_key] = (time.time(), payload)
        _trigger_search_prewarm(results, prewarm, prewarm_fmt)
        return payload


# =========================================================
# VIDEO DETAILS (AUDIO & VIDEO QUALITIES LOW -> HIGH)
# =========================================================

async def _resolve_video_details(video_id: str) -> dict:
    video_id = extract_video_id(video_id)
    if not video_id or not VIDEO_ID_RE.match(video_id):
        return {"success": False, "error": "Invalid YouTube video ID"}

    if video_id in RAM_CACHE["details"]:
        cached_time, cached_data = RAM_CACHE["details"][video_id]
        if time.time() - cached_time < 3600:
            log(f"⚡ Details from RAM cache: {video_id}")
            return cached_data
        RAM_CACHE["details"].pop(video_id, None)

    if len(ACTIVE_DETAILS_LOCKS) > 500:
        for k in [k for k, v in ACTIVE_DETAILS_LOCKS.items() if not v.locked()]:
            ACTIVE_DETAILS_LOCKS.pop(k, None)

    lock = ACTIVE_DETAILS_LOCKS.setdefault(video_id, asyncio.Lock())
    async with lock:
        if video_id in RAM_CACHE["details"]:
            cached_time, cached_data = RAM_CACHE["details"][video_id]
            if time.time() - cached_time < 3600:
                return cached_data
            RAM_CACHE["details"].pop(video_id, None)

        details_file = f"{CACHE_DIR}/{video_id}_details.json"
        if os.path.exists(details_file):
            try:
                with open(details_file, "r") as f:
                    cached = json.load(f)
                ts = cached.get("timestamp", 0)
                if time.time() - ts < 3600:
                    data = cached.get("data", {})
                    _store_ram_bucket("details", video_id, ts, data)
                    log(f"⚡ Details from file cache: {video_id}")
                    return data
            except Exception as e:
                log(f"⚠️ Details cache read error: {e}")

        log(f"🎚️ DETAILS DIRECT: {video_id}")
        success, info_data, last_error = await run_ydl(
            f"https://youtu.be/{video_id}",
            download=False,
            extra_opts={"skip_download": True},
            timeout=INFO_TIMEOUT,
        )
        if not success or not info_data:
            log(f"❌ Details fetch failed: {last_error[:300]}")
            return {"success": False, "error": "Video not found or unavailable"}

        info_payload = _build_info_payload(video_id, info_data)
        audio_formats, video_formats = _format_quality_lists(info_data)
        result = {
            **info_payload,
            "audio_count": len(audio_formats),
            "video_count": len(video_formats),
            "audio_formats": audio_formats,
            "video_formats": video_formats,
        }

        now = time.time()
        _cache_extracted_urls(video_id, info_data)
        _store_ram_bucket("details", video_id, now, result)
        _store_info_ram_cache(video_id, now, info_payload)

        try:
            with open(details_file, "w") as f:
                json.dump({"timestamp": now, "data": result}, f)
            with open(f"{CACHE_DIR}/{video_id}_info.json", "w") as f:
                json.dump({"timestamp": now, "data": info_payload}, f)
            enforce_cache_limit(details_file)
        except Exception as e:
            log(f"⚠️ Details cache write error: {e}")

        log(
            f"✅ Details fetched: {video_id} | "
            f"Audio={len(audio_formats)} | Video={len(video_formats)}"
        )
        return result


@app.get("/details")
async def get_video_details_query(
    url: Optional[str] = Query(None),
    video_id: Optional[str] = Query(None),
):
    target = url or video_id or ""
    if not target.strip():
        raise HTTPException(status_code=400, detail="url or video_id is required")
    return await _resolve_video_details(target)


@app.get("/details/{video_id}")
async def get_video_details(video_id: str):
    return await _resolve_video_details(video_id)


# =========================================================
# BULK INFO
# =========================================================

@app.get(
    "/info/bulk"
)
async def get_bulk_info(
    video_ids: str
):

    ids = [
        vid.strip()
        for vid in video_ids.split(",")
        if vid.strip()
    ][:10]

    bulk_sem = asyncio.Semaphore(5)

    async def fetch_one(vid: str):
        async with bulk_sem:
            try:
                return vid, await get_video_info(vid)
            except Exception as e:
                return vid, {
                    "success": False,
                    "error": str(e)
                }

    pairs = await asyncio.gather(*(fetch_one(vid) for vid in ids))
    return JSONResponse(dict(pairs))


# =========================================================
# VIDEO INFO
# =========================================================

@app.get("/info/{video_id}")
async def get_video_info(video_id: str):

    video_id = extract_video_id(video_id)

    if not video_id or not VIDEO_ID_RE.match(video_id):
        return {
            "success": False,
            "error": "Invalid YouTube video ID"
        }

    log(
        f"📊 Info request: {video_id}"
    )

    if video_id in RAM_CACHE["info"]:
        cached_time, cached_data = RAM_CACHE["info"][video_id]
        if time.time() - cached_time < 3600:
            log(f"⚡ Info from RAM cache: {video_id}")
            return cached_data
        RAM_CACHE["info"].pop(video_id, None)

    if len(ACTIVE_INFO_LOCKS) > 500:
        for k in [k for k, v in ACTIVE_INFO_LOCKS.items() if not v.locked()]:
            ACTIVE_INFO_LOCKS.pop(k, None)

    info_lock = ACTIVE_INFO_LOCKS.setdefault(video_id, asyncio.Lock())
    async with info_lock:
        if video_id in RAM_CACHE["info"]:
            cached_time, cached_data = RAM_CACHE["info"][video_id]
            if time.time() - cached_time < 3600:
                log(f"⚡ Info from RAM cache: {video_id}")
                return cached_data
            RAM_CACHE["info"].pop(video_id, None)

        cache_file = f"{CACHE_DIR}/{video_id}_info.json"
        if os.path.exists(cache_file):
            try:
                with open(cache_file, "r") as f:
                    cached = json.load(f)
                timestamp = cached.get("timestamp", 0)
                if time.time() - timestamp < 3600:
                    data = cached.get("data", {})
                    _store_info_ram_cache(video_id, timestamp, data)
                    log(f"⚡ Info from file cache: {video_id}")
                    return data
            except Exception as e:
                log(f"⚠️ Cache read error: {e}")

        # Direct metadata request (in-process yt-dlp).
        log(f"🌐 INFO DIRECT: {video_id}")
        success, info_data, last_error = await run_ydl(
            f"https://youtu.be/{video_id}",
            download=False,
            extra_opts={"skip_download": True},
            timeout=INFO_TIMEOUT,
        )
        if not success:
            info_data = None

        if not info_data:
            log(f"❌ Info fetch failed: {last_error[:300]}")
            return {
                "success": False,
                "error": "Video not found or unavailable"
            }

        result = _build_info_payload(video_id, info_data)
        duration_str = result["duration"]

        now = time.time()
        _cache_extracted_urls(video_id, info_data)
        _store_info_ram_cache(video_id, now, result)

        try:
            with open(cache_file, "w") as f:
                json.dump({"timestamp": now, "data": result}, f)
            enforce_cache_limit(cache_file)
        except Exception as e:
            log(f"⚠️ Cache write error: {e}")

        log(
            f"✅ Info fetched: "
            f"{result['title'][:50]} | "
            f"Duration: "
            f"{duration_str} | "
            f"Views: "
            f"{result['views']}"
        )

        return result


# =========================================================
# AUDIO DOWNLOAD
# =========================================================

def _prefetch_head_chunk_sync(inp: dict, size: int = 262144):
    """Best-effort fast head prefetch so PyTgCalls/browser audio starts immediately at byte 0."""
    if not inp or not inp.get("url") or inp.get("head_chunk"):
        return
    if "m3u8" in (inp.get("protocol") or ""):
        return
    url = inp["url"]
    headers = {k: v for k, v in (inp.get("headers") or {}).items() if k.lower() != "range"}
    headers["Accept-Encoding"] = "identity"
    headers["Range"] = f"bytes=0-{size - 1}"
    proxies = {"http": inp["proxy"], "https": inp["proxy"]} if inp.get("proxy") else None
    for attempt in range(2):
        try:
            r = requests.get(url, headers=headers, proxies=proxies, timeout=4)
            if r.status_code < 400 and r.content:
                inp["head_chunk"] = r.content
                cr = r.headers.get("Content-Range", "")
                if "/" in cr and cr.split("/")[-1].isdigit():
                    inp["filesize"] = int(cr.split("/")[-1])
                return
        except Exception:
            pass
        if attempt == 0:
            time.sleep(0.35)


async def _warm_head_chunk_async(inp: dict, wait_sec: float = 0.9):
    try:
        loop = asyncio.get_running_loop()
        fut = loop.run_in_executor(IO_EXECUTOR, _prefetch_head_chunk_sync, inp)
        await asyncio.wait_for(asyncio.shield(fut), timeout=wait_sec)
    except Exception:
        pass


async def download_audio(video_id: str, format_id: Optional[str] = None):
    """Prepare audio stream (zero-disk live Google relay by default)."""
    if AUDIO_ZERO_DISK or ZERO_DISK:
        if _get_live_stream_plan(video_id, "audio", format_id):
            return LIVE_STREAM_SENTINEL

        task_key = f"{video_id}:audio:{format_id or 'auto'}"
        FAILED_DOWNLOADS.pop(task_key, None)
        async with DOWNLOAD_WORKERS:
            if _get_live_stream_plan(video_id, "audio", format_id):
                return LIVE_STREAM_SENTINEL

            pre_plan = _live_plan_from_cached_urls(video_id, "audio", format_id)
            if pre_plan:
                if pre_plan.get("inputs"):
                    await _warm_head_chunk_async(pre_plan["inputs"][0], wait_sec=0.8)
                _store_ram_bucket("live_streams", task_key, time.time(), pre_plan)
                log(f"⚡ Zero-disk audio reused extracted URLs for {video_id}")
                return LIVE_STREAM_SENTINEL

            fmt_expr = _audio_format_expr(format_id)
            ok_probe, probe_info, probe_err = await run_ydl(
                f"https://youtu.be/{video_id}",
                download=False,
                extra_opts={"skip_download": True, "format": fmt_expr},
                timeout=INFO_TIMEOUT,
            )
            if ok_probe and probe_info:
                _cache_extracted_urls(video_id, probe_info)
                extracted_at = time.time()
                rf = probe_info.get("requested_formats") or [probe_info]
                est_bytes = sum((f.get("filesize") or f.get("filesize_approx") or 0) for f in rf)
                inputs = [
                    {
                        "url": f["url"],
                        "headers": dict(f.get("http_headers") or {}),
                        "ext": (f.get("ext") or "m4a").lower(),
                        "protocol": (f.get("protocol") or "").lower(),
                        "filesize": f.get("filesize") or f.get("filesize_approx") or None,
                        "extracted_at": extracted_at,
                        "proxy": ACTIVE_PROXY_URL,
                    }
                    for f in rf
                    if f.get("url")
                ]
                if inputs:
                    await _warm_head_chunk_async(inputs[0], wait_sec=0.9)
                    _store_ram_bucket(
                        "live_streams",
                        task_key,
                        extracted_at,
                        {
                            "inputs": inputs,
                            "est_bytes": est_bytes or None,
                            "duration": int(probe_info.get("duration") or 0),
                            "is_webm": inputs[0]["ext"] == "webm",
                            "media_type": "audio",
                        },
                    )
                    log(f"📡 Zero-disk Google audio ready for {video_id} ({est_bytes / (1024 * 1024):.2f}MB)")
                    return LIVE_STREAM_SENTINEL

            err_msg = probe_err[:200] if probe_err else "Audio probe failed"
            _set_failed_download(task_key, err_msg)
            log(f"❌ Zero-disk audio probe failed ({video_id}): {err_msg}")
            return None

    cached = _get_cached_media_path(video_id, "audio", format_id)
    if cached:
        size = os.path.getsize(cached) / (1024 * 1024)
        log(f"⚡ Audio cache hit: {size:.2f}MB")
        return cached

    cache_key = _media_cache_key(video_id, format_id)
    prefix = _media_file_prefix(video_id, format_id)

    async with DOWNLOAD_WORKERS:
        cached = _get_cached_media_path(video_id, "audio", format_id)
        if cached:
            return cached

        started = time.time()
        log(f"🎵 Audio download request: {video_id} (format={format_id or 'auto'})")

        direct_path = await _try_direct_audio_download(video_id, format_id, prefix)
        if direct_path:
            RAM_CACHE["audio"][cache_key] = direct_path
            enforce_cache_limit(direct_path)
            size = os.path.getsize(direct_path) / (1024 * 1024)
            elapsed = max(time.time() - started, 0.001)
            log(f"⚡ Direct CDN audio success: {size:.2f}MB | {elapsed:.2f}s | {calc_speed(size, elapsed)}")
            return direct_path

        temp = f"{CACHE_DIR}/{video_id}_temp.%(ext)s"
        cleanup_temp_files(video_id)

        fmt_expr = f"{format_id}/bestaudio[ext=m4a]/bestaudio" if format_id else "bestaudio[ext=m4a]/bestaudio"
        ok, info_data, err = await run_ydl(
            f"https://youtu.be/{video_id}",
            download=True,
            extra_opts={
                "format": fmt_expr,
                "outtmpl": temp,
                "nopart": True,
                "continuedl": False,
                "retries": 2,
                "fragment_retries": 2,
            },
            timeout=DOWNLOAD_TIMEOUT,
        )
        if ok and info_data:
            _cache_extracted_urls(video_id, info_data)
        if not ok and err:
            log(f"yt-dlp audio error ({video_id}): {err[:200]}")
        files = [
            p for p in glob.glob(f"{CACHE_DIR}/{video_id}_temp.*")
            if os.path.isfile(p) and os.path.getsize(p) > 0
        ]

        if ok and files:
            source = max(files, key=os.path.getsize)
            ext = os.path.splitext(source)[1].lower() or ".m4a"
            file_path = f"{CACHE_DIR}/{prefix}.audio{ext}"
            try:
                if os.path.exists(file_path):
                    os.remove(file_path)
                shutil.move(source, file_path)
            except Exception as exc:
                log(f"❌ Audio move failed: {exc}")
                cleanup_temp_files(video_id)
                return None

            RAM_CACHE["audio"][cache_key] = file_path
            enforce_cache_limit(file_path)
            size = os.path.getsize(file_path) / (1024 * 1024)
            elapsed = max(time.time() - started, 0.001)
            log(
                f"✅ Audio success: {size:.2f}MB | "
                f"{elapsed:.2f}s | {calc_speed(size, elapsed)}"
            )
            return file_path

        cleanup_temp_files(video_id)
        err_msg = err[:200] if err else "Audio download failed"
        _set_failed_download(f"{video_id}:audio:{format_id or 'auto'}", err_msg)
        log(f"❌ Direct audio download failed: {video_id}")
        return None


# =========================================================
# VIDEO DOWNLOAD
# =========================================================

async def _download_video_to_disk_unlocked(video_id: str, format_id: Optional[str], fmt_expr: str) -> Optional[str]:
    start = time.time()
    cache_key = _media_cache_key(video_id, format_id)
    prefix = _media_file_prefix(video_id, format_id)
    file_path = f"{CACHE_DIR}/{prefix}.mp4"
    task_key = f"{video_id}:video:{format_id or 'auto'}"

    cached = _get_cached_media_path(video_id, "video", format_id)
    if cached:
        return cached

    enforce_cache_limit()
    temp = f"{CACHE_DIR}/{video_id}_temp.%(ext)s"
    cleanup_temp_files(video_id)

    ok, _, err = await run_ydl(
        f"https://youtu.be/{video_id}",
        download=True,
        extra_opts={
            "format": fmt_expr,
            "merge_output_format": "mp4",
            "outtmpl": temp,
            "nopart": True,
            "continuedl": False,
            "concurrent_fragment_downloads": 2,
            "retries": 2,
            "fragment_retries": 3,
        },
        timeout=DOWNLOAD_TIMEOUT,
    )
    if not ok and err:
        log(f"yt-dlp video error ({video_id}): {err[:200]}")
    files = glob.glob(f"{CACHE_DIR}/{video_id}_temp*")
    valid_files = [
        f for f in files
        if os.path.isfile(f) and os.path.getsize(f) > 0
        and f.endswith((".mp4", ".mkv", ".webm"))
    ]

    if ok and valid_files:
        source = max(valid_files, key=os.path.getsize)
        try:
            if os.path.exists(file_path):
                os.remove(file_path)
            shutil.move(source, file_path)
        except Exception as e:
            log(f"❌ Video move failed: {e}")
            cleanup_temp_files(video_id)
            _set_failed_download(task_key, str(e))
            return None

        RAM_CACHE["video"][cache_key] = file_path
        enforce_cache_limit(file_path)
        size = os.path.getsize(file_path) / 1024 / 1024
        total = time.time() - start
        log(f"✅ Video success: {size:.2f}MB | {total:.2f}s | {calc_speed(size, total)}")
        return file_path

    cleanup_temp_files(video_id)
    _set_failed_download(task_key, err[:200] if err else "Video download failed")
    log(f"❌ Direct video download failed: {video_id}")
    return None


async def _download_video_to_disk(video_id: str, format_id: Optional[str], fmt_expr: str) -> Optional[str]:
    async with DOWNLOAD_WORKERS:
        return await _download_video_to_disk_unlocked(video_id, format_id, fmt_expr)


async def download_video(video_id: str, format_id: Optional[str] = None):
    cached = _get_cached_media_path(video_id, "video", format_id)
    if cached:
        size = os.path.getsize(cached) / 1024 / 1024
        log(f"⚡ Video cache hit: {size:.2f}MB")
        return cached

    if _get_live_stream_plan(video_id, "video", format_id):
        return LIVE_STREAM_SENTINEL

    start = time.time()
    log(f"🎬 Video download request: {video_id} (format={format_id or 'auto'})")
    cache_key = _media_cache_key(video_id, format_id)
    prefix = _media_file_prefix(video_id, format_id)
    file_path = f"{CACHE_DIR}/{prefix}.mp4"
    task_key = f"{video_id}:video:{format_id or 'auto'}"
    FAILED_DOWNLOADS.pop(task_key, None)

    async with DOWNLOAD_WORKERS:
        cached = _get_cached_media_path(video_id, "video", format_id)
        if cached:
            return cached
        if _get_live_stream_plan(video_id, "video", format_id):
            return LIVE_STREAM_SENTINEL

        pre_plan = _live_plan_from_cached_urls(video_id, "video", format_id)
        if pre_plan and VIDEO_ZERO_DISK:
            _store_ram_bucket("live_streams", task_key, time.time(), pre_plan)
            log(f"⚡ Zero-disk video reused extracted URLs for {video_id}")
            return LIVE_STREAM_SENTINEL

        fmt_expr = _video_format_expr(format_id)

        # Probe size & duration first so huge/long videos (e.g. 1080p full movies) stream live without OOM/timeout.
        ok_probe, probe_info, probe_err = await run_ydl(
            f"https://youtu.be/{video_id}",
            download=False,
            extra_opts={"skip_download": True, "format": fmt_expr},
            timeout=INFO_TIMEOUT,
        )
        if ok_probe and probe_info:
            _cache_extracted_urls(video_id, probe_info)
            extracted_at = time.time()
            rf = probe_info.get("requested_formats") or [probe_info]
            est_bytes = sum((f.get("filesize") or f.get("filesize_approx") or 0) for f in rf)
            duration = int(probe_info.get("duration") or 0)
            if VIDEO_ZERO_DISK or est_bytes > MAX_DISK_FILE_MB * 1024 * 1024 or duration > MAX_DISK_DURATION_SEC:
                inputs = [
                    {
                        "url": f["url"],
                        "headers": dict(f.get("http_headers") or {}),
                        "ext": (f.get("ext") or "mp4").lower(),
                        "protocol": (f.get("protocol") or "").lower(),
                        "filesize": f.get("filesize") or f.get("filesize_approx") or None,
                        "extracted_at": extracted_at,
                        "proxy": ACTIVE_PROXY_URL,
                    }
                    for f in rf
                    if f.get("url")
                ]
                if inputs:
                    is_webm = all(inp["ext"] == "webm" for inp in inputs)
                    _store_ram_bucket(
                        "live_streams",
                        task_key,
                        extracted_at,
                        {
                            "inputs": inputs,
                            "est_bytes": est_bytes or None,
                            "duration": duration,
                            "is_webm": is_webm,
                            "media_type": "video",
                        },
                    )
                    log(
                        f"📡 Zero-disk Google stream ready for {video_id} "
                        f"({est_bytes / (1024 * 1024):.1f}MB, {duration}s, inputs={len(inputs)})"
                    )
                    return LIVE_STREAM_SENTINEL
        elif not ok_probe and probe_err:
            log(f"⚠️ Video probe failed ({video_id}): {probe_err[:160]}")

        if ZERO_DISK or VIDEO_ZERO_DISK:
            err_msg = probe_err[:200] if probe_err else "Video probe failed"
            _set_failed_download(task_key, err_msg)
            return None

        return await _download_video_to_disk_unlocked(video_id, format_id, fmt_expr)


async def _acquire_and_download(video_id: str, media_type: str, format_id: Optional[str] = None):
    """Ensure only one download runs per (video_id, media_type, format_id) at a time."""
    if len(ACTIVE_DOWNLOADS) > 500:
        for k in [k for k, v in ACTIVE_DOWNLOADS.items() if not v.locked()]:
            ACTIVE_DOWNLOADS.pop(k, None)

    lock_key = f"{video_id}:{media_type}:{format_id or 'auto'}"
    lock = ACTIVE_DOWNLOADS.setdefault(lock_key, asyncio.Lock())
    async with lock:
        if media_type == "audio":
            return await download_audio(video_id, format_id)
        return await download_video(video_id, format_id)


async def _prewarm_download(video_id: str, media_type: str, format_id: Optional[str] = None):
    try:
        return await _acquire_and_download(video_id, media_type, format_id)
    except Exception as exc:
        log(f"⚠️ Prewarm failed ({video_id}:{media_type}): {exc}")
        return None


def _ensure_download_task(video_id: str, media_type: str, format_id: Optional[str] = None) -> asyncio.Task:
    task_key = f"{video_id}:{media_type}:{format_id or 'auto'}"
    existing = PREWARM_TASKS.get(task_key)
    if existing and not existing.done():
        return existing
    task = asyncio.create_task(_prewarm_download(video_id, media_type, format_id))
    PREWARM_TASKS[task_key] = task
    task.add_done_callback(
        lambda t, k=task_key: PREWARM_TASKS.pop(k, None)
        if PREWARM_TASKS.get(k) is t
        else None
    )
    return task


# =========================================================
# DOWNLOAD TOKEN
# =========================================================

@app.get("/download")
async def download(
    url: str,
    type: str = "audio",
    format_id: Optional[str] = Query(None),
    wait: int = Query(0),
    wait_timeout: int = Query(15),
    dl: int = Query(0),
):

    cleanup_tokens()

    if type not in (
        "audio",
        "video"
    ):

        raise HTTPException(
            status_code=400,
            detail=(
                "type must be "
                "audio or video"
            )
        )

    fmt_id = validate_format_id(format_id)
    quality_lowered = False
    if type == "video":
        fmt_id, quality_lowered = _apply_load_video_cap(fmt_id, dl=dl)

    video_id = extract_video_id(
        url
    )

    if not video_id or not VIDEO_ID_RE.match(video_id):

        raise HTTPException(
            status_code=400,
            detail="Invalid YouTube URL"
        )

    token = secrets.token_urlsafe(
        48
    )

    token = (
        "AnnieMusic"
        + token
        + "AnnieBots"
    )

    TOKENS[token] = {
        "video_id": video_id,
        "type": type,
        "format_id": fmt_id,
        "time": time.time()
    }

    # Start downloading immediately unless already cached or in flight.
    FAILED_DOWNLOADS.pop(f"{video_id}:{type}:{fmt_id or 'auto'}", None)
    ready_now = bool(_get_cached_media_path(video_id, type, fmt_id) or _get_live_stream_plan(video_id, type, fmt_id))
    if not ready_now:
        task = _ensure_download_task(video_id, type, fmt_id)
        if wait:
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=max(1, min(int(wait_timeout), 25)))
            except Exception:
                pass
            ready_now = bool(_get_cached_media_path(video_id, type, fmt_id) or _get_live_stream_plan(video_id, type, fmt_id))

    return {
        "status": "success",
        "video_id": video_id,
        "type": type,
        "format_id": fmt_id,
        "quality_lowered": quality_lowered,
        "ready": ready_now,
        "load": _get_load_state(),
        "token": token
    }


@app.get("/status/{video_id}")
async def download_status(
    video_id: str,
    type: str = "audio",
    format_id: Optional[str] = Query(None),
):
    video_id = extract_video_id(video_id)
    if not video_id or not VIDEO_ID_RE.match(video_id):
        raise HTTPException(status_code=400, detail="Invalid YouTube video ID")
    if type not in ("audio", "video"):
        raise HTTPException(status_code=400, detail="Invalid type")
    fmt_id = validate_format_id(format_id)

    cached = _get_cached_media_path(video_id, type, fmt_id)
    if cached:
        return {
            "status": "ready",
            "mode": "cached",
            "video_id": video_id,
            "type": type,
            "format_id": fmt_id,
            "size_bytes": os.path.getsize(cached),
        }

    live_plan = _get_live_stream_plan(video_id, type, fmt_id)
    if live_plan:
        return {
            "status": "ready",
            "mode": "live_stream",
            "video_id": video_id,
            "type": type,
            "format_id": fmt_id,
            "size_bytes": live_plan.get("est_bytes"),
        }

    task_key = f"{video_id}:{type}:{fmt_id or 'auto'}"
    task = PREWARM_TASKS.get(task_key)
    lock = ACTIVE_DOWNLOADS.get(task_key)
    if (task and not task.done()) or (lock and lock.locked()):
        return {
            "status": "downloading",
            "video_id": video_id,
            "type": type,
            "format_id": fmt_id,
        }

    err_msg = _get_failed_download(task_key)
    if err_msg:
        return {
            "status": "failed",
            "video_id": video_id,
            "type": type,
            "format_id": fmt_id,
            "error": err_msg,
        }

    return {
        "status": "idle",
        "video_id": video_id,
        "type": type,
        "format_id": fmt_id,
    }


# =========================================================
# INLINE MEDIA RESPONSE WITH HTTP RANGE SUPPORT
# =========================================================

def media_range_response(request: Request, path: str, media_type: str, filename: str, attachment: bool = False):
    file_size = os.path.getsize(path)
    if file_size <= 0:
        raise HTTPException(status_code=404, detail="Media file is empty")
    range_header = request.headers.get("range")
    start, end = 0, file_size - 1
    status_code = 200
    disp = "attachment" if attachment else "inline"
    headers = {
        "Accept-Ranges": "bytes",
        "Content-Disposition": f'{disp}; filename="{filename}"',
        "Cache-Control": "public, max-age=3600",
    }

    if range_header:
        match = re.match(r"bytes=(\d*)-(\d*)$", range_header.strip())
        if not match:
            raise HTTPException(status_code=416, detail="Invalid byte range",
                                headers={"Content-Range": f"bytes */{file_size}"})
        first, last = match.groups()
        if first == "" and last == "":
            raise HTTPException(status_code=416, detail="Invalid byte range",
                                headers={"Content-Range": f"bytes */{file_size}"})
        if first == "":
            length = int(last)
            if length <= 0:
                raise HTTPException(status_code=416, detail="Invalid byte range",
                                    headers={"Content-Range": f"bytes */{file_size}"})
            start = max(0, file_size - length)
        else:
            start = int(first)
            end = int(last) if last else file_size - 1
        if start >= file_size or end < start:
            raise HTTPException(status_code=416, detail="Range not satisfiable",
                                headers={"Content-Range": f"bytes */{file_size}"})
        end = min(end, file_size - 1)
        status_code = 206
        headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"

    content_length = end - start + 1
    headers["Content-Length"] = str(content_length)

    async def file_iterator():
        media_file = await asyncio.to_thread(open, path, "rb")
        try:
            await asyncio.to_thread(media_file.seek, start)
            remaining = content_length
            while remaining > 0:
                chunk = await asyncio.to_thread(media_file.read, min(262144, remaining))
                if not chunk:
                    break
                remaining -= len(chunk)
                yield chunk
        finally:
            await asyncio.to_thread(media_file.close)

    return StreamingResponse(
        file_iterator(),
        status_code=status_code,
        media_type=media_type,
        headers=headers,
    )


def _mime_for_ext(ext: str, kind: str) -> str:
    ext = (ext or "").lower()
    if kind == "audio":
        return {
            ".m4a": "audio/mp4",
            "m4a": "audio/mp4",
            ".mp4": "audio/mp4",
            "mp4": "audio/mp4",
            ".webm": "audio/webm",
            "webm": "audio/webm",
            ".opus": "audio/ogg",
            "opus": "audio/ogg",
            ".ogg": "audio/ogg",
            "ogg": "audio/ogg",
            ".mp3": "audio/mpeg",
            "mp3": "audio/mpeg",
        }.get(ext, "audio/mp4")
    return "video/webm" if ext in (".webm", "webm") else "video/mp4"


async def _acquire_stream_slot(sem: asyncio.Semaphore, label: str, slot_key: str, timeout: int = 25):
    """Acquire a stream concurrency slot and return an idempotent synchronous release callback."""
    try:
        await asyncio.wait_for(sem.acquire(), timeout=timeout)
    except asyncio.TimeoutError:
        raise HTTPException(
            status_code=503,
            detail=f"Server busy ({label} capacity reached), retry shortly",
            headers={"Retry-After": "5"},
        )
    ACTIVE_STREAM_SLOTS[slot_key] = ACTIVE_STREAM_SLOTS.get(slot_key, 0) + 1
    released = False

    def _release():
        nonlocal released
        if not released:
            released = True
            ACTIVE_STREAM_SLOTS[slot_key] = max(0, ACTIVE_STREAM_SLOTS.get(slot_key, 1) - 1)
            sem.release()

    return _release


def _terminate_subproc(proc):
    """Kill an unfinished subprocess immediately and reap it asynchronously without blocking cleanup."""
    if proc.returncode is None:
        try:
            proc.kill()
        except ProcessLookupError:
            pass
    try:
        loop = asyncio.get_running_loop()
        loop.create_task(proc.wait())
    except Exception:
        pass


async def _ytdlp_pipe_stream_response(request: Request, video_id: str, fmt_expr: str, kind: str = "video", ext: str = "mp4", attachment: bool = False):
    """Stream a single progressive format directly via yt-dlp stdout with zero disk usage."""
    release_slot = await _acquire_stream_slot(YTDLP_PIPE_SEMAPHORE, "subproc-stream", "ytdlp_pipe")
    proc = None
    try:
        cookie_path = MASTER_COOKIES if (MASTER_COOKIES and os.path.isfile(MASTER_COOKIES)) else None
        cmd = [
            sys.executable, "-m", "yt_dlp",
            "--quiet", "--no-warnings", "--no-playlist",
            "--cache-dir", YTDLP_CACHE_DIR,
            "--extractor-args", "youtube:player_client=tv_downgraded",
            "--js-runtimes", JS_RUNTIMES,
            "-f", fmt_expr,
            "-o", "-",
            f"https://youtu.be/{video_id}",
        ]
        if cookie_path:
            cmd.extend(["--cookies", cookie_path])
        if ACTIVE_PROXY_URL:
            cmd.extend(["--proxy", ACTIVE_PROXY_URL])

        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            first_chunk = await asyncio.wait_for(proc.stdout.read(65536), timeout=30)
        except Exception as exc:
            _terminate_subproc(proc)
            release_slot()
            raise HTTPException(status_code=502, detail=f"yt-dlp pipe timeout: {exc}")

        if not first_chunk:
            err_bytes = await proc.stderr.read()
            _terminate_subproc(proc)
            release_slot()
            err_txt = err_bytes.decode(errors="ignore").strip()[:200] or "Empty yt-dlp stream"
            raise HTTPException(status_code=502, detail=err_txt)

        if await request.is_disconnected():
            _terminate_subproc(proc)
            release_slot()
            return StreamingResponse(iter(()), status_code=204)
    except BaseException:
        if proc is not None:
            _terminate_subproc(proc)
        release_slot()
        raise

    async def gen():
        try:
            yield first_chunk
            idle_ticks = 0
            while True:
                if await request.is_disconnected():
                    break
                try:
                    chunk = await asyncio.wait_for(proc.stdout.read(262144), timeout=3.0)
                except asyncio.TimeoutError:
                    idle_ticks += 1
                    if idle_ticks >= 12 or proc.returncode is not None:
                        break
                    continue
                idle_ticks = 0
                if not chunk:
                    break
                yield chunk
        finally:
            release_slot()
            _terminate_subproc(proc)

    ext_clean = ext.lstrip(".") or ("m4a" if kind == "audio" else "mp4")
    disp = "attachment" if attachment else "inline"
    return StreamingResponse(
        gen(),
        status_code=200,
        media_type=_mime_for_ext(ext_clean, kind),
        headers={
            "Content-Disposition": f'{disp}; filename="{video_id}.{ext_clean}"',
            "Accept-Ranges": "none",
            "Cache-Control": "no-store",
        },
    )


async def _live_progressive_proxy_response(
    request: Request,
    video_id: str,
    inp: dict,
    kind: str = "video",
    acquire_slot: bool = True,
    attachment: bool = False,
):
    """Stream a single progressive Google URL via keep-alive 1MB Range chunks with read-ahead prefetch."""
    release_slot = (
        await _acquire_stream_slot(PROXY_STREAM_SEMAPHORE, "proxy-stream", "proxy")
        if acquire_slot
        else (lambda: None)
    )
    session = requests.Session()
    try:
        loop = asyncio.get_running_loop()
        url = inp["url"]
        base_headers = {k: v for k, v in (inp.get("headers") or {}).items() if k.lower() != "range"}
        ext = (inp.get("ext") or ("m4a" if kind == "audio" else "mp4")).lstrip(".")
        media_type = _mime_for_ext(ext, kind)
        file_size = inp.get("filesize")

        range_header = request.headers.get("range")
        req_start = 0
        req_end = (file_size - 1) if file_size else None
        status_code = 200
        if range_header:
            match = re.match(r"bytes=(\d*)-(\d*)$", range_header.strip())
            if match:
                first, last = match.groups()
                if first != "":
                    req_start = int(first)
                    if last != "":
                        req_end = int(last)
                    status_code = 206

        session.headers.update({"Accept-Encoding": "identity"})
        if base_headers:
            session.headers.update(base_headers)
        inp_proxy = inp.get("proxy")
        if inp_proxy:
            session.proxies.update({"http": inp_proxy, "https": inp_proxy})

        def fetch_chunk(start: int, end: int):
            resp = session.get(url, headers={"Range": f"bytes={start}-{end}"}, timeout=20)
            if resp.status_code >= 400:
                code = resp.status_code
                resp.close()
                raise RuntimeError(f"HTTP Error {code}")
            data = resp.content
            cr = resp.headers.get("Content-Range", "")
            tot = int(cr.split("/")[-1]) if "/" in cr and cr.split("/")[-1].isdigit() else None
            return data, tot

        first_chunk_sz = 256 * 1024
        chunk_sz = 1024 * 1024
        first_end = min(req_start + first_chunk_sz - 1, req_end) if req_end is not None else (req_start + first_chunk_sz - 1)
        extracted_at = float(inp.get("extracted_at") or 0)
        first_data = b""
        total_size = file_size
        prefetched = inp.get("head_chunk")
        if req_start == 0 and prefetched and acquire_slot:
            need_len = (first_end - req_start + 1) if first_end is not None else len(prefetched)
            if len(prefetched) >= need_len or (file_size and len(prefetched) == file_size):
                first_data = prefetched[:need_len]
                total_size = file_size
        if not first_data:
            for attempt in range(5):
                try:
                    first_data, total_size = await loop.run_in_executor(IO_EXECUTOR, fetch_chunk, req_start, first_end)
                    break
                except Exception as exc:
                    if "HTTP Error 403" in str(exc) and attempt < 4:
                        # YouTube tv_downgraded injects a pre-roll ad wait (typically 4-10s) before returning 206.
                        elapsed = (time.time() - extracted_at) if extracted_at else (attempt * 2.0)
                        wait_sec = max(1.2, min(4.6, 4.8 - elapsed)) if attempt == 0 else 1.8
                        await asyncio.sleep(wait_sec)
                        continue
                    raise HTTPException(status_code=502, detail=f"Google stream failed: {exc}")

        if total_size:
            file_size = total_size
            if req_end is None or req_end >= file_size:
                req_end = file_size - 1

        disp = "attachment" if attachment else "inline"
        resp_headers = {
            "Accept-Ranges": "bytes",
            "Content-Disposition": f'{disp}; filename="{video_id}.{ext}"',
            "Cache-Control": "no-store",
        }
        if file_size and req_end is not None:
            resp_headers["Content-Length"] = str(max(0, req_end - req_start + 1))
            if status_code == 206:
                resp_headers["Content-Range"] = f"bytes {req_start}-{req_end}/{file_size}"
        if acquire_slot and await request.is_disconnected():
            try:
                session.close()
            except Exception:
                pass
            release_slot()
            return StreamingResponse(iter(()), status_code=204)
    except BaseException:
        try:
            session.close()
        except Exception:
            pass
        release_slot()
        raise

    async def gen():
        prefetch_task = None
        try:
            pos = req_start + len(first_data)
            can_continue = not (req_end is None and total_size is None and len(first_data) < (first_end - req_start + 1))
            if can_continue and (req_end is None or pos <= req_end):
                nxt_end = min(pos + chunk_sz - 1, req_end) if req_end is not None else (pos + chunk_sz - 1)
                prefetch_task = loop.run_in_executor(IO_EXECUTOR, fetch_chunk, pos, nxt_end)
                prefetch_expected = nxt_end - pos + 1
            else:
                prefetch_expected = 0

            yield first_data

            while prefetch_task is not None:
                if acquire_slot and await request.is_disconnected():
                    break
                data, _ = await prefetch_task
                prefetch_task = None
                if not data:
                    break
                pos += len(data)
                more = not (req_end is None and total_size is None and len(data) < prefetch_expected)
                if more and (req_end is None or pos <= req_end):
                    nxt_end = min(pos + chunk_sz - 1, req_end) if req_end is not None else (pos + chunk_sz - 1)
                    prefetch_expected = nxt_end - pos + 1
                    prefetch_task = loop.run_in_executor(IO_EXECUTOR, fetch_chunk, pos, nxt_end)
                yield data
        finally:
            release_slot()
            if prefetch_task is not None and not prefetch_task.done():
                prefetch_task.cancel()
            try:
                loop.run_in_executor(IO_EXECUTOR, session.close)
            except Exception:
                pass

    return StreamingResponse(
        gen(),
        status_code=status_code,
        media_type=media_type,
        headers=resp_headers,
    )


@app.api_route("/_feed/{feed_id}", methods=["GET", "HEAD"])
async def internal_range_feed(request: Request, feed_id: str):
    entry = FEED_STREAMS.get(feed_id)
    if not entry:
        raise HTTPException(status_code=404, detail="Feed expired")
    ts, inp = entry
    if time.time() - ts > URL_CACHE_TTL:
        FEED_STREAMS.pop(feed_id, None)
        raise HTTPException(status_code=404, detail="Feed expired")
    if request.method == "HEAD":
        hdrs = {"Accept-Ranges": "bytes"}
        if inp.get("filesize"):
            hdrs["Content-Length"] = str(inp["filesize"])
        return StreamingResponse(iter(()), status_code=200, headers=hdrs)
    return await _live_progressive_proxy_response(request, feed_id, inp, kind="video", acquire_slot=False)


async def _spawn_ffmpeg_pipe(request: Request, video_id: str, input_specs: list, is_webm: bool, cleanup_cb=None, attachment: bool = False, transcode_audio_aac: bool = False):
    release_slot = await _acquire_stream_slot(FFMPEG_STREAM_SEMAPHORE, "ffmpeg-stream", "ffmpeg")
    proc = None
    try:
        cmd = [
            "ffmpeg",
            "-loglevel", "error",
            "-probesize", "2000000",
            "-analyzeduration", "2000000",
            "-fflags", "+nobuffer+discardcorrupt",
            "-flush_packets", "1",
        ]
        for spec in input_specs:
            cmd.extend(spec)

        if is_webm:
            cmd.extend(["-c", "copy", "-f", "webm", "pipe:1"])
            media_type = "video/webm"
            ext = ".webm"
        else:
            acodec_args = ["-c:v", "copy", "-c:a", "aac", "-b:a", "128k"] if transcode_audio_aac else ["-c", "copy"]
            cmd.extend([*acodec_args, "-f", "mp4", "-movflags", "frag_keyframe+empty_moov+default_base_moof", "pipe:1"])
            media_type = "video/mp4"
            ext = ".mp4"

        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

        # Ensure ffmpeg outputs real muxed frames (>= 8KB unless clean EOF) before committing 200 OK.
        startup_buf = bytearray()
        deadline = time.time() + 28
        try:
            while len(startup_buf) < 8192:
                rem = max(0.5, deadline - time.time())
                chunk = await asyncio.wait_for(proc.stdout.read(65536), timeout=rem)
                if not chunk:
                    break
                startup_buf.extend(chunk)
        except Exception as exc:
            if cleanup_cb:
                cleanup_cb()
            _terminate_subproc(proc)
            release_slot()
            raise HTTPException(status_code=502, detail=f"Live stream startup failed: {exc}")

        first_chunk = bytes(startup_buf)
        if not first_chunk or (len(first_chunk) < 1024 and proc.returncode not in (None, 0)):
            if cleanup_cb:
                cleanup_cb()
            err_bytes = await proc.stderr.read()
            _terminate_subproc(proc)
            release_slot()
            err_txt = err_bytes.decode(errors="ignore").strip()[:200] or "Empty stream from ffmpeg"
            raise HTTPException(status_code=502, detail=err_txt)

        if await request.is_disconnected():
            if cleanup_cb:
                cleanup_cb()
            _terminate_subproc(proc)
            release_slot()
            return StreamingResponse(iter(()), status_code=204)
    except BaseException:
        if cleanup_cb:
            cleanup_cb()
        if proc is not None:
            _terminate_subproc(proc)
        release_slot()
        raise

    async def stream_gen():
        try:
            yield first_chunk
            idle_ticks = 0
            while True:
                if await request.is_disconnected():
                    break
                try:
                    chunk = await asyncio.wait_for(proc.stdout.read(262144), timeout=3.0)
                except asyncio.TimeoutError:
                    idle_ticks += 1
                    if idle_ticks >= 12 or proc.returncode is not None:
                        break
                    continue
                idle_ticks = 0
                if not chunk:
                    break
                yield chunk
        finally:
            release_slot()
            if cleanup_cb:
                cleanup_cb()
            _terminate_subproc(proc)

    disp = "attachment" if attachment else "inline"
    return StreamingResponse(
        stream_gen(),
        status_code=200,
        media_type=media_type,
        headers={
            "Content-Disposition": f'{disp}; filename="{video_id}{ext}"',
            "Accept-Ranges": "none",
            "Cache-Control": "no-store",
        },
    )


async def _live_ffmpeg_stream_response(request: Request, video_id: str, plan: dict, local_port: int = LISTEN_PORT, attachment: bool = False):
    """Stream videos through ffmpeg fed by 1MB Range loopback proxies, falling back to direct ffmpeg."""
    now = time.time()
    for k in [k for k, (ts, _) in FEED_STREAMS.items() if now - ts > URL_CACHE_TTL]:
        FEED_STREAMS.pop(k, None)

    feed_ids = []
    feed_specs = []
    direct_specs = []
    for inp in plan["inputs"]:
        hdrs = "".join(f"{k}: {v}\r\n" for k, v in (inp.get("headers") or {}).items() if k.lower() != "range")
        d_spec = ["-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "3"]
        if inp.get("proxy") and str(inp["proxy"]).startswith(("http://", "https://")):
            d_spec.extend(["-http_proxy", inp["proxy"]])
        if hdrs:
            d_spec.extend(["-headers", hdrs])
        d_spec.extend(["-i", inp["url"]])
        direct_specs.append(d_spec)

        if "m3u8" in inp.get("protocol", ""):
            feed_specs.append(d_spec)
        else:
            fid = secrets.token_hex(12)
            FEED_STREAMS[fid] = (now, inp)
            feed_ids.append(fid)
            feed_specs.append(["-i", f"http://127.0.0.1:{local_port}/_feed/{fid}"])

    def _cleanup_feeds():
        for fid in feed_ids:
            FEED_STREAMS.pop(fid, None)

    is_webm = bool(plan.get("is_webm"))
    inps = plan.get("inputs") or []
    transcode_audio_aac = (not is_webm) and len(inps) > 1 and inps[-1].get("ext") == "webm"
    try:
        return await _spawn_ffmpeg_pipe(
            request,
            video_id,
            feed_specs,
            is_webm,
            cleanup_cb=_cleanup_feeds,
            attachment=attachment,
            transcode_audio_aac=transcode_audio_aac,
        )
    except HTTPException as exc:
        _cleanup_feeds()
        if exc.status_code == 503:
            raise
        log(f"⚠️ Loopback Range feed failed ({video_id}), retrying direct ffmpeg: {exc.detail[:120]}")
        return await _spawn_ffmpeg_pipe(
            request,
            video_id,
            direct_specs,
            is_webm,
            attachment=attachment,
            transcode_audio_aac=transcode_audio_aac,
        )


# =========================================================
# STREAM
# =========================================================

@app.api_route(
    "/stream/{video_id}",
    methods=["GET", "HEAD"],
)
async def stream(
    request: Request,
    video_id: str,
    type: str,
    token: Optional[str] = Query(None),
    dl: int = Query(0),
    X_Download_Token: Optional[str] = Header(None)
):

    # -----------------------------------------------------
    # QUERY + HEADER SUPPORT
    # -----------------------------------------------------

    token = (
        token
        or X_Download_Token
    )

    # -----------------------------------------------------
    # TOKEN VALIDATION
    # -----------------------------------------------------

    token_data = validate_token(
        token,
        video_id,
        type
    )
    fmt_id = token_data.get("format_id")

    # -----------------------------------------------------
    # MEDIA TYPE VALIDATION
    # -----------------------------------------------------

    if type not in (
        "audio",
        "video"
    ):

        raise HTTPException(
            status_code=400,
            detail="Invalid type"
        )

    # -----------------------------------------------------
    # DUPLICATE DOWNLOAD LOCK + PROXY TIMEOUT GUARD
    # -----------------------------------------------------

    path = _get_cached_media_path(video_id, type, fmt_id)
    if not path and _get_live_stream_plan(video_id, type, fmt_id):
        path = LIVE_STREAM_SENTINEL

    if not path:
        task = _ensure_download_task(video_id, type, fmt_id)
        try:
            path = await asyncio.wait_for(asyncio.shield(task), timeout=STREAM_WAIT_TIMEOUT)
        except asyncio.TimeoutError:
            raise HTTPException(
                status_code=503,
                detail="Download still in progress, retry shortly",
                headers={"Retry-After": "5"},
            )

    attachment = bool(dl)
    disp = "attachment" if attachment else "inline"

    if path == LIVE_STREAM_SENTINEL:
        plan = _get_live_stream_plan(video_id, type, fmt_id)
        if not plan:
            raise HTTPException(status_code=404, detail="Live stream plan expired")
        inputs = plan.get("inputs") or []
        if request.method == "HEAD":
            if len(inputs) == 1:
                ext = (inputs[0].get("ext") or ("m4a" if type == "audio" else "mp4")).lstrip(".")
                head_hdrs = {
                    "Accept-Ranges": "bytes",
                    "Content-Disposition": f'{disp}; filename="{video_id}.{ext}"',
                    "Cache-Control": "no-store",
                }
                if inputs[0].get("filesize"):
                    head_hdrs["Content-Length"] = str(inputs[0]["filesize"])
                return StreamingResponse(iter(()), status_code=200, media_type=_mime_for_ext(ext, type), headers=head_hdrs)
            is_webm = bool(plan.get("is_webm"))
            ext = "webm" if is_webm else "mp4"
            return StreamingResponse(
                iter(()),
                status_code=200,
                media_type="video/webm" if is_webm else "video/mp4",
                headers={
                    "Accept-Ranges": "none",
                    "Content-Disposition": f'{disp}; filename="{video_id}.{ext}"',
                    "Cache-Control": "no-store",
                },
            )
        if type == "audio":
            fmt_expr = _audio_format_expr(fmt_id)
        else:
            fmt_expr = _video_format_expr(fmt_id)
        local_port = int(os.getenv("PORT") or (request.scope.get("server") or (None, LISTEN_PORT))[1] or LISTEN_PORT)
        if len(inputs) == 1 and "m3u8" not in inputs[0].get("protocol", ""):
            try:
                return await _live_progressive_proxy_response(request, video_id, inputs[0], kind=type, attachment=attachment)
            except HTTPException as exc:
                if exc.status_code == 503:
                    raise
                RAM_CACHE["live_streams"].pop(f"{video_id}:{type}:{fmt_id or 'auto'}", None)
                RAM_CACHE["urls"].pop(video_id, None)
                log(f"⚠️ Proxy stream failed ({video_id}), refreshing URL once: {exc.detail[:120]}")
                refreshed = await _ensure_download_task(video_id, type, fmt_id)
                refreshed_plan = _get_live_stream_plan(video_id, type, fmt_id) if refreshed == LIVE_STREAM_SENTINEL else None
                refreshed_inputs = (refreshed_plan or {}).get("inputs") or []
                if len(refreshed_inputs) == 1 and "m3u8" not in refreshed_inputs[0].get("protocol", ""):
                    try:
                        return await _live_progressive_proxy_response(request, video_id, refreshed_inputs[0], kind=type, attachment=attachment)
                    except HTTPException as exc2:
                        if exc2.status_code == 503:
                            raise
                        log(f"⚠️ Refreshed proxy failed ({video_id}), using yt-dlp pipe: {exc2.detail[:120]}")
                return await _ytdlp_pipe_stream_response(
                    request,
                    video_id,
                    fmt_expr,
                    kind=type,
                    ext=inputs[0].get("ext") or ("m4a" if type == "audio" else "mp4"),
                    attachment=attachment,
                )
        # For explicit browser/quality file downloads (dl=1), materialize seekable MP4 when within disk budget
        # so clients receive an exact Content-Length instead of chunked 0 KB progress.
        if attachment and type == "video" and len(inputs) > 1:
            enforce_cache_limit()
            du_now = _disk_stats_raw()
            est_bytes = plan.get("est_bytes") or 0
            fits_budget = (
                (not est_bytes or est_bytes <= MAX_DISK_FILE_MB * 1024 * 1024)
                and (du_now["free"] == 0 or du_now["free"] > max(est_bytes * 1.4, 80 * 1024 * 1024))
            )
            if fits_budget:
                file_path = await _download_video_to_disk(video_id, fmt_id, fmt_expr)
                if file_path and os.path.isfile(file_path) and os.path.getsize(file_path) >= 4096:
                    return media_range_response(request, file_path, "video/mp4", f"{video_id}.mp4", attachment=True)
        try:
            return await _live_ffmpeg_stream_response(request, video_id, plan, local_port=local_port, attachment=attachment)
        except HTTPException as exc:
            if exc.status_code == 503:
                raise
            est_bytes = plan.get("est_bytes") or 0
            if ZERO_DISK or VIDEO_ZERO_DISK or (est_bytes and est_bytes > MAX_DISK_FILE_MB * 1024 * 1024):
                raise
            # Fallback to disk mux only when ZERO_DISK is explicitly disabled.
            RAM_CACHE["live_streams"].pop(f"{video_id}:{type}:{fmt_id or 'auto'}", None)
            file_path = await _download_video_to_disk(video_id, fmt_id, fmt_expr)
            if not file_path:
                raise HTTPException(status_code=404, detail="Download failed")
            return media_range_response(request, file_path, "video/mp4", f"{video_id}.mp4", attachment=attachment)

    if not path:
        task_key = f"{video_id}:{type}:{fmt_id or 'auto'}"
        err_msg = _get_failed_download(task_key) or "Download failed"
        raise HTTPException(
            status_code=404,
            detail=err_msg
        )

    # Inline disposition allows browser playback; byte ranges allow seeking.
    if type == "audio":
        ext = os.path.splitext(path)[1].lower()
        audio_mime = {
            ".m4a": "audio/mp4",
            ".mp4": "audio/mp4",
            ".webm": "audio/webm",
            ".opus": "audio/ogg",
            ".ogg": "audio/ogg",
            ".mp3": "audio/mpeg",
        }
        media_type = audio_mime.get(ext, "audio/mp4")
        filename = f"{video_id}{ext}"
    else:
        ext = os.path.splitext(path)[1].lower()
        media_type = "video/webm" if ext == ".webm" else "video/mp4"
        filename = f"{video_id}{ext or '.mp4'}"
    if request.method == "HEAD":
        fsize = os.path.getsize(path) if os.path.isfile(path) else 0
        return StreamingResponse(
            iter(()),
            status_code=200,
            media_type=media_type,
            headers={
                "Accept-Ranges": "bytes",
                "Content-Length": str(fsize),
                "Content-Disposition": f'{disp}; filename="{filename}"',
                "Cache-Control": "public, max-age=3600",
            },
        )
    return media_range_response(request, path, media_type, filename, attachment=attachment)


@app.get("/direct/{video_id}")
async def direct_google_urls(
    video_id: str,
    type: str = Query("video"),
    format_id: Optional[str] = Query(None),
):
    """Return signed Google CDN (googlevideo.com) stream URLs solved by yt-dlp without downloading bytes."""
    video_id = extract_video_id(video_id)
    if not video_id or not VIDEO_ID_RE.match(video_id):
        raise HTTPException(status_code=400, detail="Invalid YouTube video ID")
    if type not in ("audio", "video"):
        raise HTTPException(status_code=400, detail="type must be audio or video")
    fmt_id = validate_format_id(format_id)

    if type == "audio":
        fmt_expr = f"{fmt_id}/bestaudio[ext=m4a]/bestaudio" if fmt_id else "bestaudio[ext=m4a]/bestaudio"
    else:
        fmt_expr = (
            f"{fmt_id}+bestaudio[ext=m4a]/{fmt_id}+bestaudio/{fmt_id}/best"
            if fmt_id
            else "bestvideo[height<=720]+bestaudio/best[height<=720]"
        )

    ok, info, err = await run_ydl(
        f"https://youtu.be/{video_id}",
        download=False,
        extra_opts={"skip_download": True, "format": fmt_expr},
        timeout=INFO_TIMEOUT,
    )
    if not ok or not info:
        raise HTTPException(status_code=404, detail=err[:200] if err else "Extraction failed")

    _cache_extracted_urls(video_id, info)
    rf = info.get("requested_formats") or [info]
    streams = [
        {
            "format_id": str(f.get("format_id") or ""),
            "ext": f.get("ext"),
            "height": f.get("height"),
            "abr": f.get("abr"),
            "vcodec": f.get("vcodec"),
            "acodec": f.get("acodec"),
            "filesize": f.get("filesize") or f.get("filesize_approx"),
            "url": f.get("url"),
            "http_headers": dict(f.get("http_headers") or {}),
        }
        for f in rf
        if f.get("url")
    ]
    return {
        "success": True,
        "video_id": video_id,
        "type": type,
        "note": "googlevideo.com URLs are IP-bound to the server IP that extracted them; use /stream for browser playback.",
        "streams": streams,
    }


# =========================================================
# CACHE CLEAR
# =========================================================

@app.get(
    "/clear_cache"
)
async def clear_cache():

    global RAM_CACHE

    RAM_CACHE = {
        "audio": {},
        "video": {},
        "info": {},
        "details": {},
        "urls": {},
        "live_streams": {},
        "search": {},
    }
    FAILED_DOWNLOADS.clear()

    # -----------------------------------------------------
    # INFO CACHE
    # -----------------------------------------------------

    try:

        patterns = (
            glob.glob(f"{CACHE_DIR}/*_info.json")
            + glob.glob(f"{CACHE_DIR}/*_details.json")
            + glob.glob(f"{CACHE_DIR}/*.audio.*")
            + glob.glob(f"{CACHE_DIR}/*.mp4")
            + glob.glob(f"{CACHE_DIR}/*.mkv")
            + glob.glob(f"{CACHE_DIR}/*.webm")
            + glob.glob(f"{CACHE_DIR}/*_temp*")
        )
        for f in set(patterns):
            try:
                if os.path.isfile(f):
                    os.remove(f)
            except Exception as e:
                log(f"⚠️ Cache remove failed: {f}: {e}")

    except Exception:
        pass

    return JSONResponse({
        "status": "success",
        "message": "All cache cleared"
    })


# =========================================================
# ROOT
# =========================================================

@app.get("/pool/status")
async def pool_status():
    return _pool_status_payload()


@app.post("/pool/reload")
async def pool_reload():
    global _FAST_YDL
    with _POOL_LOCK:
        _reload_pool_unlocked(preserve_stats=True)
        _FAST_YDL = None
    return _pool_status_payload()


@app.post("/pool/reset")
async def pool_reset():
    global _FAST_YDL
    with _POOL_LOCK:
        for lst in (_POOL["cookies"], _POOL["proxies"]):
            for e in lst:
                if e["usable"]:
                    e["status"] = "standby"
                    e["consecutive_fails"] = 0
                    e["cooldown_until"] = 0.0
                    e["dead_at"] = 0.0
                    e["last_error"] = ""
        _POOL["last_rotation"] = None
        _select_pair_unlocked(0)
        _FAST_YDL = None
    return _pool_status_payload()


@app.post("/pool/rotate")
async def pool_rotate():
    global _FAST_YDL
    with _POOL_LOCK:
        next_idx = _POOL["pair_index"] + 1
        _select_pair_unlocked(next_idx)
        _FAST_YDL = None
    return _pool_status_payload()


@app.post("/pool/select")
async def pool_select(
    cookie_id: Optional[str] = Query(None),
    proxy_id: Optional[str] = Query(None),
):
    global _FAST_YDL
    with _POOL_LOCK:
        c_obj = next((c for c in _POOL["cookies"] if c["id"] == cookie_id), None) if cookie_id else None
        p_obj = next((p for p in _POOL["proxies"] if p["id"] == proxy_id), None) if proxy_id else None
        if cookie_id and not c_obj:
            raise HTTPException(status_code=404, detail="Cookie entry not found")
        if proxy_id and not p_obj:
            raise HTTPException(status_code=404, detail="Proxy entry not found")

        if p_obj and p_obj["usable"]:
            p_obj["status"] = "standby"
            p_obj["consecutive_fails"] = 0
            p_obj["cooldown_until"] = 0.0
            p_obj["dead_at"] = 0.0
            usable_p = [p for p in _POOL["proxies"] if p["usable"]]
            slot = usable_p.index(p_obj)
            if not c_obj:
                usable_c = [c for c in _POOL["cookies"] if c["usable"]]
                c_obj = usable_c[slot % len(usable_c)] if usable_c else None
        if c_obj and c_obj["usable"]:
            c_obj["status"] = "standby"
            c_obj["consecutive_fails"] = 0
            c_obj["cooldown_until"] = 0.0
            c_obj["dead_at"] = 0.0
            if not p_obj and not [p for p in _POOL["proxies"] if p["usable"]]:
                usable_c = [c for c in _POOL["cookies"] if c["usable"]]
                _POOL["pair_index"] = usable_c.index(c_obj)
        if c_obj is None:
            c_obj = next((c for c in _POOL["cookies"] if c["id"] == _POOL["active_cookie_id"]), None)
        if p_obj is None and [p for p in _POOL["proxies"] if p["usable"]]:
            p_obj = next((p for p in _POOL["proxies"] if p["id"] == _POOL["active_proxy_id"]), None)

        for c in _POOL["cookies"]:
            if c["usable"] and c["status"] == "active":
                c["status"] = "standby"
        for p in _POOL["proxies"]:
            if p["usable"] and p["status"] == "active":
                p["status"] = "standby"
        if c_obj and c_obj["usable"]:
            c_obj["status"] = "active"
        if p_obj and p_obj["usable"]:
            p_obj["status"] = "active"
        _sync_master_cookie_unlocked(c_obj if (c_obj and c_obj["usable"]) else None, p_obj if (p_obj and p_obj["usable"]) else None)
        _FAST_YDL = None
    return _pool_status_payload()


@app.get("/active")
async def active_browser_endpoint(request: Request):
    """JSON active/dead cookies & proxy report, or Active Browser UI when opened in browser."""
    if "text/html" in request.headers.get("accept", ""):
        return await ui_page()
    return _pool_status_payload()


@app.get("/health")
async def health():
    pstat = _pool_status_payload()
    return {
        "status": "ok",
        "service": "ANNIEMUSIC YouTube API",
        "cookies_loaded": MASTER_COOKIES is not None and os.path.isfile(MASTER_COOKIES),
        "engine": "yt-dlp-inproc",
        "concurrency": YTDLP_CONCURRENCY,
        "zero_disk": ZERO_DISK,
        "max_subproc_streams": MAX_SUBPROC_STREAMS,
        "max_ffmpeg_streams": MAX_FFMPEG_STREAMS,
        "max_ytdlp_pipe_streams": MAX_YTDLP_PIPE_STREAMS,
        "max_proxy_streams": MAX_PROXY_STREAMS,
        "active_slots": dict(ACTIVE_STREAM_SLOTS),
        "load": _get_load_state(),
        "storage": get_storage_stats(),
        "pool_summary": {
            "mode": pstat["mode"],
            "total_cookies": pstat["total_cookies"],
            "active_cookies": pstat["active_cookies"],
            "dead_cookies": pstat["dead_cookies"],
            "total_proxies": pstat["total_proxies"],
            "active_proxies": pstat["active_proxies"],
            "dead_proxies": pstat["dead_proxies"],
            "current": {
                "cookie": pstat["current"]["cookie"],
                "proxy": pstat["current"]["proxy"],
            },
        },
        "js_runtimes": JS_RUNTIMES,
        "trace": LAST_YDL_TRACE[-5:],
    }

@app.get("/ui", response_class=HTMLResponse)
async def ui_page():
    index_path = os.path.join(APP_DIR, "index.html")
    if os.path.isfile(index_path):
        with open(index_path, "r", encoding="utf-8") as f:
            return HTMLResponse(f.read())
    return HTMLResponse("<h1>ANNIEMUSIC YouTube API</h1><p>UI file not found.</p>")


@app.get("/")
async def root(request: Request):
    if "text/html" in request.headers.get("accept", ""):
        return await ui_page()

    return JSONResponse({
        "Status":
            "ANNIEMUSIC YouTube API Running on ✅"
    })
