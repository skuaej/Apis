from contextlib import contextmanager
from fastapi import FastAPI, HTTPException, Header, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
import asyncio
import os
import signal
import sys
import time
import shutil
import re
import glob
import secrets
import json
from typing import Dict, Optional

app = FastAPI()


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

# Keep concurrency at 1 by default so 512MB Render containers never OOM from concurrent deno/yt-dlp runs.
DOWNLOAD_WORKERS = asyncio.Semaphore(max(1, int(os.getenv("DOWNLOAD_WORKERS", "1"))))
YTDLP_CONCURRENCY = max(1, int(os.getenv("YTDLP_CONCURRENCY", os.getenv("DOWNLOAD_WORKERS", "1"))))
YTDLP_SEMAPHORE = asyncio.Semaphore(YTDLP_CONCURRENCY)
INFO_TIMEOUT = max(10, int(os.getenv("INFO_TIMEOUT", "35")))
DOWNLOAD_TIMEOUT = max(20, int(os.getenv("DOWNLOAD_TIMEOUT", "120")))
STREAM_WAIT_TIMEOUT = max(15, int(os.getenv("STREAM_WAIT_TIMEOUT", "85")))
MAX_CACHE_MB = max(50, int(os.getenv("MAX_CACHE_MB", "250")))
MAX_INFO_CACHE = 200
JS_RUNTIMES = os.getenv("YTDLP_JS_RUNTIMES", "deno")

ACTIVE_DOWNLOADS: Dict[str, asyncio.Lock] = {}
ACTIVE_INFO_LOCKS: Dict[str, asyncio.Lock] = {}
PREWARM_TASKS: Dict[str, asyncio.Task] = {}

RAM_CACHE = {
    "audio": {},
    "video": {},
    "info": {}
}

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


def resolve_cookies_file() -> Optional[str]:
    """Find the first readable, non-empty cookies file across Render and repo paths."""
    candidates = [
        os.getenv("COOKIES_FILE"),
        "/etc/secrets/cookies.txt",
        os.path.join(APP_DIR, "cookies.txt"),
        os.path.join(BASE_DIR, "cookies.txt"),
    ]
    for path in candidates:
        if path and os.path.isfile(path) and os.path.getsize(path) > 0:
            return path
    return None


MASTER_COOKIES: Optional[str] = None
_resolved_cookies = resolve_cookies_file()
if _resolved_cookies:
    try:
        _master_path = os.path.join(CACHE_DIR, "master_cookies.txt")
        if os.path.abspath(_resolved_cookies) != os.path.abspath(_master_path):
            shutil.copy2(_resolved_cookies, _master_path)
        MASTER_COOKIES = _master_path
        log(f"🍪 Cookies loaded from {_resolved_cookies}")
    except Exception as e:
        log(f"⚠️ Cookies could not be copied: {e}")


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


_YDL_SUBPROCESS_RUNNER = r"""
import json, sys, yt_dlp
payload = json.loads(sys.stdin.read())
with yt_dlp.YoutubeDL(payload["opts"]) as ydl:
    info = ydl.extract_info(payload["url"], download=payload["download"])
if not payload["download"]:
    slim = {
        "title": info.get("title", "Unknown"),
        "duration": info.get("duration", 0),
        "thumbnail": info.get("thumbnail", ""),
        "thumbnails": info.get("thumbnails", [])[-3:] if info.get("thumbnails") else [],
        "channel": info.get("channel", "Unknown"),
        "channel_id": info.get("channel_id", ""),
        "view_count": info.get("view_count", 0),
        "like_count": info.get("like_count", 0),
        "is_live": info.get("is_live", False),
        "upload_date": info.get("upload_date", ""),
        "description": (info.get("description") or "")[:500],
        "tags": (info.get("tags") or [])[:10],
    }
    sys.stdout.write(json.dumps(slim))
"""


def _build_ydl_opts(cookie_file: Optional[str], extra_opts: Optional[dict] = None, remote_ejs: bool = False) -> dict:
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
    if remote_ejs:
        opts["remote_components"] = ["ejs:github"]
    if extra_opts:
        opts.update(extra_opts)
    return opts


async def _kill_process_tree(process):
    """Terminate a timed-out yt-dlp subprocess and its children (deno/ffmpeg) immediately."""
    if process.returncode is not None:
        return
    try:
        if os.name == "posix":
            os.killpg(process.pid, signal.SIGKILL)
        else:
            process.kill()
    except ProcessLookupError:
        pass
    except Exception:
        try:
            process.kill()
        except Exception:
            pass
    try:
        await process.wait()
    except Exception:
        pass


async def _run_ydl_subprocess(url: str, opts: dict, download: bool, timeout: int):
    payload = json.dumps({"url": url, "opts": opts, "download": download}).encode("utf-8")
    spawn_kwargs = {"start_new_session": True} if os.name == "posix" else {}
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        _YDL_SUBPROCESS_RUNNER,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        **spawn_kwargs,
    )
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(payload), timeout=timeout)
    except asyncio.TimeoutError:
        await _kill_process_tree(proc)
        raise
    except asyncio.CancelledError:
        await _kill_process_tree(proc)
        raise

    if proc.returncode != 0:
        err_text = stderr.decode(errors="ignore").strip() or f"yt-dlp exited with code {proc.returncode}"
        raise RuntimeError(err_text)

    if download:
        return None
    raw_out = stdout.decode("utf-8", errors="ignore").strip()
    if not raw_out:
        raise RuntimeError("yt-dlp returned empty metadata")
    return json.loads(raw_out)


async def run_ydl(
    url: str,
    *,
    download: bool = False,
    extra_opts: Optional[dict] = None,
    timeout: int = INFO_TIMEOUT,
):
    """Run yt-dlp in an isolated short-lived subprocess under a strict concurrency cap."""
    last_error = ""
    async with YTDLP_SEMAPHORE:
        for remote_ejs in (False, True):
            with ytdlp_cookie_file() as cookie_file:
                opts = _build_ydl_opts(cookie_file, extra_opts=extra_opts, remote_ejs=remote_ejs)
                try:
                    info = await _run_ydl_subprocess(url, opts, download, timeout)
                    return True, info, ""
                except asyncio.TimeoutError:
                    return False, None, f"Timed out after {timeout}s"
                except Exception as exc:
                    last_error = str(exc)
                    if not remote_ejs:
                        log(f"⚠️ yt-dlp fast path failed, retrying with remote EJS: {last_error[:160]}")
    return False, None, last_error


def calc_speed(size_mb, seconds):

    if seconds < 0.01:
        return "instant"

    return (
        f"{size_mb / seconds:.2f} MB/s"
    )


def enforce_cache_limit(protect_path: Optional[str] = None):
    """Evict oldest cached media/info files when CACHE_DIR exceeds MAX_CACHE_MB."""
    max_bytes = MAX_CACHE_MB * 1024 * 1024
    target_bytes = int(max_bytes * 0.8)
    patterns = (
        glob.glob(f"{CACHE_DIR}/*.audio.*")
        + glob.glob(f"{CACHE_DIR}/*.mp4")
        + glob.glob(f"{CACHE_DIR}/*.mkv")
        + glob.glob(f"{CACHE_DIR}/*.webm")
        + glob.glob(f"{CACHE_DIR}/*_info.json")
    )
    entries = []
    total_bytes = 0
    protect_abs = os.path.abspath(protect_path) if protect_path else None
    now = time.time()

    for path in set(patterns):
        try:
            st = os.stat(path)
        except OSError:
            continue
        total_bytes += st.st_size
        if protect_abs and os.path.abspath(path) == protect_abs:
            continue
        # Never evict recently written/served files.
        if now - st.st_mtime < 120:
            continue
        entries.append((st.st_mtime, st.st_size, path))

    if total_bytes <= max_bytes:
        return

    entries.sort(key=lambda item: item[0])
    for _, size, path in entries:
        if total_bytes <= target_bytes:
            break
        try:
            os.remove(path)
            total_bytes -= size
            name = os.path.basename(path)
            vid = name.split(".")[0].replace("_info", "")
            RAM_CACHE["audio"].pop(vid, None)
            RAM_CACHE["video"].pop(vid, None)
            RAM_CACHE["info"].pop(vid, None)
        except Exception:
            pass


def _store_info_ram_cache(video_id: str, timestamp: float, data: dict):
    if len(RAM_CACHE["info"]) >= MAX_INFO_CACHE and video_id not in RAM_CACHE["info"]:
        oldest_key = min(RAM_CACHE["info"], key=lambda k: RAM_CACHE["info"][k][0])
        RAM_CACHE["info"].pop(oldest_key, None)
    RAM_CACHE["info"][video_id] = (timestamp, data)


def _get_cached_media_path(video_id: str, media_type: str) -> Optional[str]:
    if media_type == "audio":
        cached_path = RAM_CACHE["audio"].get(video_id)
        if cached_path and os.path.isfile(cached_path) and os.path.getsize(cached_path) > 0:
            return cached_path
        RAM_CACHE["audio"].pop(video_id, None)
        files = [
            p for p in glob.glob(f"{CACHE_DIR}/{video_id}.audio.*")
            if os.path.isfile(p) and os.path.getsize(p) > 0
        ]
        if files:
            path = max(files, key=os.path.getsize)
            RAM_CACHE["audio"][video_id] = path
            return path
        return None

    cached_path = RAM_CACHE["video"].get(video_id)
    if cached_path and os.path.isfile(cached_path) and os.path.getsize(cached_path) > 0:
        return cached_path
    RAM_CACHE["video"].pop(video_id, None)
    file_path = f"{CACHE_DIR}/{video_id}.mp4"
    if os.path.isfile(file_path) and os.path.getsize(file_path) > 0:
        RAM_CACHE["video"][video_id] = file_path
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

        duration_seconds = info_data.get("duration", 0)
        duration_str = format_duration(duration_seconds)
        thumbnail = info_data.get("thumbnail", "")
        if not thumbnail:
            thumbnails = info_data.get("thumbnails", [])
            if thumbnails:
                thumbnail = thumbnails[-1].get("url", "")
        if not thumbnail:
            thumbnail = f"https://img.youtube.com/vi/{video_id}/maxresdefault.jpg"

        result = {
            "success": True,
            "title": info_data.get("title", "Unknown"),
            "duration": duration_str,
            "duration_seconds": duration_seconds,
            "thumbnail": thumbnail,
            "video_id": video_id,
            "channel": info_data.get("channel", "Unknown"),
            "channel_id": info_data.get("channel_id", ""),
            "views": info_data.get("view_count", 0),
            "likes": info_data.get("like_count", 0),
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

        now = time.time()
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

async def download_audio(video_id: str):
    """Download audio using yt-dlp's native downloader."""
    if video_id in RAM_CACHE["audio"]:
        path = RAM_CACHE["audio"][video_id]
        if os.path.isfile(path) and os.path.getsize(path) > 0:
            return path
        RAM_CACHE["audio"].pop(video_id, None)

    cached_audio = [
        p for p in glob.glob(f"{CACHE_DIR}/{video_id}.audio.*")
        if os.path.isfile(p) and os.path.getsize(p) > 0
    ]
    if cached_audio:
        file_path = max(cached_audio, key=os.path.getsize)
        RAM_CACHE["audio"][video_id] = file_path
        size = os.path.getsize(file_path) / (1024 * 1024)
        log(f"⚡ Audio cache hit: {size:.2f}MB")
        return file_path

    async with DOWNLOAD_WORKERS:
        # Re-check cache after waiting for a worker slot.
        cached_audio = [
            p for p in glob.glob(f"{CACHE_DIR}/{video_id}.audio.*")
            if os.path.isfile(p) and os.path.getsize(p) > 0
        ]
        if cached_audio:
            file_path = max(cached_audio, key=os.path.getsize)
            RAM_CACHE["audio"][video_id] = file_path
            return file_path

        started = time.time()
        log(f"🎵 Audio download request: {video_id}")
        temp = f"{CACHE_DIR}/{video_id}_temp.%(ext)s"
        cleanup_temp_files(video_id)

        ok, _, err = await run_ydl(
            f"https://youtu.be/{video_id}",
            download=True,
            extra_opts={
                "format": "bestaudio[ext=m4a]/bestaudio",
                "outtmpl": temp,
                "nopart": True,
                "continuedl": False,
                "retries": 2,
                "fragment_retries": 2,
            },
            timeout=DOWNLOAD_TIMEOUT,
        )
        if not ok and err:
            log(f"yt-dlp audio error ({video_id}): {err[:200]}")
        files = [
            p for p in glob.glob(f"{CACHE_DIR}/{video_id}_temp.*")
            if os.path.isfile(p) and os.path.getsize(p) > 0
        ]

        if ok and files:
            source = max(files, key=os.path.getsize)
            ext = os.path.splitext(source)[1].lower() or ".m4a"
            file_path = f"{CACHE_DIR}/{video_id}.audio{ext}"
            try:
                if os.path.exists(file_path):
                    os.remove(file_path)
                shutil.move(source, file_path)
            except Exception as exc:
                log(f"❌ Audio move failed: {exc}")
                cleanup_temp_files(video_id)
                return None

            RAM_CACHE["audio"][video_id] = file_path
            enforce_cache_limit(file_path)
            size = os.path.getsize(file_path) / (1024 * 1024)
            elapsed = max(time.time() - started, 0.001)
            log(
                f"✅ Audio success: {size:.2f}MB | "
                f"{elapsed:.2f}s | {calc_speed(size, elapsed)}"
            )
            return file_path

        cleanup_temp_files(video_id)
        log(f"❌ Direct audio download failed: {video_id}")
        return None


# =========================================================
# VIDEO DOWNLOAD
# =========================================================

async def download_video(video_id: str):

    # -----------------------------------------------------
    # RAM CACHE
    # -----------------------------------------------------

    if video_id in RAM_CACHE["video"]:

        path = RAM_CACHE["video"][video_id]

        if os.path.isfile(path) and os.path.getsize(path) > 0:

            return path

        RAM_CACHE["video"].pop(
            video_id,
            None
        )

    start = time.time()

    log(
        f"🎬 Video download request: "
        f"{video_id}"
    )

    file_path = (
        f"{CACHE_DIR}/"
        f"{video_id}.mp4"
    )

    # -----------------------------------------------------
    # FILE CACHE
    # -----------------------------------------------------

    if os.path.isfile(file_path) and os.path.getsize(file_path) > 0:

        RAM_CACHE["video"][video_id] = (
            file_path
        )

        size = (
            os.path.getsize(
                file_path
            )
            / 1024
            / 1024
        )

        log(
            f"⚡ Video cache hit: "
            f"{size:.2f}MB"
        )

        return file_path

    async with DOWNLOAD_WORKERS:

        # Re-check cache after waiting for a worker slot.
        if os.path.isfile(file_path) and os.path.getsize(file_path) > 0:
            RAM_CACHE["video"][video_id] = file_path
            return file_path

        temp = (
            f"{CACHE_DIR}/"
            f"{video_id}_temp.%(ext)s"
        )

        cleanup_temp_files(
            video_id
        )

        # Direct Render download (in-process yt-dlp).
        ok, _, err = await run_ydl(
            f"https://youtu.be/{video_id}",
            download=True,
            extra_opts={
                "format": "bestvideo[height<=720]+bestaudio/best[height<=720]",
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
                return None

            RAM_CACHE["video"][video_id] = file_path
            enforce_cache_limit(file_path)
            size = os.path.getsize(file_path) / 1024 / 1024
            total = time.time() - start
            log(f"✅ Video success: {size:.2f}MB | {total:.2f}s | {calc_speed(size, total)}")
            return file_path

        cleanup_temp_files(video_id)
        log(f"❌ Direct video download failed: {video_id}")

    log(
        f"❌ Video failed: "
        f"{video_id}"
    )

    return None


async def _acquire_and_download(video_id: str, media_type: str):
    """Ensure only one download runs per (video_id, media_type) at a time."""
    if len(ACTIVE_DOWNLOADS) > 500:
        for k in [k for k, v in ACTIVE_DOWNLOADS.items() if not v.locked()]:
            ACTIVE_DOWNLOADS.pop(k, None)

    lock = ACTIVE_DOWNLOADS.setdefault(f"{video_id}:{media_type}", asyncio.Lock())
    async with lock:
        if media_type == "audio":
            return await download_audio(video_id)
        return await download_video(video_id)


async def _prewarm_download(video_id: str, media_type: str):
    try:
        return await _acquire_and_download(video_id, media_type)
    except Exception as exc:
        log(f"⚠️ Prewarm failed ({video_id}:{media_type}): {exc}")
        return None


def _ensure_download_task(video_id: str, media_type: str) -> asyncio.Task:
    task_key = f"{video_id}:{media_type}"
    existing = PREWARM_TASKS.get(task_key)
    if existing and not existing.done():
        return existing
    task = asyncio.create_task(_prewarm_download(video_id, media_type))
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
    type: str = "audio"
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
        "time": time.time()
    }

    # Start downloading immediately unless already cached or in flight.
    if not _get_cached_media_path(video_id, type):
        _ensure_download_task(video_id, type)

    return {
        "status": "success",
        "video_id": video_id,
        "type": type,
        "token": token
    }


@app.get("/status/{video_id}")
async def download_status(
    video_id: str,
    type: str = "audio",
):
    video_id = extract_video_id(video_id)
    if not video_id or not VIDEO_ID_RE.match(video_id):
        raise HTTPException(status_code=400, detail="Invalid YouTube video ID")
    if type not in ("audio", "video"):
        raise HTTPException(status_code=400, detail="Invalid type")

    cached = _get_cached_media_path(video_id, type)
    if cached:
        return {
            "status": "ready",
            "video_id": video_id,
            "type": type,
            "size_bytes": os.path.getsize(cached),
        }

    task = PREWARM_TASKS.get(f"{video_id}:{type}")
    lock = ACTIVE_DOWNLOADS.get(f"{video_id}:{type}")
    if (task and not task.done()) or (lock and lock.locked()):
        return {
            "status": "downloading",
            "video_id": video_id,
            "type": type,
        }

    return {
        "status": "idle",
        "video_id": video_id,
        "type": type,
    }


# =========================================================
# INLINE MEDIA RESPONSE WITH HTTP RANGE SUPPORT
# =========================================================

def media_range_response(request: Request, path: str, media_type: str, filename: str):
    file_size = os.path.getsize(path)
    if file_size <= 0:
        raise HTTPException(status_code=404, detail="Media file is empty")
    range_header = request.headers.get("range")
    start, end = 0, file_size - 1
    status_code = 200
    headers = {
        "Accept-Ranges": "bytes",
        "Content-Disposition": f'inline; filename="{filename}"',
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


# =========================================================
# STREAM
# =========================================================

@app.get(
    "/stream/{video_id}"
)
async def stream(
    request: Request,
    video_id: str,
    type: str,
    token: Optional[str] = Query(None),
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

    validate_token(
        token,
        video_id,
        type
    )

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

    path = _get_cached_media_path(video_id, type)
    if not path:
        task = _ensure_download_task(video_id, type)
        try:
            path = await asyncio.wait_for(asyncio.shield(task), timeout=STREAM_WAIT_TIMEOUT)
        except asyncio.TimeoutError:
            raise HTTPException(
                status_code=503,
                detail="Download still in progress, retry shortly",
                headers={"Retry-After": "5"},
            )

    if not path:

        raise HTTPException(
            status_code=404,
            detail="Download failed"
        )

    # Inline disposition allows browser playback; byte ranges allow seeking.
    if type == "audio":
        ext = os.path.splitext(path)[1].lower()
        media_type = "audio/mp4" if ext == ".m4a" else "audio/webm"
        filename = f"{video_id}{ext}"
    else:
        media_type = "video/mp4"
        filename = f"{video_id}.mp4"
    return media_range_response(request, path, media_type, filename)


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
        "info": {}
    }

    # -----------------------------------------------------
    # INFO CACHE
    # -----------------------------------------------------

    try:

        patterns = (
            glob.glob(f"{CACHE_DIR}/*_info.json")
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

@app.get("/health")
async def health():
    return {
        "status": "ok",
        "service": "ANNIEMUSIC YouTube API",
        "cookies_loaded": MASTER_COOKIES is not None and os.path.isfile(MASTER_COOKIES),
        "engine": "yt-dlp-subproc",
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
