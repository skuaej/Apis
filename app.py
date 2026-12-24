from contextlib import contextmanager
from fastapi import FastAPI, HTTPException, Header, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse
import asyncio
import os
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
os.makedirs(CACHE_DIR, exist_ok=True)

# Keep this reasonable so Render/VPS containers do not OOM under load.
DOWNLOAD_WORKERS = asyncio.Semaphore(max(1, int(os.getenv("DOWNLOAD_WORKERS", "6"))))
INFO_TIMEOUT = max(10, int(os.getenv("INFO_TIMEOUT", "45")))
DOWNLOAD_TIMEOUT = max(20, int(os.getenv("DOWNLOAD_TIMEOUT", "120")))
JS_RUNTIMES = os.getenv("YTDLP_JS_RUNTIMES", "deno")

ACTIVE_DOWNLOADS: Dict[str, asyncio.Lock] = {}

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

YTDLP_COMMON = [
    "--force-ipv4",

    "--js-runtimes",
    JS_RUNTIMES,

    "--remote-components",
    "ejs:github",

    "--no-playlist",

    "--socket-timeout",
    "15",

    "--retries",
    "3",

    "--buffer-size",
    "1M",
]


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
def ytdlp_cookie_args():
    """Provide an isolated per-process cookies copy so concurrent yt-dlp runs cannot corrupt it."""
    if not MASTER_COOKIES or not os.path.isfile(MASTER_COOKIES):
        yield []
        return

    temp_cookie = os.path.join(CACHE_DIR, f"cookies_{secrets.token_hex(6)}.txt")
    try:
        shutil.copy2(MASTER_COOKIES, temp_cookie)
        yield ["--cookies", temp_cookie]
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


async def _kill_process(process):
    """Terminate a timed-out or cancelled subprocess cleanly."""
    if process.returncode is None:
        try:
            process.kill()
        except ProcessLookupError:
            pass
        await process.wait()


async def run_cmd_with_output(cmd, timeout: int = INFO_TIMEOUT):
    process = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        await _kill_process(process)
        return False, b"", f"Timed out after {timeout}s".encode()

    return (
        process.returncode == 0,
        stdout,
        stderr
    )


async def run_cmd(cmd, timeout: int = DOWNLOAD_TIMEOUT):
    process = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )

    try:
        _, stderr = await asyncio.wait_for(process.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        await _kill_process(process)
        log(f"⏱️ Command timed out after {timeout}s")
        return False

    if stderr:
        print(
            stderr.decode(errors="ignore"),
            flush=True
        )

    return process.returncode == 0


async def _read_audio_stderr(process, started):
    first_output = None
    first_progress = None
    saw_429 = False
    error_lines = []

    while True:
        raw = await process.stderr.readline()
        if not raw:
            break

        line = raw.decode(errors="ignore").strip()
        if not line:
            continue

        elapsed = time.perf_counter() - started

        if first_output is None:
            first_output = elapsed
            log(f"⏱️ Audio yt-dlp first output: {elapsed:.2f}s")

        if "429" in line or "Too Many Requests" in line:
            if not saw_429:
                log(f"⚠️ Audio YouTube 429 at {elapsed:.2f}s")
            saw_429 = True

        if first_progress is None and re.search(r"\d+(?:\.\d+)?% of", line):
            first_progress = elapsed
            log(f"⚡ Audio first download progress: {elapsed:.2f}s")

        if "ERROR:" in line or "WARNING:" in line:
            error_lines.append(line)
            if len(error_lines) > 12:
                error_lines.pop(0)

    return_code = await process.wait()
    return return_code, first_output, first_progress, saw_429, error_lines


async def run_audio_cmd(cmd, started, timeout: int = DOWNLOAD_TIMEOUT):
    """Run yt-dlp and measure extraction, first progress, and total time."""
    process = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )

    try:
        return_code, first_output, first_progress, saw_429, error_lines = await asyncio.wait_for(
            _read_audio_stderr(process, started),
            timeout=timeout,
        )
    except asyncio.TimeoutError:
        await _kill_process(process)
        log(f"⏱️ Audio yt-dlp timed out after {timeout}s")
        return False

    total = time.perf_counter() - started

    if first_output is None:
        log(f"⏱️ Audio yt-dlp produced no output | {total:.2f}s")

    if first_progress is None:
        log(f"⚠️ Audio progress never started | total {total:.2f}s")

    if error_lines:
        for line in error_lines:
            log(f"yt-dlp: {line}")

    log(
        f"📊 Audio stages: first_output={first_output if first_output is not None else -1:.2f}s | "
        f"first_progress={first_progress if first_progress is not None else -1:.2f}s | "
        f"process_total={total:.2f}s | 429={saw_429}"
    )

    return return_code == 0


def calc_speed(size_mb, seconds):

    if seconds < 0.01:
        return "instant"

    return (
        f"{size_mb / seconds:.2f} MB/s"
    )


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

    # -----------------------------------------------------
    # RAM CACHE
    # -----------------------------------------------------

    if video_id in RAM_CACHE["info"]:

        cached_time, cached_data = (
            RAM_CACHE["info"][video_id]
        )

        if time.time() - cached_time < 3600:

            log(
                f"⚡ Info from RAM cache: "
                f"{video_id}"
            )

            return cached_data

        RAM_CACHE["info"].pop(
            video_id,
            None
        )

    # -----------------------------------------------------
    # FILE CACHE
    # -----------------------------------------------------

    cache_file = (
        f"{CACHE_DIR}/"
        f"{video_id}_info.json"
    )

    if os.path.exists(cache_file):

        try:

            with open(
                cache_file,
                "r"
            ) as f:

                cached = json.load(f)

            timestamp = cached.get(
                "timestamp",
                0
            )

            if (
                time.time() - timestamp
                < 3600
            ):

                data = cached.get(
                    "data",
                    {}
                )

                RAM_CACHE["info"][video_id] = (
                    timestamp,
                    data
                )

                log(
                    f"⚡ Info from file cache: "
                    f"{video_id}"
                )

                return data

        except Exception as e:

            log(
                f"⚠️ Cache read error: {e}"
            )

    info_data = None
    last_error = ""

    # Direct metadata request (proxy removed).
    try:
        log(f"🌐 INFO DIRECT: {video_id}")
        with ytdlp_cookie_args() as cookie_args:
            cmd = [
                "yt-dlp", *YTDLP_COMMON, *cookie_args,
                "--dump-json", "--skip-download", "--no-warnings",
                f"https://youtu.be/{video_id}"
            ]
            success, stdout, stderr = await run_cmd_with_output(cmd)
        if success and stdout:
            info_data = json.loads(stdout.decode(errors="ignore"))
        else:
            last_error = stderr.decode(errors="ignore") if stderr else "Unknown error"
    except Exception as e:
        last_error = str(e)

    # -----------------------------------------------------
    # FAILED
    # -----------------------------------------------------

    if not info_data:

        log(
            f"❌ Info fetch failed: "
            f"{last_error[:300]}"
        )

        return {
            "success": False,
            "error": (
                "Video not found "
                "or unavailable"
            )
        }

    # -----------------------------------------------------
    # FORMAT INFO
    # -----------------------------------------------------

    duration_seconds = (
        info_data.get(
            "duration",
            0
        )
    )

    duration_str = format_duration(
        duration_seconds
    )

    thumbnail = info_data.get(
        "thumbnail",
        ""
    )

    if not thumbnail:

        thumbnails = info_data.get(
            "thumbnails",
            []
        )

        if thumbnails:

            thumbnail = thumbnails[-1].get(
                "url",
                ""
            )

    if not thumbnail:

        thumbnail = (
            "https://img.youtube.com/vi/"
            f"{video_id}/maxresdefault.jpg"
        )

    result = {

        "success": True,

        "title": info_data.get(
            "title",
            "Unknown"
        ),

        "duration": duration_str,

        "duration_seconds":
            duration_seconds,

        "thumbnail": thumbnail,

        "video_id": video_id,

        "channel": info_data.get(
            "channel",
            "Unknown"
        ),

        "channel_id": info_data.get(
            "channel_id",
            ""
        ),

        "views": info_data.get(
            "view_count",
            0
        ),

        "likes": info_data.get(
            "like_count",
            0
        ),

        "is_live": info_data.get(
            "is_live",
            False
        ),

        "upload_date": info_data.get(
            "upload_date",
            ""
        ),

        "description": (
            info_data.get(
                "description",
                ""
            )[:500]
            if info_data.get(
                "description"
            )
            else ""
        ),

        "tags": (
            info_data.get(
                "tags",
                []
            )[:10]
            if info_data.get(
                "tags"
            )
            else []
        )
    }

    # -----------------------------------------------------
    # RAM CACHE
    # -----------------------------------------------------

    now = time.time()

    RAM_CACHE["info"][video_id] = (
        now,
        result
    )

    # -----------------------------------------------------
    # FILE CACHE
    # -----------------------------------------------------

    try:

        with open(
            cache_file,
            "w"
        ) as f:

            json.dump(
                {
                    "timestamp": now,
                    "data": result
                },
                f
            )

    except Exception as e:

        log(
            f"⚠️ Cache write error: {e}"
        )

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

        with ytdlp_cookie_args() as cookie_args:
            cmd = [
                "yt-dlp", *YTDLP_COMMON, *cookie_args,
                "--no-part",
                "--no-continue",
                "--newline",
                "--progress",
                "--retries", "2",
                "--fragment-retries", "2",
                "-f", "bestaudio[ext=m4a]/bestaudio",
                "-o", temp,
                f"https://youtu.be/{video_id}",
            ]

            ok = await run_audio_cmd(cmd, time.perf_counter())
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

        # Direct Render download (proxy removed).
        with ytdlp_cookie_args() as cookie_args:
            cmd = [
                "yt-dlp", *YTDLP_COMMON, *cookie_args,
                "--no-part", "--no-continue",
                "--concurrent-fragments", "8",
                "--fragment-retries", "5",
                "-f", "bestvideo[height<=720]+bestaudio/best[height<=720]",
                "--merge-output-format", "mp4",
                "-o", temp,
                f"https://youtu.be/{video_id}",
            ]
            ok = await run_cmd(cmd)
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

    return {
        "status": "success",
        "video_id": video_id,
        "type": type,
        "token": token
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
        with open(path, "rb") as media_file:
            media_file.seek(start)
            remaining = content_length
            while remaining > 0:
                chunk = media_file.read(min(1024 * 1024, remaining))
                if not chunk:
                    break
                remaining -= len(chunk)
                yield chunk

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
    # DUPLICATE DOWNLOAD LOCK
    # -----------------------------------------------------

    if len(ACTIVE_DOWNLOADS) > 500:
        for k in [k for k, v in ACTIVE_DOWNLOADS.items() if not v.locked()]:
            ACTIVE_DOWNLOADS.pop(k, None)

    lock_key = (
        f"{video_id}:"
        f"{type}"
    )

    lock = ACTIVE_DOWNLOADS.setdefault(
        lock_key,
        asyncio.Lock()
    )

    async with lock:

        if type == "audio":

            path = await download_audio(
                video_id
            )

            media_type = (
                "audio/mp4"
            )

            filename = (
                f"{video_id}.m4a"
            )

        else:

            path = await download_video(
                video_id
            )

            media_type = (
                "video/mp4"
            )

            filename = (
                f"{video_id}.mp4"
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
    }

@app.get("/")
async def root():

    return JSONResponse({
        "Status":
            "ANNIEMUSIC YouTube API Running on ✅"
    })
