import asyncio
import logging
import mimetypes
import os
import shutil
import tempfile
import time
import uuid

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, Response, StreamingResponse
from pyrogram import Client, filters

from config import Config
from database import db


# ==================== LOGGING ====================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

logger = logging.getLogger(__name__)

bot = None

# Pyrogram/Pyrofork streams Telegram files in chunks of up to 1 MiB.
TELEGRAM_CHUNK_SIZE = 1024 * 1024

# MKV files need a browser-compatible MP4 container. Converted files are
# cached on disk so subsequent Range requests do not download and convert
# the same MKV again.
CACHE_DIR = Path(tempfile.gettempdir()) / "mawaflix_stream_cache"
CACHE_DIR.mkdir(parents=True, exist_ok=True)
MKV_CACHE_TTL = 6 * 60 * 60
MAX_MKV_SOURCE_BYTES = int(
    getattr(Config, "MAX_MKV_SOURCE_BYTES", 1500 * 1024 * 1024)
)
mkv_locks: dict[str, asyncio.Lock] = {}
mkv_cache: dict[str, tuple[Path, float]] = {}

EXTENSION_MIME_TYPES = {
    ".mp4": "video/mp4",
    ".m4v": "video/mp4",
    ".webm": "video/webm",
    ".mov": "video/quicktime",
    ".ogg": "video/ogg",
    ".mp3": "audio/mpeg",
    ".m4a": "audio/mp4",
    ".aac": "audio/aac",
    ".wav": "audio/wav",
}


# ==================== MEDIA & MIME HELPERS ====================

def detect_media_type(filename: str, fallback_mime: str | None = None) -> str:
    ext = Path(filename).suffix.lower()
    if ext in EXTENSION_MIME_TYPES:
        return EXTENSION_MIME_TYPES[ext]

    if fallback_mime and "/" in fallback_mime:
        return fallback_mime

    guessed, _ = mimetypes.guess_type(filename)
    return guessed or "application/octet-stream"


def format_duration(seconds: int | float | None) -> str:
    if seconds is None or seconds <= 0:
        return "Unknown"
    total = int(seconds)
    hours = total // 3600
    minutes = (total % 3600) // 60
    secs = total % 60
    if hours > 0:
        return f"{hours}:{minutes:02d}:{secs:02d}"
    return f"{minutes:02d}:{secs:02d}"


# ==================== HTTP RANGE HELPERS ====================

def parse_range_header(range_header: str, file_size: int):
    """Return (start, end) for a single HTTP byte range, or None."""
    if not range_header:
        return None

    if not range_header.startswith("bytes=") or "," in range_header:
        raise ValueError("Only one byte range is supported")

    value = range_header[6:].strip()

    if "-" not in value:
        raise ValueError("Invalid byte range")

    start_text, end_text = value.split("-", 1)

    if start_text == "":
        # Suffix range, e.g. bytes=-500
        suffix_length = int(end_text)
        if suffix_length <= 0:
            raise ValueError("Invalid suffix range")
        start = max(file_size - suffix_length, 0)
        end = file_size - 1
    else:
        start = int(start_text)
        end = int(end_text) if end_text else file_size - 1

    if start < 0 or start >= file_size or end < start:
        raise ValueError("Range not satisfiable")

    end = min(end, file_size - 1)
    return start, end


def range_headers(start: int, end: int, file_size: int, filename: str):
    safe_name = os.path.basename(filename).replace('"', "")
    return {
        "Accept-Ranges": "bytes",
        "Content-Length": str(end - start + 1),
        "Content-Range": f"bytes {start}-{end}/{file_size}",
        "Content-Disposition": f'inline; filename="{safe_name}"',
        "Cache-Control": "no-store",
    }


async def telegram_range_chunks(message, start: int, end: int):
    """Yield only the requested byte interval from Telegram."""
    first_chunk = start // TELEGRAM_CHUNK_SIZE
    last_chunk = end // TELEGRAM_CHUNK_SIZE
    chunk_count = last_chunk - first_chunk + 1

    sent = 0
    async for chunk in bot.stream_media(
        message,
        offset=first_chunk,
        limit=chunk_count,
    ):
        chunk_start = first_chunk * TELEGRAM_CHUNK_SIZE
        # Advance the absolute chunk position for every yielded block.
        first_chunk += 1
        chunk_end = chunk_start + len(chunk) - 1

        wanted_start = max(start, chunk_start)
        wanted_end = min(end, chunk_end)

        if wanted_start <= wanted_end:
            piece = chunk[
                wanted_start - chunk_start:
                wanted_end - chunk_start + 1
            ]
            if piece:
                sent += len(piece)
                yield piece

        if sent >= end - start + 1:
            break

    expected = end - start + 1
    if sent != expected:
        logger.warning(
            "Telegram stream ended early: sent=%s expected=%s",
            sent,
            expected,
        )


async def local_file_range_chunks(path: Path, start: int, end: int):
    """Yield a byte range from a prepared local MP4 file."""
    remaining = end - start + 1

    with path.open("rb") as file:
        file.seek(start)

        while remaining > 0:
            data = file.read(min(256 * 1024, remaining))
            if not data:
                break

            remaining -= len(data)
            yield data


# ==================== MKV PREPARATION ====================

async def cleanup_old_mkv_cache(purge_all: bool = False):
    now = time.time()
    CACHE_DIR.mkdir(parents=True, exist_ok=True)

    for unique_id, (cached_path, created_at) in list(mkv_cache.items()):
        if purge_all or (now - created_at > MKV_CACHE_TTL) or not cached_path.is_file():
            try:
                cached_path.unlink(missing_ok=True)
            except Exception:
                logger.exception("Unable to remove cache file: %s", cached_path)
            mkv_cache.pop(unique_id, None)

    # Also sweep orphaned files in CACHE_DIR (e.g., after restarts or crashes).
    for item in CACHE_DIR.iterdir():
        if not item.is_file():
            continue
        try:
            age = now - item.stat().st_mtime
            if purge_all or age > MKV_CACHE_TTL:
                item.unlink(missing_ok=True)
        except Exception:
            logger.exception("Unable to clean orphan cache file: %s", item)


async def _run_mkv_conversion(unique_id: str, message, original_name: str) -> Path:
    cached = mkv_cache.get(unique_id)
    if cached and cached[0].is_file():
        return cached[0]

    if not shutil.which("ffmpeg"):
        raise HTTPException(
            status_code=503,
            detail="FFmpeg is not installed on the server",
        )

    CACHE_DIR.mkdir(parents=True, exist_ok=True)

    work_dir = Path(tempfile.mkdtemp(prefix=f"mawaflix_{unique_id}_"))
    source_path = work_dir / Path(original_name).name
    output_path = CACHE_DIR / f"{unique_id}.mp4"
    temp_output_path = CACHE_DIR / f"{unique_id}.tmp.mp4"

    try:
        logger.info("Downloading MKV for conversion: %s", original_name)

        downloaded_path = await bot.download_media(
            message,
            file_name=str(source_path),
        )

        if not downloaded_path or not Path(downloaded_path).is_file():
            raise HTTPException(
                status_code=502,
                detail="Telegram could not download this MKV file",
            )

        downloaded_path = str(downloaded_path)
        temp_output_path.unlink(missing_ok=True)

        # First try a fast remux (no video re-encoding).
        remux_command = [
            "ffmpeg", "-y",
            "-i", downloaded_path,
            "-map", "0:v:0?",
            "-map", "0:a:0?",
            "-c", "copy",
            "-movflags", "+faststart",
            "-f", "mp4",
            str(temp_output_path),
        ]

        logger.info("Remuxing MKV to browser-compatible MP4")
        process = await asyncio.create_subprocess_exec(
            *remux_command,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )
        _, stderr = await process.communicate()

        if process.returncode != 0 or not temp_output_path.is_file():
            logger.warning(
                "Fast MKV remux failed; trying H.264/AAC conversion: %s",
                stderr.decode(errors="replace")[-1500:],
            )
            temp_output_path.unlink(missing_ok=True)

            transcode_command = [
                "ffmpeg", "-y",
                "-i", downloaded_path,
                "-map", "0:v:0?",
                "-map", "0:a:0?",
                "-c:v", "libx264",
                "-preset", "veryfast",
                "-crf", "23",
                "-c:a", "aac",
                "-b:a", "128k",
                "-movflags", "+faststart",
                "-f", "mp4",
                str(temp_output_path),
            ]

            process = await asyncio.create_subprocess_exec(
                *transcode_command,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
            )
            _, stderr = await process.communicate()

            if process.returncode != 0 or not temp_output_path.is_file():
                temp_output_path.unlink(missing_ok=True)
                logger.error(
                    "MKV conversion failed: %s",
                    stderr.decode(errors="replace")[-3000:],
                )
                raise HTTPException(
                    status_code=415,
                    detail=(
                        "This MKV could not be converted for browser playback. "
                        "Its video/audio codecs may not be supported."
                    ),
                )

        temp_output_path.replace(output_path)
        mkv_cache[unique_id] = (output_path, time.time())
        logger.info("MKV conversion ready: %s", output_path)
        return output_path

    finally:
        temp_output_path.unlink(missing_ok=True)
        shutil.rmtree(work_dir, ignore_errors=True)


async def prepare_mkv_mp4(unique_id: str, message, original_name: str, file_size: int) -> Path:
    """Download and remux an MKV once, then reuse the cached MP4."""
    await cleanup_old_mkv_cache()

    if file_size > MAX_MKV_SOURCE_BYTES:
        raise HTTPException(
            status_code=413,
            detail=(
                f"MKV file is too large ({file_size} bytes) to convert safely "
                f"on this server (limit: {MAX_MKV_SOURCE_BYTES} bytes)."
            ),
        )

    cached = mkv_cache.get(unique_id)
    if cached and cached[0].is_file():
        return cached[0]

    lock = mkv_locks.setdefault(unique_id, asyncio.Lock())

    try:
        async with lock:
            cached = mkv_cache.get(unique_id)
            if cached and cached[0].is_file():
                return cached[0]

            task = asyncio.create_task(
                _run_mkv_conversion(unique_id, message, original_name)
            )
            # Shield conversion from client request cancellations so in-flight
            # FFmpeg work isn't abruptly killed mid-stream.
            return await asyncio.shield(task)
    finally:
        current_lock = mkv_locks.get(unique_id)
        if current_lock and not current_lock.locked():
            mkv_locks.pop(unique_id, None)


# ==================== FASTAPI LIFESPAN ====================

@asynccontextmanager
async def lifespan(app: FastAPI):
    global bot

    logger.info("Starting MAWAFLIX STREAM V3...")
    await cleanup_old_mkv_cache()
    await db.connect()

    bot = Client(
        name="mawaflix_stream_v3",
        api_id=Config.API_ID,
        api_hash=Config.API_HASH,
        bot_token=Config.BOT_TOKEN,
    )

    @bot.on_message(filters.private, group=-1)
    async def debug_handler(client, message):
        logger.info(
            "INCOMING MESSAGE: user=%s, text=%s, message_id=%s",
            message.from_user.id if message.from_user else "unknown",
            message.text or message.caption or "Media message",
            message.id,
        )

    @bot.on_message(
        filters.command("start") & filters.private,
        group=0,
    )
    async def start_handler(client, message):
        await message.reply_text(
            "🔥 Welcome to MAWAFLIX STREAM!\n\n"
            "Forward a video, document or audio file "
            "to generate your permanent streaming link."
        )

    @bot.on_message(
        filters.private & (
            filters.video |
            filters.document |
            filters.audio
        ),
        group=0,
    )
    async def file_handler(client, message):
        status = await message.reply_text(
            "📥 Uploading your file to MAWAFLIX..."
        )

        try:
            if not Config.BASE_URL:
                await status.edit_text("❌ BASE_URL is missing.")
                return

            unique_id = uuid.uuid4().hex

            copied_message = await client.copy_message(
                chat_id=Config.STORAGE_CHANNEL,
                from_chat_id=message.chat.id,
                message_id=message.id,
            )

            await db.save_link(
                unique_id=unique_id,
                message_id=copied_message.id,
            )

            base_url = Config.BASE_URL.rstrip("/")
            link = f"{base_url}/show/{unique_id}"

            await status.edit_text(
                "✅ **Upload Successful!**\n\n"
                f"🔗 Your Link:\n{link}\n\n"
                "🔥 MAWAFLIX STREAM"
            )

            logger.info("File uploaded successfully: %s", unique_id)

        except Exception:
            logger.exception("File upload failed")
            await status.edit_text(
                "❌ Upload Failed!\n\n"
                "Please try again later."
            )

    await bot.start()
    logger.info("🔥 MAWAFLIX STREAM V3 Started Successfully")

    try:
        yield
    finally:
        logger.info("Stopping MAWAFLIX STREAM V3...")

        try:
            if bot and bot.is_connected:
                await bot.stop()
        except Exception:
            logger.exception("Telegram bot shutdown failed")

        try:
            if db.client:
                close_result = db.client.close()
                if asyncio.iscoroutine(close_result):
                    await close_result
        except Exception:
            logger.exception("Database shutdown failed")

        bot = None
        logger.info("MAWAFLIX STREAM V3 Stopped")


# ==================== FASTAPI APPLICATION ====================

app = FastAPI(
    title="MAWAFLIX STREAM V3",
    description="Telegram to Web Streaming Platform",
    version="3.0.0",
    lifespan=lifespan,
)


# ==================== HOME ====================

@app.get("/")
async def home():
    return {
        "project": "MAWAFLIX STREAM V3",
        "status": "running",
        "phase": 3,
    }


# ==================== SHOW PAGE ====================

@app.get("/show/{unique_id}", response_class=HTMLResponse)
async def show_page(unique_id: str):
    message_id = await db.get_link(unique_id)

    if not message_id:
        raise HTTPException(status_code=404, detail="Video not found")

    duration_text = "Loading..."
    if bot and bot.is_connected:
        try:
            message = await bot.get_messages(
                chat_id=Config.STORAGE_CHANNEL,
                message_ids=message_id,
            )
            media = (
                (message.video or message.document or message.audio)
                if message and not message.empty
                else None
            )
            raw_duration = getattr(media, "duration", None)
            if raw_duration:
                duration_text = format_duration(raw_duration)
        except Exception:
            logger.exception("Could not read media duration for %s", unique_id)

    html = f"""
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>MAWAFLIX STREAM</title>
        <style>
            * {{ margin: 0; padding: 0; box-sizing: border-box; }}
            body {{
                background: #08080d; color: white; font-family: Arial, sans-serif;
                min-height: 100vh;
            }}
            header {{
                height: 70px; padding: 0 6%; display: flex; align-items: center;
                border-bottom: 1px solid #24202f; background: #0d0b13;
            }}
            .logo {{ font-size: 25px; font-weight: 900; letter-spacing: 1px; }}
            .logo span {{ color: #a855f7; }}
            main {{ width: 90%; max-width: 1050px; margin: 40px auto; }}
            .player {{
                width: 100%; background: #000; border: 1px solid #292238;
                border-radius: 14px; overflow: hidden;
                box-shadow: 0 15px 60px rgba(0,0,0,.4);
            }}
            video {{
                display: block; width: 100%; max-height: 75vh;
                aspect-ratio: 16 / 9; background: black;
            }}
            .details {{
                margin-top: 25px; padding: 22px; background: #111019;
                border: 1px solid #292238; border-radius: 12px;
            }}
            .details h2 {{ font-size: 18px; margin-bottom: 10px; }}
            .description {{ color: #aaa5b5; font-size: 14px; line-height: 1.6; }}
            .status {{ color: #b77aff; font-size: 14px; margin-top: 10px; }}
            footer {{ text-align: center; color: #777180; font-size: 13px; padding: 35px 10px; }}
            @media(max-width: 600px) {{
                main {{ width: 96%; margin-top: 25px; }}
                .logo {{ font-size: 21px; }}
            }}
        </style>
    </head>
    <body>
        <header>
            <div class="logo">MAWA<span>FLIX</span></div>
        </header>
        <main>
            <div class="player">
                <video controls playsinline preload="metadata" controlsList="nodownload">
                    <source src="/stream/{unique_id}">
                    Your browser does not support HTML5 video.
                </video>
            </div>
            <div class="details">
                <h2>🎬 MAWAFLIX STREAM</h2>
                <p class="description">Your video is stored securely in Telegram.</p>
                <p class="status" id="duration-display">⏱ Duration: {duration_text}</p>
                <p class="status" id="player-status">✓ Video link verified</p>
            </div>
        </main>
        <footer>Powered by MAWAFLIX STREAM</footer>
        <script>
            const video = document.querySelector("video");
            const status = document.getElementById("player-status");
            const durationDisplay = document.getElementById("duration-display");

            function fmtTime(sec) {{
                if (!Number.isFinite(sec) || sec <= 0) return null;
                const total = Math.floor(sec);
                const h = Math.floor(total / 3600);
                const m = Math.floor((total % 3600) / 60);
                const s = total % 60;
                if (h > 0) {{
                    return `${{h}}:${{String(m).padStart(2, "0")}}:${{String(s).padStart(2, "0")}}`;
                }}
                return `${{String(m).padStart(2, "0")}}:${{String(s).padStart(2, "0")}}`;
            }}

            video.addEventListener("loadedmetadata", () => {{
                const formatted = fmtTime(video.duration);
                if (formatted) {{
                    durationDisplay.textContent = `⏱ Duration: ${{formatted}}`;
                }}
            }});
            video.addEventListener("waiting", () => {{
                status.textContent = "⏳ Buffering video...";
            }});
            video.addEventListener("playing", () => {{
                status.textContent = "▶ Playing video";
            }});
            video.addEventListener("error", () => {{
                status.textContent = "❌ Playback failed. Check the file format or server logs.";
            }});
        </script>
    </body>
    </html>
    """

    return HTMLResponse(content=html)


# ==================== VIDEO STREAM WITH HTTP RANGE ====================

async def stream_response(unique_id: str, request: Request):
    if not bot or not bot.is_connected:
        raise HTTPException(
            status_code=503,
            detail="Telegram bot is not connected",
        )

    message_id = await db.get_link(unique_id)
    if not message_id:
        raise HTTPException(status_code=404, detail="Video not found")

    message = await bot.get_messages(
        chat_id=Config.STORAGE_CHANNEL,
        message_ids=message_id,
    )

    if not message or message.empty:
        raise HTTPException(status_code=404, detail="Telegram file not found")

    media = message.video or message.document or message.audio
    if not media:
        raise HTTPException(status_code=415, detail="Unsupported Telegram media")

    file_size = getattr(media, "file_size", None)
    if not file_size:
        raise HTTPException(
            status_code=415,
            detail="Telegram did not provide the file size",
        )

    original_name = (
        getattr(media, "file_name", None)
        or f"mawaflix_{unique_id}"
    )
    original_name = os.path.basename(original_name)
    extension = Path(original_name).suffix.lower()
    mime_type = (getattr(media, "mime_type", None) or "").lower()

    is_mkv = extension == ".mkv" or "matroska" in mime_type

    # MKV is not reliably playable in common browsers. Prepare an MP4 once,
    # then serve its byte ranges from the cached converted file.
    if is_mkv:
        final_path = await prepare_mkv_mp4(
            unique_id, message, original_name, file_size
        )
        actual_size = final_path.stat().st_size
        download_name = f"{Path(original_name).stem}.mp4"
        content_type = "video/mp4"
        source_kind = "local"
    else:
        # Non-MKV files are streamed directly from Telegram in aligned chunks.
        actual_size = file_size
        download_name = original_name
        content_type = detect_media_type(original_name, mime_type)
        source_kind = "telegram"

    range_header = request.headers.get("range")

    try:
        selected_range = parse_range_header(range_header, actual_size)
    except (ValueError, TypeError):
        return Response(
            status_code=416,
            headers={
                "Content-Range": f"bytes */{actual_size}",
                "Accept-Ranges": "bytes",
            },
        )

    if selected_range is None:
        start, end = 0, actual_size - 1
        status_code = 200
    else:
        start, end = selected_range
        status_code = 206

    headers = range_headers(start, end, actual_size, download_name)

    if request.method == "HEAD":
        return Response(
            status_code=status_code,
            media_type=content_type,
            headers=headers,
        )

    if source_kind == "local":
        body = local_file_range_chunks(final_path, start, end)
    else:
        body = telegram_range_chunks(message, start, end)

    logger.info(
        "Streaming %s: bytes %s-%s of %s (status %s, type=%s)",
        unique_id,
        start,
        end,
        actual_size,
        status_code,
        content_type,
    )

    return StreamingResponse(
        body,
        status_code=status_code,
        media_type=content_type,
        headers=headers,
    )


@app.api_route("/stream/{unique_id}", methods=["GET", "HEAD"])
async def stream_video(unique_id: str, request: Request):
    return await stream_response(unique_id, request)


# ==================== HEALTH CHECK ====================

@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "database": "connected" if db.client else "disconnected",
        "bot": "connected" if bot and bot.is_connected else "disconnected",
        "ffmpeg": bool(shutil.which("ffmpeg")),
        "streaming": "HTTP Range enabled",
    }
