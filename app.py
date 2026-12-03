import asyncio
import logging
import mimetypes
import os
import shutil
import tempfile
import uuid
from collections import OrderedDict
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
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

bot = None

# Pyrogram/Pyrofork streams Telegram files in chunks of up to 1 MiB.
TELEGRAM_CHUNK_SIZE = 1024 * 1024

# Session directory only (no media files downloaded to disk)
SESSION_DIR = Path(tempfile.gettempdir()) / "mawaflix_stream_session"
SESSION_DIR.mkdir(parents=True, exist_ok=True)

# Safeguards for large files (such as 4 GB videos) on constrained instances
MAX_MKV_PIPE_BYTES = int(1.5 * 1024 * 1024 * 1024)  # 1.5 GiB cap for live FFmpeg piping
MAX_CHUNK_CACHE_BYTES = 64 * 1024 * 1024            # 64 MiB bounded LRU cache for Telegram chunks

# Bounded LRU cache for 1 MiB Telegram chunks: (chat_id, message_id, chunk_idx) -> bytes
chunk_cache: OrderedDict[tuple[int, int, int], bytes] = OrderedDict()
chunk_cache_bytes = 0
chunk_cache_lock = asyncio.Lock()


# ==================== TELEGRAM CHUNK LRU CACHE ====================

async def _get_cached_chunk(key: tuple[int, int, int]) -> bytes | None:
    async with chunk_cache_lock:
        data = chunk_cache.get(key)
        if data is not None:
            chunk_cache.move_to_end(key)
        return data


async def _put_cached_chunk(key: tuple[int, int, int], data: bytes):
    global chunk_cache_bytes
    if not data or len(data) > MAX_CHUNK_CACHE_BYTES:
        return

    async with chunk_cache_lock:
        if key in chunk_cache:
            old = chunk_cache.pop(key)
            chunk_cache_bytes -= len(old)

        chunk_cache[key] = data
        chunk_cache_bytes += len(data)

        while chunk_cache_bytes > MAX_CHUNK_CACHE_BYTES and chunk_cache:
            _, evicted = chunk_cache.popitem(last=False)
            chunk_cache_bytes -= len(evicted)


# ==================== MIME HELPERS ====================

def resolve_mime_type(filename: str, telegram_mime: str | None = None, force_mp4: bool = False) -> str:
    if force_mp4:
        return "video/mp4"
    cleaned_mime = (telegram_mime or "").split(";")[0].strip().lower()
    if cleaned_mime and cleaned_mime != "application/octet-stream":
        return cleaned_mime
    if filename.lower().endswith(".mkv"):
        return "video/x-matroska"
    guessed, _ = mimetypes.guess_type(filename)
    return guessed or "application/octet-stream"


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


def pipe_headers(filename: str):
    safe_name = os.path.basename(filename).replace('"', "")
    return {
        "Accept-Ranges": "none",
        "Content-Disposition": f'inline; filename="{safe_name}"',
        "Cache-Control": "no-store",
    }


async def telegram_range_chunks(message, start: int, end: int):
    """Yield only the requested byte interval from Telegram without saving to disk."""
    first_chunk = start // TELEGRAM_CHUNK_SIZE
    last_chunk = end // TELEGRAM_CHUNK_SIZE

    chat_id = message.chat.id
    message_id = message.id

    sent = 0
    expected = end - start + 1
    missing_indices: list[int] = []

    for idx in range(first_chunk, last_chunk + 1):
        cached = await _get_cached_chunk((chat_id, message_id, idx))
        if cached is not None:
            chunk_start = idx * TELEGRAM_CHUNK_SIZE
            chunk_end = chunk_start + len(cached) - 1
            wanted_start = max(start, chunk_start)
            wanted_end = min(end, chunk_end)
            if wanted_start <= wanted_end:
                piece = cached[
                    wanted_start - chunk_start:
                    wanted_end - chunk_start + 1
                ]
                if piece:
                    sent += len(piece)
                    yield piece
            if sent >= expected:
                return
        else:
            missing_indices.append(idx)

    if missing_indices:
        run_start = missing_indices[0]
        prev_idx = missing_indices[0]
        runs: list[tuple[int, int]] = []

        for idx in missing_indices[1:]:
            if idx == prev_idx + 1:
                prev_idx = idx
            else:
                runs.append((run_start, prev_idx - run_start + 1))
                run_start = idx
                prev_idx = idx
        runs.append((run_start, prev_idx - run_start + 1))

        for offset, limit in runs:
            current_chunk = offset
            async for chunk in bot.stream_media(
                message,
                offset=offset,
                limit=limit
            ):
                if chunk:
                    await _put_cached_chunk((chat_id, message_id, current_chunk), chunk)

                chunk_start = current_chunk * TELEGRAM_CHUNK_SIZE
                chunk_end = chunk_start + len(chunk) - 1
                current_chunk += 1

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

                if sent >= expected:
                    break

            if sent >= expected:
                break

    if sent != expected:
        logger.warning(
            "Telegram stream ended early: sent=%s expected=%s",
            sent,
            expected
        )


async def ffmpeg_pipe_mkv_stream(message):
    """Stream Telegram MKV chunks through FFmpeg stdin->stdout as fragmented MP4 without saving to disk."""
    if not shutil.which("ffmpeg"):
        raise HTTPException(status_code=503, detail="FFmpeg is not installed on the server")

    # Fast remux pipe first (no video/audio re-encoding when already browser-compatible)
    command = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel", "error",
        "-i", "pipe:0",
        "-map", "0:v:0?",
        "-map", "0:a:0?",
        "-c", "copy",
        "-movflags", "frag_keyframe+empty_moov+faststart",
        "-f", "mp4",
        "pipe:1",
    ]

    process = await asyncio.create_subprocess_exec(
        *command,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    async def feed_telegram_chunks():
        try:
            async for chunk in bot.stream_media(message, offset=0):
                if not chunk or process.stdin is None:
                    continue
                if process.stdin.is_closing():
                    break
                process.stdin.write(chunk)
                await process.stdin.drain()
        except (BrokenPipeError, ConnectionResetError, asyncio.CancelledError):
            pass
        except Exception:
            logger.exception("Error feeding Telegram stream into FFmpeg pipe")
        finally:
            if process.stdin and not process.stdin.is_closing():
                try:
                    process.stdin.close()
                except Exception:
                    pass

    feeder_task = asyncio.create_task(feed_telegram_chunks())

    try:
        assert process.stdout is not None
        while True:
            data = await process.stdout.read(256 * 1024)
            if not data:
                break
            yield data
    finally:
        if not feeder_task.done():
            feeder_task.cancel()
            try:
                await feeder_task
            except asyncio.CancelledError:
                pass

        if process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
        await process.wait()


# ==================== MEDIA RESOLUTION HELPER ====================

async def resolve_media_context(unique_id: str):
    if not bot or not bot.is_connected:
        raise HTTPException(
            status_code=503,
            detail="Telegram bot is not connected"
        )

    message_id = await db.get_link(unique_id)
    if not message_id:
        raise HTTPException(status_code=404, detail="Video not found")

    message = await bot.get_messages(
        chat_id=Config.STORAGE_CHANNEL,
        message_ids=message_id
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
            detail="Telegram did not provide the file size"
        )

    original_name = os.path.basename(
        getattr(media, "file_name", None) or f"mawaflix_{unique_id}"
    )
    extension = Path(original_name).suffix.lower()
    raw_mime = getattr(media, "mime_type", None)
    is_mkv = extension == ".mkv" or "matroska" in (raw_mime or "").lower()
    can_pipe_mkv = bool(is_mkv and file_size <= MAX_MKV_PIPE_BYTES and shutil.which("ffmpeg"))

    return message, media, file_size, original_name, raw_mime, is_mkv, can_pipe_mkv


# ==================== FASTAPI LIFESPAN ====================

@asynccontextmanager
async def lifespan(app: FastAPI):
    global bot

    logger.info("Starting MAWAFLIX STREAM V3...")

    await db.connect()

    bot = Client(
        name="mawaflix_stream_v3",
        api_id=Config.API_ID,
        api_hash=Config.API_HASH,
        bot_token=Config.BOT_TOKEN,
        workdir=str(SESSION_DIR),
    )

    @bot.on_message(filters.private, group=-1)
    async def debug_handler(client, message):
        logger.info(
            "INCOMING MESSAGE: user=%s, text=%s, message_id=%s",
            message.from_user.id if message.from_user else "unknown",
            message.text or message.caption or "Media message",
            message.id
        )

    @bot.on_message(
        filters.command("start") & filters.private,
        group=0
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
        group=0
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
                message_id=message.id
            )

            await db.save_link(
                unique_id=unique_id,
                message_id=copied_message.id
            )

            link = f"{Config.BASE_URL.rstrip('/')}/show/{unique_id}"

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

        if db.client:
            db.client.close()

        bot = None
        logger.info("MAWAFLIX STREAM V3 Stopped")


# ==================== FASTAPI APPLICATION ====================

app = FastAPI(
    title="MAWAFLIX STREAM V3",
    description="Telegram to Web Streaming Platform",
    version="3.0.0",
    lifespan=lifespan
)


# ==================== HOME ====================

@app.api_route("/", methods=["GET", "HEAD"])
async def home():
    return {
        "project": "MAWAFLIX STREAM V3",
        "status": "running",
        "phase": 3
    }


# ==================== SHOW PAGE ====================

@app.get("/show/{unique_id}", response_class=HTMLResponse)
async def show_page(unique_id: str):
    _, _, file_size, original_name, raw_mime, is_mkv, can_pipe_mkv = await resolve_media_context(unique_id)

    effective_name = f"{Path(original_name).stem}.mp4" if can_pipe_mkv else original_name
    source_mime = resolve_mime_type(effective_name, raw_mime, force_mp4=can_pipe_mkv)
    size_gb = f"{file_size / (1024**3):.2f} GiB"

    note_text = "✓ Zero-disk direct range streaming enabled"
    if is_mkv and not can_pipe_mkv:
        note_text = (
            f"ℹ️ Large MKV ({size_gb}) streams directly without disk download; "
            "browsers may stall on raw MKV or non-browser audio/video codecs."
        )
    elif can_pipe_mkv:
        note_text = "✓ Zero-disk MKV pipe streaming enabled"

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
                <video id="video-player" controls playsinline preload="metadata" controlsList="nodownload">
                    <source src="/stream/{unique_id}" type="{source_mime}">
                    Your browser does not support HTML5 video.
                </video>
            </div>
            <div class="details">
                <h2>🎬 MAWAFLIX STREAM</h2>
                <p class="description">File: {original_name} ({size_gb}) — streamed directly from Telegram without saving to disk.</p>
                <p class="status" id="player-status">{note_text}</p>
            </div>
        </main>
        <footer>Powered by MAWAFLIX STREAM</footer>
        <script>
            const video = document.getElementById("video-player");
            const status = document.getElementById("player-status");
            video.addEventListener("waiting", () => {{
                status.textContent = "⏳ Buffering video...";
            }});
            video.addEventListener("playing", () => {{
                status.textContent = "▶️ Playing video";
            }});
            video.addEventListener("error", () => {{
                status.textContent = "❌ Playback failed. Check file codecs or open in a compatible media player.";
            }});
        </script>
    </body>
    </html>
    """

    return HTMLResponse(content=html)


# ==================== VIDEO STREAM WITHOUT DISK DOWNLOAD ====================

async def stream_response(unique_id: str, request: Request):
    message, _, file_size, original_name, raw_mime, _, can_pipe_mkv = await resolve_media_context(unique_id)

    # Zero-disk pipe mode for moderate MKV files (no file_size range header)
    if can_pipe_mkv:
        out_name = f"{Path(original_name).stem}.mp4"
        headers = pipe_headers(out_name)
        if request.method == "HEAD":
            return Response(status_code=200, media_type="video/mp4", headers=headers)
        logger.info("Piping MKV without disk download: %s (%s)", unique_id, original_name)
        return StreamingResponse(
            ffmpeg_pipe_mkv_stream(message),
            status_code=200,
            media_type="video/mp4",
            headers=headers,
        )

    stream_mime = resolve_mime_type(original_name, raw_mime, force_mp4=False)
    range_header = request.headers.get("range")

    try:
        selected_range = parse_range_header(range_header, file_size)
    except (ValueError, TypeError):
        return Response(
            status_code=416,
            headers={
                "Content-Range": f"bytes */{file_size}",
                "Accept-Ranges": "bytes"
            }
        )

    if selected_range is None:
        start, end = 0, file_size - 1
        status_code = 200
    else:
        start, end = selected_range
        status_code = 206

    headers = range_headers(start, end, file_size, original_name)

    if request.method == "HEAD":
        return Response(
            status_code=status_code,
            media_type=stream_mime,
            headers=headers
        )

    logger.info(
        "Streaming %s (%s) [zero-disk]: bytes %s-%s of %s (status %s)",
        unique_id, stream_mime, start, end, file_size, status_code
    )

    return StreamingResponse(
        telegram_range_chunks(message, start, end),
        status_code=status_code,
        media_type=stream_mime,
        headers=headers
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
        "disk_download": "disabled",
        "max_mkv_pipe_bytes": MAX_MKV_PIPE_BYTES,
        "chunk_cache_bytes": chunk_cache_bytes,
        "max_chunk_cache_bytes": MAX_CHUNK_CACHE_BYTES,
        "streaming": "HTTP Range enabled"
    }
