import asyncio
import logging
import mimetypes
import os
import shutil
import tempfile
import time
import uuid
from collections import OrderedDict
from contextlib import asynccontextmanager
from html import escape
from pathlib import Path
from urllib.parse import quote

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response, StreamingResponse
from pyrogram import Client, filters
from pyrogram.errors import FloodWait

from config import Config
from database import db


# ==================== LOGGING ====================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

bot = None
FFMPEG_BIN = shutil.which("ffmpeg")

# Pyrogram/Pyrofork streams Telegram files in chunks of up to 1 MiB.
TELEGRAM_CHUNK_SIZE = 1024 * 1024

# Fetch 8 MiB (8 chunks) per Telegram call so range requests hit RAM cache
READAHEAD_CHUNKS = 8

# Inspect up to 16 MiB of MKV header bytes in memory to detect audio/subtitle tracks
MKV_HEADER_INSPECT_BYTES = 16 * 1024 * 1024

# Session directory only (no media files downloaded to disk)
SESSION_DIR = Path(tempfile.gettempdir()) / "mawaflix_stream_session"
SESSION_DIR.mkdir(parents=True, exist_ok=True)

# Bounded LRU cache for 1 MiB Telegram chunks: (chat_id, message_id, chunk_idx) -> bytes
MAX_CHUNK_CACHE_BYTES = 64 * 1024 * 1024  # 64 MiB in-memory chunk cache
chunk_cache: OrderedDict[tuple[int, int, int], bytes] = OrderedDict()
chunk_cache_bytes = 0
chunk_cache_lock = asyncio.Lock()

# Cache parsed MKV track lists in memory: unique_id -> dict
mkv_tracks_cache: dict[str, dict] = {}

# Serialize bot.stream_media() calls so concurrent HTTP 206 range requests
# never collide on Pyrogram's shared DC4 media session.
telegram_stream_lock = asyncio.Lock()
active_prefetch_keys: set[tuple[int, int, int]] = set()

# Track temporary Telegram FloodWait cooldown (monotonic timestamp)
telegram_flood_until: float = 0.0
MAX_AUTO_FLOOD_WAIT_SECONDS = 180

LANG_NAMES = {
    "eng": "English",
    "en": "English",
    "hin": "Hindi",
    "hi": "Hindi",
    "tel": "Telugu",
    "te": "Telugu",
    "tam": "Tamil",
    "ta": "Tamil",
    "mal": "Malayalam",
    "ml": "Malayalam",
    "kan": "Kannada",
    "kn": "Kannada",
    "ben": "Bengali",
    "bn": "Bengali",
    "mar": "Marathi",
    "mr": "Marathi",
    "guj": "Gujarati",
    "gu": "Gujarati",
    "pan": "Punjabi",
    "pa": "Punjabi",
    "kor": "Korean",
    "ko": "Korean",
    "jpn": "Japanese",
    "ja": "Japanese",
    "spa": "Spanish",
    "es": "Spanish",
    "fre": "French",
    "fra": "French",
    "fr": "French",
    "ger": "German",
    "deu": "German",
    "de": "German",
    "und": "Undetermined",
}


def _cleanup_session_dir(directory: Path):
    """Remove leftover session/temp files before starting the client so disk never fills."""
    if not directory.exists():
        directory.mkdir(parents=True, exist_ok=True)
        return

    removed = 0
    for entry in directory.iterdir():
        try:
            if entry.is_file() or entry.is_symlink():
                entry.unlink(missing_ok=True)
                removed += 1
        except Exception:
            logger.warning("Could not remove stale session file: %s", entry)

    if removed:
        logger.info("Cleaned %s stale session/temp file(s) from %s", removed, directory)


# ==================== EBML / MKV TRACK PARSER (ZERO DISK) ====================

def _read_ebml_vint(buf: bytes, pos: int, mask_width: bool = False):
    """Read an EBML variable-length integer. Returns (value, next_pos) or (None, pos)."""
    if pos >= len(buf):
        return None, pos

    first = buf[pos]
    if first == 0:
        return None, pos + 1

    length = 1
    mask = 0x80
    while length <= 8 and not (first & mask):
        length += 1
        mask >>= 1

    if length > 8 or pos + length > len(buf):
        return None, len(buf)

    val = (first & (mask - 1)) if mask_width else first
    for i in range(1, length):
        val = (val << 8) | buf[pos + i]

    return val, pos + length


def _read_ebml_uint(data: bytes) -> int:
    val = 0
    for b in data:
        val = (val << 8) | b
    return val


def _format_lang_label(lang_code: str | None, track_name: str | None, track_num: int, fallback: str) -> str:
    code = (lang_code or "").strip().lower()
    lang_title = LANG_NAMES.get(code)
    clean_name = (track_name or "").strip()

    if lang_title and clean_name:
        return f"{lang_title} ({clean_name})"
    if lang_title:
        return lang_title
    if clean_name:
        return clean_name
    if code and code != "und":
        return code.upper()
    return f"{fallback} #{track_num}"


def _parse_track_entry(entry_bytes: bytes, fallback_index: int) -> dict | None:
    """Parse a single Matroska TrackEntry element."""
    pos = 0
    end = len(entry_bytes)

    track_num = fallback_index
    track_type = None
    codec_id = None
    language = None
    name = None

    while pos < end:
        elem_id, after_id = _read_ebml_vint(entry_bytes, pos, mask_width=False)
        if elem_id is None:
            break
        size, after_size = _read_ebml_vint(entry_bytes, after_id, mask_width=True)
        if size is None or size < 0 or after_size + size > end:
            break

        payload = entry_bytes[after_size:after_size + size]
        pos = after_size + size

        if elem_id == 0xD7:  # TrackNumber
            track_num = _read_ebml_uint(payload)
        elif elem_id == 0x83:  # TrackType (1=video, 2=audio, 17=subtitle)
            track_type = _read_ebml_uint(payload)
        elif elem_id == 0x86:  # CodecID
            codec_id = payload.decode("utf-8", errors="ignore").strip()
        elif elem_id == 0x22B59C:  # Language (3-letter ISO 639-2)
            language = payload.rstrip(b"\x00").decode("ascii", errors="ignore").strip()
        elif elem_id == 0x536E:  # Name
            name = payload.rstrip(b"\x00").decode("utf-8", errors="ignore").strip()

    if track_type not in (2, 17):
        return None

    kind = "audio" if track_type == 2 else "subtitle"
    label = _format_lang_label(
        lang_code=language,
        track_name=name,
        track_num=track_num,
        fallback="Audio" if kind == "audio" else "Subtitle"
    )

    return {
        "index": fallback_index,
        "track_number": track_num,
        "kind": kind,
        "language": language or "",
        "name": name or "",
        "codec": codec_id or "",
        "label": label,
    }


def _looks_like_track_entry(payload: bytes) -> bool:
    """Check if payload contains a TrackType element (0x83) with value 2 (audio) or 17 (subtitle)."""
    pos = 0
    end = len(payload)
    while pos < end:
        elem_id, after_id = _read_ebml_vint(payload, pos, mask_width=False)
        if elem_id is None:
            break
        size, after_size = _read_ebml_vint(payload, after_id, mask_width=True)
        if size is None or size < 0 or after_size + size > end:
            break
        val_bytes = payload[after_size:after_size + size]
        if elem_id == 0x83 and _read_ebml_uint(val_bytes) in (2, 17):
            return True
        pos = after_size + size
    return False


def parse_mkv_tracks_from_bytes(header_bytes: bytes) -> dict:
    """Scan MKV/EBML bytes for TrackEntry (0xAE) elements and extract audio/subtitle tracks."""
    if not header_bytes or len(header_bytes) < 16:
        return {"audio_tracks": [], "subtitle_tracks": []}

    audio_tracks = []
    subtitle_tracks = []
    seen_entry_offsets = set()

    pos = 0
    limit = len(header_bytes) - 2
    entry_idx = 0

    while pos < limit:
        if header_bytes[pos] == 0xAE:
            elem_id, after_id = _read_ebml_vint(header_bytes, pos, mask_width=False)
            if elem_id == 0xAE:
                size, after_size = _read_ebml_vint(header_bytes, after_id, mask_width=True)
                if size is not None and 4 <= size <= 1048576 and after_size + size <= len(header_bytes):
                    payload = header_bytes[after_size:after_size + size]
                    if _looks_like_track_entry(payload) and pos not in seen_entry_offsets:
                        seen_entry_offsets.add(pos)
                        parsed = _parse_track_entry(payload, entry_idx)
                        entry_idx += 1
                        if parsed:
                            if parsed["kind"] == "audio":
                                audio_tracks.append(parsed)
                            else:
                                subtitle_tracks.append(parsed)
                        pos = after_size + size
                        continue
        pos += 1

    return {
        "audio_tracks": audio_tracks,
        "subtitle_tracks": subtitle_tracks,
    }


# ==================== TELEGRAM CHUNK LRU CACHE & PREFETCH ====================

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


async def _fetch_chunk_window(message, start_chunk: int, count: int):
    """Fetch a window of 1 MiB chunks under telegram_stream_lock and store in RAM LRU cache."""
    global telegram_flood_until
    chat_id = message.chat.id
    message_id = message.id

    async with telegram_stream_lock:
        if await _get_cached_chunk((chat_id, message_id, start_chunk)) is not None:
            return

        now = time.monotonic()
        if now < telegram_flood_until:
            remaining = round(telegram_flood_until - now, 1)
            logger.warning("Skipping Telegram fetch during active FloodWait (%.1fs left)", remaining)
            return

        for attempt in range(2):
            current_chunk = start_chunk
            try:
                async for chunk in bot.stream_media(
                    message,
                    offset=start_chunk,
                    limit=count
                ):
                    if chunk:
                        await _put_cached_chunk((chat_id, message_id, current_chunk), chunk)
                    current_chunk += 1
                return
            except FloodWait as exc:
                wait_s = int(getattr(exc, "value", 0) or 0)
                telegram_flood_until = max(telegram_flood_until, time.monotonic() + wait_s)
                logger.warning(
                    "Telegram FloodWait (%ss) on chunk %s (attempt %s/2)",
                    wait_s, start_chunk, attempt + 1
                )
                if attempt == 0 and 0 < wait_s <= MAX_AUTO_FLOOD_WAIT_SECONDS:
                    await asyncio.sleep(wait_s + 1)
                else:
                    return


def _schedule_prefetch(message, next_chunk: int, total_chunks: int):
    """Warm the next read-ahead window in the background without blocking active playback."""
    if next_chunk >= total_chunks or telegram_stream_lock.locked():
        return

    if time.monotonic() < telegram_flood_until:
        return

    key = (message.chat.id, message.id, next_chunk)
    if key in active_prefetch_keys:
        return

    count = min(READAHEAD_CHUNKS, total_chunks - next_chunk)
    active_prefetch_keys.add(key)

    async def _runner():
        try:
            if await _get_cached_chunk(key) is None:
                await _fetch_chunk_window(message, next_chunk, count)
        except Exception:
            logger.debug("Background prefetch skipped for chunk %s", next_chunk)
        finally:
            active_prefetch_keys.discard(key)

    asyncio.create_task(_runner())


# ==================== MIME HELPERS ====================

def resolve_mime_type(filename: str, telegram_mime: str | None = None) -> str:
    cleaned_mime = (telegram_mime or "").split(";")[0].strip().lower()
    if cleaned_mime and cleaned_mime != "application/octet-stream":
        return cleaned_mime
    if filename.lower().endswith(".mkv"):
        return "video/x-matroska"
    guessed, _ = mimetypes.guess_type(filename)
    return guessed or "application/octet-stream"


# ==================== HTTP RANGE & STREAM HEADERS ====================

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


def build_stream_headers(
    unique_id: str,
    start: int,
    end: int,
    file_size: int,
    filename: str,
    is_partial: bool,
    force_download: bool = False,
    live_remux: bool = False,
    duration_seconds: float | None = None,
):
    safe_name = os.path.basename(filename).replace('"', "")
    if live_remux:
        base_stem = Path(safe_name).stem or f"mawaflix_{unique_id}"
        safe_name = f"{base_stem}.mp4"

    disposition = "attachment" if force_download else "inline"

    cache_control = (
        "private, no-store"
        if (force_download or live_remux)
        else "public, max-age=86400, s-maxage=604800, immutable"
    )

    headers = {
        "Content-Disposition": f'{disposition}; filename="{safe_name}"',
        "Cache-Control": cache_control,
        "ETag": f'"{unique_id}-{file_size}"',
        "X-Accel-Buffering": "no",
    }

    if duration_seconds and duration_seconds > 0:
        headers["X-Content-Duration"] = f"{duration_seconds:.3f}"

    if not live_remux:
        headers["Accept-Ranges"] = "bytes"
        headers["Content-Length"] = str(end - start + 1)
        if is_partial:
            headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"

    return headers


async def telegram_range_chunks(message, start: int, end: int, file_size: int):
    """Yield the requested byte interval using serialized read-ahead windows + background prefetch."""
    first_chunk = start // TELEGRAM_CHUNK_SIZE
    last_chunk = end // TELEGRAM_CHUNK_SIZE
    total_chunks = (file_size + TELEGRAM_CHUNK_SIZE - 1) // TELEGRAM_CHUNK_SIZE

    chat_id = message.chat.id
    message_id = message.id

    sent = 0
    expected = end - start + 1

    idx = first_chunk
    while idx <= last_chunk and sent < expected:
        cached = await _get_cached_chunk((chat_id, message_id, idx))
        if cached is None:
            fetch_count = min(READAHEAD_CHUNKS, total_chunks - idx)
            await _fetch_chunk_window(message, idx, fetch_count)
            cached = await _get_cached_chunk((chat_id, message_id, idx))
            _schedule_prefetch(message, idx + fetch_count, total_chunks)

        if cached is None:
            break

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

        idx += 1

    if sent != expected:
        logger.warning(
            "Telegram stream ended early: sent=%s expected=%s",
            sent,
            expected
        )


async def ffmpeg_audio_stream_chunks(message, file_size: int, audio_idx: int):
    """Pipe Telegram media into ffmpeg to select audio stream `0:a:<audio_idx>` from the beginning."""
    if not FFMPEG_BIN:
        raise RuntimeError("ffmpeg binary not found")

    cmd = [
        FFMPEG_BIN,
        "-loglevel", "error",
        "-fflags", "+genpts",
        "-i", "pipe:0",
        "-map", "0:v:0",
        "-map", f"0:a:{audio_idx}?",
        "-c:v", "copy",
        "-c:a", "aac",
        "-b:a", "128k",
        "-ac", "2",
        "-movflags", "frag_keyframe+empty_moov+default_base_moof",
        "-f", "mp4",
        "pipe:1",
    ]

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    async def _feed_stdin():
        try:
            async for piece in telegram_range_chunks(message, 0, file_size - 1, file_size):
                if proc.stdin is None or proc.stdin.is_closing():
                    break
                proc.stdin.write(piece)
                await proc.stdin.drain()
        except (BrokenPipeError, ConnectionResetError, asyncio.CancelledError):
            pass
        except Exception:
            logger.exception("Error feeding media stream into ffmpeg")
        finally:
            if proc.stdin and not proc.stdin.is_closing():
                try:
                    proc.stdin.close()
                except Exception:
                    pass

    feeder_task = asyncio.create_task(_feed_stdin())

    try:
        while proc.stdout is not None:
            out_chunk = await proc.stdout.read(256 * 1024)
            if not out_chunk:
                break
            yield out_chunk
    finally:
        if not feeder_task.done():
            feeder_task.cancel()
            try:
                await feeder_task
            except asyncio.CancelledError:
                pass

        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
        await proc.wait()


# ==================== MEDIA RESOLUTION & TRACK INSPECTION ====================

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
    raw_mime = getattr(media, "mime_type", None)
    is_mkv = Path(original_name).suffix.lower() == ".mkv" or "matroska" in (raw_mime or "").lower()
    duration_seconds = getattr(media, "duration", None)

    return message, media, file_size, original_name, raw_mime, is_mkv, duration_seconds


async def detect_media_tracks(unique_id: str, message, file_size: int, is_mkv: bool) -> dict:
    if unique_id in mkv_tracks_cache:
        return mkv_tracks_cache[unique_id]

    if not is_mkv:
        result = {
            "audio_tracks": [],
            "subtitle_tracks": [],
            "source": "container",
            "in_page_audio_switch": bool(FFMPEG_BIN),
        }
        mkv_tracks_cache[unique_id] = result
        return result

    inspect_end = min(file_size - 1, MKV_HEADER_INSPECT_BYTES - 1)
    buf = bytearray()
    async for piece in telegram_range_chunks(message, 0, inspect_end, file_size):
        buf.extend(piece)

    parsed = parse_mkv_tracks_from_bytes(bytes(buf))
    result = {
        "audio_tracks": parsed["audio_tracks"],
        "subtitle_tracks": parsed["subtitle_tracks"],
        "source": "mkv_header",
        "in_page_audio_switch": bool(FFMPEG_BIN),
    }
    if result["audio_tracks"] or result["subtitle_tracks"]:
        if len(mkv_tracks_cache) > 512:
            mkv_tracks_cache.pop(next(iter(mkv_tracks_cache)))
        mkv_tracks_cache[unique_id] = result
    return result


# ==================== FASTAPI LIFESPAN ====================

@asynccontextmanager
async def lifespan(app: FastAPI):
    global bot

    logger.info("Starting MAWAFLIX STREAM V3...")

    _cleanup_session_dir(SESSION_DIR)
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
        logger.debug(
            "INCOMING MESSAGE: user=%s, message_id=%s",
            message.from_user.id if message.from_user else "unknown",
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


# ==================== TRACKS ENDPOINT ====================

@app.get("/tracks/{unique_id}")
async def get_tracks(unique_id: str):
    message, _, file_size, _, _, is_mkv, _ = await resolve_media_context(unique_id)
    tracks = await detect_media_tracks(unique_id, message, file_size, is_mkv)
    return JSONResponse(content=tracks)


# ==================== SHOW PAGE ====================

@app.get("/show/{unique_id}", response_class=HTMLResponse)
async def show_page(unique_id: str, request: Request):
    _, _, file_size, original_name, raw_mime, is_mkv, duration_seconds = await resolve_media_context(unique_id)

    source_mime = resolve_mime_type(original_name, raw_mime)
    size_gb = f"{file_size / (1024**3):.2f} GiB"
    known_duration_val = float(duration_seconds) if isinstance(duration_seconds, (int, float)) and duration_seconds > 0 else 0.0

    base = (Config.BASE_URL or str(request.base_url)).rstrip("/")
    stream_url = f"{base}/stream/{unique_id}"
    download_url = f"{base}/stream/{unique_id}?download=1"

    host_and_path = stream_url.split("://", 1)[-1]
    vlc_url = f"vlc://{stream_url}"
    mx_intent_url = (
        f"intent://{host_and_path}#Intent;scheme=https;"
        "package=com.mxtech.videoplayer.ad;end"
    )

    mkv_banner = ""
    if is_mkv:
        mkv_banner = (
            '<p class="mkv-note">⚠️ MKV or non-browser codecs (HEVC/AC3/DTS) may not play '
            "in all web browsers. If time-skipping in VLC freezes the video frame while the timer moves, "
            "use <strong>Download File</strong> or try <strong>Open in MX Player</strong>.</p>"
        )

    html = f"""
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>TM MAWA FLIX - {escape(original_name)}</title>
        <style>
            :root {{
                --bg: #07070a;
                --surface: #111116;
                --surface-2: #181820;
                --border: #262632;
                --text: #f5f5f7;
                --muted: #9c9ca8;
                --gold: #eab308;
                --gold-bright: #facc15;
                --gold-ink: #09090b;
            }}
            * {{ margin: 0; padding: 0; box-sizing: border-box; }}
            body {{
                background: radial-gradient(circle at top, #17140b 0%, var(--bg) 42%);
                color: var(--text);
                font-family: system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
                min-height: 100vh;
            }}
            .topbar {{
                position: sticky;
                top: 0;
                z-index: 10;
                height: 64px;
                padding: 0 20px;
                display: flex;
                align-items: center;
                justify-content: space-between;
                background: rgba(7, 7, 10, 0.88);
                backdrop-filter: blur(10px);
                border-bottom: 1px solid var(--border);
            }}
            .brand {{
                font-size: 20px;
                font-weight: 900;
                letter-spacing: 0.06em;
                color: var(--text);
            }}
            .brand span {{ color: var(--gold-bright); }}
            .badge {{
                font-size: 11px;
                font-weight: 700;
                letter-spacing: 0.05em;
                color: var(--gold-bright);
                background: rgba(234, 179, 8, 0.12);
                border: 1px solid rgba(234, 179, 8, 0.35);
                padding: 5px 10px;
                border-radius: 999px;
            }}
            .container {{
                width: 100%;
                max-width: 1120px;
                margin: 0 auto;
                padding: 16px;
            }}
            .player-wrap {{
                background: #000;
                border: 1px solid var(--border);
                border-radius: 14px;
                overflow: hidden;
                box-shadow: 0 20px 50px rgba(0, 0, 0, 0.65);
            }}
            video {{
                display: block;
                width: 100%;
                aspect-ratio: 16 / 9;
                max-height: 74vh;
                background: #000;
                object-fit: contain;
                transition: aspect-ratio 0.15s ease, object-fit 0.15s ease;
            }}
            video.ratio-fill {{
                aspect-ratio: 16 / 9;
                object-fit: cover;
            }}
            video.ratio-21-9 {{
                aspect-ratio: 21 / 9;
                object-fit: cover;
            }}
            video.ratio-4-3 {{
                aspect-ratio: 4 / 3;
                object-fit: contain;
            }}
            .meta-card {{
                margin-top: 16px;
                padding: 18px;
                background: var(--surface);
                border: 1px solid var(--border);
                border-radius: 14px;
            }}
            .meta-top {{
                display: flex;
                flex-wrap: wrap;
                align-items: center;
                gap: 8px;
                margin-bottom: 10px;
            }}
            .pill {{
                font-size: 12px;
                font-weight: 700;
                padding: 4px 10px;
                border-radius: 6px;
                background: var(--surface-2);
                color: var(--gold-bright);
                border: 1px solid var(--border);
            }}
            .filename {{
                font-size: 16px;
                font-weight: 700;
                line-height: 1.4;
                word-break: break-word;
            }}
            .subtext {{
                margin-top: 6px;
                font-size: 13px;
                color: var(--muted);
                line-height: 1.5;
            }}
            .mkv-note {{
                margin-top: 12px;
                padding: 10px 12px;
                border-radius: 10px;
                font-size: 13px;
                line-height: 1.5;
                color: var(--gold-bright);
                background: rgba(234, 179, 8, 0.09);
                border: 1px solid rgba(234, 179, 8, 0.28);
            }}
            .controls-grid {{
                display: grid;
                grid-template-columns: 1fr;
                gap: 10px;
                margin-top: 14px;
                padding-top: 14px;
                border-top: 1px solid var(--border);
            }}
            .control-box {{
                display: flex;
                flex-direction: column;
                gap: 6px;
                background: var(--surface-2);
                border: 1px solid var(--border);
                border-radius: 10px;
                padding: 10px 12px;
            }}
            .control-label {{
                font-size: 11px;
                font-weight: 700;
                text-transform: uppercase;
                letter-spacing: 0.05em;
                color: var(--muted);
            }}
            select.ctrl-select {{
                width: 100%;
                padding: 8px 10px;
                border-radius: 8px;
                border: 1px solid var(--border);
                background: var(--bg);
                color: var(--text);
                font-size: 13px;
                font-weight: 600;
                outline: none;
            }}
            select.ctrl-select:focus {{ border-color: var(--gold); }}
            .actions {{
                display: grid;
                grid-template-columns: 1fr;
                gap: 10px;
                margin-top: 16px;
            }}
            .btn {{
                display: flex;
                align-items: center;
                justify-content: center;
                gap: 8px;
                padding: 12px 16px;
                border-radius: 10px;
                font-size: 14px;
                font-weight: 700;
                text-decoration: none;
                cursor: pointer;
                border: 1px solid var(--border);
                background: var(--surface-2);
                color: var(--text);
                transition: transform 0.12s ease, border-color 0.15s ease, background 0.15s ease;
            }}
            .btn:hover {{ border-color: var(--gold); }}
            .btn.primary {{
                background: var(--gold);
                color: var(--gold-ink);
                border-color: var(--gold-bright);
            }}
            .btn.primary:hover {{ background: var(--gold-bright); }}
            .status-bar {{
                margin-top: 14px;
                font-size: 13px;
                font-weight: 600;
                color: var(--gold-bright);
            }}
            footer {{
                text-align: center;
                color: var(--muted);
                font-size: 12px;
                padding: 28px 16px 36px;
            }}
            @media (min-width: 640px) {{
                .container {{ padding: 24px 20px; }}
                .controls-grid {{ grid-template-columns: repeat(3, 1fr); }}
                .actions {{ grid-template-columns: repeat(4, 1fr); }}
            }}
        </style>
    </head>
    <body>
        <header class="topbar">
            <div class="brand">TM MAWA <span>FLIX</span></div>
            <span class="badge">ZERO-DISK STREAM</span>
        </header>
        <main class="container">
            <section class="player-wrap">
                <video id="video-player" controls playsinline preload="metadata">
                    <source src="/stream/{quote(unique_id)}" type="{escape(source_mime)}">
                    Your browser does not support HTML5 video.
                </video>
            </section>
            <section class="meta-card">
                <div class="meta-top">
                    <span class="pill">{size_gb}</span>
                    <span class="pill">{escape(source_mime)}</span>
                    <span class="pill" id="duration-pill">{f"{int(known_duration_val // 60)}m {int(known_duration_val % 60)}s" if known_duration_val > 0 else "Duration: Auto"}</span>
                </div>
                <h1 class="filename">{escape(original_name)}</h1>
                <p class="subtext">Direct zero-disk stream from Telegram. Switch audio language directly in the player or open in VLC / MX Player.</p>
                {mkv_banner}

                <div class="controls-grid">
                    <div class="control-box">
                        <label class="control-label" for="aspect-select">Aspect Ratio</label>
                        <select id="aspect-select" class="ctrl-select">
                            <option value="default" selected>Default (16:9 Fit)</option>
                            <option value="fill">Fill Frame (Crop)</option>
                            <option value="21-9">Ultrawide (21:9)</option>
                            <option value="4-3">Classic (4:3)</option>
                        </select>
                    </div>

                    <div class="control-box">
                        <label class="control-label" for="audio-select">Audio Language</label>
                        <select id="audio-select" class="ctrl-select">
                            <option value="">Detecting audio tracks...</option>
                        </select>
                    </div>

                    <div class="control-box">
                        <label class="control-label" for="subtitle-select">Subtitles</label>
                        <select id="subtitle-select" class="ctrl-select">
                            <option value="off">Off</option>
                        </select>
                    </div>
                </div>

                <div class="actions">
                    <a class="btn primary" id="download-btn" href="{escape(download_url)}">Download File</a>
                    <a class="btn" id="vlc-btn" href="{escape(vlc_url)}">Open in VLC</a>
                    <a class="btn" id="mx-btn" href="{escape(mx_intent_url)}">Open in MX Player</a>
                    <button type="button" class="btn" id="copy-link-btn">Copy Watch Link</button>
                </div>
                <p class="status-bar" id="player-status">Ready for playback</p>
            </section>
        </main>
        <footer>TM MAWA FLIX STREAM</footer>
        <script>
            const uniqueId = {quote(unique_id)!r};
            const baseStreamUrl = "/stream/" + encodeURIComponent(uniqueId);
            const sourceMime = {source_mime!r};
            const video = document.getElementById("video-player");
            const status = document.getElementById("player-status");
            const durationPill = document.getElementById("duration-pill");
            const copyBtn = document.getElementById("copy-link-btn");
            const vlcBtn = document.getElementById("vlc-btn");
            const mxBtn = document.getElementById("mx-btn");
            const aspectSelect = document.getElementById("aspect-select");
            const audioSelect = document.getElementById("audio-select");
            const subtitleSelect = document.getElementById("subtitle-select");

            let knownDuration = {known_duration_val!r};
            let detectedAudioTracks = [];
            let detectedSubtitleTracks = [];
            let inPageAudioSwitch = false;

            function formatDuration(sec) {{
                if (!Number.isFinite(sec) || sec <= 0) return "";
                const total = Math.floor(sec);
                const hrs = Math.floor(total / 3600);
                const mins = Math.floor((total % 3600) / 60);
                const rem = total % 60;
                if (hrs > 0) return `${{hrs}}h ${{mins}}m ${{rem}}s`;
                return `${{mins}}m ${{rem}}s`;
            }}

            function updateDurationDisplay() {{
                if (Number.isFinite(video.duration) && video.duration > 0) {{
                    knownDuration = video.duration;
                }}
                const formatted = formatDuration(knownDuration);
                if (formatted && durationPill) {{
                    durationPill.textContent = formatted;
                }}
            }}

            function setExternalPlayerHighlight(active) {{
                if (vlcBtn) vlcBtn.classList.toggle("primary", active);
                if (mxBtn) mxBtn.classList.toggle("primary", active);
            }}

            function startFromBeginning(url, mime, shouldPlay = true) {{
                const sourceEl = video.querySelector("source");
                if (sourceEl) {{
                    sourceEl.src = url;
                    if (mime) sourceEl.type = mime;
                }}
                video.src = url;
                video.load();

                video.addEventListener("loadedmetadata", function onMeta() {{
                    video.removeEventListener("loadedmetadata", onMeta);
                    try {{ video.currentTime = 0; }} catch (_) {{}}
                    updateDurationDisplay();
                }});

                if (shouldPlay) {{
                    video.addEventListener("canplay", function onCanPlay() {{
                        video.removeEventListener("canplay", onCanPlay);
                        video.play().catch(() => {{}});
                    }});
                }}
            }}

            aspectSelect.addEventListener("change", () => {{
                video.classList.remove("ratio-fill", "ratio-21-9", "ratio-4-3");
                if (aspectSelect.value !== "default") {{
                    video.classList.add(`ratio-${{aspectSelect.value}}`);
                }}
                status.textContent = `Aspect ratio: ${{aspectSelect.options[aspectSelect.selectedIndex].text}}`;
            }});

            function renderAudioOptions() {{
                if (video.audioTracks && video.audioTracks.length > 0) {{
                    audioSelect.innerHTML = "";
                    for (let i = 0; i < video.audioTracks.length; i++) {{
                        const tr = video.audioTracks[i];
                        const opt = document.createElement("option");
                        opt.value = String(i);
                        opt.dataset.native = "1";
                        opt.textContent = tr.label || tr.language || `Audio Track ${{i + 1}}`;
                        if (tr.enabled) opt.selected = true;
                        audioSelect.appendChild(opt);
                    }}
                    return;
                }}

                if (detectedAudioTracks.length > 0) {{
                    audioSelect.innerHTML = "";
                    detectedAudioTracks.forEach((tr, idx) => {{
                        const opt = document.createElement("option");
                        opt.value = String(idx);
                        opt.dataset.native = "0";
                        opt.textContent = tr.label + (idx === 0 ? " (Default)" : "");
                        if (idx === 0) opt.selected = true;
                        audioSelect.appendChild(opt);
                    }});
                }} else {{
                    audioSelect.innerHTML = '<option value="">Default Track</option>';
                }}
            }}

            function renderSubtitleOptions() {{
                subtitleSelect.innerHTML = '<option value="off">Off</option>';
                if (video.textTracks && video.textTracks.length > 0) {{
                    for (let i = 0; i < video.textTracks.length; i++) {{
                        const tr = video.textTracks[i];
                        if (tr.kind === "subtitles" || tr.kind === "captions") {{
                            const opt = document.createElement("option");
                            opt.value = String(i);
                            opt.textContent = tr.label || tr.language || `Subtitle ${{i + 1}}`;
                            if (tr.mode === "showing") opt.selected = true;
                            subtitleSelect.appendChild(opt);
                        }}
                    }}
                }} else if (detectedSubtitleTracks.length > 0) {{
                    detectedSubtitleTracks.forEach((tr, idx) => {{
                        const opt = document.createElement("option");
                        opt.value = `mkv-${{idx}}`;
                        opt.textContent = `${{tr.label}} (MKV)`;
                        subtitleSelect.appendChild(opt);
                    }});
                }}
            }}

            async function loadDetectedTracks() {{
                try {{
                    const res = await fetch(`/tracks/${{encodeURIComponent(uniqueId)}}`);
                    if (!res.ok) return;
                    const data = await res.json();
                    detectedAudioTracks = Array.isArray(data.audio_tracks) ? data.audio_tracks : [];
                    detectedSubtitleTracks = Array.isArray(data.subtitle_tracks) ? data.subtitle_tracks : [];
                    inPageAudioSwitch = Boolean(data.in_page_audio_switch);
                    renderAudioOptions();
                    renderSubtitleOptions();
                }} catch (_) {{
                    renderAudioOptions();
                }}
            }}

            audioSelect.addEventListener("change", () => {{
                const selectedOpt = audioSelect.options[audioSelect.selectedIndex];
                if (!selectedOpt || audioSelect.value === "") return;

                if (video.audioTracks && video.audioTracks.length > 0 && selectedOpt.dataset.native === "1") {{
                    const targetIdx = Number(audioSelect.value);
                    for (let i = 0; i < video.audioTracks.length; i++) {{
                        video.audioTracks[i].enabled = (i === targetIdx);
                    }}
                    setExternalPlayerHighlight(false);
                    status.textContent = `Switched browser audio to: ${{selectedOpt.textContent}}`;
                    return;
                }}

                const idx = Number(audioSelect.value);
                const shouldPlay = !video.paused;
                const totalLabel = formatDuration(knownDuration);

                if (inPageAudioSwitch) {{
                    if (idx === 0) {{
                        setExternalPlayerHighlight(false);
                        status.textContent = totalLabel
                            ? `Playing "${{selectedOpt.textContent}}" from beginning (Full length: ${{totalLabel}})`
                            : `Playing "${{selectedOpt.textContent}}" from beginning`;
                        startFromBeginning(baseStreamUrl, sourceMime, shouldPlay);
                    }} else {{
                        setExternalPlayerHighlight(false);
                        status.textContent = totalLabel
                            ? `Playing "${{selectedOpt.textContent}}" from beginning (Full length: ${{totalLabel}})`
                            : `Playing "${{selectedOpt.textContent}}" from beginning`;
                        startFromBeginning(`${{baseStreamUrl}}?audio=${{encodeURIComponent(String(idx))}}`, "video/mp4", shouldPlay);
                    }}
                }} else if (idx > 0) {{
                    setExternalPlayerHighlight(true);
                    status.textContent = `Selected "${{selectedOpt.textContent}}" — ffmpeg isn't installed on server; tap "Open in VLC" or "Open in MX Player" to switch audio tracks.`;
                }} else {{
                    setExternalPlayerHighlight(false);
                    startFromBeginning(baseStreamUrl, sourceMime, shouldPlay);
                    status.textContent = `Playing default audio track (${{selectedOpt.textContent}}) from beginning`;
                }}
            }});

            subtitleSelect.addEventListener("change", () => {{
                if (video.textTracks && video.textTracks.length > 0 && !subtitleSelect.value.startsWith("mkv-")) {{
                    for (let i = 0; i < video.textTracks.length; i++) {{
                        video.textTracks[i].mode = "disabled";
                    }}
                    if (subtitleSelect.value !== "off") {{
                        const idx = Number(subtitleSelect.value);
                        if (video.textTracks[idx]) {{
                            video.textTracks[idx].mode = "showing";
                        }}
                    }}
                    status.textContent = `Subtitles: ${{subtitleSelect.options[subtitleSelect.selectedIndex].text}}`;
                    return;
                }}

                if (subtitleSelect.value === "off") {{
                    setExternalPlayerHighlight(false);
                    status.textContent = "Subtitles: Off";
                }} else {{
                    setExternalPlayerHighlight(true);
                    status.textContent = `Selected "${{subtitleSelect.options[subtitleSelect.selectedIndex].text}}" — open in VLC or MX Player for embedded MKV subtitles.`;
                }}
            }});

            video.addEventListener("loadedmetadata", () => {{
                updateDurationDisplay();
                renderAudioOptions();
                renderSubtitleOptions();
            }});
            video.addEventListener("durationchange", updateDurationDisplay);
            video.addEventListener("waiting", () => {{ status.textContent = "Buffering stream..."; }});
            video.addEventListener("playing", () => {{ status.textContent = "Playing stream"; }});
            video.addEventListener("error", () => {{
                status.textContent = "Browser playback unsupported for this codec or audio track. Try another track or VLC / MX Player.";
            }});

            copyBtn.addEventListener("click", async () => {{
                try {{
                    await navigator.clipboard.writeText(window.location.href);
                    copyBtn.textContent = "Link Copied";
                    setTimeout(() => {{ copyBtn.textContent = "Copy Watch Link"; }}, 1800);
                }} catch (_) {{
                    status.textContent = "Copy URL from browser address bar.";
                }}
            }});

            loadDetectedTracks();
        </script>
    </body>
    </html>
    """

    return HTMLResponse(content=html)


# ==================== ZERO-DISK DIRECT RANGE & AUDIO-SWITCH STREAM ====================

async def stream_response(unique_id: str, request: Request):
    message, _, file_size, original_name, raw_mime, _, duration_seconds = await resolve_media_context(unique_id)

    audio_param = request.query_params.get("audio")
    force_download = request.query_params.get("download") in {"1", "true", "yes"}

    if audio_param is not None and audio_param != "" and not force_download:
        try:
            audio_idx = int(audio_param)
            if audio_idx < 0:
                raise ValueError("Negative audio index")
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid audio track index")

        if audio_idx > 0 and FFMPEG_BIN:
            headers = build_stream_headers(
                unique_id=unique_id,
                start=0,
                end=file_size - 1,
                file_size=file_size,
                filename=original_name,
                is_partial=False,
                force_download=False,
                live_remux=True,
                duration_seconds=duration_seconds,
            )
            if request.method == "HEAD":
                return Response(status_code=200, media_type="video/mp4", headers=headers)
            return StreamingResponse(
                ffmpeg_audio_stream_chunks(message, file_size, audio_idx),
                status_code=200,
                media_type="video/mp4",
                headers=headers,
            )

    stream_mime = resolve_mime_type(original_name, raw_mime)
    if force_download:
        stream_mime = "application/octet-stream"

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
        is_partial = False
    else:
        start, end = selected_range
        status_code = 206
        is_partial = True

    headers = build_stream_headers(
        unique_id=unique_id,
        start=start,
        end=end,
        file_size=file_size,
        filename=original_name,
        is_partial=is_partial,
        force_download=force_download,
        duration_seconds=duration_seconds,
    )

    if request.method == "HEAD":
        return Response(
            status_code=status_code,
            media_type=stream_mime,
            headers=headers
        )

    return StreamingResponse(
        telegram_range_chunks(message, start, end, file_size),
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
    flood_remaining = max(0.0, round(telegram_flood_until - time.monotonic(), 1))
    return {
        "status": "healthy",
        "database": "connected" if db.client else "disconnected",
        "bot": "connected" if bot and bot.is_connected else "disconnected",
        "disk_download": "disabled",
        "ffmpeg_available": bool(FFMPEG_BIN),
        "chunk_cache_bytes": chunk_cache_bytes,
        "max_chunk_cache_bytes": MAX_CHUNK_CACHE_BYTES,
        "flood_wait_remaining_s": flood_remaining,
        "streaming": "Serialized Read-Ahead HTTP Range + Live Audio Remux"
    }
