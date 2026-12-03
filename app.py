import asyncio
import logging
import mimetypes
import os
import tempfile
import time
import uuid
from collections import OrderedDict
from contextlib import asynccontextmanager
from html import escape
from pathlib import Path
from urllib.parse import quote

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, Response, StreamingResponse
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

# Pyrogram/Pyrofork streams Telegram files in chunks of up to 1 MiB.
TELEGRAM_CHUNK_SIZE = 1024 * 1024

# Fetch 8 MiB (8 chunks) per Telegram call so range requests hit RAM cache
READAHEAD_CHUNKS = 8

# Session directory only (no media files downloaded to disk)
SESSION_DIR = Path(tempfile.gettempdir()) / "mawaflix_stream_session"
SESSION_DIR.mkdir(parents=True, exist_ok=True)

# Bounded LRU cache for 1 MiB Telegram chunks: (chat_id, message_id, chunk_idx) -> bytes
MAX_CHUNK_CACHE_BYTES = 64 * 1024 * 1024  # 64 MiB in-memory chunk cache
chunk_cache: OrderedDict[tuple[int, int, int], bytes] = OrderedDict()
chunk_cache_bytes = 0
chunk_cache_lock = asyncio.Lock()

# Serialize bot.stream_media() calls so concurrent HTTP 206 range requests
# never collide on Pyrogram's shared DC4 media session.
telegram_stream_lock = asyncio.Lock()
active_prefetch_keys: set[tuple[int, int, int]] = set()

# Track temporary Telegram FloodWait cooldown (monotonic timestamp)
telegram_flood_until: float = 0.0
MAX_AUTO_FLOOD_WAIT_SECONDS = 180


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
):
    safe_name = os.path.basename(filename).replace('"', "")
    disposition = "attachment" if force_download else "inline"

    cache_control = (
        "private, no-store"
        if force_download
        else "public, max-age=86400, s-maxage=604800, immutable"
    )

    headers = {
        "Accept-Ranges": "bytes",
        "Content-Length": str(end - start + 1),
        "Content-Disposition": f'{disposition}; filename="{safe_name}"',
        "Cache-Control": cache_control,
        "ETag": f'"{unique_id}-{file_size}"',
        "X-Accel-Buffering": "no",
    }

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
    raw_mime = getattr(media, "mime_type", None)
    is_mkv = Path(original_name).suffix.lower() == ".mkv" or "matroska" in (raw_mime or "").lower()

    return message, media, file_size, original_name, raw_mime, is_mkv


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


# ==================== SHOW PAGE ====================

@app.get("/show/{unique_id}", response_class=HTMLResponse)
async def show_page(unique_id: str, request: Request):
    _, _, file_size, original_name, raw_mime, is_mkv = await resolve_media_context(unique_id)

    source_mime = resolve_mime_type(original_name, raw_mime)
    size_gb = f"{file_size / (1024**3):.2f} GiB"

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
                </div>
                <h1 class="filename">{escape(original_name)}</h1>
                <p class="subtext">Direct zero-disk stream from Telegram. Use VLC or MX Player for multi-audio/subtitle MKV files.</p>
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
                            <option value="">Default Track</option>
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
                    <a class="btn primary" href="{escape(download_url)}">Download File</a>
                    <a class="btn" href="{escape(vlc_url)}">Open in VLC</a>
                    <a class="btn" href="{escape(mx_intent_url)}">Open in MX Player</a>
                    <button type="button" class="btn" id="copy-link-btn">Copy Watch Link</button>
                </div>
                <p class="status-bar" id="player-status">Ready for playback</p>
            </section>
        </main>
        <footer>TM MAWA FLIX STREAM</footer>
        <script>
            const video = document.getElementById("video-player");
            const status = document.getElementById("player-status");
            const copyBtn = document.getElementById("copy-link-btn");
            const aspectSelect = document.getElementById("aspect-select");
            const audioSelect = document.getElementById("audio-select");
            const subtitleSelect = document.getElementById("subtitle-select");

            aspectSelect.addEventListener("change", () => {{
                video.classList.remove("ratio-fill", "ratio-21-9", "ratio-4-3");
                if (aspectSelect.value !== "default") {{
                    video.classList.add(`ratio-${{aspectSelect.value}}`);
                }}
                status.textContent = `Aspect ratio: ${{aspectSelect.options[aspectSelect.selectedIndex].text}}`;
            }});

            function syncTracks() {{
                if (video.audioTracks && video.audioTracks.length > 0) {{
                    audioSelect.innerHTML = "";
                    for (let i = 0; i < video.audioTracks.length; i++) {{
                        const tr = video.audioTracks[i];
                        const opt = document.createElement("option");
                        opt.value = String(i);
                        opt.textContent = tr.label || tr.language || `Audio Track ${{i + 1}}`;
                        if (tr.enabled) opt.selected = true;
                        audioSelect.appendChild(opt);
                    }}
                }} else {{
                    audioSelect.innerHTML = '<option value="">Default (Use VLC/MX for MKV audio)</option>';
                }}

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
                }}
            }}

            audioSelect.addEventListener("change", () => {{
                if (!video.audioTracks || audioSelect.value === "") return;
                const targetIdx = Number(audioSelect.value);
                for (let i = 0; i < video.audioTracks.length; i++) {{
                    video.audioTracks[i].enabled = (i === targetIdx);
                }}
                status.textContent = `Audio switched to: ${{audioSelect.options[audioSelect.selectedIndex].text}}`;
            }});

            subtitleSelect.addEventListener("change", () => {{
                if (!video.textTracks) return;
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
            }});

            video.addEventListener("loadedmetadata", syncTracks);
            video.addEventListener("waiting", () => {{ status.textContent = "Buffering stream..."; }});
            video.addEventListener("playing", () => {{ status.textContent = "Playing stream"; }});
            video.addEventListener("error", () => {{
                status.textContent = "Browser playback unsupported for this codec. Use VLC, MX Player, or Download.";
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
        </script>
    </body>
    </html>
    """

    return HTMLResponse(content=html)


# ==================== ZERO-DISK DIRECT RANGE STREAM ====================

async def stream_response(unique_id: str, request: Request):
    message, _, file_size, original_name, raw_mime, _ = await resolve_media_context(unique_id)

    stream_mime = resolve_mime_type(original_name, raw_mime)
    force_download = request.query_params.get("download") in {"1", "true", "yes"}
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
        "chunk_cache_bytes": chunk_cache_bytes,
        "max_chunk_cache_bytes": MAX_CHUNK_CACHE_BYTES,
        "flood_wait_remaining_s": flood_remaining,
        "streaming": "Serialized Read-Ahead HTTP Range enabled"
    }
