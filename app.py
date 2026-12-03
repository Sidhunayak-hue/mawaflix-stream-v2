
import asyncio
import logging
import os
import shutil
import time
import uuid
import tempfile

from pathlib import Path
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, StreamingResponse, Response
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

TELEGRAM_CHUNK_SIZE = 1024 * 1024

# Prevent duplicate duration scans for the same file
duration_locks = {}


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


async def telegram_range_chunks(message, start: int, end: int):
    """Yield only the requested byte interval from Telegram."""

    first_chunk = start // TELEGRAM_CHUNK_SIZE
    last_chunk = end // TELEGRAM_CHUNK_SIZE
    chunk_count = last_chunk - first_chunk + 1

    sent = 0

    async for chunk in bot.stream_media(
        message,
        offset=first_chunk,
        limit=chunk_count
    ):
        chunk_start = first_chunk * TELEGRAM_CHUNK_SIZE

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
            expected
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


# ==================== MKV DURATION DETECTION ====================

async def probe_mkv_duration(message, unique_id: str):
    """
    Detect MKV duration using FFprobe.

    Reads the Telegram file directly through a pipe.
    Does not save the original file to disk.
    Saves the detected duration in MongoDB.
    """

    if not shutil.which("ffprobe"):
        logger.error("FFprobe is not installed")
        return None

    lock = duration_locks.setdefault(
        unique_id,
        asyncio.Lock()
    )

    async with lock:

        # Another request may already have detected the duration.
        link_data = await db.links.find_one(
            {"_id": unique_id},
            {"duration_seconds": 1}
        )

        if link_data:
            cached_duration = link_data.get("duration_seconds")

            if cached_duration and cached_duration > 0:
                return float(cached_duration)

        command = [
            "ffprobe",
            "-v", "error",
            "-i", "pipe:0",
            "-show_entries", "format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1",
        ]

        logger.info(
            "Starting MKV duration scan: id=%s",
            unique_id
        )

        process = await asyncio.create_subprocess_exec(
            *command,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

        async def feed_file():
            total_received = 0

            try:
                async for chunk in bot.stream_media(message):

                    if not chunk:
                        continue

                    process.stdin.write(chunk)
                    await process.stdin.drain()

                    total_received += len(chunk)

                logger.info(
                    "FFprobe input completed: id=%s size=%.1f MB",
                    unique_id,
                    total_received / (1024 * 1024)
                )

            finally:
                if process.stdin and not process.stdin.is_closing():
                    process.stdin.close()

                    try:
                        await process.stdin.wait_closed()
                    except Exception:
                        pass

        feeder_task = asyncio.create_task(feed_file())

        stdout_task = asyncio.create_task(
            process.stdout.read()
        )

        stderr_task = asyncio.create_task(
            process.stderr.read()
        )

        try:
            await feeder_task

            return_code = await process.wait()

            output = await stdout_task
            error_output = await stderr_task

            if return_code != 0:
                logger.warning(
                    "FFprobe failed: id=%s details=%s",
                    unique_id,
                    error_output.decode(
                        "utf-8",
                        errors="replace"
                    )[-1500:]
                )

                return None

            value = output.decode(
                "utf-8",
                errors="replace"
            ).strip()

            if not value or value.upper() == "N/A":
                logger.warning(
                    "FFprobe returned no duration: id=%s",
                    unique_id
                )

                return None

            duration = float(value)

            if duration <= 0:
                return None

            await db.links.update_one(
                {"_id": unique_id},
                {
                    "$set": {
                        "duration_seconds": duration
                    }
                }
            )

            logger.info(
                "MKV duration detected and cached: id=%s duration=%.2f seconds",
                unique_id,
                duration
            )

            return duration

        except Exception:
            logger.exception(
                "MKV duration scan failed: id=%s",
                unique_id
            )

            if process.returncode is None:
                process.kill()
                await process.wait()

            return None

        finally:
            if not feeder_task.done():
                feeder_task.cancel()

            await asyncio.gather(
                feeder_task,
                return_exceptions=True
            )

            for task in (stdout_task, stderr_task):
                if not task.done():
                    task.cancel()

            await asyncio.gather(
                stdout_task,
                stderr_task,
                return_exceptions=True
            )


# ==================== PROGRESSIVE MKV STREAMING ====================

async def read_ffmpeg_stderr(stream, unique_id: str):
    """Drain FFmpeg stderr continuously so its pipe cannot block."""

    recent_lines = []

    while True:
        line = await stream.readline()

        if not line:
            break

        decoded = line.decode(
            "utf-8",
            errors="replace"
        ).strip()

        if decoded:
            recent_lines.append(decoded)

            if len(recent_lines) > 60:
                recent_lines.pop(0)

            if (
                "error" in decoded.lower()
                or "failed" in decoded.lower()
            ):
                logger.warning(
                    "FFmpeg [%s]: %s",
                    unique_id,
                    decoded
                )

    return "\n".join(recent_lines)


async def progressive_mkv_chunks(
    message,
    unique_id: str,
    original_name: str
):
    """
    Stream Telegram MKV chunks into FFmpeg.
    Return fragmented MP4 progressively.
    The original MKV is never saved to disk.
    """

    if not shutil.which("ffmpeg"):
        raise RuntimeError("FFmpeg is not installed on the server")

    command = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel", "warning",
        "-fflags", "+genpts",
        "-f", "matroska",
        "-i", "pipe:0",
        "-map", "0:v:0",
        "-map", "0:a:0?",
        "-c:v", "copy",
        "-tag:v", "avc1",
        "-c:a", "aac",
        "-b:a", "128k",
        "-ac", "2",
        "-aac_coder", "fast",
        "-threads", "1",
        "-movflags",
        "+frag_keyframe+empty_moov+default_base_moof",
        "-frag_duration", "2000000",
        "-flush_packets", "1",
        "-max_muxing_queue_size", "1024",
        "-f", "mp4",
        "pipe:1",
    ]

    logger.info(
        "Starting progressive MKV stream: id=%s name=%s",
        unique_id,
        original_name,
    )

    process = await asyncio.create_subprocess_exec(
        *command,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    stderr_task = asyncio.create_task(
        read_ffmpeg_stderr(
            process.stderr,
            unique_id
        )
    )

    async def feed_telegram():

        total_received = 0
        last_log_at = time.monotonic()

        try:
            async for chunk in bot.stream_media(message):

                if not chunk:
                    continue

                process.stdin.write(chunk)
                await process.stdin.drain()

                total_received += len(chunk)

                now = time.monotonic()

                if now - last_log_at >= 15:
                    logger.info(
                        "MKV input received: id=%s downloaded=%.1f MB",
                        unique_id,
                        total_received / (1024 * 1024),
                    )

                    last_log_at = now

            logger.info(
                "Telegram MKV input finished: id=%s total=%.1f MB",
                unique_id,
                total_received / (1024 * 1024),
            )

        except asyncio.CancelledError:
            raise

        except Exception:
            logger.exception(
                "Telegram MKV input failed: id=%s",
                unique_id
            )

            raise

        finally:
            if process.stdin and not process.stdin.is_closing():
                process.stdin.close()

                try:
                    await process.stdin.wait_closed()
                except Exception:
                    pass

    feeder_task = asyncio.create_task(feed_telegram())

    first_output_logged = False

    try:
        while True:

            output_chunk = await process.stdout.read(
                256 * 1024
            )

            if not output_chunk:
                break

            if not first_output_logged:
                logger.info(
                    "First progressive MP4 bytes ready: id=%s",
                    unique_id,
                )

                first_output_logged = True

            yield output_chunk

        feeder_error = None

        try:
            await feeder_task

        except Exception as exc:
            feeder_error = exc

        return_code = await process.wait()

        stderr_text = await stderr_task

        if return_code != 0:
            logger.error(
                "Progressive MKV FFmpeg failed: id=%s returncode=%s details=%s",
                unique_id,
                return_code,
                stderr_text[-3000:],
            )

            raise RuntimeError(
                "FFmpeg could not produce a playable MP4 stream"
            )

        if feeder_error:
            raise RuntimeError(
                "Telegram stopped delivering the MKV file"
            ) from feeder_error

        logger.info(
            "Progressive MKV stream completed: id=%s",
            unique_id
        )

    finally:

        if not feeder_task.done():
            feeder_task.cancel()

        await asyncio.gather(
            feeder_task,
            return_exceptions=True
        )

        if process.returncode is None:
            process.kill()
            await process.wait()

        if not stderr_task.done():
            stderr_task.cancel()

        await asyncio.gather(
            stderr_task,
            return_exceptions=True
        )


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
        bot_token=Config.BOT_TOKEN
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
                await status.edit_text(
                    "❌ BASE_URL is missing."
                )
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

            link = f"{Config.BASE_URL}/show/{unique_id}"

            await status.edit_text(
                "✅ **Upload Successful!**\n\n"
                f"🔗 Your Link:\n{link}\n\n"
                "🔥 MAWAFLIX STREAM"
            )

            logger.info(
                "File uploaded successfully: %s",
                unique_id
            )

        except Exception:
            logger.exception("File upload failed")

            await status.edit_text(
                "❌ Upload Failed!\n\n"
                "Please try again later."
            )

    await bot.start()

    logger.info(
        "🔥 MAWAFLIX STREAM V3 Started Successfully"
    )

    try:
        yield

    finally:
        logger.info(
            "Stopping MAWAFLIX STREAM V3..."
        )

        try:
            if bot and bot.is_connected:
                await bot.stop()

        except Exception:
            logger.exception(
                "Telegram bot shutdown failed"
            )

        if db.client:
            db.client.close()

        bot = None
        duration_locks.clear()

        logger.info(
            "MAWAFLIX STREAM V3 Stopped"
        )


# ==================== FASTAPI APPLICATION ====================

app = FastAPI(
    title="MAWAFLIX STREAM V3",
    description="Telegram to Web Streaming Platform",
    version="3.1.0",
    lifespan=lifespan
)


# ==================== HOME ====================

@app.get("/")
async def home():
    return {
        "project": "MAWAFLIX STREAM V3",
        "status": "running",
        "phase": 3
    }


# ==================== SHOW PAGE ====================

@app.get(
    "/show/{unique_id}",
    response_class=HTMLResponse
)
async def show_page(unique_id: str):

    message_id = await db.get_link(unique_id)

    if not message_id:
        raise HTTPException(
            status_code=404,
            detail="Video not found"
        )

    duration_seconds = None

    if bot and bot.is_connected:

        try:
            # First check MongoDB for a previously detected duration.
            link_data = await db.links.find_one(
                {"_id": unique_id},
                {"duration_seconds": 1}
            )

            if link_data:
                duration_seconds = link_data.get(
                    "duration_seconds"
                )

            stored_message = await bot.get_messages(
                chat_id=Config.STORAGE_CHANNEL,
                message_ids=message_id
            )

            stored_media = (
                stored_message.video
                or stored_message.document
                or stored_message.audio
            ) if stored_message and not stored_message.empty else None

            if stored_media:

                # Use Telegram duration metadata when available.
                if not duration_seconds:

                    candidate = getattr(
                        stored_media,
                        "duration",
                        None
                    )

                    if not candidate:

                        for attribute in (
                            getattr(
                                stored_media,
                                "attributes",
                                None
                            ) or []
                        ):

                            candidate = getattr(
                                attribute,
                                "duration",
                                None
                            )

                            if candidate:
                                break

                    if candidate and float(candidate) > 0:

                        duration_seconds = float(candidate)

                        await db.links.update_one(
                            {"_id": unique_id},
                            {
                                "$set": {
                                    "duration_seconds": duration_seconds
                                }
                            }
                        )

                filename = (
                    getattr(
                        stored_media,
                        "file_name",
                        ""
                    ) or ""
                )

                mime_type = (
                    getattr(
                        stored_media,
                        "mime_type",
                        ""
                    ) or ""
                ).lower()

                is_mkv = (
                    filename.lower().endswith(".mkv")
                    or "matroska" in mime_type
                )

                # If Telegram does not know the duration,
                # scan the MKV using FFprobe.
                if is_mkv and not duration_seconds:

                    logger.info(
                        "Starting first-time MKV duration scan: id=%s",
                        unique_id
                    )

                    duration_seconds = await probe_mkv_duration(
                        stored_message,
                        unique_id
                    )

        except Exception:
            logger.exception(
                "Could not determine media duration: id=%s",
                unique_id
            )

    duration_js = (
        str(duration_seconds)
        if duration_seconds
        else "null"
    )

    html = f"""
    <!DOCTYPE html>
    <html lang="en">
    <head>
      <meta charset="UTF-8">
      <meta name="viewport" content="width=device-width, initial-scale=1.0">
      <title>MAWAFLIX STREAM</title>

      <style>
        * {{ margin:0; padding:0; box-sizing:border-box; }}

        body {{
          background:#08080d;
          color:white;
          font-family:Arial,sans-serif;
          min-height:100vh;
        }}

        header {{
          height:70px;
          padding:0 6%;
          display:flex;
          align-items:center;
          border-bottom:1px solid #24202f;
          background:#0d0b13;
        }}

        .logo {{
          font-size:25px;
          font-weight:900;
          letter-spacing:1px;
        }}

        .logo span {{
          color:#a855f7;
        }}

        main {{
          width:90%;
          max-width:1050px;
          margin:40px auto;
        }}

        .player {{
          width:100%;
          background:#000;
          border:1px solid #292238;
          border-radius:14px;
          overflow:hidden;
          box-shadow:0 15px 60px rgba(0,0,0,.4);
        }}

        video {{
          display:block;
          width:100%;
          max-height:75vh;
          aspect-ratio:16/9;
          background:black;
        }}

        .details {{
          margin-top:25px;
          padding:22px;
          background:#111019;
          border:1px solid #292238;
          border-radius:12px;
        }}

        .details h2 {{
          font-size:18px;
          margin-bottom:10px;
        }}

        .description {{
          color:#aaa5b5;
          font-size:14px;
          line-height:1.6;
        }}

        .status {{
          color:#b77aff;
          font-size:14px;
          margin-top:10px;
        }}

        footer {{
          text-align:center;
          color:#777180;
          font-size:13px;
          padding:35px 10px;
        }}

        @media(max-width:600px) {{
          main {{
            width:96%;
            margin-top:25px;
          }}

          .logo {{
            font-size:21px;
          }}
        }}
      </style>
    </head>

    <body>

      <header>
        <div class="logo">MAWA<span>FLIX</span></div>
      </header>

      <main>

        <div class="player">
          <video
            controls
            playsinline
            preload="metadata"
            controlsList="nodownload">
          </video>
        </div>

        <div class="details">

          <h2>🎬 MAWAFLIX STREAM</h2>

          <p class="description">
            Your video is stored securely in Telegram.
          </p>

          <p class="status" id="player-status">
            Preparing video stream...
          </p>

        </div>

      </main>

      <footer>
        Powered by MAWAFLIX STREAM
      </footer>

      <script>

        const video = document.querySelector("video");
        const status = document.getElementById("player-status");

        const streamUrl = "/stream/{unique_id}";
        const knownDuration = {duration_js};

        let lastSafeTime = 0;

        const setStatus = message => {{
          status.textContent = message;
        }};

        video.addEventListener("waiting", () => {{
          setStatus("⏳ Buffering video...");
        }});

        video.addEventListener("playing", () => {{
          setStatus("▶ Playing video");
        }});

        video.addEventListener("error", () => {{
          setStatus(
            "❌ Playback failed. Check the file format or server logs."
          );
        }});

        video.addEventListener("timeupdate", () => {{

          for (
            let i = 0;
            i < video.buffered.length;
            i++
          ) {{

            if (
              video.currentTime >= video.buffered.start(i)-0.25 &&
              video.currentTime <= video.buffered.end(i)+0.25
            ) {{

              lastSafeTime = video.currentTime;
              break;

            }}

          }}

        }});

        video.addEventListener("seeking", () => {{

          let available = false;

          for (
            let i = 0;
            i < video.buffered.length;
            i++
          ) {{

            if (
              video.currentTime >= video.buffered.start(i) &&
              video.currentTime <= video.buffered.end(i)
            ) {{
              available = true;
            }}

          }}

          if (
            !available &&
            video.currentTime > lastSafeTime+1
          ) {{

            video.currentTime = lastSafeTime;

            setStatus(
              "ℹ️ You can seek within the part that has already buffered."
            );

          }}

        }});


        async function playWithMSE() {{

          if (
            !window.MediaSource ||
            !MediaSource.isTypeSupported("video/mp4")
          ) {{
            throw new Error("MSE MP4 unsupported");
          }}

          const ms = new MediaSource();

          video.src = URL.createObjectURL(ms);

          await new Promise((resolve,reject) => {{

            ms.addEventListener(
              "sourceopen",
              resolve,
              {{once:true}}
            );

            ms.addEventListener(
              "error",
              reject,
              {{once:true}}
            );

          }});


          const response = await fetch(streamUrl);

          if (!response.ok || !response.body) {{
            throw new Error("Stream HTTP "+response.status);
          }}

          const reader = response.body.getReader();

          let sb = null;
          let pending = new Uint8Array(0);


          function codecFromInit(data) {{

            const marker = [
              0x61,
              0x76,
              0x63,
              0x43
            ];

            for (
              let i = 0;
              i <= data.length-8;
              i++
            ) {{

              if (
                data[i]===marker[0] &&
                data[i+1]===marker[1] &&
                data[i+2]===marker[2] &&
                data[i+3]===marker[3]
              ) {{

                const h = n =>
                  n.toString(16).padStart(2,"0");

                return (
                  "avc1." +
                  h(data[i+5]) +
                  h(data[i+6]) +
                  h(data[i+7])
                );

              }}

            }}

            return null;

          }}


          async function append(data) {{

            if (!data.length) return;

            if (sb.updating) {{

              await new Promise(resolve => {{
                sb.addEventListener(
                  "updateend",
                  resolve,
                  {{once:true}}
                );
              }});

            }}

            const done = new Promise((resolve,reject) => {{

              sb.addEventListener(
                "updateend",
                resolve,
                {{once:true}}
              );

              sb.addEventListener(
                "error",
                reject,
                {{once:true}}
              );

            }});

            sb.appendBuffer(data);

            await done;

          }}


          while (true) {{

            const part = await reader.read();

            if (part.done) break;

            if (!sb) {{

              const joined = new Uint8Array(
                pending.length + part.value.length
              );

              joined.set(pending);
              joined.set(part.value,pending.length);

              pending = joined;

              const avc = codecFromInit(pending);

              if (!avc) {{

                if (pending.length > 2*1024*1024) {{
                  throw new Error("MP4 codec header not found");
                }}

                continue;

              }}

              const hasAac = pending.some(
                (value, index) =>
                  value===0x6d &&
                  pending[index+1]===0x70 &&
                  pending[index+2]===0x34 &&
                  pending[index+3]===0x61
              );

              const codecs =
                avc + (hasAac ? ", mp4a.40.2" : "");

              const mime =
                'video/mp4; codecs="'+codecs+'"';

              if (!MediaSource.isTypeSupported(mime)) {{
                throw new Error("Unsupported codec: "+mime);
              }}

              sb = ms.addSourceBuffer(mime);

              sb.mode = "segments";

              // Set the complete movie duration once the
              // SourceBuffer has been created.
              if (
                knownDuration &&
                Number.isFinite(knownDuration) &&
                knownDuration > 0
              ) {{
                try {{
                  ms.duration = knownDuration;
                }} catch (error) {{
                  console.warn("Could not set duration:",error);
                }}
              }}

              await append(pending);

              pending = new Uint8Array(0);

            }} else {{

              await append(part.value);

            }}

          }}


          if (!sb) {{
            throw new Error("No MP4 initialization segment");
          }}

          if (sb.updating) {{

            await new Promise(resolve => {{
              sb.addEventListener(
                "updateend",
                resolve,
                {{once:true}}
              );
            }});

          }}

          if (ms.readyState==="open") {{
            ms.endOfStream();
          }}

          setStatus("✓ Stream complete");

        }}


        playWithMSE().catch(error => {{

          console.warn(
            "MSE playback fallback:",
            error
          );

          setStatus(
            "Trying standard browser playback..."
          );

          video.src = streamUrl;
          video.load();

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
            detail="Telegram bot is not connected"
        )

    message_id = await db.get_link(unique_id)

    if not message_id:
        raise HTTPException(
            status_code=404,
            detail="Video not found"
        )

    message = await bot.get_messages(
        chat_id=Config.STORAGE_CHANNEL,
        message_ids=message_id
    )

    if not message or message.empty:
        raise HTTPException(
            status_code=404,
            detail="Telegram file not found"
        )

    media = (
        message.video
        or message.document
        or message.audio
    )

    if not media:
        raise HTTPException(
            status_code=415,
            detail="Unsupported Telegram media"
        )

    file_size = getattr(
        media,
        "file_size",
        None
    )

    if not file_size:
        raise HTTPException(
            status_code=415,
            detail="Telegram did not provide the file size"
        )

    original_name = (
        getattr(media, "file_name", None)
        or f"mawaflix_{unique_id}"
    )

    original_name = os.path.basename(original_name)

    extension = Path(original_name).suffix.lower()

    mime_type = (
        getattr(media, "mime_type", None) or ""
    ).lower()

    is_mkv = (
        extension == ".mkv"
        or "matroska" in mime_type
    )

    # MKV: progressive FFmpeg conversion

    if is_mkv:

        download_name = (
            f"{Path(original_name).stem}.mp4"
        )

        if request.method == "HEAD":

            return Response(
                status_code=200,
                media_type="video/mp4",
                headers={
                    "Cache-Control": "no-store",
                    "Accept-Ranges": "none",
                    "Content-Disposition":
                        f'inline; filename="{download_name}"',
                },
            )

        body = progressive_mkv_chunks(
            message,
            unique_id,
            original_name
        )

        logger.info(
            "Opening progressive MKV response: id=%s file_size=%.1f MB",
            unique_id,
            file_size / (1024 * 1024),
        )

        return StreamingResponse(
            body,
            status_code=200,
            media_type="video/mp4",
            headers={
                "Cache-Control": "no-store",
                "Accept-Ranges": "none",
                "Content-Disposition":
                    f'inline; filename="{download_name}"',
                "X-Content-Type-Options": "nosniff",
            },
        )

    # MP4: direct Telegram HTTP Range streaming

    actual_size = file_size

    download_name = original_name

    source_kind = "telegram"

    range_header = request.headers.get("range")

    try:

        selected_range = parse_range_header(
            range_header,
            actual_size
        )

    except (ValueError, TypeError):

        return Response(
            status_code=416,
            headers={
                "Content-Range": f"bytes */{actual_size}",
                "Accept-Ranges": "bytes"
            }
        )

    if selected_range is None:

        start, end = 0, actual_size - 1

        status_code = 200

    else:

        start, end = selected_range

        status_code = 206

    headers = range_headers(
        start,
        end,
        actual_size,
        download_name
    )

    if request.method == "HEAD":

        return Response(
            status_code=status_code,
            media_type="video/mp4",
            headers=headers
        )

    if source_kind == "local":

        body = local_file_range_chunks(
            final_path,
            start,
            end
        )

    else:

        body = telegram_range_chunks(
            message,
            start,
            end
        )

    logger.info(
        "Streaming %s: bytes %s-%s of %s (status %s)",
        unique_id,
        start,
        end,
        actual_size,
        status_code
    )

    return StreamingResponse(
        body,
        status_code=status_code,
        media_type="video/mp4",
        headers=headers
    )


@app.api_route(
    "/stream/{unique_id}",
    methods=["GET", "HEAD"]
)
async def stream_video(unique_id: str, request: Request):

    return await stream_response(
        unique_id,
        request
    )


# ==================== TEMPORARY STORAGE CHECK ====================

@app.get("/storage-check")
async def storage_check(required_gb: float = 0.0):

    """Report current temporary disk space without changing any files."""

    if required_gb < 0:
        raise HTTPException(
            status_code=400,
            detail="required_gb cannot be negative"
        )

    storage_path = tempfile.gettempdir()

    usage = shutil.disk_usage(storage_path)

    required_bytes = int(
        required_gb * (1024 ** 3)
    )

    enough_space = (
        usage.free >= required_bytes
    )

    return {
        "status": (
            "enough_space"
            if enough_space
            else "insufficient_space"
        ),
        "path": storage_path,
        "total_bytes": usage.total,
        "used_bytes": usage.used,
        "free_bytes": usage.free,
        "total_gb": round(
            usage.total / (1024 ** 3),
            2
        ),
        "used_gb": round(
            usage.used / (1024 ** 3),
            2
        ),
        "free_gb": round(
            usage.free / (1024 ** 3),
            2
        ),
        "required_gb": required_gb,
        "enough_space": enough_space
    }


# ==================== HEALTH CHECK ====================

@app.get("/health")
async def health():

    return {
        "status": "healthy",
        "database": (
            "connected"
            if db.client
            else "disconnected"
        ),
        "bot": (
            "connected"
            if bot and bot.is_connected
            else "disconnected"
        ),
        "ffmpeg": bool(
            shutil.which("ffmpeg")
        ),
        "ffprobe": bool(
            shutil.which("ffprobe")
        ),
        "streaming": (
            "MP4 HTTP Range; MKV progressive "
            "fragmented MP4 with cached duration detection"
        )
    }
