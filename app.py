
import asyncio
import logging
import os
import shutil
import tempfile
import uuid

from pathlib import Path
from contextlib import asynccontextmanager
from starlette.background import BackgroundTask

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, FileResponse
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

    # ==================== DEBUG HANDLER ====================

    @bot.on_message(filters.private, group=-1)
    async def debug_handler(client, message):
        logger.info(
            "INCOMING MESSAGE: user=%s, text=%s, message_id=%s",
            message.from_user.id if message.from_user else "unknown",
            message.text or message.caption or "Media message",
            message.id
        )

    # ==================== START COMMAND ====================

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

    # ==================== FILE UPLOAD HANDLER ====================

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

@app.get("/")
async def home():
    return {
        "project": "MAWAFLIX STREAM V3",
        "status": "running",
        "phase": 3
    }


# ==================== SHOW PAGE ====================

@app.get("/show/{unique_id}", response_class=HTMLResponse)
async def show_page(unique_id: str):

    message_id = await db.get_link(unique_id)

    if not message_id:
        raise HTTPException(
            status_code=404,
            detail="Video not found"
        )

    html = f"""
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">

        <title>MAWAFLIX STREAM</title>

        <style>
            * {{
                margin: 0;
                padding: 0;
                box-sizing: border-box;
            }}

            body {{
                background: #08080d;
                color: white;
                font-family: Arial, sans-serif;
                min-height: 100vh;
            }}

            header {{
                height: 70px;
                padding: 0 6%;
                display: flex;
                align-items: center;
                border-bottom: 1px solid #24202f;
                background: #0d0b13;
            }}

            .logo {{
                font-size: 25px;
                font-weight: 900;
                letter-spacing: 1px;
            }}

            .logo span {{
                color: #a855f7;
            }}

            main {{
                width: 90%;
                max-width: 1050px;
                margin: 40px auto;
            }}

            .player {{
                width: 100%;
                background: #000;
                border: 1px solid #292238;
                border-radius: 14px;
                overflow: hidden;
                box-shadow: 0 15px 60px rgba(0,0,0,.4);
            }}

            video {{
                display: block;
                width: 100%;
                max-height: 75vh;
                aspect-ratio: 16 / 9;
                background: black;
            }}

            .details {{
                margin-top: 25px;
                padding: 22px;
                background: #111019;
                border: 1px solid #292238;
                border-radius: 12px;
            }}

            .details h2 {{
                font-size: 18px;
                margin-bottom: 10px;
            }}

            .description {{
                color: #aaa5b5;
                font-size: 14px;
                line-height: 1.6;
            }}

            .status {{
                color: #b77aff;
                font-size: 14px;
                margin-top: 10px;
            }}

            footer {{
                text-align: center;
                color: #777180;
                font-size: 13px;
                padding: 35px 10px;
            }}

            @media(max-width: 600px) {{
                main {{
                    width: 96%;
                    margin-top: 25px;
                }}

                .logo {{
                    font-size: 21px;
                }}
            }}
        </style>
    </head>

    <body>

        <header>
            <div class="logo">
                MAWA<span>FLIX</span>
            </div>
        </header>

        <main>

            <div class="player">
                <video
                    controls
                    playsinline
                    preload="metadata"
                    controlsList="nodownload"
                >
                    <source src="/stream/{unique_id}">
                    Your browser does not support HTML5 video.
                </video>
            </div>

            <div class="details">
                <h2>🎬 MAWAFLIX STREAM</h2>

                <p class="description">
                    Your video is stored securely in Telegram.
                </p>

                <p class="status" id="player-status">
                    ✓ Video link verified
                </p>
            </div>

        </main>

        <footer>
            Powered by MAWAFLIX STREAM
        </footer>

        <script>
            const video = document.querySelector("video");
            const status = document.getElementById("player-status");

            video.addEventListener("waiting", () => {{
                status.textContent = "⏳ Preparing video...";
            }});

            video.addEventListener("playing", () => {{
                status.textContent = "▶ Playing video";
            }});

            video.addEventListener("error", () => {{
                status.textContent =
                    "❌ Playback failed. Check the video format or server logs.";
            }});
        </script>

    </body>
    </html>
    """

    return HTMLResponse(content=html)


# ==================== VIDEO STREAM ====================

@app.get("/stream/{unique_id}")
async def stream_video(unique_id: str):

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

    temp_dir = tempfile.mkdtemp(prefix="mawaflix_")

    try:
        # Retrieve the original Telegram message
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

        original_name = (
            getattr(media, "file_name", None)
            or f"mawaflix_{unique_id}"
        )

        original_name = os.path.basename(original_name)

        extension = Path(original_name).suffix.lower()

        logger.info(
            "Preparing media: %s",
            original_name
        )

        # Download Telegram file into temporary storage
        downloaded_path = await bot.download_media(
            message,
            file_name=temp_dir + os.sep
        )

        if not downloaded_path or not os.path.isfile(downloaded_path):
            raise HTTPException(
                status_code=500,
                detail="Telegram download failed"
            )

        final_path = downloaded_path
        media_type = (
            getattr(media, "mime_type", None)
            or "application/octet-stream"
        )

        # ==================== MKV REMUX ====================

        if extension == ".mkv":

            if not shutil.which("ffmpeg"):
                raise HTTPException(
                    status_code=503,
                    detail="FFmpeg is not installed"
                )

            output_path = os.path.join(
                temp_dir,
                "converted.mp4"
            )

            command = [
                "ffmpeg",
                "-y",
                "-i", downloaded_path,
                "-map", "0:v:0?",
                "-map", "0:a:0?",
                "-c", "copy",
                "-movflags", "+faststart",
                output_path
            ]

            logger.info("Remuxing MKV into MP4...")

            process = await asyncio.create_subprocess_exec(
                *command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )

            stdout, stderr = await process.communicate()

            if process.returncode != 0:
                logger.error(
                    "FFmpeg error: %s",
                    stderr.decode(errors="replace")[-3000:]
                )

                raise HTTPException(
                    status_code=415,
                    detail=(
                        "This MKV could not be converted for "
                        "browser playback. Its codecs may be unsupported."
                    )
                )

            if not os.path.isfile(output_path):
                raise HTTPException(
                    status_code=500,
                    detail="FFmpeg did not create the output file"
                )

            final_path = output_path
            media_type = "video/mp4"

            logger.info("MKV remux completed successfully")

        elif extension == ".mp4":
            media_type = "video/mp4"

        # ==================== RETURN FILE ====================

        return FileResponse(
            path=final_path,
            media_type=media_type,
            headers={
                "Content-Disposition": (
                    f'inline; filename="{os.path.basename(final_path)}"'
                )
            },
            background=BackgroundTask(
                shutil.rmtree,
                temp_dir,
                ignore_errors=True
            )
        )

    except HTTPException:
        shutil.rmtree(temp_dir, ignore_errors=True)
        raise

    except Exception:
        logger.exception("Video streaming failed")

        shutil.rmtree(temp_dir, ignore_errors=True)

        raise HTTPException(
            status_code=500,
            detail="Unable to prepare video for playback"
        )


# ==================== HEALTH CHECK ====================

@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "database": "connected" if db.client else "disconnected",
        "bot": "connected" if bot and bot.is_connected else "disconnected",
        "ffmpeg": bool(shutil.which("ffmpeg"))
    }
