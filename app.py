
import logging
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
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
        logger.info("START COMMAND RECEIVED")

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
                    "❌ BASE_URL is missing. Please configure it."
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
                "File uploaded successfully. ID: %s",
                unique_id
            )

        except Exception:
            logger.exception("File upload failed")

            await status.edit_text(
                "❌ Upload Failed!\n\n"
                "Please try again later or contact the admin."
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
        "phase": 2
    }


# ==================== SHOW PAGE ====================

@app.get("/show/{unique_id}", response_class=HTMLResponse)
async def show_page(unique_id: str):

    # Check whether the link exists in MongoDB
    message_id = await db.get_link(unique_id)

    if not message_id:
        raise HTTPException(
            status_code=404,
            detail="Video not found"
        )

    html = """
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">

        <title>MAWAFLIX STREAM</title>

        <style>
            * {
                margin: 0;
                padding: 0;
                box-sizing: border-box;
            }

            body {
                background: #08080d;
                color: #ffffff;
                font-family: Arial, sans-serif;
                min-height: 100vh;
            }

            header {
                height: 70px;
                padding: 0 6%;
                display: flex;
                align-items: center;
                border-bottom: 1px solid #24202f;
                background: #0d0b13;
            }

            .logo {
                font-size: 25px;
                font-weight: 900;
                letter-spacing: 1px;
            }

            .logo span {
                color: #a855f7;
            }

            main {
                width: 90%;
                max-width: 1050px;
                margin: 45px auto;
            }

            .player {
                width: 100%;
                aspect-ratio: 16 / 9;
                background: #111019;
                border: 1px solid #292238;
                border-radius: 14px;
                display: flex;
                justify-content: center;
                align-items: center;
                text-align: center;
                padding: 20px;
                box-shadow: 0 15px 60px rgba(0, 0, 0, 0.4);
            }

            .play-icon {
                width: 75px;
                height: 75px;
                border-radius: 50%;
                background: #8b35d9;
                display: flex;
                align-items: center;
                justify-content: center;
                font-size: 30px;
                margin: 0 auto 20px;
                box-shadow: 0 0 35px rgba(168, 85, 247, 0.3);
            }

            h1 {
                font-size: 25px;
                margin-bottom: 12px;
            }

            .description {
                color: #aaa5b5;
                font-size: 14px;
                line-height: 1.6;
            }

            .details {
                margin-top: 25px;
                padding: 22px;
                background: #111019;
                border: 1px solid #292238;
                border-radius: 12px;
            }

            .details h2 {
                font-size: 18px;
                margin-bottom: 10px;
            }

            .status {
                color: #b77aff;
                font-size: 14px;
            }

            footer {
                text-align: center;
                color: #777180;
                font-size: 13px;
                padding: 35px 10px;
            }

            @media (max-width: 600px) {
                main {
                    margin-top: 25px;
                }

                h1 {
                    font-size: 20px;
                }

                .logo {
                    font-size: 21px;
                }
            }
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
                <div>
                    <div class="play-icon">▶</div>

                    <h1>MAWAFLIX STREAM</h1>

                    <p class="description">
                        Your video link is valid.<br>
                        The streaming player is being connected.
                    </p>
                </div>
            </div>

            <div class="details">
                <h2>🎬 Video Details</h2>

                <p class="status">
                    ✓ Video found successfully
                </p>

                <p class="description" style="margin-top: 10px;">
                    Your file is safely registered in MAWAFLIX.
                </p>
            </div>

        </main>

        <footer>
            Powered by MAWAFLIX STREAM
        </footer>

    </body>
    </html>
    """

    return HTMLResponse(content=html)


# ==================== HEALTH CHECK ====================

@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "database": "connected" if db.client else "disconnected",
        "bot": "connected" if bot and bot.is_connected else "disconnected"
    }
