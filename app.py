
import logging
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI
from pyrogram import Client, filters

from config import Config
from database import db


# ==================== LOGGING ====================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


# ==================== PYROGRAM BOT ====================

bot = Client(
    name="mawaflix_stream_v3",
    api_id=Config.API_ID,
    api_hash=Config.API_HASH,
    bot_token=Config.BOT_TOKEN
)


# ==================== START COMMAND ====================

@bot.on_message(filters.command("start") & filters.private)
async def start_handler(client, message):
    logger.info(
        "START command received from user_id=%s",
        message.from_user.id if message.from_user else "unknown"
    )

    try:
        await message.reply_text(
            "🔥 Welcome to MAWAFLIX STREAM!\n\n"
            "Forward a video, document or audio file "
            "to generate your permanent streaming link."
        )
        logger.info("START response sent successfully")

    except Exception:
        logger.exception("START handler failed")
# ==================== FILE UPLOAD HANDLER ====================

@bot.on_message(
    filters.private & (
        filters.video |
        filters.document |
        filters.audio
    )
)
async def file_handler(client, message):

    status = await message.reply_text(
        "📥 Uploading your file to MAWAFLIX..."
    )

    try:

        # Check BASE_URL
        if not Config.BASE_URL:
            await status.edit_text(
                "❌ BASE_URL is missing. Please configure it."
            )
            return

        # Generate unique ID
        unique_id = uuid.uuid4().hex

        # Copy file to storage channel
        copied_message = await client.copy_message(
            chat_id=Config.STORAGE_CHANNEL,
            from_chat_id=message.chat.id,
            message_id=message.id
        )

        # Save storage message ID in MongoDB
        await db.save_link(
            unique_id=unique_id,
            message_id=copied_message.id
        )

        # Generate permanent link
        link = f"{Config.BASE_URL}/show/{unique_id}"

        # Reply to user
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


# ==================== FASTAPI LIFESPAN ====================

@asynccontextmanager
async def lifespan(app: FastAPI):

    logger.info("Starting MAWAFLIX STREAM V3...")

    # Connect MongoDB
    await db.connect()

    # Start Telegram bot
    await bot.start()

    logger.info("🔥 MAWAFLIX STREAM V3 Started Successfully")

    try:
        yield

    finally:

        # Stop Telegram bot
        if bot.is_connected:
            await bot.stop()

        # Close MongoDB connection
        if db.client:
            db.client.close()

        logger.info("MAWAFLIX STREAM V3 Stopped")


# ==================== FASTAPI APPLICATION ====================

app = FastAPI(
    title="MAWAFLIX STREAM V3",
    description="Telegram to Web Streaming Platform",
    version="3.0.0",
    lifespan=lifespan
)


# ==================== HEALTH CHECK ====================

@app.get("/")
async def home():

    return {
        "project": "MAWAFLIX STREAM V3",
        "status": "running",
        "phase": 1
    }


@app.get("/health")
async def health():

    return {
        "status": "healthy",
        "database": "connected" if db.client else "disconnected",
        "bot": "connected" if bot.is_connected else "disconnected"
    }
