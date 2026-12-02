from contextlib import asynccontextmanager

from fastapi import FastAPI
from pyrogram import Client

from config import API_ID, API_HASH, BOT_TOKEN
from database import test_database

bot = Client(
    "MawaFlixStream",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    print("🚀 Starting MawaFlix Stream...")

    await test_database()

    await bot.start()
    print("✅ Bot started successfully!")

    yield

    print("🛑 Stopping bot...")

    try:
        if bot.is_connected:
            await bot.stop()
    except RuntimeError as e:
        print(f"Ignoring shutdown error: {e}")
    except Exception as e:
        print(f"Shutdown error: {e}")

    print("✅ Shutdown complete!")


app = FastAPI(lifespan=lifespan)


@app.get("/")
async def home():
    return {
        "status": "online",
        "project": "MawaFlix Stream V2",
        "database": "connected"
    }
