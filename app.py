from contextlib import asynccontextmanager
import asyncio

from fastapi import FastAPI
from pyrogram.errors import FloodWait

from bot import bot
from database import test_database


@asynccontextmanager
async def lifespan(app: FastAPI):
    print("🚀 Starting MawaFlix Stream...")

    # Test MongoDB connection
    await test_database()
import pyrogram
print("Pyrogram version:", pyrogram.__version__)
    try:
        # Start Telegram bot
        await bot.start()

        # Verify login
        me = await bot.get_me()
        print(f"✅ Logged in as @{me.username} ({me.id})")
        print("✅ Bot started successfully!")

    except FloodWait as e:
        print(f"⏳ FloodWait: waiting {e.value} seconds...")
        await asyncio.sleep(e.value)

        await bot.start()

        me = await bot.get_me()
        print(f"✅ Logged in as @{me.username} ({me.id})")
        print("✅ Bot started after FloodWait!")

    except Exception as e:
        print(f"❌ Bot startup failed: {e}")

    yield


app = FastAPI(lifespan=lifespan)


@app.get("/")
async def home():
    return {
        "status": "online",
        "project": "MawaFlix Stream V2",
        "database": "connected"
    }


@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "bot_connected": bot.is_connected
    }
