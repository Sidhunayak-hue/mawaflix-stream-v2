from contextlib import asynccontextmanager
import asyncio

from fastapi import FastAPI
from pyrogram.errors import FloodWait

from bot import bot
from database import test_database


@asynccontextmanager
async def lifespan(app: FastAPI):
    print("🚀 Starting MawaFlix Stream...")

    await test_database()

    try:
        await bot.start()
        me = await bot.get_me()
print(f"Logged in as @{me.username}")

try:
    updates = await bot.get_updates()
    print(f"Updates: {updates}")
except Exception as e:
    print(f"get_updates error: {e}")

        me = await bot.get_me()
        print(f"Logged in as @{me.username} ({me.id})")

        print("✅ Bot started successfully!")

    except FloodWait as e:
        print(f"⏳ FloodWait: waiting {e.value} seconds...")
        await asyncio.sleep(e.value)
        await bot.start()
        print("✅ Bot started after FloodWait!")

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
