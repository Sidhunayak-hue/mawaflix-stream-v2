import os
from fastapi import FastAPI
from pyrogram import Client

API_ID = int(os.getenv("API_ID", "0"))
API_HASH = os.getenv("API_HASH", "")
BOT_TOKEN = os.getenv("BOT_TOKEN", "")

bot = Client(
    "MawaFlixStream",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN
)

app = FastAPI()

@app.on_event("startup")
async def startup():
    print("Starting bot...")
    await bot.start()
    print("Bot started successfully!")

@app.on_event("shutdown")
async def shutdown():
    print("Stopping bot...")
    await bot.stop()
    print("Bot stopped!")

@app.get("/")
async def home():
    return {
        "status": "online",
        "bot": "MawaFlix Stream V2"
    }
