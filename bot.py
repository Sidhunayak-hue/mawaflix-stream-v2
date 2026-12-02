from pyrogram import Client

from config import API_ID, API_HASH, BOT_TOKEN
from handlers.upload import register_handlers

bot = Client(
    "MawaFlixStream",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
)

register_handlers(bot)

print("✅ Handlers registered")
