from pyrogram import Client, filters

from config import API_ID, API_HASH, BOT_TOKEN

bot = Client(
    "MawaFlixStream",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
)


@bot.on_message(filters.private)
async def test_handler(client, message):
    print("🔥 MESSAGE RECEIVED")
    print(f"Text: {message.text}")
    print(f"User: {message.from_user.id}")

    await message.reply_text("✅ Test works!")


print("✅ Test handler registered")
