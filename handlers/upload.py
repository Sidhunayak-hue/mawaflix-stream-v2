from pyrogram import filters


def register_handlers(bot):
    @bot.on_message(filters.private)
    async def upload_handler(client, message):
        print(f"Received message: {message.text}")

        await message.reply_text("✅ Upload handler is working!")
