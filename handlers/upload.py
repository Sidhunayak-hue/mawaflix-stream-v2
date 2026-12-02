from pyrogram import filters


def register_handlers(bot):
    @bot.on_message(filters.private)
    async def upload_handler(client, message):
        print("🔥 HANDLER FIRED")
        print(message)

        await message.reply_text("✅ Upload handler is working!")
