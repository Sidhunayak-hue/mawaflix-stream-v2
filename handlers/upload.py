from pyrogram import filters


def register_handlers(bot):
    @bot.on_message(filters.private)
    async def upload_handler(client, message):
        await message.reply_text("✅ Upload handler is working!")
