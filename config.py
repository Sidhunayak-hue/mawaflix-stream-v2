import os
from dotenv import load_dotenv

load_dotenv()


class Config:
    API_ID = int(os.getenv("API_ID"))
    API_HASH = os.getenv("API_HASH")
    BOT_TOKEN = os.getenv("BOT_TOKEN")

    OWNER_ID = int(os.getenv("OWNER_ID"))

    STORAGE_CHANNEL = int(os.getenv("STORAGE_CHANNEL"))

    DATABASE_URL = os.getenv("DATABASE_URL")

    BASE_URL = os.getenv("BASE_URL", "").rstrip("/")
