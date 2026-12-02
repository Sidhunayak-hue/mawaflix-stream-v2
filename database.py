from motor.motor_asyncio import AsyncIOMotorClient
from config import Config


class Database:
    def __init__(self):
        self.client = None
        self.db = None
        self.links = None

    async def connect(self):
        self.client = AsyncIOMotorClient(Config.DATABASE_URL)
        self.db = self.client["mawaflix"]
        self.links = self.db["links"]

        await self.client.admin.command("ping")
        print("✅ MongoDB Connected")

    async def save_link(self, unique_id, message_id):
        await self.links.insert_one({
            "_id": unique_id,
            "message_id": message_id
        })

    async def get_link(self, unique_id):
        data = await self.links.find_one({"_id": unique_id})
        if data:
            return data["message_id"]
        return None


db = Database()
