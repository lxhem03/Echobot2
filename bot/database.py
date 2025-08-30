import logging
from motor.motor_asyncio import AsyncIOMotorClient
from .config import MONGO_URI, DATABASE_NAME

log = logging.getLogger(__name__)

class Database:
    def __init__(self):
        self.client = AsyncIOMotorClient(MONGO_URI)
        self.db = self.client[DATABASE_NAME]
        self.users = self.db.users
        self.queue = self.db.queue

    async def get_user_settings(self, user_id):
        """Retrieve user's FFmpeg settings from the database."""
        try:
            settings = await self.users.find_one({"_id": user_id})
            return settings
        except Exception as e:
            log.error(f"Error getting user settings for {user_id}: {e}")
            return None

    async def update_user_setting(self, user_id, key, value):
        """Update a specific FFmpeg setting for a user."""
        try:
            await self.users.update_one(
                {"_id": user_id},
                {"$set": {key: value}},
                upsert=True
            )
            log.info(f"Updated setting for user {user_id}: {key} = {value}")
        except Exception as e:
            log.error(f"Error updating user setting for {user_id}: {e}")

    async def add_to_queue(self, task_id, user_id, message_id, file_id):
        """Add a new task to the encoding queue."""
        try:
            await self.queue.insert_one({
                "_id": task_id,
                "user_id": user_id,
                "message_id": message_id,
                "file_id": file_id,
                "status": "pending"
            })
            log.info(f"Task {task_id} added to queue.")
        except Exception as e:
            log.error(f"Error adding task {task_id} to queue: {e}")

    async def get_queue(self):
        """Get all pending tasks in the queue."""
        try:
            return await self.queue.find({"status": "pending"}).to_list(length=None)
        except Exception as e:
            log.error(f"Error retrieving queue: {e}")
            return []

    async def remove_from_queue(self, task_id):
        """Remove a task from the queue."""
        try:
            result = await self.queue.delete_one({"_id": task_id})
            if result.deleted_count > 0:
                log.info(f"Task {task_id} removed from queue.")
                return True
            return False
        except Exception as e:
            log.error(f"Error removing task {task_id} from queue: {e}")
            return False

    async def clear_queue(self):
        """Clear all tasks from the queue."""
        try:
            await self.queue.delete_many({"status": "pending"})
            log.info("Queue has been fully cleared.")
        except Exception as e:
            log.error(f"Error clearing queue: {e}")

