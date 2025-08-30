import logging
from motor.motor_asyncio import AsyncIOMotorClient
from config import MONGO_URI, FFMPEG_DEFAULTS

# Set up logging
logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class Database:
    def __init__(self):
        self.client = AsyncIOMotorClient(MONGO_URI)
        self.db = self.client["video_encoder_bot"]
        self.users_collection = self.db["user_settings"]
        self.queue_collection = self.db["encoding_queue"]
        logger.info("MongoDB database initialized.")

    async def get_user_settings(self, user_id):
        """Retrieve user's FFmpeg settings from the database."""
        try:
            settings = await self.users_collection.find_one({"_id": user_id})
            if settings:
                logger.info(f"Retrieved settings for user {user_id}.")
                return settings
            else:
                logger.info(f"No settings found for user {user_id}, using defaults.")
                return FFMPEG_DEFAULTS
        except Exception as e:
            logger.error(f"Failed to get settings for user {user_id}: {e}", exc_info=True)
            return FFMPEG_DEFAULTS

    async def update_user_setting(self, user_id, key, value):
        """Update a specific setting for a user."""
        try:
            await self.users_collection.update_one(
                {"_id": user_id},
                {"$set": {key: value}},
                upsert=True
            )
            logger.info(f"Updated setting '{key}' to '{value}' for user {user_id}.")
            return True
        except Exception as e:
            logger.error(f"Failed to update setting '{key}' for user {user_id}: {e}", exc_info=True)
            return False

    async def clear_user_settings(self, user_id):
        """Clear all custom settings for a user."""
        try:
            await self.users_collection.delete_one({"_id": user_id})
            logger.info(f"Cleared all settings for user {user_id}.")
            return True
        except Exception as e:
            logger.error(f"Failed to clear settings for user {user_id}: {e}", exc_info=True)
            return False

    async def add_to_queue(self, task_id, file_id, chat_id, user_id, file_name, file_size):
        """Add a new task to the queue."""
        try:
            await self.queue_collection.insert_one({
                "_id": task_id,
                "file_id": file_id,
                "chat_id": chat_id,
                "user_id": user_id,
                "file_name": file_name,
                "file_size": file_size,
                "status": "pending"
            })
            logger.info(f"Added task {task_id} to the queue for user {user_id}.")
        except Exception as e:
            logger.error(f"Failed to add task {task_id} to queue: {e}", exc_info=True)

    async def get_queue(self):
        """Retrieve all tasks from the queue."""
        try:
            queue = await self.queue_collection.find().to_list(length=None)
            logger.info("Retrieved current queue.")
            return queue
        except Exception as e:
            logger.error(f"Failed to retrieve queue: {e}", exc_info=True)
            return []

    async def get_user_queue_count(self, user_id):
        """Count how many tasks a specific user has in the queue."""
        try:
            count = await self.queue_collection.count_documents({"user_id": user_id})
            logger.info(f"Counted {count} tasks for user {user_id}.")
            return count
        except Exception as e:
            logger.error(f"Failed to count queue for user {user_id}: {e}", exc_info=True)
            return 0

    async def get_queue_by_users(self):
        """Group and count tasks by user for /oqueue command."""
        try:
            pipeline = [
                {"$group": {"_id": "$user_id", "count": {"$sum": 1}}}
            ]
            results = await self.queue_collection.aggregate(pipeline).to_list(length=None)
            logger.info("Generated user-wise queue count.")
            return results
        except Exception as e:
            logger.error(f"Failed to group queue by user: {e}", exc_info=True)
            return []

    async def get_next_task(self):
        """Retrieve the next pending task from the queue."""
        try:
            task = await self.queue_collection.find_one({"status": "pending"}, sort=[("_id", 1)])
            if task:
                await self.queue_collection.update_one({"_id": task["_id"]}, {"$set": {"status": "in_progress"}})
                logger.info(f"Retrieved next task {task['_id']} from queue.")
            return task
        except Exception as e:
            logger.error(f"Failed to get next task: {e}", exc_info=True)
            return None

    async def remove_from_queue(self, task_id):
        """Remove a task from the queue."""
        try:
            result = await self.queue_collection.delete_one({"_id": task_id})
            if result.deleted_count > 0:
                logger.info(f"Removed task {task_id} from the queue.")
                return True
            logger.warning(f"Task {task_id} not found in queue.")
            return False
        except Exception as e:
            logger.error(f"Failed to remove task {task_id}: {e}", exc_info=True)
            return False
            
    async def clear_full_queue(self):
        """Clears all tasks from the queue."""
        try:
            result = await self.queue_collection.delete_many({})
            logger.info(f"Cleared {result.deleted_count} tasks from the queue.")
            return result.deleted_count
        except Exception as e:
            logger.error(f"Failed to clear full queue: {e}", exc_info=True)
            return 0
