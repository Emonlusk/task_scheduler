"""
Priority Queue System with Multi-Level Queues.

Implements 5-level priority queuing using Redis Sorted Sets:
- Priority 0 (CRITICAL) - highest priority
- Priority 1 (HIGH)
- Priority 2 (NORMAL) - default
- Priority 3 (LOW)
- Priority 4 (BACKGROUND) - lowest priority

Within each priority level, tasks are ordered by timestamp (FIFO).

Design Decisions:
- Separate sorted set per priority for isolation and observability
- Score = timestamp for FIFO ordering within priority
- Queue pause/resume capability per priority level
- Queue size limits with backpressure
- Atomic operations via Lua scripts
"""

import time
from datetime import datetime
from typing import Dict, List, Optional

from src.redis_client.connection import RedisClient
from src.redis_client.operations import LuaScriptManager
from src.redis_client.serialization import deserialize_task, serialize_task
from src.scheduler.task import Priority, Task, TaskStatus
from src.utils.config import QueueConfig
from src.utils.exceptions import QueueEmptyError, QueueFullError, QueuePausedError
from src.utils.logger import get_logger

logger = get_logger(__name__)


class PriorityQueueManager:
    """
    Manages multi-level priority queues in Redis.
    
    Provides high-level operations for task enqueueing, dequeueing,
    and queue management across all priority levels.
    """

    def __init__(
        self,
        redis_client: RedisClient,
        script_manager: LuaScriptManager,
        config: QueueConfig
    ):
        """
        Initialize priority queue manager.
        
        Args:
            redis_client: Redis client instance
            script_manager: Lua script manager
            config: Queue configuration
        """
        self.redis = redis_client
        self.scripts = script_manager
        self.config = config
        
        # Queue key patterns
        self.QUEUE_KEY_PATTERN = "queue:{priority}"
        self.PAUSED_QUEUES_KEY = "paused_queues"
        self.TASK_KEY_PATTERN = "task:{task_id}"

    def enqueue(self, task: Task) -> bool:
        """
        Enqueue task to appropriate priority queue.
        
        Args:
            task: Task to enqueue
        
        Returns:
            True if successful
        
        Raises:
            QueueFullError: If queue is at capacity
        """
        priority = task.priority
        queue_key = self.QUEUE_KEY_PATTERN.format(priority=priority)
        task_key = self.TASK_KEY_PATTERN.format(task_id=task.task_id)
        
        # Check queue size
        queue_size = self.redis.client.zcard(queue_key)
        if queue_size >= self.config.max_size:
            logger.warning(
                f"Queue {priority} is full",
                extra={"queue_size": queue_size, "max_size": self.config.max_size}
            )
            raise QueueFullError(priority, self.config.max_size)
        
        try:
            # Store task metadata
            task_data = serialize_task(task)
            self.redis.client.hset(task_key, mapping=task_data)
            
            # Add to queue if status is ready
            if task.status == TaskStatus.READY:
                score = task.created_at.timestamp()
                self.redis.client.zadd(queue_key, {task.task_id: score})
            
            # Set up dependency tracking
            if task.dependencies:
                for dep_id in task.dependencies:
                    dependents_key = f"task:{dep_id}:dependents"
                    self.redis.client.sadd(dependents_key, task.task_id)
            
            logger.info(
                f"Enqueued task {task.task_id}",
                extra={
                    "task_type": task.task_type,
                    "priority": priority,
                    "status": task.status
                }
            )
            return True
            
        except Exception as e:
            logger.error(
                f"Failed to enqueue task {task.task_id}: {str(e)}",
                exc_info=True
            )
            return False

    def dequeue(self, worker_id: str) -> Optional[Task]:
        """
        Dequeue highest priority task atomically.
        
        Uses Lua script to atomically:
        1. Find highest priority available task
        2. Remove from queue
        3. Mark as running
        4. Assign to worker
        
        Args:
            worker_id: Worker claiming the task
        
        Returns:
            Task instance or None if no task available
        """
        current_time = time.time()
        heartbeat_timeout = 60  # TODO: Get from config
        
        try:
            task_id = self.scripts.claim_task(
                current_time,
                worker_id,
                heartbeat_timeout
            )
            
            if not task_id:
                return None
            
            # Fetch task details
            task = self.get_task(task_id)
            if task:
                logger.info(
                    f"Dequeued task {task_id}",
                    extra={
                        "worker_id": worker_id,
                        "priority": task.priority,
                        "task_type": task.task_type
                    }
                )
            return task
            
        except Exception as e:
            logger.error(f"Failed to dequeue task: {str(e)}", exc_info=True)
            return None

    def get_task(self, task_id: str) -> Optional[Task]:
        """
        Retrieve task by ID.
        
        Args:
            task_id: Task identifier
        
        Returns:
            Task instance or None if not found
        """
        task_key = self.TASK_KEY_PATTERN.format(task_id=task_id)
        
        try:
            task_data = self.redis.client.hgetall(task_key)
            if not task_data:
                return None
            
            return deserialize_task(task_data)
            
        except Exception as e:
            logger.error(f"Failed to get task {task_id}: {str(e)}")
            return None

    def update_task(self, task: Task) -> bool:
        """
        Update task in Redis.
        
        Args:
            task: Updated task instance
        
        Returns:
            True if successful
        """
        task_key = self.TASK_KEY_PATTERN.format(task_id=task.task_id)
        task.updated_at = datetime.utcnow()
        
        try:
            task_data = serialize_task(task)
            self.redis.client.hset(task_key, mapping=task_data)
            return True
        except Exception as e:
            logger.error(f"Failed to update task {task.task_id}: {str(e)}")
            return False

    def delete_task(self, task_id: str) -> bool:
        """
        Delete task and cleanup related data.
        
        Args:
            task_id: Task identifier
        
        Returns:
            True if successful
        """
        task_key = self.TASK_KEY_PATTERN.format(task_id=task_id)
        
        try:
            # Get task to find its priority
            task = self.get_task(task_id)
            if task:
                # Remove from queue if present
                queue_key = self.QUEUE_KEY_PATTERN.format(priority=task.priority)
                self.redis.client.zrem(queue_key, task_id)
                
                # Remove from pending tasks
                self.redis.client.srem("pending_tasks", task_id)
            
            # Delete task data
            self.redis.client.delete(task_key)
            
            # Cleanup dependents
            self.redis.client.delete(f"task:{task_id}:dependents")
            
            logger.info(f"Deleted task {task_id}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to delete task {task_id}: {str(e)}")
            return False

    def get_all_task_ids(self) -> List[str]:
        """
        Get all task IDs from Redis.
        
        Returns:
            List of task IDs
        """
        try:
            # Scan for all task keys
            task_ids = []
            cursor = 0
            pattern = "task:*"
            
            while True:
                cursor, keys = self.redis.client.scan(cursor, match=pattern, count=100)
                for key in keys:
                    # Extract task_id from key format "task:{task_id}"
                    key_str = key if isinstance(key, str) else key.decode('utf-8')
                    parts = key_str.split(':')
                    if len(parts) >= 2 and parts[0] == 'task' and ':' not in parts[1]:
                        # Only include main task keys, not "task:{id}:dependents"
                        task_ids.append(parts[1])
                
                if cursor == 0:
                    break
                    
            return task_ids
            
        except Exception as e:
            logger.error(f"Failed to get all task IDs: {str(e)}")
            return []

    def pause_queue(self, priority: Priority) -> bool:
        """
        Pause queue at specific priority level.
        
        Args:
            priority: Priority level to pause
        
        Returns:
            True if successful
        """
        try:
            self.redis.client.sadd(self.PAUSED_QUEUES_KEY, str(priority))
            logger.info(f"Paused queue at priority {priority}")
            return True
        except Exception as e:
            logger.error(f"Failed to pause queue {priority}: {str(e)}")
            return False

    def resume_queue(self, priority: Priority) -> bool:
        """
        Resume paused queue.
        
        Args:
            priority: Priority level to resume
        
        Returns:
            True if successful
        """
        try:
            self.redis.client.srem(self.PAUSED_QUEUES_KEY, str(priority))
            logger.info(f"Resumed queue at priority {priority}")
            return True
        except Exception as e:
            logger.error(f"Failed to resume queue {priority}: {str(e)}")
            return False

    def is_queue_paused(self, priority: Priority) -> bool:
        """Check if queue is paused."""
        try:
            return self.redis.client.sismember(self.PAUSED_QUEUES_KEY, str(priority))
        except Exception:
            return False

    def get_queue_stats(self) -> Dict[str, any]:
        """
        Get statistics for all queues.
        
        Returns:
            Dictionary with queue statistics
        """
        stats = {
            "queues": {},
            "total_pending": 0,
            "total_running": 0,
        }
        
        try:
            # Get size of each priority queue
            for priority in Priority:
                queue_key = self.QUEUE_KEY_PATTERN.format(priority=priority)
                size = self.redis.client.zcard(queue_key)
                is_paused = self.is_queue_paused(priority)
                
                # Get oldest task timestamp
                oldest = None
                oldest_tasks = self.redis.client.zrange(
                    queue_key, 0, 0, withscores=True
                )
                if oldest_tasks:
                    oldest = datetime.fromtimestamp(oldest_tasks[0][1])
                
                stats["queues"][priority.name] = {
                    "priority": priority,
                    "size": size,
                    "paused": is_paused,
                    "oldest_task": oldest.isoformat() if oldest else None
                }
                stats["total_pending"] += size
            
            # Get running tasks count
            stats["total_running"] = self.redis.client.scard("pending_tasks")
            
        except Exception as e:
            logger.error(f"Failed to get queue stats: {str(e)}")
        
        return stats

    def get_queue_depth(self, priority: Priority) -> int:
        """
        Get number of tasks in specific priority queue.
        
        Args:
            priority: Priority level
        
        Returns:
            Number of tasks in queue
        """
        queue_key = self.QUEUE_KEY_PATTERN.format(priority=priority)
        try:
            return self.redis.client.zcard(queue_key)
        except Exception:
            return 0

    def peek(self, priority: Priority, count: int = 10) -> List[Task]:
        """
        Peek at tasks in queue without removing them.
        
        Args:
            priority: Priority level
            count: Number of tasks to retrieve
        
        Returns:
            List of Task instances
        """
        queue_key = self.QUEUE_KEY_PATTERN.format(priority=priority)
        
        try:
            task_ids = self.redis.client.zrange(queue_key, 0, count - 1)
            tasks = []
            
            for task_id in task_ids:
                task = self.get_task(task_id)
                if task:
                    tasks.append(task)
            
            return tasks
            
        except Exception as e:
            logger.error(f"Failed to peek queue {priority}: {str(e)}")
            return []

    def purge_queue(self, priority: Priority) -> int:
        """
        Remove all tasks from a priority queue.
        
        Args:
            priority: Priority level to purge
        
        Returns:
            Number of tasks removed
        """
        queue_key = self.QUEUE_KEY_PATTERN.format(priority=priority)
        
        try:
            count = self.redis.client.zcard(queue_key)
            self.redis.client.delete(queue_key)
            logger.warning(f"Purged {count} tasks from queue {priority}")
            return count
        except Exception as e:
            logger.error(f"Failed to purge queue {priority}: {str(e)}")
            return 0
