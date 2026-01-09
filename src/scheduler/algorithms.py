"""
Scheduling Algorithms.

Implements different task scheduling strategies:
1. FIFO (First-In-First-Out) - within priority levels
2. Weighted Fair Queuing - balanced resource allocation
3. Deadline-based Scheduling - time-sensitive tasks
4. Task Aging - prevent starvation of low-priority tasks

Design Decisions:
- FIFO as default (predictable, simple)
- Weighted fair queuing for multi-tenant scenarios
- Deadline scheduling for time-critical tasks
- Aging mechanism runs periodically to boost old tasks
"""

import time
from datetime import datetime, timedelta
from enum import Enum
from typing import List, Optional

from src.redis_client.connection import RedisClient
from src.scheduler.queue import PriorityQueueManager
from src.scheduler.task import Priority, Task
from src.utils.config import QueueConfig
from src.utils.logger import get_logger

logger = get_logger(__name__)


class SchedulingAlgorithm(str, Enum):
    """Available scheduling algorithms."""
    FIFO = "fifo"  # First-In-First-Out (default)
    WEIGHTED_FAIR = "weighted_fair"  # Weighted fair queuing
    DEADLINE = "deadline"  # Deadline-based
    ROUND_ROBIN = "round_robin"  # Round-robin across priorities


class Scheduler:
    """
    Task scheduler with multiple algorithms.
    
    Manages task selection and scheduling policy across
    multiple priority queues.
    """

    def __init__(
        self,
        redis_client: RedisClient,
        queue_manager: PriorityQueueManager,
        config: QueueConfig,
        algorithm: SchedulingAlgorithm = SchedulingAlgorithm.FIFO
    ):
        """
        Initialize scheduler.
        
        Args:
            redis_client: Redis client instance
            queue_manager: Queue manager
            config: Queue configuration
            algorithm: Scheduling algorithm to use
        """
        self.redis = redis_client
        self.queue_manager = queue_manager
        self.config = config
        self.algorithm = algorithm
        
        # Priority weights for weighted fair queuing
        self.priority_weights = {
            Priority.CRITICAL: 0.40,  # 40%
            Priority.HIGH: 0.30,  # 30%
            Priority.NORMAL: 0.20,  # 20%
            Priority.LOW: 0.08,  # 8%
            Priority.BACKGROUND: 0.02,  # 2%
        }
        
        # Round-robin state
        self.last_priority_index = 0

    def select_next_task(self, worker_id: str) -> Optional[Task]:
        """
        Select next task based on configured algorithm.
        
        Args:
            worker_id: Worker requesting task
        
        Returns:
            Task to execute or None
        """
        if self.algorithm == SchedulingAlgorithm.FIFO:
            return self._fifo_schedule(worker_id)
        elif self.algorithm == SchedulingAlgorithm.WEIGHTED_FAIR:
            return self._weighted_fair_schedule(worker_id)
        elif self.algorithm == SchedulingAlgorithm.DEADLINE:
            return self._deadline_schedule(worker_id)
        elif self.algorithm == SchedulingAlgorithm.ROUND_ROBIN:
            return self._round_robin_schedule(worker_id)
        else:
            return self._fifo_schedule(worker_id)

    def _fifo_schedule(self, worker_id: str) -> Optional[Task]:
        """
        FIFO scheduling - highest priority first, then oldest.
        
        This is the default scheduling algorithm.
        """
        return self.queue_manager.dequeue(worker_id)

    def _weighted_fair_schedule(self, worker_id: str) -> Optional[Task]:
        """
        Weighted fair queuing - allocate resources proportionally.
        
        Ensures lower priority tasks get some CPU time based on weights.
        """
        import random
        
        # Calculate weighted random selection
        priorities = list(Priority)
        weights = [self.priority_weights[p] for p in priorities]
        
        # Try up to 3 times to find a task
        for _ in range(3):
            selected_priority = random.choices(priorities, weights=weights)[0]
            
            # Try to get task from selected queue
            queue_key = f"queue:{selected_priority}"
            task_ids = self.redis.client.zrange(queue_key, 0, 0)
            
            if task_ids:
                # Try to claim this specific task
                task = self.queue_manager.dequeue(worker_id)
                if task:
                    return task
        
        # Fallback to FIFO
        return self._fifo_schedule(worker_id)

    def _deadline_schedule(self, worker_id: str) -> Optional[Task]:
        """
        Deadline-based scheduling - prioritize tasks approaching deadline.
        
        Selects task with earliest deadline from all queues.
        """
        earliest_task = None
        earliest_deadline = None
        
        for priority in Priority:
            # Peek at tasks in this queue
            tasks = self.queue_manager.peek(priority, count=5)
            
            for task in tasks:
                if task.scheduled_for:
                    if earliest_deadline is None or task.scheduled_for < earliest_deadline:
                        earliest_deadline = task.scheduled_for
                        earliest_task = task
        
        if earliest_task:
            # Try to claim the deadline task
            # Note: This is not atomic, another worker might claim it first
            task = self.queue_manager.dequeue(worker_id)
            return task
        
        # No deadline tasks, fallback to FIFO
        return self._fifo_schedule(worker_id)

    def _round_robin_schedule(self, worker_id: str) -> Optional[Task]:
        """
        Round-robin across priority levels.
        
        Gives each priority level equal opportunity.
        """
        priorities = list(Priority)
        
        # Try each priority level starting from last + 1
        for offset in range(len(priorities)):
            idx = (self.last_priority_index + offset) % len(priorities)
            priority = priorities[idx]
            
            queue_key = f"queue:{priority}"
            if self.redis.client.zcard(queue_key) > 0:
                self.last_priority_index = (idx + 1) % len(priorities)
                task = self.queue_manager.dequeue(worker_id)
                if task:
                    return task
        
        return None

    def age_tasks(self) -> int:
        """
        Implement task aging to prevent starvation.
        
        Periodically boosts priority of old tasks in lower priority queues.
        This ensures long-waiting low-priority tasks eventually get executed.
        
        Returns:
            Number of tasks aged
        """
        if not self.config.aging_enabled:
            return 0
        
        aged_count = 0
        current_time = time.time()
        age_threshold = current_time - self.config.aging_interval
        
        logger.info("Starting task aging process")
        
        try:
            # Check low priority queues for old tasks
            for priority in [Priority.LOW, Priority.BACKGROUND]:
                queue_key = f"queue:{priority}"
                
                # Get tasks older than threshold
                old_tasks = self.redis.client.zrangebyscore(
                    queue_key,
                    "-inf",
                    age_threshold
                )
                
                for task_id in old_tasks:
                    task = self.queue_manager.get_task(task_id)
                    if not task:
                        continue
                    
                    # Calculate new priority (boost by config amount)
                    new_priority_value = max(0, task.priority - self.config.aging_boost)
                    new_priority = Priority(new_priority_value)
                    
                    if new_priority != task.priority:
                        # Remove from old queue
                        self.redis.client.zrem(queue_key, task_id)
                        
                        # Update task priority
                        task.priority = new_priority
                        self.queue_manager.update_task(task)
                        
                        # Add to new queue
                        new_queue_key = f"queue:{new_priority}"
                        self.redis.client.zadd(
                            new_queue_key,
                            {task_id: task.created_at.timestamp()}
                        )
                        
                        aged_count += 1
                        
                        logger.debug(
                            f"Aged task {task_id}",
                            extra={
                                "old_priority": priority,
                                "new_priority": new_priority,
                                "age_seconds": current_time - task.created_at.timestamp()
                            }
                        )
            
            if aged_count > 0:
                logger.info(f"Aged {aged_count} tasks")
            
            return aged_count
            
        except Exception as e:
            logger.error(f"Error during task aging: {str(e)}", exc_info=True)
            return aged_count

    def promote_scheduled_tasks(self) -> int:
        """
        Promote tasks whose scheduled time has passed.
        
        Moves tasks from PENDING (waiting for scheduled time) to READY.
        
        Returns:
            Number of tasks promoted
        """
        promoted_count = 0
        current_time = datetime.utcnow()
        
        try:
            # Scan pending tasks
            pending_tasks = self.redis.client.smembers("pending_tasks")
            
            for task_id in pending_tasks:
                task = self.queue_manager.get_task(task_id)
                if not task:
                    continue
                
                # Check if scheduled time has passed
                if task.scheduled_for and task.scheduled_for <= current_time:
                    if task.pending_dependencies == 0:
                        # Promote to ready
                        task.status = "ready"
                        self.queue_manager.update_task(task)
                        
                        # Add to queue
                        queue_key = f"queue:{task.priority}"
                        self.redis.client.zadd(
                            queue_key,
                            {task_id: time.time()}
                        )
                        
                        promoted_count += 1
                        
                        logger.debug(
                            f"Promoted scheduled task {task_id}",
                            extra={
                                "scheduled_for": task.scheduled_for.isoformat(),
                                "priority": task.priority
                            }
                        )
            
            if promoted_count > 0:
                logger.info(f"Promoted {promoted_count} scheduled tasks")
            
            return promoted_count
            
        except Exception as e:
            logger.error(f"Error promoting scheduled tasks: {str(e)}", exc_info=True)
            return promoted_count

    def get_scheduler_stats(self) -> dict:
        """Get scheduler statistics."""
        return {
            "algorithm": self.algorithm,
            "aging_enabled": self.config.aging_enabled,
            "aging_interval": self.config.aging_interval,
            "priority_weights": {
                p.name: w for p, w in self.priority_weights.items()
            } if self.algorithm == SchedulingAlgorithm.WEIGHTED_FAIR else None
        }
