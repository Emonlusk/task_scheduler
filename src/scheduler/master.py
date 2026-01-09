"""
Master Scheduler - Orchestrates Task Scheduling System.

The master scheduler is responsible for:
- Task submission and validation
- Worker health monitoring
- Orphaned task recovery (from dead workers)
- Scheduled task promotion (time-based scheduling)
- Queue maintenance and statistics

Design Decisions:
- Master can be scaled horizontally (multiple masters OK)
- All operations are idempotent and atomic via Lua scripts
- Background threads for monitoring tasks
- Stateless design - all state in Redis
"""

import threading
import time
from datetime import datetime
from typing import Dict, List, Optional

from src.redis_client.connection import RedisClient
from src.redis_client.operations import LuaScriptManager
from src.redis_client.serialization import generate_dedup_key
from src.scheduler.algorithms import Scheduler
from src.scheduler.dependencies import DependencyResolver
from src.scheduler.queue import PriorityQueueManager
from src.scheduler.task import Priority, Task, TaskStatus, TaskSubmission
from src.utils.config import Settings
from src.utils.exceptions import (
    CircularDependencyError,
    DependencyNotFoundError,
    DuplicateTaskError,
    QueueFullError,
    RateLimitExceededError,
    TaskValidationError,
)
from src.utils.logger import get_logger

logger = get_logger(__name__)


class MasterScheduler:
    """
    Master scheduler coordinating the entire task scheduling system.
    
    Handles task submission, validation, and system-wide maintenance.
    """

    def __init__(
        self,
        settings: Settings,
        redis_client: RedisClient,
        script_manager: LuaScriptManager,
        queue_manager: PriorityQueueManager,
        scheduler: Scheduler,
        dependency_resolver: DependencyResolver
    ):
        """
        Initialize master scheduler.
        
        Args:
            settings: Application settings
            redis_client: Redis client
            script_manager: Lua script manager
            queue_manager: Queue manager
            scheduler: Scheduler instance
            dependency_resolver: Dependency resolver
        """
        self.settings = settings
        self.redis = redis_client
        self.scripts = script_manager
        self.queue_manager = queue_manager
        self.scheduler = scheduler
        self.dependency_resolver = dependency_resolver
        
        # Background threads
        self.shutdown_event = threading.Event()
        self.monitor_threads: List[threading.Thread] = []
        
        # Statistics
        self.tasks_submitted = 0
        self.tasks_rejected = 0

    def start(self) -> None:
        """
        Start master scheduler and background monitoring threads.
        """
        if not self.settings.master.enabled:
            logger.info("Master scheduler disabled in configuration")
            return
        
        logger.info("Starting master scheduler")
        
        # Start monitoring threads
        self._start_monitoring_threads()
        
        logger.info("Master scheduler started")

    def _start_monitoring_threads(self) -> None:
        """Start all background monitoring threads."""
        
        # Orphaned task recovery thread
        orphan_thread = threading.Thread(
            target=self._orphan_recovery_loop,
            daemon=True,
            name="orphan-recovery"
        )
        orphan_thread.start()
        self.monitor_threads.append(orphan_thread)
        
        # Scheduled task promotion thread
        scheduled_thread = threading.Thread(
            target=self._scheduled_promotion_loop,
            daemon=True,
            name="scheduled-promotion"
        )
        scheduled_thread.start()
        self.monitor_threads.append(scheduled_thread)
        
        # Worker health check thread
        health_thread = threading.Thread(
            target=self._worker_health_loop,
            daemon=True,
            name="worker-health"
        )
        health_thread.start()
        self.monitor_threads.append(health_thread)
        
        # Task aging thread (if enabled)
        if self.settings.queue.aging_enabled:
            aging_thread = threading.Thread(
                target=self._aging_loop,
                daemon=True,
                name="task-aging"
            )
            aging_thread.start()
            self.monitor_threads.append(aging_thread)
        
        logger.info(f"Started {len(self.monitor_threads)} monitoring threads")

    def submit_task(self, submission: TaskSubmission) -> Task:
        """
        Submit a task for execution.
        
        Validates, optionally deduplicates, rate limits, and enqueues task.
        
        Args:
            submission: Task submission request
        
        Returns:
            Created Task instance
        
        Raises:
            TaskValidationError: If validation fails
            DuplicateTaskError: If duplicate detected
            RateLimitExceededError: If rate limit exceeded
            QueueFullError: If queue is full
            CircularDependencyError: If circular dependency detected
            DependencyNotFoundError: If dependency not found
        """
        # Handle priority as either enum or int
        priority_name = submission.priority.name if isinstance(submission.priority, Priority) else str(submission.priority)
        
        logger.info(
            f"Submitting task",
            extra={
                "task_type": submission.task_type,
                "priority": priority_name
            }
        )
        
        try:
            # Convert to Task
            task = submission.to_task()
            
            # Validate dependencies
            if task.dependencies:
                self.dependency_resolver.validate_dependencies(task)
            
            # Check deduplication (if enabled and dedup_key provided)
            if self.settings.dedup.enabled and task.dedup_key:
                existing_task = self._check_deduplication(task)
                if existing_task:
                    raise DuplicateTaskError(task.dedup_key, existing_task)
            
            # Check rate limiting (if enabled)
            if self.settings.rate_limit.enabled:
                self._check_rate_limit(task)
            
            # Enqueue task
            success = self.queue_manager.enqueue(task)
            
            if not success:
                self.tasks_rejected += 1
                raise TaskValidationError("Failed to enqueue task")
            
            self.tasks_submitted += 1
            
            # Handle priority as either enum or int for backward compatibility
            priority_name = task.priority.name if isinstance(task.priority, Priority) else str(task.priority)
            
            logger.info(
                f"Task submitted successfully",
                extra={
                    "task_id": task.task_id,
                    "task_type": task.task_type,
                    "priority": priority_name,
                    "status": task.status
                }
            )
            
            return task
            
        except Exception as e:
            self.tasks_rejected += 1
            logger.error(f"Failed to submit task: {str(e)}", exc_info=True)
            raise

    def _check_deduplication(self, task: Task) -> Optional[str]:
        """
        Check if task is duplicate.
        
        Args:
            task: Task to check
        
        Returns:
            Existing task ID if duplicate, None otherwise
        """
        if not task.dedup_key:
            # Generate dedup key from payload
            task.dedup_key = generate_dedup_key(task.task_type, task.payload)
        
        existing_task_id = self.scripts.check_dedup(
            task.dedup_key,
            task.task_id,
            self.settings.dedup.window_ttl
        )
        
        if existing_task_id:
            logger.info(
                f"Duplicate task detected",
                extra={
                    "dedup_key": task.dedup_key,
                    "existing_task": existing_task_id,
                    "new_task": task.task_id
                }
            )
        
        return existing_task_id

    def _check_rate_limit(self, task: Task) -> None:
        """
        Check if task exceeds rate limit.
        
        Args:
            task: Task to check
        
        Raises:
            RateLimitExceededError: If rate limit exceeded
        """
        rate_limit_key = task.rate_limit_key or task.task_type
        key = f"rate_limit:{rate_limit_key}"
        
        # Token bucket algorithm
        window = self.settings.rate_limit.default_window
        max_requests = self.settings.rate_limit.default_requests
        
        try:
            # Increment counter
            count = self.redis.client.incr(key)
            
            # Set TTL on first request
            if count == 1:
                self.redis.client.expire(key, window)
            
            # Check limit
            if count > max_requests:
                logger.warning(
                    f"Rate limit exceeded",
                    extra={
                        "rate_limit_key": rate_limit_key,
                        "count": count,
                        "limit": max_requests
                    }
                )
                raise RateLimitExceededError(
                    rate_limit_key,
                    max_requests,
                    window
                )
                
        except RateLimitExceededError:
            raise
        except Exception as e:
            logger.error(f"Error checking rate limit: {str(e)}")
            # Don't block task submission on rate limit errors

    def cancel_task(self, task_id: str) -> bool:
        """
        Cancel a pending task.
        
        Args:
            task_id: Task identifier
        
        Returns:
            True if cancelled, False otherwise
        """
        logger.info(f"Cancelling task {task_id}")
        
        task = self.queue_manager.get_task(task_id)
        if not task:
            logger.warning(f"Task not found for cancellation: {task_id}")
            return False
        
        # Only cancel if not already running/completed
        if task.status in [TaskStatus.RUNNING, TaskStatus.COMPLETED]:
            logger.warning(
                f"Cannot cancel task in status {task.status}",
                extra={"task_id": task_id, "status": task.status}
            )
            return False
        
        # Update status to cancelled
        success = self.scripts.transition_state(
            task_id,
            task.status,
            TaskStatus.CANCELLED,
            time.time()
        )
        
        if success:
            # Remove from queue
            queue_key = f"queue:{task.priority}"
            self.redis.client.zrem(queue_key, task_id)
            
            logger.info(f"Task cancelled: {task_id}")
        
        return success

    def get_task_status(self, task_id: str) -> Optional[Dict]:
        """
        Get task status and details.
        
        Args:
            task_id: Task identifier
        
        Returns:
            Task status dictionary or None
        """
        task = self.queue_manager.get_task(task_id)
        if not task:
            return None
        
        # Use Priority.get_name() for robust priority name handling
        priority_name = Priority.get_name(task.priority)
        
        return {
            "task_id": task.task_id,
            "task_type": task.task_type,
            "status": task.status,
            "priority": priority_name,
            "created_at": task.created_at.isoformat(),
            "started_at": task.started_at.isoformat() if task.started_at else None,
            "completed_at": task.completed_at.isoformat() if task.completed_at else None,
            "worker_id": task.worker_id,
            "retry_count": task.retry_count,
            "max_retries": task.retry_config.max_attempts if task.retry_config else 3,
            "error": task.error,
            "result": task.result
        }

    def list_tasks(
        self,
        status_filter: Optional[str] = None,
        limit: int = 100,
        offset: int = 0
    ) -> Dict:
        """
        List all tasks with optional filtering.
        
        Args:
            status_filter: Optional status to filter by
            limit: Maximum number of tasks to return
            offset: Offset for pagination
            
        Returns:
            Dictionary with tasks list and total count
        """
        task_ids = self.queue_manager.get_all_task_ids()
        
        tasks = []
        for task_id in task_ids:
            task_status = self.get_task_status(task_id)
            if task_status:
                # Apply status filter if provided
                if status_filter is None or task_status["status"].value == status_filter:
                    tasks.append(task_status)
        
        # Apply pagination
        total = len(tasks)
        paginated_tasks = tasks[offset:offset + limit]
        
        return {
            "tasks": paginated_tasks,
            "total": total
        }

    def _orphan_recovery_loop(self) -> None:
        """
        Background loop to recover orphaned tasks.
        
        Orphaned tasks are tasks assigned to workers that have died.
        """
        logger.info("Starting orphaned task recovery loop")
        
        interval = self.settings.master.orphan_task_check_interval
        
        while not self.shutdown_event.is_set():
            try:
                current_time = time.time()
                max_task_time = self.settings.task.default_timeout * 2
                
                recovered_tasks = self.scripts.recover_orphaned_tasks(
                    current_time,
                    max_task_time
                )
                
                if recovered_tasks:
                    logger.warning(
                        f"Recovered {len(recovered_tasks)} orphaned tasks",
                        extra={"task_ids": recovered_tasks}
                    )
                
            except Exception as e:
                logger.error(f"Error in orphan recovery: {str(e)}", exc_info=True)
            
            time.sleep(interval)
        
        logger.info("Orphaned task recovery loop stopped")

    def _scheduled_promotion_loop(self) -> None:
        """
        Background loop to promote scheduled tasks.
        
        Promotes tasks whose scheduled_for time has passed.
        """
        logger.info("Starting scheduled task promotion loop")
        
        interval = self.settings.master.scheduled_task_check_interval
        
        while not self.shutdown_event.is_set():
            try:
                promoted_count = self.scheduler.promote_scheduled_tasks()
                
                if promoted_count > 0:
                    logger.info(f"Promoted {promoted_count} scheduled tasks")
                
            except Exception as e:
                logger.error(f"Error promoting scheduled tasks: {str(e)}", exc_info=True)
            
            time.sleep(interval)
        
        logger.info("Scheduled task promotion loop stopped")

    def _worker_health_loop(self) -> None:
        """
        Background loop to monitor worker health.
        
        Checks worker heartbeats and marks dead workers.
        """
        logger.info("Starting worker health check loop")
        
        interval = self.settings.master.worker_health_check_interval
        
        while not self.shutdown_event.is_set():
            try:
                current_time = time.time()
                timeout = self.settings.worker.heartbeat_timeout
                
                # Get all registered workers
                workers = self.redis.client.smembers("workers")
                
                for worker_id in workers:
                    heartbeat_key = f"worker:{worker_id}:heartbeat"
                    last_heartbeat = self.redis.client.get(heartbeat_key)
                    
                    if not last_heartbeat:
                        # Worker is dead
                        logger.warning(f"Worker {worker_id} is dead (no heartbeat)")
                        
                        # Clean up worker
                        self.redis.client.srem("workers", worker_id)
                        self.redis.client.delete(f"worker:{worker_id}")
                    else:
                        # Check if heartbeat is stale
                        last_time = float(last_heartbeat)
                        if current_time - last_time > timeout:
                            logger.warning(
                                f"Worker {worker_id} heartbeat stale",
                                extra={"last_heartbeat_age": current_time - last_time}
                            )
                
            except Exception as e:
                logger.error(f"Error in worker health check: {str(e)}", exc_info=True)
            
            time.sleep(interval)
        
        logger.info("Worker health check loop stopped")

    def _aging_loop(self) -> None:
        """
        Background loop for task aging.
        
        Boosts priority of old low-priority tasks.
        """
        logger.info("Starting task aging loop")
        
        interval = self.settings.queue.aging_interval
        
        while not self.shutdown_event.is_set():
            try:
                aged_count = self.scheduler.age_tasks()
                
                if aged_count > 0:
                    logger.info(f"Aged {aged_count} tasks")
                
            except Exception as e:
                logger.error(f"Error in task aging: {str(e)}", exc_info=True)
            
            time.sleep(interval)
        
        logger.info("Task aging loop stopped")

    def shutdown(self) -> None:
        """Shutdown master scheduler."""
        logger.info("Shutting down master scheduler")
        
        self.shutdown_event.set()
        
        # Wait for monitoring threads
        for thread in self.monitor_threads:
            thread.join(timeout=5)
        
        logger.info(
            "Master scheduler shutdown complete",
            extra={
                "tasks_submitted": self.tasks_submitted,
                "tasks_rejected": self.tasks_rejected
            }
        )

    def get_stats(self) -> Dict:
        """Get master scheduler statistics."""
        return {
            "tasks_submitted": self.tasks_submitted,
            "tasks_rejected": self.tasks_rejected,
            "monitoring_threads": len(self.monitor_threads),
            "queue_stats": self.queue_manager.get_queue_stats(),
            "scheduler_stats": self.scheduler.get_scheduler_stats()
        }
