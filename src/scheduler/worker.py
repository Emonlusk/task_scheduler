"""
Multi-threaded Worker Pool.

Implements concurrent task execution using ThreadPoolExecutor with:
- Worker registration and heartbeat mechanism
- Graceful shutdown with signal handling
- Task timeout enforcement
- Automatic task recovery on worker failure
- Thread-safe task execution

Design Decisions:
- ThreadPoolExecutor for managed thread pool (vs manual threading)
- One worker ID per pool (not per thread) for simpler tracking
- Heartbeat mechanism to detect worker failures
- Signal handlers for graceful shutdown (SIGTERM, SIGINT)
- Task-level timeouts using threading.Timer
- Connection pool sharing across threads (redis-py is thread-safe)
"""

import signal
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, Future
from datetime import datetime
from typing import Any, Callable, Dict, Optional

from src.redis_client.connection import RedisClient
from src.redis_client.operations import LuaScriptManager
from src.scheduler.algorithms import Scheduler
from src.scheduler.dependencies import DependencyResolver
from src.scheduler.queue import PriorityQueueManager
from src.scheduler.task import Priority, Task, TaskResult, TaskStatus
from src.utils.config import Settings, WorkerConfig
from src.utils.exceptions import TaskExecutionError, TaskTimeoutError
from src.utils.logger import TaskContext, WorkerContext, get_logger

logger = get_logger(__name__)


class TaskExecutor:
    """
    Executes individual tasks with timeout and error handling.
    
    Handles the actual task execution logic, including:
    - Timeout enforcement
    - Exception handling
    - Result capture
    - Metrics tracking
    """

    def __init__(self, timeout: int = 300):
        """
        Initialize task executor.
        
        Args:
            timeout: Default timeout in seconds
        """
        self.default_timeout = timeout

    def execute(self, task: Task, executor_func: Callable) -> TaskResult:
        """
        Execute a task with timeout.
        
        Args:
            task: Task to execute
            executor_func: Function that executes the task payload
        
        Returns:
            TaskResult with execution outcome
        """
        start_time = time.time()
        
        with TaskContext(task.task_id):
            # Handle priority as either enum or int for backward compatibility
            priority_name = task.priority.name if isinstance(task.priority, Priority) else str(task.priority)
            
            logger.info(
                f"Executing task",
                extra={
                    "task_type": task.task_type,
                    "priority": priority_name,
                    "timeout": task.timeout
                }
            )
            
            try:
                # Execute with timeout
                timeout_value = task.timeout or self.default_timeout
                result_data = self._execute_with_timeout(
                    executor_func,
                    task,
                    timeout_value
                )
                
                execution_time = (time.time() - start_time) * 1000
                
                logger.info(
                    f"Task completed successfully",
                    extra={"execution_time_ms": execution_time}
                )
                
                return TaskResult(
                    task_id=task.task_id,
                    status=TaskStatus.COMPLETED,
                    result=result_data,
                    execution_time_ms=execution_time,
                    retry_count=task.retry_count,
                    completed_at=datetime.utcnow()
                )
                
            except TimeoutError:
                execution_time = (time.time() - start_time) * 1000
                error_msg = f"Task timed out after {task.timeout}s"
                
                logger.error(error_msg)
                
                return TaskResult(
                    task_id=task.task_id,
                    status=TaskStatus.FAILED,
                    error=error_msg,
                    execution_time_ms=execution_time,
                    retry_count=task.retry_count
                )
                
            except Exception as e:
                execution_time = (time.time() - start_time) * 1000
                error_msg = f"Task execution failed: {str(e)}"
                
                logger.error(error_msg, exc_info=True)
                
                return TaskResult(
                    task_id=task.task_id,
                    status=TaskStatus.FAILED,
                    error=error_msg,
                    execution_time_ms=execution_time,
                    retry_count=task.retry_count
                )

    def _execute_with_timeout(
        self,
        func: Callable,
        task: Task,
        timeout: int
    ) -> Any:
        """
        Execute function with timeout enforcement.
        
        Args:
            func: Function to execute
            task: Task being executed
            timeout: Timeout in seconds
        
        Returns:
            Function result
        
        Raises:
            TimeoutError: If execution exceeds timeout
        """
        result = [None]
        exception = [None]
        done_event = threading.Event()
        
        def worker():
            try:
                result[0] = func(task)
            except Exception as e:
                exception[0] = e
            finally:
                done_event.set()
        
        thread = threading.Thread(target=worker, daemon=True)
        thread.start()
        
        # Wait for completion or timeout
        if not done_event.wait(timeout=timeout):
            raise TimeoutError(f"Execution exceeded {timeout}s timeout")
        
        # Check for exceptions
        if exception[0]:
            raise exception[0]
        
        return result[0]


class WorkerPool:
    """
    Thread pool for concurrent task execution.
    
    Manages a pool of worker threads that continuously pull and execute
    tasks from the priority queues.
    """

    def __init__(
        self,
        settings: Settings,
        redis_client: RedisClient,
        script_manager: LuaScriptManager,
        queue_manager: PriorityQueueManager,
        scheduler: Scheduler,
        dependency_resolver: DependencyResolver,
        task_executor_func: Optional[Callable] = None
    ):
        """
        Initialize worker pool.
        
        Args:
            settings: Application settings
            redis_client: Redis client instance
            script_manager: Lua script manager
            queue_manager: Queue manager
            scheduler: Scheduler instance
            dependency_resolver: Dependency resolver
            task_executor_func: Optional custom task executor function
        """
        self.settings = settings
        self.worker_config: WorkerConfig = settings.worker
        self.redis = redis_client
        self.scripts = script_manager
        self.queue_manager = queue_manager
        self.scheduler = scheduler
        self.dependency_resolver = dependency_resolver
        
        # Worker identification
        self.worker_id = f"worker-{uuid.uuid4().hex[:8]}"
        
        # Thread pool
        self.executor = ThreadPoolExecutor(
            max_workers=self.worker_config.pool_size,
            thread_name_prefix=f"{self.worker_id}-thread"
        )
        
        # Task executor
        self.task_executor = TaskExecutor(
            timeout=settings.task.default_timeout
        )
        self.task_executor_func = task_executor_func or self._default_task_executor
        
        # Shutdown management
        self.shutdown_event = threading.Event()
        self.heartbeat_thread: Optional[threading.Thread] = None
        self.polling_thread: Optional[threading.Thread] = None
        
        # Statistics
        self.tasks_executed = 0
        self.tasks_failed = 0
        
        logger.info(
            f"Worker pool initialized",
            extra={
                "worker_id": self.worker_id,
                "pool_size": self.worker_config.pool_size
            }
        )

    def start(self) -> None:
        """
        Start the worker pool.
        
        Begins:
        - Worker registration
        - Heartbeat thread
        - Task polling loop
        """
        with WorkerContext(self.worker_id):
            logger.info("Starting worker pool")
            
            # Register signal handlers for graceful shutdown
            signal.signal(signal.SIGTERM, self._signal_handler)
            signal.signal(signal.SIGINT, self._signal_handler)
            
            # Register worker
            self._register_worker()
            
            # Start heartbeat thread
            self.heartbeat_thread = threading.Thread(
                target=self._heartbeat_loop,
                daemon=True,
                name=f"{self.worker_id}-heartbeat"
            )
            self.heartbeat_thread.start()
            
            # Start main polling loop in a thread
            self.polling_thread = threading.Thread(
                target=self._polling_loop,
                daemon=True,
                name=f"{self.worker_id}-polling"
            )
            self.polling_thread.start()
            
            logger.info(f"Worker pool started: {self.worker_id}")

    def _polling_loop(self) -> None:
        """
        Main polling loop - continuously fetch and execute tasks.
        """
        with WorkerContext(self.worker_id):
            logger.info("Starting task polling loop")
            
            while not self.shutdown_event.is_set():
                try:
                    # Try to claim a task
                    task = self.scheduler.select_next_task(self.worker_id)
                    
                    if task:
                        # Submit task for execution
                        future: Future = self.executor.submit(
                            self._execute_task,
                            task
                        )
                        
                        # Add completion callback with proper closure
                        # Use default argument to capture current task value
                        future.add_done_callback(
                            lambda f, t=task: self._on_task_complete(f, t)
                        )
                    else:
                        # No task available, wait before polling again
                        time.sleep(self.worker_config.poll_interval)
                        
                except Exception as e:
                    logger.error(f"Error in polling loop: {str(e)}", exc_info=True)
                    time.sleep(self.worker_config.poll_interval)
            
            logger.info("Exiting polling loop")

    def _execute_task(self, task: Task) -> TaskResult:
        """
        Execute a single task.
        
        Args:
            task: Task to execute
        
        Returns:
            TaskResult
        """
        with TaskContext(task.task_id):
            # Execute task
            result = self.task_executor.execute(task, self.task_executor_func)
            
            # Update task in Redis
            current_time = time.time()
            
            if result.status == TaskStatus.COMPLETED:
                # Mark as completed
                self.scripts.transition_state(
                    task.task_id,
                    TaskStatus.RUNNING,
                    TaskStatus.COMPLETED,
                    current_time
                )
                
                # Resolve dependencies
                self.dependency_resolver.resolve_on_completion(task.task_id)
                
                self.tasks_executed += 1
                
            else:
                # Mark as failed
                self.scripts.transition_state(
                    task.task_id,
                    TaskStatus.RUNNING,
                    TaskStatus.FAILED,
                    current_time,
                    result.error or "Unknown error"
                )
                
                # Check if should retry
                if task.should_retry():
                    self._schedule_retry(task)
                
                self.tasks_failed += 1
            
            return result

    def _on_task_complete(self, future: Future, task: Task) -> None:
        """
        Callback when task execution completes.
        
        Args:
            future: Future object
            task: Task that was executed
        """
        if not task:
            logger.error("Task completion callback received None task")
            return
            
        try:
            result = future.result()
            logger.debug(
                f"Task execution callback completed",
                extra={
                    "task_id": task.task_id,
                    "status": result.status
                }
            )
        except Exception as e:
            logger.error(
                f"Error in task completion callback: {str(e)}",
                extra={"task_id": task.task_id},
                exc_info=True
            )

    def _schedule_retry(self, task: Task) -> None:
        """
        Schedule task for retry with exponential backoff.
        
        Args:
            task: Task to retry
        """
        retry_count = task.retry_count + 1
        backoff_seconds = task.retry_config.calculate_backoff(retry_count)
        
        logger.info(
            f"Scheduling retry for task {task.task_id}",
            extra={
                "retry_count": retry_count,
                "backoff_seconds": backoff_seconds,
                "max_attempts": task.retry_config.max_attempts
            }
        )
        
        # Update task for retry
        task.retry_count = retry_count
        task.status = TaskStatus.READY
        task.scheduled_for = datetime.utcnow()
        task.scheduled_for = task.scheduled_for.replace(
            second=task.scheduled_for.second + backoff_seconds
        )
        task.error = None
        
        # Re-enqueue
        self.queue_manager.enqueue(task)

    def _default_task_executor(self, task: Task) -> Dict[str, Any]:
        """
        Default task executor - override this for custom task execution.
        
        Args:
            task: Task to execute
        
        Returns:
            Task result dictionary
        """
        logger.info(
            f"Executing task (default executor)",
            extra={"payload": task.payload}
        )
        
        # Simulate work
        time.sleep(0.1)
        
        return {
            "status": "success",
            "message": f"Task {task.task_id} executed",
            "payload_echo": task.payload
        }

    def _heartbeat_loop(self) -> None:
        """
        Heartbeat loop - periodically update worker liveness.
        """
        with WorkerContext(self.worker_id):
            logger.info("Starting heartbeat loop")
            
            while not self.shutdown_event.is_set():
                try:
                    self._send_heartbeat()
                    time.sleep(self.worker_config.heartbeat_interval)
                except Exception as e:
                    logger.error(f"Error sending heartbeat: {str(e)}")

            logger.info("Heartbeat loop stopped")

    def _send_heartbeat(self) -> None:
        """Send heartbeat to Redis."""
        heartbeat_key = f"worker:{self.worker_id}:heartbeat"
        current_time = time.time()
        
        try:
            self.redis.client.setex(
                heartbeat_key,
                self.worker_config.heartbeat_timeout,
                str(current_time)
            )
        except Exception as e:
            logger.error(f"Failed to send heartbeat: {str(e)}")

    def _register_worker(self) -> None:
        """Register worker in Redis."""
        worker_key = f"worker:{self.worker_id}"
        
        worker_info = {
            "worker_id": self.worker_id,
            "pool_size": str(self.worker_config.pool_size),
            "started_at": datetime.utcnow().isoformat(),
            "status": "active"
        }
        
        try:
            self.redis.client.hset(worker_key, mapping=worker_info)
            self.redis.client.sadd("workers", self.worker_id)
            logger.info(f"Worker registered: {self.worker_id}")
        except Exception as e:
            logger.error(f"Failed to register worker: {str(e)}")

    def _unregister_worker(self) -> None:
        """Unregister worker from Redis."""
        worker_key = f"worker:{self.worker_id}"
        heartbeat_key = f"worker:{self.worker_id}:heartbeat"
        
        try:
            self.redis.client.delete(worker_key, heartbeat_key)
            self.redis.client.srem("workers", self.worker_id)
            logger.info(f"Worker unregistered: {self.worker_id}")
        except Exception as e:
            logger.error(f"Failed to unregister worker: {str(e)}")

    def _signal_handler(self, signum: int, frame) -> None:
        """
        Handle shutdown signals.
        
        Args:
            signum: Signal number
            frame: Current stack frame
        """
        logger.warning(f"Received signal {signum}, initiating graceful shutdown")
        self.shutdown()

    def shutdown(self) -> None:
        """
        Gracefully shutdown the worker pool.
        
        - Stop accepting new tasks
        - Wait for in-flight tasks to complete
        - Unregister worker
        """
        with WorkerContext(self.worker_id):
            logger.info("Shutting down worker pool")
            
            # Signal shutdown
            self.shutdown_event.set()
            
            # Wait for threads to complete
            if self.heartbeat_thread and self.heartbeat_thread.is_alive():
                logger.info("Waiting for heartbeat thread to complete")
                self.heartbeat_thread.join(timeout=5)
            
            if self.polling_thread and self.polling_thread.is_alive():
                logger.info("Waiting for polling thread to complete")
                self.polling_thread.join(timeout=5)
            
            # Wait for in-flight tasks
            logger.info("Waiting for in-flight tasks to complete")
            self.executor.shutdown(
                wait=True,
                cancel_futures=False
            )
            
            # Unregister worker
            self._unregister_worker()
            
            # Log final statistics
            logger.info(
                "Worker pool shutdown complete",
                extra={
                    "tasks_executed": self.tasks_executed,
                    "tasks_failed": self.tasks_failed,
                    "success_rate": (
                        self.tasks_executed / (self.tasks_executed + self.tasks_failed)
                        if (self.tasks_executed + self.tasks_failed) > 0
                        else 0
                    )
                }
            )

    def get_stats(self) -> Dict[str, Any]:
        """Get worker pool statistics."""
        return {
            "worker_id": self.worker_id,
            "pool_size": self.worker_config.pool_size,
            "tasks_executed": self.tasks_executed,
            "tasks_failed": self.tasks_failed,
            "is_shutdown": self.shutdown_event.is_set()
        }
