"""
Integration Test - Full Task Lifecycle.

Tests the complete flow from task submission to execution using real Redis.
Requires Redis to be running (via Docker or local install).
"""

import pytest
import time
import redis
from datetime import datetime, timedelta

from src.redis_client.connection import RedisClient
from src.redis_client.operations import LuaScriptManager
from src.scheduler.queue import PriorityQueueManager
from src.scheduler.master import MasterScheduler
from src.scheduler.worker import WorkerPool
from src.scheduler.algorithms import Scheduler
from src.scheduler.dependencies import DependencyResolver
from src.scheduler.task import TaskSubmission, Priority, TaskStatus
from src.utils.config import get_settings, RedisConfig, WorkerConfig, QueueConfig


@pytest.fixture(scope="module")
def redis_client():
    """Create Redis client for testing."""
    config = RedisConfig(
        host="localhost",
        port=6379,
        db=15  # Use separate DB for testing
    )
    
    client = RedisClient(config)
    
    # Verify connection
    try:
        client.ping()
    except redis.ConnectionError:
        pytest.skip("Redis not available for integration tests")
    
    yield client
    
    # Cleanup: flush test database
    client.client.flushdb()
    client.close()


@pytest.fixture
def script_manager(redis_client):
    """Create script manager."""
    manager = LuaScriptManager(redis_client)
    manager.load_all_scripts()
    return manager


@pytest.fixture
def queue_manager(redis_client, script_manager):
    """Create queue manager."""
    config = QueueConfig()
    return PriorityQueueManager(redis_client, script_manager, config)


@pytest.fixture
def scheduler(queue_manager):
    """Create scheduler."""
    config = QueueConfig()
    return Scheduler(queue_manager, config)


@pytest.fixture
def dependency_resolver(redis_client, script_manager):
    """Create dependency resolver."""
    return DependencyResolver(redis_client, script_manager)


@pytest.fixture
def master_scheduler(redis_client, script_manager, queue_manager, dependency_resolver):
    """Create master scheduler (without starting background threads)."""
    settings = get_settings()
    
    master = MasterScheduler(
        redis_client=redis_client,
        script_manager=script_manager,
        queue_manager=queue_manager,
        dependency_resolver=dependency_resolver,
        config=settings
    )
    
    # Don't start background threads for tests
    yield master
    
    # Cleanup
    master.shutdown()


class TestTaskLifecycle:
    """Test complete task lifecycle."""
    
    def test_submit_and_retrieve_task(self, master_scheduler, queue_manager):
        """Test basic task submission and retrieval."""
        # Submit task
        submission = TaskSubmission(
            task_type="test_task",
            payload={"key": "value"},
            priority=Priority.HIGH
        )
        
        task = master_scheduler.submit_task(submission)
        
        assert task.task_id is not None
        assert task.task_type == "test_task"
        assert task.status == TaskStatus.READY
        assert task.priority == Priority.HIGH
        
        # Retrieve task
        retrieved = queue_manager.get_task(task.task_id)
        assert retrieved is not None
        assert retrieved.task_id == task.task_id
        assert retrieved.task_type == task.task_type
    
    def test_task_with_dependencies(self, master_scheduler, queue_manager):
        """Test task with dependencies."""
        # Submit first task (no dependencies)
        task1_submission = TaskSubmission(
            task_type="task_1",
            payload={"step": 1}
        )
        task1 = master_scheduler.submit_task(task1_submission)
        
        # Submit second task depending on first
        task2_submission = TaskSubmission(
            task_type="task_2",
            payload={"step": 2},
            dependencies=[task1.task_id]
        )
        task2 = master_scheduler.submit_task(task2_submission)
        
        # Task 1 should be ready
        retrieved1 = queue_manager.get_task(task1.task_id)
        assert retrieved1.status == TaskStatus.READY
        assert retrieved1.pending_dependencies == 0
        
        # Task 2 should be pending
        retrieved2 = queue_manager.get_task(task2.task_id)
        assert retrieved2.status == TaskStatus.PENDING
        assert retrieved2.pending_dependencies == 1
    
    def test_scheduled_task(self, master_scheduler, queue_manager):
        """Test task scheduled for future execution."""
        # Schedule task for 5 seconds from now
        scheduled_for = datetime.utcnow() + timedelta(seconds=5)
        
        submission = TaskSubmission(
            task_type="scheduled_task",
            payload={"scheduled": True},
            scheduled_for=scheduled_for
        )
        
        task = master_scheduler.submit_task(submission)
        
        # Task should be pending (not ready yet)
        retrieved = queue_manager.get_task(task.task_id)
        assert retrieved.status == TaskStatus.PENDING
        assert not retrieved.can_execute()
    
    def test_duplicate_task_detection(self, master_scheduler):
        """Test deduplication of tasks."""
        # Submit task with dedup key
        submission = TaskSubmission(
            task_type="dedup_task",
            payload={"key": "value"},
            dedup_key="test_dedup_key"
        )
        
        task1 = master_scheduler.submit_task(submission)
        
        # Submit duplicate
        from src.utils.exceptions import DuplicateTaskError
        with pytest.raises(DuplicateTaskError):
            task2 = master_scheduler.submit_task(submission)
    
    def test_rate_limiting(self, master_scheduler):
        """Test rate limiting."""
        from src.utils.exceptions import RateLimitExceededError
        
        # Submit tasks with same rate limit key
        submissions = [
            TaskSubmission(
                task_type=f"rate_limited_task_{i}",
                payload={"index": i},
                rate_limit_key="test_rate_limit"
            )
            for i in range(20)  # Try to submit 20 tasks
        ]
        
        # Should succeed for first few tasks, then fail
        succeeded = 0
        failed = 0
        
        for submission in submissions:
            try:
                master_scheduler.submit_task(submission)
                succeeded += 1
            except RateLimitExceededError:
                failed += 1
        
        # Some should succeed, some should fail
        assert succeeded > 0
        assert failed > 0
    
    def test_queue_stats(self, master_scheduler, queue_manager):
        """Test queue statistics."""
        # Submit multiple tasks with different priorities
        for priority in [Priority.CRITICAL, Priority.HIGH, Priority.NORMAL]:
            for i in range(3):
                submission = TaskSubmission(
                    task_type=f"task_{priority.name}_{i}",
                    payload={"priority": priority.name},
                    priority=priority
                )
                master_scheduler.submit_task(submission)
        
        # Get stats
        stats = queue_manager.get_queue_stats()
        
        assert stats["total_pending"] >= 9
        assert len(stats["queues"]) == 5  # 5 priority levels


class TestWorkerExecution:
    """Test worker task execution (if worker pool can be started)."""
    
    def test_worker_task_execution(
        self,
        redis_client,
        script_manager,
        scheduler,
        master_scheduler,
        queue_manager
    ):
        """Test that worker can execute a task."""
        # Submit a simple task
        submission = TaskSubmission(
            task_type="worker_test_task",
            payload={"test": True},
            priority=Priority.HIGH
        )
        
        task = master_scheduler.submit_task(submission)
        assert task.status == TaskStatus.READY
        
        # Start worker pool
        worker_config = WorkerConfig(
            pool_size=1,
            polling_interval=0.1
        )
        
        worker_pool = WorkerPool(
            redis_client=redis_client,
            script_manager=script_manager,
            scheduler=scheduler,
            config=worker_config
        )
        
        worker_pool.start()
        
        # Wait for task to be processed
        time.sleep(2)
        
        # Check task status
        final_task = queue_manager.get_task(task.task_id)
        
        # Task should be completed or running
        assert final_task.status in [TaskStatus.COMPLETED, TaskStatus.RUNNING]
        
        # Cleanup
        worker_pool.shutdown()


if __name__ == "__main__":
    pytest.main([__file__, "-v", "-s"])
