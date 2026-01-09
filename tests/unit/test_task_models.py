"""
Unit Tests for Task Models.

Tests the core task data structures and validation logic.
"""

import pytest
from datetime import datetime, timedelta
from src.scheduler.task import (
    Task,
    TaskStatus,
    Priority,
    RetryConfig,
    TaskSubmission,
    TaskResult
)


class TestTaskStatus:
    """Test TaskStatus enum."""
    
    def test_all_statuses_exist(self):
        """Verify all expected task statuses exist."""
        assert TaskStatus.PENDING
        assert TaskStatus.READY
        assert TaskStatus.RUNNING
        assert TaskStatus.COMPLETED
        assert TaskStatus.FAILED
        assert TaskStatus.CANCELLED
        assert TaskStatus.DEAD_LETTER


class TestPriority:
    """Test Priority enum."""
    
    def test_priority_values(self):
        """Test priority numeric values."""
        assert Priority.CRITICAL.value == 0
        assert Priority.HIGH.value == 1
        assert Priority.NORMAL.value == 2
        assert Priority.LOW.value == 3
        assert Priority.BACKGROUND.value == 4
    
    def test_priority_ordering(self):
        """Test that priorities can be compared."""
        assert Priority.CRITICAL < Priority.HIGH
        assert Priority.HIGH < Priority.NORMAL
        assert Priority.NORMAL < Priority.LOW
        assert Priority.LOW < Priority.BACKGROUND


class TestRetryConfig:
    """Test RetryConfig model."""
    
    def test_default_config(self):
        """Test default retry configuration."""
        config = RetryConfig()
        assert config.max_retries == 3
        assert config.initial_backoff == 1.0
        assert config.max_backoff == 300.0
        assert config.backoff_multiplier == 2.0
        assert config.jitter_enabled is True
    
    def test_calculate_backoff_no_jitter(self):
        """Test backoff calculation without jitter."""
        config = RetryConfig(jitter_enabled=False)
        
        # First retry: 1 * 2^0 = 1
        assert config.calculate_backoff(0) == 1.0
        
        # Second retry: 1 * 2^1 = 2
        assert config.calculate_backoff(1) == 2.0
        
        # Third retry: 1 * 2^2 = 4
        assert config.calculate_backoff(2) == 4.0
    
    def test_calculate_backoff_with_jitter(self):
        """Test backoff calculation with jitter."""
        config = RetryConfig(jitter_enabled=True)
        
        # Should be between 0 and expected value
        backoff = config.calculate_backoff(1)
        assert 0 <= backoff <= 2.0
    
    def test_max_backoff_limit(self):
        """Test that backoff doesn't exceed max."""
        config = RetryConfig(max_backoff=10.0, jitter_enabled=False)
        
        # Would be 2^10 = 1024, but capped at 10
        assert config.calculate_backoff(10) == 10.0


class TestTask:
    """Test Task model."""
    
    def test_create_task_minimal(self):
        """Test creating task with minimal fields."""
        task = Task(
            task_id="test-123",
            task_type="test_task",
            payload={"key": "value"}
        )
        
        assert task.task_id == "test-123"
        assert task.task_type == "test_task"
        assert task.payload == {"key": "value"}
        assert task.priority == Priority.NORMAL  # default
        assert task.status == TaskStatus.PENDING  # default
        assert task.timeout == 300  # default
    
    def test_create_task_with_all_fields(self):
        """Test creating task with all fields."""
        now = datetime.utcnow()
        scheduled = now + timedelta(hours=1)
        
        task = Task(
            task_id="test-456",
            task_type="complex_task",
            payload={"data": [1, 2, 3]},
            priority=Priority.HIGH,
            status=TaskStatus.READY,
            timeout=600,
            dependencies=["task-1", "task-2"],
            pending_dependencies=2,
            retry_config=RetryConfig(max_retries=5),
            retry_count=1,
            scheduled_for=scheduled,
            created_at=now,
            worker_id="worker-1"
        )
        
        assert task.task_id == "test-456"
        assert task.priority == Priority.HIGH
        assert task.dependencies == ["task-1", "task-2"]
        assert task.pending_dependencies == 2
        assert task.retry_config.max_retries == 5
        assert task.scheduled_for == scheduled
    
    def test_task_validation_dependencies(self):
        """Test task validation for dependencies."""
        # Too many dependencies should fail
        with pytest.raises(ValueError):
            Task(
                task_id="test",
                task_type="test",
                payload={},
                dependencies=[f"task-{i}" for i in range(101)]  # >100
            )
    
    def test_task_validation_payload_size(self):
        """Test task validation for payload size."""
        # 2MB payload should fail (limit is 1MB)
        large_payload = {"data": "x" * (2 * 1024 * 1024)}
        
        with pytest.raises(ValueError):
            Task(
                task_id="test",
                task_type="test",
                payload=large_payload
            )
    
    def test_can_execute(self):
        """Test can_execute logic."""
        # Pending task with no dependencies
        task = Task(
            task_id="test",
            task_type="test",
            payload={},
            status=TaskStatus.READY
        )
        assert task.can_execute() is True
        
        # Task with pending dependencies
        task.pending_dependencies = 1
        assert task.can_execute() is False
        
        # Scheduled task not yet due
        task.pending_dependencies = 0
        task.scheduled_for = datetime.utcnow() + timedelta(hours=1)
        assert task.can_execute() is False
        
        # Scheduled task now due
        task.scheduled_for = datetime.utcnow() - timedelta(seconds=1)
        assert task.can_execute() is True
    
    def test_should_retry(self):
        """Test should_retry logic."""
        task = Task(
            task_id="test",
            task_type="test",
            payload={},
            retry_config=RetryConfig(max_retries=3),
            retry_count=0
        )
        
        # Should retry on first failure
        assert task.should_retry() is True
        
        # After 3 retries, should not retry
        task.retry_count = 3
        assert task.should_retry() is False
        
        # Even with retries left, max_retries=0 means no retry
        task.retry_config.max_retries = 0
        task.retry_count = 0
        assert task.should_retry() is False
    
    def test_to_redis_hash(self):
        """Test serialization to Redis hash."""
        task = Task(
            task_id="test",
            task_type="test_task",
            payload={"key": "value"},
            priority=Priority.HIGH,
            timeout=600
        )
        
        hash_dict = task.to_redis_hash()
        
        assert hash_dict["task_id"] == "test"
        assert hash_dict["task_type"] == "test_task"
        assert "payload" in hash_dict
        assert hash_dict["priority"] == "1"  # HIGH
        assert hash_dict["timeout"] == "600"
    
    def test_from_redis_hash(self):
        """Test deserialization from Redis hash."""
        now = datetime.utcnow()
        
        hash_dict = {
            "task_id": "test",
            "task_type": "test_task",
            "payload": '{"key": "value"}',
            "priority": "1",
            "status": "ready",
            "timeout": "600",
            "dependencies": '["task-1"]',
            "pending_dependencies": "1",
            "retry_count": "2",
            "created_at": now.isoformat(),
        }
        
        task = Task.from_redis_hash(hash_dict)
        
        assert task.task_id == "test"
        assert task.task_type == "test_task"
        assert task.payload == {"key": "value"}
        assert task.priority == Priority.HIGH
        assert task.status == TaskStatus.READY
        assert task.dependencies == ["task-1"]
        assert task.retry_count == 2


class TestTaskSubmission:
    """Test TaskSubmission model."""
    
    def test_create_submission(self):
        """Test creating task submission."""
        submission = TaskSubmission(
            task_type="test_task",
            payload={"key": "value"}
        )
        
        assert submission.task_type == "test_task"
        assert submission.payload == {"key": "value"}
        assert submission.priority == Priority.NORMAL
        assert submission.timeout == 300
        assert submission.max_retries == 3
    
    def test_submission_validation(self):
        """Test submission validation."""
        # Empty task_type should fail
        with pytest.raises(ValueError):
            TaskSubmission(
                task_type="",
                payload={}
            )
        
        # Invalid timeout should fail
        with pytest.raises(ValueError):
            TaskSubmission(
                task_type="test",
                payload={},
                timeout=0  # Must be >= 1
            )


class TestTaskResult:
    """Test TaskResult model."""
    
    def test_create_success_result(self):
        """Test creating successful result."""
        result = TaskResult(
            task_id="test",
            status=TaskStatus.COMPLETED,
            result={"output": "success"}
        )
        
        assert result.task_id == "test"
        assert result.status == TaskStatus.COMPLETED
        assert result.result == {"output": "success"}
        assert result.error is None
    
    def test_create_failure_result(self):
        """Test creating failure result."""
        result = TaskResult(
            task_id="test",
            status=TaskStatus.FAILED,
            error="Task execution failed"
        )
        
        assert result.task_id == "test"
        assert result.status == TaskStatus.FAILED
        assert result.error == "Task execution failed"
        assert result.result is None


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
