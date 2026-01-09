"""
Unit Tests for Dependency Resolver.

Tests DAG dependency validation and cycle detection.
"""

import pytest
from unittest.mock import Mock, MagicMock
from src.scheduler.dependencies import DependencyResolver
from src.scheduler.task import Task, TaskStatus, Priority
from src.utils.exceptions import CircularDependencyError, DependencyNotFoundError


class TestDependencyResolver:
    """Test DependencyResolver class."""
    
    @pytest.fixture
    def mock_redis(self):
        """Create mock Redis client."""
        return Mock()
    
    @pytest.fixture
    def mock_scripts(self):
        """Create mock script manager."""
        return Mock()
    
    @pytest.fixture
    def resolver(self, mock_redis, mock_scripts):
        """Create dependency resolver with mocks."""
        return DependencyResolver(mock_redis, mock_scripts)
    
    def test_validate_no_dependencies(self, resolver, mock_redis):
        """Test validation with no dependencies."""
        task = Task(
            task_id="task-1",
            task_type="test",
            payload={},
            dependencies=[]
        )
        
        # Should succeed
        resolver.validate_dependencies(task)
    
    def test_validate_existing_dependencies(self, resolver, mock_redis):
        """Test validation with existing dependencies."""
        task = Task(
            task_id="task-3",
            task_type="test",
            payload={},
            dependencies=["task-1", "task-2"]
        )
        
        # Mock Redis to return existing tasks
        def mock_hgetall(key):
            if key == "task:task-1":
                return {
                    "task_id": "task-1",
                    "status": "completed",
                    "task_type": "test",
                    "payload": "{}",
                    "priority": "2",
                    "timeout": "300",
                    "dependencies": "[]",
                    "pending_dependencies": "0",
                    "retry_count": "0",
                    "created_at": "2024-01-01T00:00:00"
                }
            elif key == "task:task-2":
                return {
                    "task_id": "task-2",
                    "status": "ready",
                    "task_type": "test",
                    "payload": "{}",
                    "priority": "2",
                    "timeout": "300",
                    "dependencies": "[]",
                    "pending_dependencies": "0",
                    "retry_count": "0",
                    "created_at": "2024-01-01T00:00:00"
                }
            return None
        
        mock_redis.hgetall.side_effect = mock_hgetall
        
        # Should succeed
        resolver.validate_dependencies(task)
    
    def test_validate_missing_dependency(self, resolver, mock_redis):
        """Test validation fails with missing dependency."""
        task = Task(
            task_id="task-2",
            task_type="test",
            payload={},
            dependencies=["task-1"]
        )
        
        # Mock Redis to return None (task not found)
        mock_redis.hgetall.return_value = None
        
        # Should raise exception
        with pytest.raises(DependencyNotFoundError):
            resolver.validate_dependencies(task)
    
    def test_detect_simple_cycle(self, resolver, mock_redis):
        """Test cycle detection for simple cycle: A -> B -> A."""
        task_a = Task(
            task_id="task-a",
            task_type="test",
            payload={},
            dependencies=["task-b"]
        )
        
        # Mock Redis to return circular dependency
        def mock_hgetall(key):
            if key == "task:task-b":
                return {
                    "task_id": "task-b",
                    "status": "pending",
                    "task_type": "test",
                    "payload": "{}",
                    "priority": "2",
                    "timeout": "300",
                    "dependencies": '["task-a"]',  # Points back to A
                    "pending_dependencies": "1",
                    "retry_count": "0",
                    "created_at": "2024-01-01T00:00:00"
                }
            return None
        
        mock_redis.hgetall.side_effect = mock_hgetall
        
        # Should detect cycle
        with pytest.raises(CircularDependencyError) as exc_info:
            resolver.validate_dependencies(task_a)
        
        assert "task-a" in str(exc_info.value)
        assert "task-b" in str(exc_info.value)
    
    def test_detect_complex_cycle(self, resolver, mock_redis):
        """Test cycle detection for complex cycle: A -> B -> C -> A."""
        task_a = Task(
            task_id="task-a",
            task_type="test",
            payload={},
            dependencies=["task-b"]
        )
        
        # Mock Redis to return complex cycle
        def mock_hgetall(key):
            if key == "task:task-b":
                return {
                    "task_id": "task-b",
                    "status": "pending",
                    "task_type": "test",
                    "payload": "{}",
                    "priority": "2",
                    "timeout": "300",
                    "dependencies": '["task-c"]',
                    "pending_dependencies": "1",
                    "retry_count": "0",
                    "created_at": "2024-01-01T00:00:00"
                }
            elif key == "task:task-c":
                return {
                    "task_id": "task-c",
                    "status": "pending",
                    "task_type": "test",
                    "payload": "{}",
                    "priority": "2",
                    "timeout": "300",
                    "dependencies": '["task-a"]',  # Points back to A
                    "pending_dependencies": "1",
                    "retry_count": "0",
                    "created_at": "2024-01-01T00:00:00"
                }
            return None
        
        mock_redis.hgetall.side_effect = mock_hgetall
        
        # Should detect cycle
        with pytest.raises(CircularDependencyError) as exc_info:
            resolver.validate_dependencies(task_a)
        
        error_msg = str(exc_info.value)
        assert "task-a" in error_msg
        assert "task-b" in error_msg
        assert "task-c" in error_msg
    
    def test_no_cycle_in_dag(self, resolver, mock_redis):
        """Test that valid DAG doesn't trigger cycle detection."""
        #     A
        #    / \
        #   B   C
        #    \ /
        #     D
        task_a = Task(
            task_id="task-a",
            task_type="test",
            payload={},
            dependencies=["task-b", "task-c"]
        )
        
        def mock_hgetall(key):
            if key == "task:task-b":
                return {
                    "task_id": "task-b",
                    "status": "pending",
                    "task_type": "test",
                    "payload": "{}",
                    "priority": "2",
                    "timeout": "300",
                    "dependencies": '["task-d"]',
                    "pending_dependencies": "1",
                    "retry_count": "0",
                    "created_at": "2024-01-01T00:00:00"
                }
            elif key == "task:task-c":
                return {
                    "task_id": "task-c",
                    "status": "pending",
                    "task_type": "test",
                    "payload": "{}",
                    "priority": "2",
                    "timeout": "300",
                    "dependencies": '["task-d"]',
                    "pending_dependencies": "1",
                    "retry_count": "0",
                    "created_at": "2024-01-01T00:00:00"
                }
            elif key == "task:task-d":
                return {
                    "task_id": "task-d",
                    "status": "ready",
                    "task_type": "test",
                    "payload": "{}",
                    "priority": "2",
                    "timeout": "300",
                    "dependencies": '[]',
                    "pending_dependencies": "0",
                    "retry_count": "0",
                    "created_at": "2024-01-01T00:00:00"
                }
            return None
        
        mock_redis.hgetall.side_effect = mock_hgetall
        
        # Should succeed (no cycle)
        resolver.validate_dependencies(task_a)
    
    def test_resolve_on_completion(self, resolver, mock_scripts, mock_redis):
        """Test dependency resolution on task completion."""
        mock_scripts.resolve_dependencies.return_value = ["task-2", "task-3"]
        
        promoted = resolver.resolve_on_completion("task-1")
        
        assert promoted == ["task-2", "task-3"]
        mock_scripts.resolve_dependencies.assert_called_once_with("task-1")
    
    def test_get_dependency_status(self, resolver, mock_redis):
        """Test getting dependency status."""
        # Mock Redis to return task with dependencies
        def mock_hgetall(key):
            if key == "task:task-main":
                return {
                    "task_id": "task-main",
                    "status": "pending",
                    "task_type": "test",
                    "payload": "{}",
                    "priority": "2",
                    "timeout": "300",
                    "dependencies": '["dep-1", "dep-2"]',
                    "pending_dependencies": "1",
                    "retry_count": "0",
                    "created_at": "2024-01-01T00:00:00"
                }
            elif key == "task:dep-1":
                return {
                    "task_id": "dep-1",
                    "status": "completed",
                    "task_type": "test",
                    "payload": "{}",
                    "priority": "2",
                    "timeout": "300",
                    "dependencies": "[]",
                    "pending_dependencies": "0",
                    "retry_count": "0",
                    "created_at": "2024-01-01T00:00:00"
                }
            elif key == "task:dep-2":
                return {
                    "task_id": "dep-2",
                    "status": "running",
                    "task_type": "test",
                    "payload": "{}",
                    "priority": "2",
                    "timeout": "300",
                    "dependencies": "[]",
                    "pending_dependencies": "0",
                    "retry_count": "0",
                    "created_at": "2024-01-01T00:00:00"
                }
            return None
        
        mock_redis.hgetall.side_effect = mock_hgetall
        
        status = resolver.get_dependency_status("task-main")
        
        assert status["total_dependencies"] == 2
        assert status["pending_dependencies"] == 1
        assert status["completed_dependencies"] == 1
        assert status["ready"] is False
        assert len(status["dependency_details"]) == 2


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
