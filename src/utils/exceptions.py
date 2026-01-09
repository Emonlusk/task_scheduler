"""
Custom Exception Hierarchy.

Provides structured exceptions for different failure scenarios with proper
error codes and messages. Enables better error handling and debugging.

Design Principles:
- Specific exceptions for different failure modes
- Inherit from base exception for common catching
- Include relevant context in exception data
- Support error codes for API responses
"""

from typing import Any, Dict, Optional


class TaskSchedulerException(Exception):
    """
    Base exception for all task scheduler errors.
    
    All custom exceptions inherit from this to allow catching all
    scheduler-related errors with a single except clause.
    """

    def __init__(
        self,
        message: str,
        error_code: Optional[str] = None,
        details: Optional[Dict[str, Any]] = None
    ):
        self.message = message
        self.error_code = error_code or self.__class__.__name__
        self.details = details or {}
        super().__init__(self.message)

    def to_dict(self) -> Dict[str, Any]:
        """Convert exception to dictionary for API responses."""
        return {
            "error": self.error_code,
            "message": self.message,
            "details": self.details
        }


# ============================================================================
# Redis-related Exceptions
# ============================================================================


class RedisException(TaskSchedulerException):
    """Base exception for Redis-related errors."""
    pass


class RedisConnectionError(RedisException):
    """Raised when Redis connection fails."""
    
    def __init__(self, host: str, port: int, details: Optional[str] = None):
        message = f"Failed to connect to Redis at {host}:{port}"
        if details:
            message += f": {details}"
        super().__init__(
            message=message,
            error_code="REDIS_CONNECTION_ERROR",
            details={"host": host, "port": port}
        )


class RedisOperationError(RedisException):
    """Raised when a Redis operation fails."""
    
    def __init__(self, operation: str, details: Optional[str] = None):
        message = f"Redis operation '{operation}' failed"
        if details:
            message += f": {details}"
        super().__init__(
            message=message,
            error_code="REDIS_OPERATION_ERROR",
            details={"operation": operation}
        )


class RedisScriptError(RedisException):
    """Raised when a Lua script execution fails."""
    
    def __init__(self, script_name: str, error: str):
        super().__init__(
            message=f"Lua script '{script_name}' failed: {error}",
            error_code="REDIS_SCRIPT_ERROR",
            details={"script": script_name, "error": error}
        )


# ============================================================================
# Task-related Exceptions
# ============================================================================


class TaskException(TaskSchedulerException):
    """Base exception for task-related errors."""
    pass


class TaskNotFoundError(TaskException):
    """Raised when a task is not found."""
    
    def __init__(self, task_id: str):
        super().__init__(
            message=f"Task not found: {task_id}",
            error_code="TASK_NOT_FOUND",
            details={"task_id": task_id}
        )


class TaskValidationError(TaskException):
    """Raised when task validation fails."""
    
    def __init__(self, message: str, field: Optional[str] = None):
        details = {}
        if field:
            details["field"] = field
        super().__init__(
            message=f"Task validation failed: {message}",
            error_code="TASK_VALIDATION_ERROR",
            details=details
        )


class TaskTimeoutError(TaskException):
    """Raised when task execution times out."""
    
    def __init__(self, task_id: str, timeout: int):
        super().__init__(
            message=f"Task {task_id} timed out after {timeout} seconds",
            error_code="TASK_TIMEOUT",
            details={"task_id": task_id, "timeout": timeout}
        )


class TaskExecutionError(TaskException):
    """Raised when task execution fails."""
    
    def __init__(self, task_id: str, error: str):
        super().__init__(
            message=f"Task {task_id} execution failed: {error}",
            error_code="TASK_EXECUTION_ERROR",
            details={"task_id": task_id, "error": error}
        )


class TaskAlreadyExistsError(TaskException):
    """Raised when attempting to create a duplicate task."""
    
    def __init__(self, task_id: str):
        super().__init__(
            message=f"Task already exists: {task_id}",
            error_code="TASK_ALREADY_EXISTS",
            details={"task_id": task_id}
        )


class TaskStateError(TaskException):
    """Raised when task state transition is invalid."""
    
    def __init__(self, task_id: str, current_state: str, target_state: str):
        super().__init__(
            message=f"Invalid state transition for task {task_id}: {current_state} -> {target_state}",
            error_code="TASK_STATE_ERROR",
            details={
                "task_id": task_id,
                "current_state": current_state,
                "target_state": target_state
            }
        )


# ============================================================================
# Dependency-related Exceptions
# ============================================================================


class DependencyException(TaskSchedulerException):
    """Base exception for dependency-related errors."""
    pass


class CircularDependencyError(DependencyException):
    """Raised when a circular dependency is detected in task DAG."""
    
    def __init__(self, cycle: list):
        super().__init__(
            message=f"Circular dependency detected: {' -> '.join(cycle)}",
            error_code="CIRCULAR_DEPENDENCY",
            details={"cycle": cycle}
        )


class DependencyNotFoundError(DependencyException):
    """Raised when a task dependency is not found."""
    
    def __init__(self, task_id: str, dependency_id: str):
        super().__init__(
            message=f"Dependency {dependency_id} not found for task {task_id}",
            error_code="DEPENDENCY_NOT_FOUND",
            details={"task_id": task_id, "dependency_id": dependency_id}
        )


class DependencyFailedError(DependencyException):
    """Raised when a task dependency fails."""
    
    def __init__(self, task_id: str, failed_dependency: str):
        super().__init__(
            message=f"Dependency {failed_dependency} failed for task {task_id}",
            error_code="DEPENDENCY_FAILED",
            details={"task_id": task_id, "failed_dependency": failed_dependency}
        )


# ============================================================================
# Queue-related Exceptions
# ============================================================================


class QueueException(TaskSchedulerException):
    """Base exception for queue-related errors."""
    pass


class QueueFullError(QueueException):
    """Raised when attempting to enqueue to a full queue."""
    
    def __init__(self, priority: int, max_size: int):
        super().__init__(
            message=f"Queue at priority {priority} is full (max: {max_size})",
            error_code="QUEUE_FULL",
            details={"priority": priority, "max_size": max_size}
        )


class QueueEmptyError(QueueException):
    """Raised when attempting to dequeue from an empty queue."""
    
    def __init__(self, priority: Optional[int] = None):
        message = "All queues are empty" if priority is None else f"Queue at priority {priority} is empty"
        super().__init__(
            message=message,
            error_code="QUEUE_EMPTY",
            details={"priority": priority}
        )


class QueuePausedError(QueueException):
    """Raised when attempting to dequeue from a paused queue."""
    
    def __init__(self, priority: int):
        super().__init__(
            message=f"Queue at priority {priority} is paused",
            error_code="QUEUE_PAUSED",
            details={"priority": priority}
        )


# ============================================================================
# Worker-related Exceptions
# ============================================================================


class WorkerException(TaskSchedulerException):
    """Base exception for worker-related errors."""
    pass


class WorkerNotFoundError(WorkerException):
    """Raised when a worker is not found."""
    
    def __init__(self, worker_id: str):
        super().__init__(
            message=f"Worker not found: {worker_id}",
            error_code="WORKER_NOT_FOUND",
            details={"worker_id": worker_id}
        )


class WorkerUnhealthyError(WorkerException):
    """Raised when a worker is unhealthy."""
    
    def __init__(self, worker_id: str, reason: str):
        super().__init__(
            message=f"Worker {worker_id} is unhealthy: {reason}",
            error_code="WORKER_UNHEALTHY",
            details={"worker_id": worker_id, "reason": reason}
        )


# ============================================================================
# Rate Limiting Exceptions
# ============================================================================


class RateLimitException(TaskSchedulerException):
    """Base exception for rate limiting errors."""
    pass


class RateLimitExceededError(RateLimitException):
    """Raised when rate limit is exceeded."""
    
    def __init__(self, task_type: str, limit: int, window: int):
        super().__init__(
            message=f"Rate limit exceeded for task type '{task_type}': {limit} requests per {window}s",
            error_code="RATE_LIMIT_EXCEEDED",
            details={
                "task_type": task_type,
                "limit": limit,
                "window": window
            }
        )


# ============================================================================
# Deduplication Exceptions
# ============================================================================


class DeduplicationException(TaskSchedulerException):
    """Base exception for deduplication errors."""
    pass


class DuplicateTaskError(DeduplicationException):
    """Raised when a duplicate task is detected."""
    
    def __init__(self, dedup_key: str, existing_task_id: str):
        super().__init__(
            message=f"Duplicate task detected (key: {dedup_key}): existing task {existing_task_id}",
            error_code="DUPLICATE_TASK",
            details={
                "dedup_key": dedup_key,
                "existing_task_id": existing_task_id
            }
        )


# ============================================================================
# Circuit Breaker Exceptions
# ============================================================================


class CircuitBreakerException(TaskSchedulerException):
    """Base exception for circuit breaker errors."""
    pass


class CircuitBreakerOpenError(CircuitBreakerException):
    """Raised when circuit breaker is open and requests are blocked."""
    
    def __init__(self, service: str, retry_after: int):
        super().__init__(
            message=f"Circuit breaker open for {service}, retry after {retry_after}s",
            error_code="CIRCUIT_BREAKER_OPEN",
            details={"service": service, "retry_after": retry_after}
        )


# ============================================================================
# Configuration Exceptions
# ============================================================================


class ConfigurationError(TaskSchedulerException):
    """Raised when configuration is invalid."""
    
    def __init__(self, message: str, field: Optional[str] = None):
        details = {}
        if field:
            details["field"] = field
        super().__init__(
            message=f"Configuration error: {message}",
            error_code="CONFIGURATION_ERROR",
            details=details
        )
