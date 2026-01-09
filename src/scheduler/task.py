"""
Task Models and Enums.

Defines the core data structures for tasks with full type safety using Pydantic.
These models enforce validation and provide serialization/deserialization.

Design Decisions:
- Pydantic for automatic validation and JSON serialization
- Enum for type-safe status and priority values
- Comprehensive task metadata for observability
- Support for dependencies, retries, timeouts
- Immutable task IDs (UUIDs) for distributed uniqueness
"""

from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional
from uuid import uuid4

from pydantic import BaseModel, Field, field_validator


class TaskStatus(str, Enum):
    """
    Task lifecycle states.
    
    State transitions:
    PENDING -> READY -> RUNNING -> COMPLETED/FAILED
    PENDING can also go to CANCELLED
    FAILED can go to READY (on retry)
    """
    PENDING = "pending"  # Waiting for dependencies
    READY = "ready"  # Ready to be picked up by worker
    RUNNING = "running"  # Currently executing
    COMPLETED = "completed"  # Successfully completed
    FAILED = "failed"  # Failed (may retry)
    CANCELLED = "cancelled"  # Cancelled by user
    DEAD_LETTER = "dead_letter"  # Permanently failed after max retries


class Priority(int, Enum):
    """
    Task priority levels (0 = highest, 4 = lowest).
    
    Priority affects queue selection - higher priority tasks
    are processed before lower priority tasks.
    """
    CRITICAL = 0  # Critical tasks (health checks, monitoring)
    HIGH = 1  # High priority (user-facing operations)
    NORMAL = 2  # Normal priority (default)
    LOW = 3  # Low priority (batch jobs)
    BACKGROUND = 4  # Background tasks (cleanup, maintenance)
    
    @classmethod
    def get_name(cls, priority) -> str:
        """
        Safely get the name of a priority value.
        
        Handles both Priority enum instances and raw int values
        that may be retrieved from Redis.
        
        Args:
            priority: Priority enum or int value
            
        Returns:
            Priority name as string (e.g., 'NORMAL', 'HIGH')
        """
        if isinstance(priority, cls):
            return priority.name
        try:
            return cls(priority).name
        except (ValueError, TypeError):
            return str(priority)


class RetryConfig(BaseModel):
    """Configuration for task retry behavior."""
    
    max_attempts: int = Field(default=3, ge=0, le=10, description="Maximum retry attempts")
    backoff_base: int = Field(default=2, ge=1, le=10, description="Exponential backoff base")
    backoff_max: int = Field(default=300, ge=10, le=3600, description="Maximum backoff seconds")
    
    def calculate_backoff(self, attempt: int) -> int:
        """
        Calculate backoff time for given attempt.
        
        Uses exponential backoff with jitter:
        backoff = min(backoff_base ^ attempt, backoff_max)
        
        Args:
            attempt: Retry attempt number (1-indexed)
        
        Returns:
            Backoff time in seconds
        """
        import random
        
        backoff = min(self.backoff_base ** attempt, self.backoff_max)
        # Add jitter (±20%)
        jitter = random.uniform(0.8, 1.2)
        return int(backoff * jitter)


class Task(BaseModel):
    """
    Complete task definition.
    
    Represents a unit of work to be executed by the scheduler.
    Contains all metadata needed for scheduling, execution, and observability.
    """
    
    # Core identifiers
    task_id: str = Field(default_factory=lambda: str(uuid4()), description="Unique task identifier")
    task_type: str = Field(..., min_length=1, max_length=100, description="Task type/category")
    
    # Scheduling
    priority: Priority = Field(default=Priority.NORMAL, description="Task priority level")
    status: TaskStatus = Field(default=TaskStatus.READY, description="Current task status")
    
    # Execution
    payload: Dict[str, Any] = Field(default_factory=dict, description="Task-specific data")
    timeout: int = Field(default=300, ge=1, le=3600, description="Execution timeout in seconds")
    
    # Dependencies
    dependencies: List[str] = Field(default_factory=list, description="List of task IDs that must complete first")
    pending_dependencies: int = Field(default=0, ge=0, description="Number of pending dependencies")
    
    # Retry configuration
    retry_config: RetryConfig = Field(default_factory=RetryConfig, description="Retry configuration")
    retry_count: int = Field(default=0, ge=0, description="Current retry attempt")
    
    # Scheduling metadata
    scheduled_for: Optional[datetime] = Field(default=None, description="When task should be executed")
    created_at: datetime = Field(default_factory=datetime.utcnow, description="Task creation timestamp")
    updated_at: datetime = Field(default_factory=datetime.utcnow, description="Last update timestamp")
    started_at: Optional[datetime] = Field(default=None, description="Execution start time")
    completed_at: Optional[datetime] = Field(default=None, description="Execution completion time")
    
    # Execution context
    worker_id: Optional[str] = Field(default=None, description="Worker currently executing task")
    result: Optional[Dict[str, Any]] = Field(default=None, description="Task execution result")
    error: Optional[str] = Field(default=None, description="Error message if failed")
    
    # Deduplication
    dedup_key: Optional[str] = Field(default=None, description="Key for deduplication")
    
    # Rate limiting
    rate_limit_key: Optional[str] = Field(default=None, description="Key for rate limiting")
    
    class Config:
        """Pydantic configuration."""
        use_enum_values = True
        json_encoders = {
            datetime: lambda v: v.isoformat() if v else None
        }
    
    @field_validator("dependencies")
    @classmethod
    def validate_dependencies(cls, v: List[str]) -> List[str]:
        """Validate task dependencies."""
        if len(v) > 100:
            raise ValueError("Maximum 100 dependencies allowed per task")
        return v
    
    @field_validator("payload")
    @classmethod
    def validate_payload(cls, v: Dict[str, Any]) -> Dict[str, Any]:
        """Validate payload size."""
        import json
        payload_size = len(json.dumps(v, default=str))
        if payload_size > 1024 * 1024:  # 1MB limit
            raise ValueError(f"Payload too large: {payload_size} bytes (max 1MB)")
        return v
    
    def can_execute(self) -> bool:
        """Check if task is ready for execution."""
        return (
            self.status == TaskStatus.READY and
            self.pending_dependencies == 0 and
            (self.scheduled_for is None or self.scheduled_for <= datetime.utcnow())
        )
    
    def should_retry(self) -> bool:
        """Check if task should be retried after failure."""
        return (
            self.status == TaskStatus.FAILED and
            self.retry_count < self.retry_config.max_attempts
        )
    
    def to_redis_hash(self) -> Dict[str, str]:
        """
        Convert task to Redis hash format.
        
        Returns:
            Dictionary suitable for Redis HSET
        """
        import json
        
        return {
            "task_id": self.task_id,
            "task_type": self.task_type,
            "priority": str(self.priority),
            "status": self.status,
            "payload": json.dumps(self.payload, default=str),
            "timeout": str(self.timeout),
            "dependencies": json.dumps(self.dependencies),
            "pending_dependencies": str(self.pending_dependencies),
            "retry_config": self.retry_config.model_dump_json(),
            "retry_count": str(self.retry_count),
            "scheduled_for": self.scheduled_for.isoformat() if self.scheduled_for else "",
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
            "started_at": self.started_at.isoformat() if self.started_at else "",
            "completed_at": self.completed_at.isoformat() if self.completed_at else "",
            "worker_id": self.worker_id or "",
            "result": json.dumps(self.result, default=str) if self.result else "",
            "error": self.error or "",
            "dedup_key": self.dedup_key or "",
            "rate_limit_key": self.rate_limit_key or "",
        }
    
    @classmethod
    def from_redis_hash(cls, data: Dict[str, str]) -> "Task":
        """
        Create task from Redis hash format.
        
        Args:
            data: Dictionary from Redis HGETALL
        
        Returns:
            Task instance
        """
        import json
        
        # Parse JSON fields
        payload = json.loads(data.get("payload", "{}"))
        dependencies = json.loads(data.get("dependencies", "[]"))
        retry_config = RetryConfig.model_validate_json(data.get("retry_config", "{}"))
        result = json.loads(data["result"]) if data.get("result") else None
        
        # Parse datetime fields - handle both ISO format and Unix timestamps
        def parse_datetime(value: str) -> Optional[datetime]:
            if not value:
                return None
            try:
                # Try ISO format first
                return datetime.fromisoformat(value)
            except (ValueError, AttributeError):
                try:
                    # Fall back to Unix timestamp (float)
                    return datetime.utcfromtimestamp(float(value))
                except (ValueError, TypeError):
                    return None
        
        # Convert priority int to Priority enum
        priority_value = int(data["priority"])
        priority = Priority(priority_value) if priority_value in [p.value for p in Priority] else Priority.MEDIUM
        
        return cls(
            task_id=data["task_id"],
            task_type=data["task_type"],
            priority=priority,
            status=data["status"],
            payload=payload,
            timeout=int(data["timeout"]),
            dependencies=dependencies,
            pending_dependencies=int(data["pending_dependencies"]),
            retry_config=retry_config,
            retry_count=int(data["retry_count"]),
            scheduled_for=parse_datetime(data.get("scheduled_for", "")),
            created_at=parse_datetime(data["created_at"]) or datetime.utcnow(),
            updated_at=parse_datetime(data["updated_at"]) or datetime.utcnow(),
            started_at=parse_datetime(data.get("started_at", "")),
            completed_at=parse_datetime(data.get("completed_at", "")),
            worker_id=data.get("worker_id") or None,
            result=result,
            error=data.get("error") or None,
            dedup_key=data.get("dedup_key") or None,
            rate_limit_key=data.get("rate_limit_key") or None,
        )


class TaskSubmission(BaseModel):
    """Request model for task submission."""
    
    task_type: str = Field(..., min_length=1, max_length=100, description="Task type")
    payload: Dict[str, Any] = Field(default_factory=dict, description="Task payload")
    priority: Priority = Field(default=Priority.NORMAL, description="Priority level")
    timeout: int = Field(default=300, ge=1, le=3600, description="Timeout in seconds")
    dependencies: List[str] = Field(default_factory=list, description="Dependency task IDs")
    scheduled_for: Optional[datetime] = Field(default=None, description="Scheduled execution time")
    max_retries: int = Field(default=3, ge=0, le=10, description="Maximum retry attempts")
    dedup_key: Optional[str] = Field(default=None, description="Deduplication key")
    rate_limit_key: Optional[str] = Field(default=None, description="Rate limit key")
    
    def to_task(self) -> Task:
        """Convert submission to Task model."""
        return Task(
            task_type=self.task_type,
            payload=self.payload,
            priority=self.priority,
            status=TaskStatus.PENDING if self.dependencies else TaskStatus.READY,
            timeout=self.timeout,
            dependencies=self.dependencies,
            pending_dependencies=len(self.dependencies),
            scheduled_for=self.scheduled_for,
            retry_config=RetryConfig(max_attempts=self.max_retries),
            dedup_key=self.dedup_key,
            rate_limit_key=self.rate_limit_key or self.task_type,
        )


class TaskResult(BaseModel):
    """Task execution result."""
    
    task_id: str
    status: TaskStatus
    result: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    execution_time_ms: Optional[float] = None
    retry_count: int = 0
    completed_at: Optional[datetime] = None
