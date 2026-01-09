"""
API Request/Response Models.

Pydantic models for API validation and serialization.
Provides OpenAPI documentation and request validation.

Design Decisions:
- Separate request/response models for clarity
- Example values for OpenAPI documentation
- Proper validation with field constraints
- Consistent error response format
"""

from datetime import datetime
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field

from src.scheduler.task import Priority, TaskStatus


# ============================================================================
# Request Models
# ============================================================================


class TaskSubmitRequest(BaseModel):
    """Request model for task submission."""
    
    task_type: str = Field(
        ...,
        min_length=1,
        max_length=100,
        description="Task type identifier",
        example="email_send"
    )
    
    payload: Dict[str, Any] = Field(
        default_factory=dict,
        description="Task-specific payload data",
        example={"to": "user@example.com", "subject": "Hello", "body": "Test message"}
    )
    
    priority: Priority = Field(
        default=Priority.NORMAL,
        description="Task priority level (0=highest, 4=lowest)",
        example=Priority.NORMAL
    )
    
    timeout: int = Field(
        default=300,
        ge=1,
        le=3600,
        description="Task execution timeout in seconds",
        example=300
    )
    
    dependencies: List[str] = Field(
        default_factory=list,
        description="List of task IDs that must complete before this task",
        example=[]
    )
    
    scheduled_for: Optional[datetime] = Field(
        default=None,
        description="Scheduled execution time (ISO format)",
        example=None
    )
    
    max_retries: int = Field(
        default=3,
        ge=0,
        le=10,
        description="Maximum number of retry attempts",
        example=3
    )
    
    dedup_key: Optional[str] = Field(
        default=None,
        description="Optional deduplication key (if not provided, auto-generated from payload)",
        example=None
    )
    
    rate_limit_key: Optional[str] = Field(
        default=None,
        description="Optional rate limit key (defaults to task_type)",
        example=None
    )
    
    class Config:
        json_schema_extra = {
            "example": {
                "task_type": "email_send",
                "payload": {
                    "to": "user@example.com",
                    "subject": "Welcome!",
                    "body": "Welcome to our service"
                },
                "priority": 2,
                "timeout": 60,
                "max_retries": 3
            }
        }


# ============================================================================
# Response Models
# ============================================================================


class TaskResponse(BaseModel):
    """Response model for task operations."""
    
    task_id: str = Field(..., description="Unique task identifier")
    task_type: str = Field(..., description="Task type")
    status: TaskStatus = Field(..., description="Current task status")
    priority: str = Field(..., description="Priority level name")
    
    created_at: str = Field(..., description="Creation timestamp (ISO format)")
    started_at: Optional[str] = Field(None, description="Execution start time")
    completed_at: Optional[str] = Field(None, description="Completion time")
    
    worker_id: Optional[str] = Field(None, description="Worker executing the task")
    retry_count: int = Field(..., description="Current retry attempt")
    max_retries: int = Field(default=3, description="Maximum retry attempts")
    error: Optional[str] = Field(None, description="Error message if failed")
    result: Optional[Dict[str, Any]] = Field(None, description="Task execution result")
    
    class Config:
        json_schema_extra = {
            "example": {
                "task_id": "abc123def456",
                "task_type": "email_send",
                "status": "completed",
                "priority": "NORMAL",
                "created_at": "2026-01-02T10:30:00Z",
                "started_at": "2026-01-02T10:30:05Z",
                "completed_at": "2026-01-02T10:30:15Z",
                "worker_id": "worker-abc123",
                "retry_count": 0,
                "max_retries": 3,
                "error": None,
                "result": {"status": "sent", "message_id": "msg-789"}
            }
        }


class TaskSubmitResponse(BaseModel):
    """Response for task submission."""
    
    task_id: str = Field(..., description="Created task ID")
    status: TaskStatus = Field(..., description="Initial task status")
    message: str = Field(..., description="Success message")
    
    class Config:
        json_schema_extra = {
            "example": {
                "task_id": "abc123def456",
                "status": "ready",
                "message": "Task submitted successfully"
            }
        }


class TaskListResponse(BaseModel):
    """Response for listing tasks."""
    
    tasks: List[TaskResponse] = Field(..., description="List of tasks")
    total: int = Field(..., description="Total number of tasks")
    limit: int = Field(..., description="Limit used in query")
    offset: int = Field(..., description="Offset used in query")
    
    class Config:
        json_schema_extra = {
            "example": {
                "tasks": [],
                "total": 0,
                "limit": 100,
                "offset": 0
            }
        }


class QueueInfo(BaseModel):
    """Information about a single queue."""
    
    priority: str = Field(..., description="Priority level name")
    size: int = Field(..., description="Number of tasks in queue")
    paused: bool = Field(..., description="Whether queue is paused")
    oldest_task: Optional[str] = Field(None, description="Timestamp of oldest task")
    
    class Config:
        json_schema_extra = {
            "example": {
                "priority": "NORMAL",
                "size": 150,
                "paused": False,
                "oldest_task": "2026-01-02T10:00:00Z"
            }
        }


class QueueStatsResponse(BaseModel):
    """Response for queue statistics."""
    
    queues: Dict[str, QueueInfo] = Field(..., description="Per-queue statistics")
    total_pending: int = Field(..., description="Total tasks in all queues")
    total_running: int = Field(..., description="Total tasks currently executing")
    timestamp: str = Field(..., description="Statistics timestamp")
    
    class Config:
        json_schema_extra = {
            "example": {
                "queues": {
                    "CRITICAL": {"priority": "CRITICAL", "size": 5, "paused": False, "oldest_task": None},
                    "HIGH": {"priority": "HIGH", "size": 25, "paused": False, "oldest_task": "2026-01-02T10:15:00Z"},
                    "NORMAL": {"priority": "NORMAL", "size": 150, "paused": False, "oldest_task": "2026-01-02T10:00:00Z"}
                },
                "total_pending": 180,
                "total_running": 15,
                "timestamp": "2026-01-02T10:30:00Z"
            }
        }


class HealthResponse(BaseModel):
    """Health check response."""
    
    status: str = Field(..., description="Overall health status")
    timestamp: float = Field(..., description="Check timestamp")
    uptime_seconds: float = Field(..., description="Service uptime")
    components: List[Dict[str, Any]] = Field(..., description="Component health details")
    
    class Config:
        json_schema_extra = {
            "example": {
                "status": "healthy",
                "timestamp": 1735814400.0,
                "uptime_seconds": 3600.5,
                "components": [
                    {
                        "name": "redis",
                        "status": "healthy",
                        "message": "Redis is responsive",
                        "details": {"latency_ms": 1.23}
                    }
                ]
            }
        }


class ReadinessResponse(BaseModel):
    """Readiness check response."""
    
    ready: bool = Field(..., description="Whether service is ready")
    status: str = Field(..., description="Readiness status")
    message: str = Field(..., description="Status message")
    components: List[Dict[str, Any]] = Field(..., description="Component readiness")
    
    class Config:
        json_schema_extra = {
            "example": {
                "ready": True,
                "status": "healthy",
                "message": "Service is ready",
                "components": []
            }
        }


class ErrorResponse(BaseModel):
    """Standard error response."""
    
    error: str = Field(..., description="Error code")
    message: str = Field(..., description="Error message")
    details: Dict[str, Any] = Field(default_factory=dict, description="Additional error details")
    
    class Config:
        json_schema_extra = {
            "example": {
                "error": "TASK_NOT_FOUND",
                "message": "Task not found: abc123",
                "details": {"task_id": "abc123"}
            }
        }


class QueueActionRequest(BaseModel):
    """Request for queue actions (pause/resume)."""
    
    action: str = Field(
        ...,
        description="Action to perform: pause or resume",
        example="pause"
    )
    
    class Config:
        json_schema_extra = {
            "example": {
                "action": "pause"
            }
        }


class QueueActionResponse(BaseModel):
    """Response for queue actions."""
    
    success: bool = Field(..., description="Whether action succeeded")
    message: str = Field(..., description="Result message")
    priority: str = Field(..., description="Affected priority level")
    
    class Config:
        json_schema_extra = {
            "example": {
                "success": True,
                "message": "Queue paused successfully",
                "priority": "NORMAL"
            }
        }


class SystemStatsResponse(BaseModel):
    """System-wide statistics."""
    
    tasks_submitted: int = Field(..., description="Total tasks submitted")
    tasks_completed: int = Field(..., description="Total tasks completed")
    tasks_failed: int = Field(..., description="Total tasks failed")
    active_workers: int = Field(..., description="Number of active workers")
    queue_stats: Dict[str, Any] = Field(..., description="Queue statistics")
    
    class Config:
        json_schema_extra = {
            "example": {
                "tasks_submitted": 10000,
                "tasks_completed": 9500,
                "tasks_failed": 500,
                "active_workers": 5,
                "queue_stats": {}
            }
        }
