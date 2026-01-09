"""
FastAPI Routes - REST API Endpoints.

Implements all API endpoints for task management, queue operations,
health checks, and metrics exposure.

Design Decisions:
- RESTful design with proper HTTP methods and status codes
- Dependency injection for shared resources
- Async endpoints where beneficial
- Comprehensive error handling with proper status codes
- OpenAPI documentation auto-generated from Pydantic models
"""

from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Response, status
from fastapi.responses import PlainTextResponse

from src.api.models import (
    ErrorResponse,
    HealthResponse,
    QueueActionResponse,
    QueueInfo,
    QueueStatsResponse,
    ReadinessResponse,
    TaskListResponse,
    TaskResponse,
    TaskSubmitRequest,
    TaskSubmitResponse,
)
from src.monitoring.health import HealthChecker
from src.monitoring.metrics import MetricsCollector, collect_system_metrics
from src.scheduler.master import MasterScheduler
from src.scheduler.queue import PriorityQueueManager
from src.scheduler.task import Priority, TaskSubmission
from src.utils.exceptions import (
    CircularDependencyError,
    DependencyNotFoundError,
    DuplicateTaskError,
    QueueFullError,
    RateLimitExceededError,
    TaskNotFoundError,
    TaskSchedulerException,
    TaskValidationError,
)
from src.utils.logger import CorrelationContext, get_logger

logger = get_logger(__name__)

# Create router
router = APIRouter()


# ============================================================================
# Dependency Injection
# ============================================================================

def get_master_scheduler() -> MasterScheduler:
    """Get master scheduler instance (injected by app)."""
    from src.api.app import app_state
    return app_state["master_scheduler"]


def get_queue_manager() -> PriorityQueueManager:
    """Get queue manager instance (injected by app)."""
    from src.api.app import app_state
    return app_state["queue_manager"]


def get_health_checker() -> HealthChecker:
    """Get health checker instance (injected by app)."""
    from src.api.app import app_state
    return app_state["health_checker"]


# ============================================================================
# Task Management Endpoints
# ============================================================================

@router.post(
    "/tasks",
    response_model=TaskSubmitResponse,
    status_code=status.HTTP_202_ACCEPTED,
    responses={
        202: {"description": "Task accepted for processing"},
        400: {"model": ErrorResponse, "description": "Invalid request"},
        409: {"model": ErrorResponse, "description": "Duplicate task"},
        429: {"model": ErrorResponse, "description": "Rate limit exceeded"},
        503: {"model": ErrorResponse, "description": "Queue full"},
    },
    summary="Submit a new task",
    description="Submit a task for asynchronous execution. Returns immediately with task ID."
)
async def submit_task(
    request: TaskSubmitRequest,
    master: MasterScheduler = Depends(get_master_scheduler)
) -> TaskSubmitResponse:
    """Submit a new task for execution."""
    
    with CorrelationContext() as correlation_id:
        logger.info(
            "Received task submission request",
            extra={
                "task_type": request.task_type,
                "priority": Priority.get_name(request.priority),
                "correlation_id": correlation_id
            }
        )
        
        try:
            # Convert to TaskSubmission
            submission = TaskSubmission(
                task_type=request.task_type,
                payload=request.payload,
                priority=request.priority,
                timeout=request.timeout,
                dependencies=request.dependencies,
                scheduled_for=request.scheduled_for,
                max_retries=request.max_retries,
                dedup_key=request.dedup_key,
                rate_limit_key=request.rate_limit_key
            )
            
            # Submit task
            task = master.submit_task(submission)
            
            # Record metrics
            MetricsCollector.record_task_submitted(
                task.task_type,
                task.priority
            )
            
            logger.info(
                "Task submitted successfully",
                extra={"task_id": task.task_id}
            )
            
            return TaskSubmitResponse(
                task_id=task.task_id,
                status=task.status,
                message="Task submitted successfully"
            )
            
        except DuplicateTaskError as e:
            logger.warning(f"Duplicate task detected: {str(e)}")
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=e.to_dict()
            )
        
        except RateLimitExceededError as e:
            logger.warning(f"Rate limit exceeded: {str(e)}")
            MetricsCollector.record_rate_limit_rejection(request.task_type)
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail=e.to_dict()
            )
        
        except QueueFullError as e:
            logger.error(f"Queue full: {str(e)}")
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=e.to_dict()
            )
        
        except (TaskValidationError, CircularDependencyError, DependencyNotFoundError) as e:
            logger.error(f"Validation error: {str(e)}")
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=e.to_dict()
            )
        
        except TaskSchedulerException as e:
            logger.error(f"Scheduler error: {str(e)}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=e.to_dict()
            )


@router.get(
    "/tasks",
    response_model=TaskListResponse,
    responses={
        200: {"description": "List of tasks"},
    },
    summary="List all tasks",
    description="Retrieve a list of all tasks with optional filtering by status."
)
async def list_tasks(
    status_filter: Optional[str] = None,
    limit: int = 100,
    offset: int = 0,
    master: MasterScheduler = Depends(get_master_scheduler)
) -> TaskListResponse:
    """List all tasks with optional filtering."""
    
    logger.debug(f"Listing tasks, status_filter={status_filter}, limit={limit}, offset={offset}")
    
    tasks = master.list_tasks(status_filter=status_filter, limit=limit, offset=offset)
    
    return TaskListResponse(
        tasks=[TaskResponse(**t) for t in tasks["tasks"]],
        total=tasks["total"],
        limit=limit,
        offset=offset
    )


@router.get(
    "/tasks/{task_id}",
    response_model=TaskResponse,
    responses={
        200: {"description": "Task found"},
        404: {"model": ErrorResponse, "description": "Task not found"},
    },
    summary="Get task status",
    description="Retrieve current status and details of a task."
)
async def get_task(
    task_id: str,
    master: MasterScheduler = Depends(get_master_scheduler)
) -> TaskResponse:
    """Get task status and details."""
    
    logger.debug(f"Getting task status: {task_id}")
    
    task_status = master.get_task_status(task_id)
    
    if not task_status:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "error": "TASK_NOT_FOUND",
                "message": f"Task not found: {task_id}",
                "details": {"task_id": task_id}
            }
        )
    
    return TaskResponse(**task_status)


@router.delete(
    "/tasks/{task_id}",
    status_code=status.HTTP_200_OK,
    responses={
        200: {"description": "Task cancelled"},
        404: {"model": ErrorResponse, "description": "Task not found"},
        409: {"model": ErrorResponse, "description": "Task cannot be cancelled"},
    },
    summary="Cancel a task",
    description="Cancel a pending task. Running or completed tasks cannot be cancelled."
)
async def cancel_task(
    task_id: str,
    master: MasterScheduler = Depends(get_master_scheduler)
) -> dict:
    """Cancel a pending task."""
    
    logger.info(f"Cancelling task: {task_id}")
    
    success = master.cancel_task(task_id)
    
    if not success:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "error": "TASK_CANNOT_BE_CANCELLED",
                "message": f"Task {task_id} cannot be cancelled (not found or already running/completed)",
                "details": {"task_id": task_id}
            }
        )
    
    return {
        "message": "Task cancelled successfully",
        "task_id": task_id
    }


# ============================================================================
# Queue Management Endpoints
# ============================================================================

@router.get(
    "/queues",
    response_model=QueueStatsResponse,
    summary="Get queue statistics",
    description="Retrieve statistics for all priority queues."
)
async def get_queue_stats(
    queue_manager: PriorityQueueManager = Depends(get_queue_manager)
) -> QueueStatsResponse:
    """Get statistics for all queues."""
    
    logger.debug("Getting queue statistics")
    
    stats = queue_manager.get_queue_stats()
    
    # Convert to response format
    queues_dict = {}
    for name, info in stats["queues"].items():
        queues_dict[name] = QueueInfo(
            priority=name,
            size=info["size"],
            paused=info["paused"],
            oldest_task=info["oldest_task"]
        )
    
    return QueueStatsResponse(
        queues=queues_dict,
        total_pending=stats["total_pending"],
        total_running=stats["total_running"],
        timestamp=datetime.utcnow().isoformat()
    )


@router.post(
    "/queues/{priority}/pause",
    response_model=QueueActionResponse,
    summary="Pause a queue",
    description="Pause task processing for a specific priority queue."
)
async def pause_queue(
    priority: int,
    queue_manager: PriorityQueueManager = Depends(get_queue_manager)
) -> QueueActionResponse:
    """Pause a priority queue."""
    
    # Validate priority
    try:
        priority_enum = Priority(priority)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={
                "error": "INVALID_PRIORITY",
                "message": f"Invalid priority value: {priority}. Must be 0-4.",
                "details": {"priority": priority}
            }
        )
    
    logger.info(f"Pausing queue: {priority_enum.name}")
    
    success = queue_manager.pause_queue(priority_enum)
    
    return QueueActionResponse(
        success=success,
        message=f"Queue {priority_enum.name} paused",
        priority=priority_enum.name
    )


@router.post(
    "/queues/{priority}/resume",
    response_model=QueueActionResponse,
    summary="Resume a queue",
    description="Resume task processing for a paused priority queue."
)
async def resume_queue(
    priority: int,
    queue_manager: PriorityQueueManager = Depends(get_queue_manager)
) -> QueueActionResponse:
    """Resume a paused priority queue."""
    
    # Validate priority
    try:
        priority_enum = Priority(priority)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={
                "error": "INVALID_PRIORITY",
                "message": f"Invalid priority value: {priority}. Must be 0-4.",
                "details": {"priority": priority}
            }
        )
    
    logger.info(f"Resuming queue: {priority_enum.name}")
    
    success = queue_manager.resume_queue(priority_enum)
    
    return QueueActionResponse(
        success=success,
        message=f"Queue {priority_enum.name} resumed",
        priority=priority_enum.name
    )


# ============================================================================
# Health Check Endpoints
# ============================================================================

@router.get(
    "/health",
    response_model=HealthResponse,
    summary="Health check",
    description="Comprehensive health check of all system components."
)
async def health_check(
    health_checker: HealthChecker = Depends(get_health_checker)
) -> HealthResponse:
    """Perform health check."""
    
    result = health_checker.check_health()
    
    return HealthResponse(**result)


@router.get(
    "/ready",
    response_model=ReadinessResponse,
    summary="Readiness check",
    description="Check if service is ready to accept traffic (Kubernetes readiness probe)."
)
async def readiness_check(
    health_checker: HealthChecker = Depends(get_health_checker)
) -> ReadinessResponse:
    """Perform readiness check."""
    
    result = health_checker.check_readiness()
    
    # Set appropriate status code
    status_code = status.HTTP_200_OK if result["ready"] else status.HTTP_503_SERVICE_UNAVAILABLE
    
    response = ReadinessResponse(**result)
    return response


@router.get(
    "/live",
    summary="Liveness check",
    description="Simple liveness check (Kubernetes liveness probe)."
)
async def liveness_check(
    health_checker: HealthChecker = Depends(get_health_checker)
) -> dict:
    """Simple liveness check."""
    
    result = health_checker.get_liveness()
    
    if not result["alive"]:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not alive"
        )
    
    return result


# ============================================================================
# Metrics Endpoint
# ============================================================================

@router.get(
    "/metrics",
    response_class=PlainTextResponse,
    summary="Prometheus metrics",
    description="Expose metrics in Prometheus format for scraping."
)
async def metrics(
    queue_manager: PriorityQueueManager = Depends(get_queue_manager)
) -> Response:
    """Expose Prometheus metrics."""
    
    # Collect current metrics
    from src.api.app import app_state
    collect_system_metrics(
        app_state["redis_client"],
        queue_manager,
        app_state.get("worker_pool")
    )
    
    # Generate Prometheus format
    metrics_output = MetricsCollector.get_metrics()
    
    return Response(content=metrics_output, media_type="text/plain")


# ============================================================================
# System Info Endpoint
# ============================================================================

@router.get(
    "/info",
    summary="System information",
    description="Get general system information and statistics."
)
async def system_info(
    master: MasterScheduler = Depends(get_master_scheduler)
) -> dict:
    """Get system information."""
    
    stats = master.get_stats()
    
    return {
        "version": "1.0.0",
        "timestamp": datetime.utcnow().isoformat(),
        "stats": stats
    }
