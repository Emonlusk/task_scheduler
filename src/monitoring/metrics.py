"""
Prometheus Metrics for Task Scheduler.

Provides comprehensive observability through Prometheus metrics:
- Task throughput (submitted, completed, failed)
- Queue depths per priority level
- Worker utilization and health
- Task execution latency
- System resource metrics

Design Decisions:
- Prometheus client library for standard metrics format
- Metric labels for dimensionality (priority, status, task_type)
- Histograms for latency measurements (not summaries)
- Gauges for point-in-time measurements
- Counters for cumulative totals
"""

from typing import Dict

from prometheus_client import Counter, Gauge, Histogram, Info, generate_latest

from src.scheduler.task import Priority, TaskStatus

# ============================================================================
# Task Metrics
# ============================================================================

# Task submission counter
tasks_submitted_total = Counter(
    'tasks_submitted_total',
    'Total number of tasks submitted',
    ['task_type', 'priority']
)

# Task completion counter
tasks_completed_total = Counter(
    'tasks_completed_total',
    'Total number of tasks completed',
    ['task_type', 'priority', 'status']
)

# Task retry counter
tasks_retried_total = Counter(
    'tasks_retried_total',
    'Total number of task retries',
    ['task_type', 'priority']
)

# Task execution duration histogram
task_execution_duration_seconds = Histogram(
    'task_execution_duration_seconds',
    'Task execution time in seconds',
    ['task_type', 'priority'],
    buckets=(0.01, 0.05, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0)
)

# Task queue wait time histogram
task_queue_wait_seconds = Histogram(
    'task_queue_wait_seconds',
    'Time task spent in queue before execution',
    ['priority'],
    buckets=(0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0, 300.0, 600.0, 1800.0, 3600.0)
)

# ============================================================================
# Queue Metrics
# ============================================================================

# Queue depth gauge (per priority)
queue_depth = Gauge(
    'queue_depth',
    'Number of tasks in queue',
    ['priority']
)

# Pending tasks (running) gauge
pending_tasks_total = Gauge(
    'pending_tasks_total',
    'Number of tasks currently being executed'
)

# Queue oldest task age
queue_oldest_task_age_seconds = Gauge(
    'queue_oldest_task_age_seconds',
    'Age of oldest task in queue',
    ['priority']
)

# ============================================================================
# Worker Metrics
# ============================================================================

# Active workers gauge
active_workers = Gauge(
    'active_workers',
    'Number of active worker instances'
)

# Worker tasks executed counter
worker_tasks_executed = Counter(
    'worker_tasks_executed',
    'Number of tasks executed by worker',
    ['worker_id']
)

# Worker tasks failed counter
worker_tasks_failed = Counter(
    'worker_tasks_failed',
    'Number of tasks failed by worker',
    ['worker_id']
)

# Worker thread pool size
worker_thread_pool_size = Gauge(
    'worker_thread_pool_size',
    'Size of worker thread pool',
    ['worker_id']
)

# ============================================================================
# System Metrics
# ============================================================================

# Redis connection pool
redis_connections_active = Gauge(
    'redis_connections_active',
    'Number of active Redis connections'
)

redis_connections_idle = Gauge(
    'redis_connections_idle',
    'Number of idle Redis connections in pool'
)

# Rate limiting
rate_limit_rejections_total = Counter(
    'rate_limit_rejections_total',
    'Number of tasks rejected due to rate limiting',
    ['task_type']
)

# Deduplication
duplicate_tasks_total = Counter(
    'duplicate_tasks_total',
    'Number of duplicate tasks detected',
    ['task_type']
)

# Circuit breaker
circuit_breaker_state = Gauge(
    'circuit_breaker_state',
    'Circuit breaker state (0=closed, 1=open, 2=half-open)',
    ['service']
)

# Dead letter queue
dead_letter_queue_size = Gauge(
    'dead_letter_queue_size',
    'Number of tasks in dead letter queue'
)

# ============================================================================
# Application Info
# ============================================================================

application_info = Info(
    'application',
    'Application information'
)


class MetricsCollector:
    """
    Centralized metrics collection and reporting.
    
    Provides helper methods to update metrics from various
    components of the task scheduler.
    """

    @staticmethod
    def _get_priority_name(priority) -> str:
        """Get priority name, handling both Priority enum and int."""
        if isinstance(priority, Priority):
            return priority.name
        return str(priority)

    @staticmethod
    def record_task_submitted(task_type: str, priority: Priority) -> None:
        """Record task submission."""
        tasks_submitted_total.labels(
            task_type=task_type,
            priority=MetricsCollector._get_priority_name(priority)
        ).inc()

    @staticmethod
    def record_task_completed(
        task_type: str,
        priority: Priority,
        status: TaskStatus,
        execution_time_seconds: float = None,
        queue_wait_seconds: float = None
    ) -> None:
        """Record task completion."""
        priority_name = MetricsCollector._get_priority_name(priority)
        tasks_completed_total.labels(
            task_type=task_type,
            priority=priority_name,
            status=status
        ).inc()
        
        # Record execution time
        if execution_time_seconds is not None:
            task_execution_duration_seconds.labels(
                task_type=task_type,
                priority=priority_name
            ).observe(execution_time_seconds)
        
        # Record queue wait time
        if queue_wait_seconds is not None:
            task_queue_wait_seconds.labels(
                priority=priority_name
            ).observe(queue_wait_seconds)

    @staticmethod
    def record_task_retry(task_type: str, priority: Priority) -> None:
        """Record task retry."""
        tasks_retried_total.labels(
            task_type=task_type,
            priority=MetricsCollector._get_priority_name(priority)
        ).inc()

    @staticmethod
    def update_queue_depth(priority: Priority, depth: int) -> None:
        """Update queue depth gauge."""
        queue_depth.labels(priority=MetricsCollector._get_priority_name(priority)).set(depth)

    @staticmethod
    def update_pending_tasks(count: int) -> None:
        """Update pending tasks count."""
        pending_tasks_total.set(count)

    @staticmethod
    def update_active_workers(count: int) -> None:
        """Update active workers count."""
        active_workers.set(count)

    @staticmethod
    def record_worker_task_executed(worker_id: str) -> None:
        """Record worker task execution."""
        worker_tasks_executed.labels(worker_id=worker_id).inc()

    @staticmethod
    def record_worker_task_failed(worker_id: str) -> None:
        """Record worker task failure."""
        worker_tasks_failed.labels(worker_id=worker_id).inc()

    @staticmethod
    def update_worker_pool_size(worker_id: str, size: int) -> None:
        """Update worker pool size."""
        worker_thread_pool_size.labels(worker_id=worker_id).set(size)

    @staticmethod
    def record_rate_limit_rejection(task_type: str) -> None:
        """Record rate limit rejection."""
        rate_limit_rejections_total.labels(task_type=task_type).inc()

    @staticmethod
    def record_duplicate_task(task_type: str) -> None:
        """Record duplicate task detection."""
        duplicate_tasks_total.labels(task_type=task_type).inc()

    @staticmethod
    def update_circuit_breaker_state(service: str, state: str) -> None:
        """
        Update circuit breaker state.
        
        Args:
            service: Service name
            state: State (closed, open, half_open)
        """
        state_value = {
            'closed': 0,
            'open': 1,
            'half_open': 2
        }.get(state, 0)
        
        circuit_breaker_state.labels(service=service).set(state_value)

    @staticmethod
    def update_dead_letter_queue_size(size: int) -> None:
        """Update dead letter queue size."""
        dead_letter_queue_size.set(size)

    @staticmethod
    def update_redis_connections(active: int, idle: int) -> None:
        """Update Redis connection pool metrics."""
        redis_connections_active.set(active)
        redis_connections_idle.set(idle)

    @staticmethod
    def set_application_info(version: str, **kwargs) -> None:
        """Set application information."""
        info_dict = {'version': version}
        info_dict.update(kwargs)
        application_info.info(info_dict)

    @staticmethod
    def get_metrics() -> bytes:
        """
        Get current metrics in Prometheus format.
        
        Returns:
            Metrics in Prometheus text exposition format
        """
        return generate_latest()


def collect_system_metrics(
    redis_client,
    queue_manager,
    worker_pool=None
) -> None:
    """
    Collect and update system-wide metrics.
    
    This should be called periodically to update gauge metrics.
    
    Args:
        redis_client: Redis client instance
        queue_manager: Queue manager instance
        worker_pool: Optional worker pool instance
    """
    try:
        # Update queue depths
        for priority in Priority:
            depth = queue_manager.get_queue_depth(priority)
            MetricsCollector.update_queue_depth(priority, depth)
        
        # Update pending tasks
        pending_count = redis_client.client.scard("pending_tasks")
        MetricsCollector.update_pending_tasks(pending_count)
        
        # Update active workers
        worker_count = redis_client.client.scard("workers")
        MetricsCollector.update_active_workers(worker_count)
        
        # Update dead letter queue size
        dlq_size = redis_client.client.llen("dead_letter_queue")
        MetricsCollector.update_dead_letter_queue_size(dlq_size)
        
        # Update Redis connection pool stats
        pool = redis_client.pool
        if pool:
            # Note: redis-py doesn't expose pool stats directly
            # This is an approximation
            MetricsCollector.update_redis_connections(
                active=0,  # Not easily accessible
                idle=0  # Not easily accessible
            )
        
        # Update worker pool stats if available
        if worker_pool:
            stats = worker_pool.get_stats()
            MetricsCollector.update_worker_pool_size(
                stats['worker_id'],
                stats['pool_size']
            )
        
    except Exception as e:
        # Don't let metrics collection crash the application
        pass
