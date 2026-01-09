"""
Health Check System.

Provides health and readiness endpoints for:
- Kubernetes liveness/readiness probes
- Load balancer health checks
- Monitoring systems

Design Decisions:
- Separate /health (liveness) and /ready (readiness) endpoints
- Health checks test actual connectivity, not just process status
- Include detailed component health in responses
- Fast-failing checks (low timeout)
"""

import time
from enum import Enum
from typing import Dict, List, Optional

from src.redis_client.connection import RedisClient
from src.scheduler.queue import PriorityQueueManager
from src.utils.logger import get_logger

logger = get_logger(__name__)


class HealthStatus(str, Enum):
    """Health check status values."""
    HEALTHY = "healthy"
    UNHEALTHY = "unhealthy"
    DEGRADED = "degraded"


class ComponentHealth:
    """Health status for a single component."""
    
    def __init__(
        self,
        name: str,
        status: HealthStatus,
        message: str = "",
        details: Optional[Dict] = None
    ):
        self.name = name
        self.status = status
        self.message = message
        self.details = details or {}
        self.timestamp = time.time()
    
    def to_dict(self) -> Dict:
        """Convert to dictionary."""
        return {
            "name": self.name,
            "status": self.status,
            "message": self.message,
            "details": self.details,
            "timestamp": self.timestamp
        }


class HealthChecker:
    """
    Comprehensive health checking system.
    
    Checks health of various components and aggregates results.
    """

    def __init__(
        self,
        redis_client: RedisClient,
        queue_manager: Optional[PriorityQueueManager] = None
    ):
        """
        Initialize health checker.
        
        Args:
            redis_client: Redis client instance
            queue_manager: Optional queue manager
        """
        self.redis = redis_client
        self.queue_manager = queue_manager
        self.start_time = time.time()

    def check_health(self) -> Dict:
        """
        Perform comprehensive health check.
        
        Checks all components and returns aggregated status.
        
        Returns:
            Health check result dictionary
        """
        components: List[ComponentHealth] = []
        
        # Check Redis connectivity
        components.append(self._check_redis())
        
        # Check queue health
        if self.queue_manager:
            components.append(self._check_queues())
        
        # Check workers
        components.append(self._check_workers())
        
        # Determine overall status
        overall_status = self._aggregate_status(components)
        
        return {
            "status": overall_status,
            "timestamp": time.time(),
            "uptime_seconds": time.time() - self.start_time,
            "components": [c.to_dict() for c in components]
        }

    def check_readiness(self) -> Dict:
        """
        Perform readiness check.
        
        Readiness indicates whether the service can accept traffic.
        More strict than liveness check.
        
        Returns:
            Readiness check result dictionary
        """
        components: List[ComponentHealth] = []
        
        # Redis must be accessible
        redis_health = self._check_redis()
        components.append(redis_health)
        
        if redis_health.status != HealthStatus.HEALTHY:
            return {
                "ready": False,
                "status": HealthStatus.UNHEALTHY,
                "message": "Redis is not accessible",
                "components": [c.to_dict() for c in components]
            }
        
        # Check if queues are accessible
        if self.queue_manager:
            queue_health = self._check_queues()
            components.append(queue_health)
            
            if queue_health.status == HealthStatus.UNHEALTHY:
                return {
                    "ready": False,
                    "status": HealthStatus.UNHEALTHY,
                    "message": "Queues are not accessible",
                    "components": [c.to_dict() for c in components]
                }
        
        return {
            "ready": True,
            "status": HealthStatus.HEALTHY,
            "message": "Service is ready",
            "components": [c.to_dict() for c in components]
        }

    def _check_redis(self) -> ComponentHealth:
        """
        Check Redis connectivity.
        
        Returns:
            ComponentHealth for Redis
        """
        try:
            # Ping Redis
            start_time = time.time()
            is_alive = self.redis.ping()
            latency_ms = (time.time() - start_time) * 1000
            
            if is_alive:
                # Get Redis info for additional details
                info = self.redis.get_info()
                
                return ComponentHealth(
                    name="redis",
                    status=HealthStatus.HEALTHY,
                    message="Redis is responsive",
                    details={
                        "latency_ms": round(latency_ms, 2),
                        "version": info.get("redis_version", "unknown"),
                        "used_memory_human": info.get("used_memory_human", "unknown"),
                        "connected_clients": info.get("connected_clients", 0)
                    }
                )
            else:
                return ComponentHealth(
                    name="redis",
                    status=HealthStatus.UNHEALTHY,
                    message="Redis ping failed"
                )
                
        except Exception as e:
            logger.error(f"Redis health check failed: {str(e)}")
            return ComponentHealth(
                name="redis",
                status=HealthStatus.UNHEALTHY,
                message=f"Redis error: {str(e)}"
            )

    def _check_workers(self) -> ComponentHealth:
        """
        Check worker health.
        
        Returns:
            ComponentHealth for workers
        """
        try:
            # Get active workers count from Redis
            worker_count = self.redis.client.scard("workers")
            
            if worker_count == 0:
                return ComponentHealth(
                    name="workers",
                    status=HealthStatus.DEGRADED,
                    message="No active workers",
                    details={
                        "active_workers": 0
                    }
                )
            
            return ComponentHealth(
                name="workers",
                status=HealthStatus.HEALTHY,
                message=f"{worker_count} worker(s) active",
                details={
                    "active_workers": worker_count
                }
            )
            
        except Exception as e:
            logger.error(f"Worker health check failed: {str(e)}")
            return ComponentHealth(
                name="workers",
                status=HealthStatus.UNHEALTHY,
                message=f"Worker check error: {str(e)}",
                details={
                    "active_workers": 0
                }
            )

    def _check_queues(self) -> ComponentHealth:
        """
        Check queue health.
        
        Returns:
            ComponentHealth for queues
        """
        try:
            # Get queue statistics
            stats = self.queue_manager.get_queue_stats()
            
            total_pending = stats.get("total_pending", 0)
            total_running = stats.get("total_running", 0)
            
            # Check for potential issues
            warnings = []
            status = HealthStatus.HEALTHY
            
            # Check if any queues are excessively large
            for queue_name, queue_info in stats.get("queues", {}).items():
                size = queue_info.get("size", 0)
                if size > 10000:  # Threshold for degraded
                    warnings.append(f"Queue {queue_name} has {size} tasks")
                    status = HealthStatus.DEGRADED
            
            return ComponentHealth(
                name="queues",
                status=status,
                message="Queues operational" if not warnings else "; ".join(warnings),
                details={
                    "total_pending": total_pending,
                    "total_running": total_running,
                    "queues": stats.get("queues", {})
                }
            )
            
        except Exception as e:
            logger.error(f"Queue health check failed: {str(e)}")
            return ComponentHealth(
                name="queues",
                status=HealthStatus.UNHEALTHY,
                message=f"Queue check error: {str(e)}"
            )

    def _aggregate_status(self, components: List[ComponentHealth]) -> HealthStatus:
        """
        Aggregate component statuses into overall status.
        
        Args:
            components: List of component health statuses
        
        Returns:
            Overall health status
        """
        if not components:
            return HealthStatus.UNHEALTHY
        
        # If any component is unhealthy, overall is unhealthy
        if any(c.status == HealthStatus.UNHEALTHY for c in components):
            return HealthStatus.UNHEALTHY
        
        # If any component is degraded, overall is degraded
        if any(c.status == HealthStatus.DEGRADED for c in components):
            return HealthStatus.DEGRADED
        
        # All components healthy
        return HealthStatus.HEALTHY

    def get_liveness(self) -> Dict:
        """
        Simple liveness check.
        
        Just checks if the process is running and Redis is accessible.
        
        Returns:
            Liveness result
        """
        try:
            is_alive = self.redis.ping()
            
            return {
                "alive": is_alive,
                "uptime_seconds": time.time() - self.start_time
            }
        except Exception:
            return {
                "alive": False,
                "uptime_seconds": time.time() - self.start_time
            }
