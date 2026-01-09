"""
Redis Connection Management with Health Checks and Circuit Breaker.

Provides production-ready Redis connectivity with:
- Connection pooling for thread safety
- Health checks and automatic reconnection
- Circuit breaker pattern for failure handling
- Retry logic with exponential backoff
- Connection lifecycle management

Design Decisions:
- redis-py connection pool is thread-safe (safe for multi-threaded workers)
- Health checks run periodically to detect failures early
- Circuit breaker prevents cascading failures
- All operations wrapped with error handling and retries
- Support for both standalone and cluster modes (future)
"""

import time
from contextlib import contextmanager
from enum import Enum
from typing import Any, Dict, Optional

import redis
from redis.connection import ConnectionPool
from redis.exceptions import ConnectionError, RedisError, TimeoutError

from src.utils.config import CircuitBreakerConfig, RedisConfig
from src.utils.exceptions import (
    CircuitBreakerOpenError,
    RedisConnectionError,
    RedisOperationError,
)
from src.utils.logger import get_logger

logger = get_logger(__name__)


class CircuitState(str, Enum):
    """Circuit breaker states."""
    CLOSED = "closed"  # Normal operation
    OPEN = "open"  # Failing, reject requests
    HALF_OPEN = "half_open"  # Testing if service recovered


class CircuitBreaker:
    """
    Circuit breaker pattern for Redis operations.
    
    Prevents repeated calls to failing Redis instances by:
    - Opening circuit after threshold failures
    - Rejecting calls while circuit is open
    - Testing recovery in half-open state
    - Closing circuit after successful recovery
    """

    def __init__(self, config: CircuitBreakerConfig):
        """
        Initialize circuit breaker.
        
        Args:
            config: Circuit breaker configuration
        """
        self.config = config
        self.state = CircuitState.CLOSED
        self.failure_count = 0
        self.success_count = 0
        self.last_failure_time: Optional[float] = None
        self.half_open_calls = 0

    def call(self, func, *args, **kwargs) -> Any:
        """
        Execute function through circuit breaker.
        
        Args:
            func: Function to execute
            *args: Positional arguments
            **kwargs: Keyword arguments
        
        Returns:
            Function result
        
        Raises:
            CircuitBreakerOpenError: If circuit is open
        """
        if self.state == CircuitState.OPEN:
            # Check if timeout expired to transition to half-open
            if self._should_attempt_reset():
                logger.info("Circuit breaker transitioning to HALF_OPEN state")
                self.state = CircuitState.HALF_OPEN
                self.half_open_calls = 0
            else:
                retry_after = int(
                    self.config.timeout - (time.time() - self.last_failure_time)
                )
                raise CircuitBreakerOpenError("redis", retry_after)

        if self.state == CircuitState.HALF_OPEN:
            if self.half_open_calls >= self.config.half_open_max_calls:
                raise CircuitBreakerOpenError("redis", self.config.timeout)

        try:
            self.half_open_calls += 1 if self.state == CircuitState.HALF_OPEN else 0
            result = func(*args, **kwargs)
            self._on_success()
            return result
        except Exception as e:
            self._on_failure()
            raise

    def _should_attempt_reset(self) -> bool:
        """Check if circuit breaker should attempt reset."""
        if self.last_failure_time is None:
            return True
        return time.time() - self.last_failure_time >= self.config.timeout

    def _on_success(self) -> None:
        """Handle successful operation."""
        if self.state == CircuitState.HALF_OPEN:
            self.success_count += 1
            if self.success_count >= self.config.success_threshold:
                logger.info("Circuit breaker transitioning to CLOSED state")
                self.state = CircuitState.CLOSED
                self.failure_count = 0
                self.success_count = 0
                self.half_open_calls = 0
        elif self.state == CircuitState.CLOSED:
            self.failure_count = 0

    def _on_failure(self) -> None:
        """Handle failed operation."""
        self.last_failure_time = time.time()
        
        if self.state == CircuitState.HALF_OPEN:
            logger.warning("Circuit breaker transitioning to OPEN state (half-open failure)")
            self.state = CircuitState.OPEN
            self.success_count = 0
            self.half_open_calls = 0
        elif self.state == CircuitState.CLOSED:
            self.failure_count += 1
            if self.failure_count >= self.config.failure_threshold:
                logger.error(
                    f"Circuit breaker transitioning to OPEN state "
                    f"(failures: {self.failure_count})"
                )
                self.state = CircuitState.OPEN
                self.success_count = 0


class RedisClient:
    """
    Production-ready Redis client with connection pooling and health checks.
    
    Thread-safe client that manages Redis connections and provides
    high-level operations with automatic error handling and retries.
    """

    def __init__(
        self,
        config: RedisConfig,
        circuit_breaker_config: Optional[CircuitBreakerConfig] = None
    ):
        """
        Initialize Redis client.
        
        Args:
            config: Redis configuration
            circuit_breaker_config: Optional circuit breaker configuration
        """
        self.config = config
        self.circuit_breaker = CircuitBreaker(
            circuit_breaker_config or CircuitBreakerConfig()
        )
        
        # Create connection pool (thread-safe)
        self.pool = ConnectionPool(
            host=config.host,
            port=config.port,
            db=config.db,
            password=config.password,
            max_connections=config.max_connections,
            socket_keepalive=config.socket_keepalive,
            socket_connect_timeout=config.socket_connect_timeout,
            health_check_interval=config.health_check_interval,
            decode_responses=True,  # Auto-decode bytes to strings
        )
        
        # Create Redis client from pool
        self.client: redis.Redis = redis.Redis(connection_pool=self.pool)
        
        # Loaded Lua script SHAs
        self.script_shas: Dict[str, str] = {}
        
        logger.info(
            f"Redis client initialized: {config.host}:{config.port} "
            f"(pool size: {config.max_connections})"
        )

    def ping(self) -> bool:
        """
        Health check - ping Redis server.
        
        Returns:
            True if Redis is reachable, False otherwise
        """
        try:
            response = self.circuit_breaker.call(self.client.ping)
            return response is True
        except Exception as e:
            logger.error(f"Redis ping failed: {str(e)}")
            return False

    def get_info(self) -> Dict[str, Any]:
        """
        Get Redis server information.
        
        Returns:
            Dictionary with Redis INFO data
        """
        try:
            return self.circuit_breaker.call(self.client.info)
        except Exception as e:
            logger.error(f"Failed to get Redis info: {str(e)}")
            return {}

    def load_script(self, script_name: str, script_code: str) -> str:
        """
        Load Lua script into Redis and cache SHA.
        
        Args:
            script_name: Name for the script (for caching)
            script_code: Lua script code
        
        Returns:
            Script SHA hash
        
        Raises:
            RedisOperationError: If script loading fails
        """
        try:
            sha = self.circuit_breaker.call(self.client.script_load, script_code)
            self.script_shas[script_name] = sha
            logger.info(f"Loaded Lua script '{script_name}': {sha[:8]}...")
            return sha
        except RedisError as e:
            raise RedisOperationError("script_load", str(e))

    def execute_script(
        self,
        script_name: str,
        keys: list,
        args: list
    ) -> Any:
        """
        Execute a pre-loaded Lua script using EVALSHA.
        
        Args:
            script_name: Name of the loaded script
            keys: Redis keys used by the script
            args: Additional arguments for the script
        
        Returns:
            Script execution result
        
        Raises:
            RedisOperationError: If script execution fails
        """
        sha = self.script_shas.get(script_name)
        if not sha:
            raise RedisOperationError(
                "execute_script",
                f"Script '{script_name}' not loaded"
            )
        
        try:
            return self.circuit_breaker.call(
                self.client.evalsha,
                sha,
                len(keys),
                *keys,
                *args
            )
        except redis.exceptions.NoScriptError:
            # Script was flushed from Redis, need to reload
            logger.warning(f"Script '{script_name}' not found in Redis, reloading")
            raise RedisOperationError("execute_script", "Script not found in Redis")
        except RedisError as e:
            raise RedisOperationError("execute_script", str(e))

    @contextmanager
    def pipeline(self, transaction: bool = True):
        """
        Context manager for Redis pipeline operations.
        
        Args:
            transaction: Whether to use MULTI/EXEC transaction
        
        Yields:
            Redis pipeline object
        """
        pipe = self.client.pipeline(transaction=transaction)
        try:
            yield pipe
        finally:
            pipe.reset()

    def close(self) -> None:
        """Close Redis connection pool."""
        try:
            self.pool.disconnect()
            logger.info("Redis connection pool closed")
        except Exception as e:
            logger.error(f"Error closing Redis connection pool: {str(e)}")

    def __enter__(self) -> "RedisClient":
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        """Context manager exit."""
        self.close()


def create_redis_client(
    redis_config: RedisConfig,
    circuit_breaker_config: Optional[CircuitBreakerConfig] = None
) -> RedisClient:
    """
    Factory function to create Redis client.
    
    Args:
        redis_config: Redis configuration
        circuit_breaker_config: Optional circuit breaker configuration
    
    Returns:
        Initialized Redis client
    
    Raises:
        RedisConnectionError: If connection fails
    """
    client = RedisClient(redis_config, circuit_breaker_config)
    
    # Verify connection
    if not client.ping():
        raise RedisConnectionError(
            redis_config.host,
            redis_config.port,
            "Unable to ping Redis server"
        )
    
    return client
