"""
Configuration Management using Pydantic Settings.

Provides environment-based configuration with validation, defaults, and type safety.
All configuration can be overridden via environment variables.

Design Decisions:
- Pydantic Settings for automatic env var parsing and validation
- Typed configuration prevents runtime errors
- Validation on startup ensures fail-fast behavior
- Supports .env file loading for local development
"""

from typing import Optional

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class RedisConfig(BaseSettings):
    """Redis connection configuration."""

    host: str = Field(default="localhost", description="Redis host")
    port: int = Field(default=6379, ge=1, le=65535, description="Redis port")
    db: int = Field(default=0, ge=0, le=15, description="Redis database number")
    password: Optional[str] = Field(default=None, description="Redis password")
    max_connections: int = Field(
        default=50, ge=1, le=1000, description="Maximum connection pool size"
    )
    socket_keepalive: bool = Field(
        default=True, description="Enable TCP keepalive"
    )
    socket_connect_timeout: int = Field(
        default=5, ge=1, le=60, description="Connection timeout in seconds"
    )
    health_check_interval: int = Field(
        default=30, ge=10, le=300, description="Health check interval in seconds"
    )

    model_config = SettingsConfigDict(env_prefix="REDIS_", case_sensitive=False)


class WorkerConfig(BaseSettings):
    """Worker pool configuration."""

    pool_size: int = Field(
        default=10, ge=1, le=200, description="Number of worker threads"
    )
    heartbeat_interval: int = Field(
        default=15, ge=5, le=60, description="Worker heartbeat interval in seconds"
    )
    heartbeat_timeout: int = Field(
        default=45, ge=15, le=300, description="Worker heartbeat timeout in seconds"
    )
    poll_interval: float = Field(
        default=1.0, ge=0.1, le=10.0, description="Queue polling interval in seconds"
    )
    graceful_shutdown_timeout: int = Field(
        default=30, ge=10, le=300, description="Graceful shutdown timeout in seconds"
    )

    model_config = SettingsConfigDict(env_prefix="WORKER_", case_sensitive=False)

    @field_validator("heartbeat_timeout")
    @classmethod
    def validate_heartbeat_timeout(cls, v: int, info) -> int:
        """Ensure heartbeat timeout is at least 2x the interval."""
        if "heartbeat_interval" in info.data:
            min_timeout = info.data["heartbeat_interval"] * 2
            if v < min_timeout:
                raise ValueError(
                    f"heartbeat_timeout ({v}s) must be at least 2x heartbeat_interval ({min_timeout}s)"
                )
        return v


class TaskConfig(BaseSettings):
    """Task execution configuration."""

    default_timeout: int = Field(
        default=300, ge=1, le=3600, description="Default task timeout in seconds"
    )
    max_retries: int = Field(
        default=3, ge=0, le=10, description="Maximum retry attempts"
    )
    retry_backoff_base: int = Field(
        default=2, ge=1, le=10, description="Exponential backoff base multiplier"
    )
    retry_backoff_max: int = Field(
        default=300, ge=10, le=3600, description="Maximum backoff time in seconds"
    )
    result_ttl: int = Field(
        default=86400, ge=60, le=604800, description="Result cache TTL in seconds (default: 1 day)"
    )

    model_config = SettingsConfigDict(env_prefix="TASK_", case_sensitive=False)


class QueueConfig(BaseSettings):
    """Queue management configuration."""

    max_size: int = Field(
        default=100000, ge=1000, le=10000000, description="Maximum tasks per queue"
    )
    aging_enabled: bool = Field(
        default=True, description="Enable task aging to prevent starvation"
    )
    aging_interval: int = Field(
        default=300, ge=60, le=3600, description="Aging check interval in seconds"
    )
    aging_boost: int = Field(
        default=1, ge=0, le=4, description="Priority boost for aged tasks"
    )

    model_config = SettingsConfigDict(env_prefix="QUEUE_", case_sensitive=False)


class RateLimitConfig(BaseSettings):
    """Rate limiting configuration."""

    enabled: bool = Field(default=True, description="Enable rate limiting")
    default_requests: int = Field(
        default=100, ge=1, le=100000, description="Default requests per window"
    )
    default_window: int = Field(
        default=60, ge=1, le=3600, description="Default time window in seconds"
    )

    model_config = SettingsConfigDict(env_prefix="RATE_LIMIT_", case_sensitive=False)


class DedupConfig(BaseSettings):
    """Deduplication configuration."""

    enabled: bool = Field(default=True, description="Enable task deduplication")
    window_ttl: int = Field(
        default=3600, ge=60, le=86400, description="Deduplication window TTL in seconds"
    )

    model_config = SettingsConfigDict(env_prefix="DEDUP_", case_sensitive=False)


class CircuitBreakerConfig(BaseSettings):
    """Circuit breaker configuration for Redis operations."""

    failure_threshold: int = Field(
        default=5, ge=1, le=100, description="Failures before opening circuit"
    )
    success_threshold: int = Field(
        default=2, ge=1, le=10, description="Successes to close circuit from half-open"
    )
    timeout: int = Field(
        default=60, ge=10, le=600, description="Time before attempting recovery (seconds)"
    )
    half_open_max_calls: int = Field(
        default=1, ge=1, le=10, description="Max calls allowed in half-open state"
    )

    model_config = SettingsConfigDict(
        env_prefix="CIRCUIT_BREAKER_", case_sensitive=False
    )


class APIConfig(BaseSettings):
    """API server configuration."""

    host: str = Field(default="0.0.0.0", description="API bind host")
    port: int = Field(default=8000, ge=1, le=65535, description="API bind port")
    workers: int = Field(default=4, ge=1, le=32, description="Number of API workers")
    reload: bool = Field(default=False, description="Enable auto-reload for development")
    log_level: str = Field(
        default="info", description="Log level (debug, info, warning, error)"
    )

    model_config = SettingsConfigDict(env_prefix="API_", case_sensitive=False)


class MonitoringConfig(BaseSettings):
    """Monitoring and metrics configuration."""

    metrics_enabled: bool = Field(default=True, description="Enable Prometheus metrics")
    prometheus_port: int = Field(
        default=9090, ge=1, le=65535, description="Prometheus metrics port"
    )

    model_config = SettingsConfigDict(env_prefix="MONITORING_", case_sensitive=False)


class LoggingConfig(BaseSettings):
    """Logging configuration."""

    level: str = Field(default="INFO", description="Log level")
    format: str = Field(
        default="json", description="Log format: json or text"
    )
    file: Optional[str] = Field(default=None, description="Log file path (optional)")

    model_config = SettingsConfigDict(env_prefix="LOG_", case_sensitive=False)

    @field_validator("level")
    @classmethod
    def validate_log_level(cls, v: str) -> str:
        """Validate log level."""
        valid_levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
        v_upper = v.upper()
        if v_upper not in valid_levels:
            raise ValueError(f"Invalid log level. Must be one of: {valid_levels}")
        return v_upper

    @field_validator("format")
    @classmethod
    def validate_log_format(cls, v: str) -> str:
        """Validate log format."""
        valid_formats = ["json", "text"]
        v_lower = v.lower()
        if v_lower not in valid_formats:
            raise ValueError(f"Invalid log format. Must be one of: {valid_formats}")
        return v_lower


class MasterConfig(BaseSettings):
    """Master scheduler configuration."""

    enabled: bool = Field(default=True, description="Enable master scheduler")
    orphan_task_check_interval: int = Field(
        default=60, ge=10, le=600, description="Orphaned task check interval in seconds"
    )
    scheduled_task_check_interval: int = Field(
        default=10, ge=1, le=60, description="Scheduled task promotion interval in seconds"
    )
    worker_health_check_interval: int = Field(
        default=30, ge=10, le=300, description="Worker health check interval in seconds"
    )

    model_config = SettingsConfigDict(env_prefix="MASTER_", case_sensitive=False)


class Settings(BaseSettings):
    """
    Main application settings.
    
    Aggregates all configuration sections and provides a single settings object.
    Can be instantiated once at startup and shared across the application.
    
    Usage:
        settings = Settings()
        redis_client = RedisClient(settings.redis)
    """

    redis: RedisConfig = Field(default_factory=RedisConfig)
    worker: WorkerConfig = Field(default_factory=WorkerConfig)
    task: TaskConfig = Field(default_factory=TaskConfig)
    queue: QueueConfig = Field(default_factory=QueueConfig)
    rate_limit: RateLimitConfig = Field(default_factory=RateLimitConfig)
    dedup: DedupConfig = Field(default_factory=DedupConfig)
    circuit_breaker: CircuitBreakerConfig = Field(default_factory=CircuitBreakerConfig)
    api: APIConfig = Field(default_factory=APIConfig)
    monitoring: MonitoringConfig = Field(default_factory=MonitoringConfig)
    logging: LoggingConfig = Field(default_factory=LoggingConfig)
    master: MasterConfig = Field(default_factory=MasterConfig)

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore"
    )

    def __init__(self, **kwargs):
        """Initialize settings and validate configuration."""
        super().__init__(**kwargs)
        self._validate_configuration()

    def _validate_configuration(self) -> None:
        """
        Perform cross-field validation.
        
        Ensures logical consistency between related configuration values.
        """
        # Validate worker heartbeat configuration
        if self.worker.heartbeat_timeout <= self.worker.heartbeat_interval:
            raise ValueError(
                "worker.heartbeat_timeout must be greater than worker.heartbeat_interval"
            )

        # Validate master checks are reasonable
        if self.master.enabled:
            if self.master.worker_health_check_interval <= self.worker.heartbeat_interval:
                raise ValueError(
                    "master.worker_health_check_interval should be > worker.heartbeat_interval"
                )


# Global settings instance (lazy-loaded)
_settings: Optional[Settings] = None


def get_settings() -> Settings:
    """
    Get or create global settings instance.
    
    This function implements the singleton pattern to ensure only one
    settings instance exists throughout the application lifecycle.
    
    Returns:
        Settings: The global settings instance
    """
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings


# Convenience function for testing
def reset_settings() -> None:
    """Reset global settings instance (primarily for testing)."""
    global _settings
    _settings = None
