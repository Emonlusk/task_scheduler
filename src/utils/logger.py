"""
Structured Logging with JSON format and correlation IDs.

Provides consistent logging across the application with:
- JSON structured output for log aggregation (ELK, CloudWatch)
- Correlation IDs for request tracing
- Context managers for automatic context propagation
- Performance timing utilities

Design Decisions:
- JSON format for machine readability and log aggregation
- Thread-local storage for correlation IDs
- Lazy evaluation of log arguments for performance
- Contextual logging with task/worker/request IDs
"""

import json
import logging
import threading
import time
from contextvars import ContextVar
from typing import Any, Dict, Optional
from datetime import datetime
import uuid

from src.utils.config import LoggingConfig


# Context variables for correlation tracking (thread-safe)
correlation_id_var: ContextVar[Optional[str]] = ContextVar("correlation_id", default=None)
task_id_var: ContextVar[Optional[str]] = ContextVar("task_id", default=None)
worker_id_var: ContextVar[Optional[str]] = ContextVar("worker_id", default=None)


class JSONFormatter(logging.Formatter):
    """
    Custom JSON formatter for structured logging.
    
    Outputs log records as JSON objects with consistent schema:
    {
        "timestamp": "2026-01-02T10:30:45.123Z",
        "level": "INFO",
        "logger": "scheduler.worker",
        "message": "Task completed successfully",
        "correlation_id": "abc-123",
        "task_id": "task-456",
        "worker_id": "worker-789",
        "extra": {...}
    }
    """

    def format(self, record: logging.LogRecord) -> str:
        """Format log record as JSON string."""
        log_data = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        # Add correlation IDs from context
        correlation_id = correlation_id_var.get()
        if correlation_id:
            log_data["correlation_id"] = correlation_id

        task_id = task_id_var.get()
        if task_id:
            log_data["task_id"] = task_id

        worker_id = worker_id_var.get()
        if worker_id:
            log_data["worker_id"] = worker_id

        # Add exception info if present
        if record.exc_info:
            log_data["exception"] = self.formatException(record.exc_info)

        # Add extra fields from record
        extra_fields = {}
        for key, value in record.__dict__.items():
            if key not in [
                "name", "msg", "args", "created", "filename", "funcName",
                "levelname", "levelno", "lineno", "module", "msecs",
                "message", "pathname", "process", "processName",
                "relativeCreated", "thread", "threadName", "exc_info",
                "exc_text", "stack_info"
            ]:
                extra_fields[key] = value

        if extra_fields:
            log_data["extra"] = extra_fields

        # Add source location in debug mode
        if record.levelno == logging.DEBUG:
            log_data["source"] = {
                "file": record.pathname,
                "line": record.lineno,
                "function": record.funcName
            }

        return json.dumps(log_data, default=str)


class TextFormatter(logging.Formatter):
    """Human-readable text formatter for development."""

    def format(self, record: logging.LogRecord) -> str:
        """Format log record as readable text."""
        timestamp = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        
        # Build context string
        context_parts = []
        correlation_id = correlation_id_var.get()
        if correlation_id:
            context_parts.append(f"corr={correlation_id[:8]}")
        
        task_id = task_id_var.get()
        if task_id:
            context_parts.append(f"task={task_id[:8]}")
        
        worker_id = worker_id_var.get()
        if worker_id:
            context_parts.append(f"worker={worker_id[:8]}")
        
        context = f"[{' '.join(context_parts)}]" if context_parts else ""
        
        # Format message
        message = f"{timestamp} | {record.levelname:8} | {record.name:30} {context} | {record.getMessage()}"
        
        # Add exception if present
        if record.exc_info:
            message += "\n" + self.formatException(record.exc_info)
        
        return message


def setup_logging(config: LoggingConfig) -> None:
    """
    Configure application-wide logging.
    
    Args:
        config: Logging configuration
    """
    # Get root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(config.level)
    
    # Remove existing handlers
    root_logger.handlers.clear()
    
    # Choose formatter based on config
    if config.format == "json":
        formatter = JSONFormatter()
    else:
        formatter = TextFormatter()
    
    # Console handler
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    root_logger.addHandler(console_handler)
    
    # File handler (optional)
    if config.file:
        file_handler = logging.FileHandler(config.file)
        file_handler.setFormatter(formatter)
        root_logger.addHandler(file_handler)
    
    # Set levels for noisy third-party libraries
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    logging.getLogger("redis").setLevel(logging.WARNING)
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    """
    Get a logger instance.
    
    Args:
        name: Logger name (typically __name__)
    
    Returns:
        Configured logger instance
    """
    return logging.getLogger(name)


class CorrelationContext:
    """
    Context manager for correlation ID tracking.
    
    Usage:
        with CorrelationContext():
            logger.info("This log will have a correlation ID")
    """

    def __init__(self, correlation_id: Optional[str] = None):
        """
        Initialize correlation context.
        
        Args:
            correlation_id: Optional correlation ID, generates one if not provided
        """
        self.correlation_id = correlation_id or str(uuid.uuid4())
        self.token = None

    def __enter__(self) -> str:
        """Enter context and set correlation ID."""
        self.token = correlation_id_var.set(self.correlation_id)
        return self.correlation_id

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Exit context and reset correlation ID."""
        correlation_id_var.reset(self.token)


class TaskContext:
    """
    Context manager for task ID tracking.
    
    Usage:
        with TaskContext(task_id):
            logger.info("Processing task")
    """

    def __init__(self, task_id: str):
        """
        Initialize task context.
        
        Args:
            task_id: Task identifier
        """
        self.task_id = task_id
        self.token = None

    def __enter__(self) -> str:
        """Enter context and set task ID."""
        self.token = task_id_var.set(self.task_id)
        return self.task_id

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Exit context and reset task ID."""
        task_id_var.reset(self.token)


class WorkerContext:
    """
    Context manager for worker ID tracking.
    
    Usage:
        with WorkerContext(worker_id):
            logger.info("Worker started")
    """

    def __init__(self, worker_id: str):
        """
        Initialize worker context.
        
        Args:
            worker_id: Worker identifier
        """
        self.worker_id = worker_id
        self.token = None

    def __enter__(self) -> str:
        """Enter context and set worker ID."""
        self.token = worker_id_var.set(self.worker_id)
        return self.worker_id

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Exit context and reset worker ID."""
        worker_id_var.reset(self.token)


class Timer:
    """
    Context manager for timing operations.
    
    Usage:
        with Timer() as timer:
            # ... do work ...
        logger.info(f"Operation took {timer.elapsed}s")
    """

    def __init__(self):
        """Initialize timer."""
        self.start_time: Optional[float] = None
        self.end_time: Optional[float] = None

    def __enter__(self) -> "Timer":
        """Start timer."""
        self.start_time = time.perf_counter()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Stop timer."""
        self.end_time = time.perf_counter()

    @property
    def elapsed(self) -> float:
        """Get elapsed time in seconds."""
        if self.start_time is None:
            return 0.0
        end = self.end_time if self.end_time is not None else time.perf_counter()
        return end - self.start_time


def log_function_call(logger: logging.Logger):
    """
    Decorator to log function entry/exit with timing.
    
    Usage:
        @log_function_call(logger)
        def process_task(task_id):
            pass
    """
    def decorator(func):
        def wrapper(*args, **kwargs):
            func_name = func.__name__
            logger.debug(f"Entering {func_name}", extra={"args": args, "kwargs": kwargs})
            
            with Timer() as timer:
                try:
                    result = func(*args, **kwargs)
                    logger.debug(
                        f"Exiting {func_name}",
                        extra={"duration_ms": timer.elapsed * 1000}
                    )
                    return result
                except Exception as e:
                    logger.error(
                        f"Error in {func_name}: {str(e)}",
                        extra={"duration_ms": timer.elapsed * 1000},
                        exc_info=True
                    )
                    raise
        
        return wrapper
    return decorator


# Convenience functions for setting context
def set_correlation_id(correlation_id: str) -> None:
    """Set correlation ID for current context."""
    correlation_id_var.set(correlation_id)


def set_task_id(task_id: str) -> None:
    """Set task ID for current context."""
    task_id_var.set(task_id)


def set_worker_id(worker_id: str) -> None:
    """Set worker ID for current context."""
    worker_id_var.set(worker_id)


def get_correlation_id() -> Optional[str]:
    """Get correlation ID from current context."""
    return correlation_id_var.get()


def get_task_id() -> Optional[str]:
    """Get task ID from current context."""
    return task_id_var.get()


def get_worker_id() -> Optional[str]:
    """Get worker ID from current context."""
    return worker_id_var.get()
