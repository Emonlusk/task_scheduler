"""
Task Serialization and Deserialization.

Handles efficient conversion between Task objects and Redis-storable formats.
Supports both JSON (human-readable) and optional MessagePack (compact).

Design Decisions:
- JSON as default for debuggability
- MessagePack optional for performance (smaller size, faster)
- Validation on deserialization
- Handle datetime conversions properly
"""

import hashlib
import json
from typing import Any, Dict

from src.scheduler.task import Task
from src.utils.exceptions import TaskValidationError
from src.utils.logger import get_logger

logger = get_logger(__name__)


def serialize_task(task: Task) -> Dict[str, str]:
    """
    Serialize Task to Redis hash format.
    
    Args:
        task: Task instance to serialize
    
    Returns:
        Dictionary suitable for Redis HSET
    """
    return task.to_redis_hash()


def deserialize_task(data: Dict[str, str]) -> Task:
    """
    Deserialize Task from Redis hash format.
    
    Args:
        data: Dictionary from Redis HGETALL
    
    Returns:
        Task instance
    
    Raises:
        TaskValidationError: If deserialization fails
    """
    try:
        return Task.from_redis_hash(data)
    except Exception as e:
        logger.error(f"Failed to deserialize task: {str(e)}", extra={"data": data})
        raise TaskValidationError(f"Deserialization failed: {str(e)}")


def generate_dedup_key(task_type: str, payload: Dict[str, Any]) -> str:
    """
    Generate deduplication key from task type and payload.
    
    Creates a content-based hash that uniquely identifies functionally
    identical tasks. Two tasks with same type and payload will have
    the same dedup key.
    
    Args:
        task_type: Task type
        payload: Task payload dictionary
    
    Returns:
        Hexadecimal hash string (SHA-256)
    """
    # Sort payload keys for consistent hashing
    payload_json = json.dumps(payload, sort_keys=True, default=str)
    content = f"{task_type}:{payload_json}"
    
    # Generate SHA-256 hash
    hash_obj = hashlib.sha256(content.encode("utf-8"))
    return hash_obj.hexdigest()


def calculate_task_hash(task: Task) -> str:
    """
    Calculate content hash for task.
    
    Args:
        task: Task instance
    
    Returns:
        Hexadecimal hash string
    """
    return generate_dedup_key(task.task_type, task.payload)
