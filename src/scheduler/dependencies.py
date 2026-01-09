"""
DAG-based Task Dependency Resolution.

Implements directed acyclic graph (DAG) validation and dependency tracking
for complex task workflows.

Key Features:
- Cycle detection using depth-first search (DFS)
- Dependency validation before task submission
- Atomic dependency resolution on task completion
- Dependency graph storage in Redis

Design Decisions:
- Cycle detection at submission time (fail-fast)
- Dependency counter for O(1) readiness checks
- Reverse index (dependents) for efficient propagation
- Support for complex multi-level dependencies
"""

from typing import Dict, List, Set

from src.redis_client.connection import RedisClient
from src.redis_client.operations import LuaScriptManager
from src.scheduler.queue import PriorityQueueManager
from src.scheduler.task import Task, TaskStatus
from src.utils.exceptions import CircularDependencyError, DependencyNotFoundError
from src.utils.logger import get_logger

logger = get_logger(__name__)


class DependencyResolver:
    """
    Resolves and validates task dependencies.
    
    Manages the DAG of task dependencies and ensures tasks are
    executed in the correct order.
    """

    def __init__(
        self,
        redis_client: RedisClient,
        script_manager: LuaScriptManager,
        queue_manager: PriorityQueueManager
    ):
        """
        Initialize dependency resolver.
        
        Args:
            redis_client: Redis client instance
            script_manager: Lua script manager
            queue_manager: Queue manager instance
        """
        self.redis = redis_client
        self.scripts = script_manager
        self.queue_manager = queue_manager

    def validate_dependencies(self, task: Task) -> None:
        """
        Validate task dependencies.
        
        Checks:
        1. All dependencies exist
        2. No circular dependencies
        3. Dependencies are not in failed/cancelled state
        
        Args:
            task: Task with dependencies to validate
        
        Raises:
            DependencyNotFoundError: If dependency doesn't exist
            CircularDependencyError: If circular dependency detected
        """
        if not task.dependencies:
            return
        
        logger.debug(
            f"Validating dependencies for task {task.task_id}",
            extra={"dependencies": task.dependencies}
        )
        
        # Check all dependencies exist
        for dep_id in task.dependencies:
            dep_task = self.queue_manager.get_task(dep_id)
            if not dep_task:
                raise DependencyNotFoundError(task.task_id, dep_id)
            
            # Check dependency is not in failed/cancelled state
            if dep_task.status in [TaskStatus.FAILED, TaskStatus.CANCELLED, TaskStatus.DEAD_LETTER]:
                raise DependencyNotFoundError(
                    task.task_id,
                    f"{dep_id} (status: {dep_task.status})"
                )
        
        # Check for cycles
        self._detect_cycles(task)

    def _detect_cycles(self, task: Task) -> None:
        """
        Detect circular dependencies using DFS.
        
        Args:
            task: Task to check for cycles
        
        Raises:
            CircularDependencyError: If cycle detected
        """
        visited: Set[str] = set()
        rec_stack: Set[str] = set()
        path: List[str] = []
        
        def dfs(task_id: str) -> bool:
            """
            Depth-first search for cycle detection.
            
            Returns:
                True if cycle detected
            """
            visited.add(task_id)
            rec_stack.add(task_id)
            path.append(task_id)
            
            # Get task
            current_task = self.queue_manager.get_task(task_id)
            if not current_task:
                path.pop()
                rec_stack.remove(task_id)
                return False
            
            # Check all dependencies
            for dep_id in current_task.dependencies:
                if dep_id not in visited:
                    if dfs(dep_id):
                        return True
                elif dep_id in rec_stack:
                    # Cycle detected
                    cycle_start = path.index(dep_id)
                    cycle = path[cycle_start:] + [dep_id]
                    raise CircularDependencyError(cycle)
            
            path.pop()
            rec_stack.remove(task_id)
            return False
        
        dfs(task.task_id)

    def resolve_on_completion(self, completed_task_id: str) -> List[str]:
        """
        Resolve dependencies when a task completes.
        
        Atomically:
        1. Decrement dependency counters for dependent tasks
        2. Promote tasks to ready state when all dependencies met
        3. Enqueue promoted tasks
        
        Args:
            completed_task_id: ID of completed task
        
        Returns:
            List of promoted task IDs
        """
        import time
        
        try:
            current_time = time.time()
            promoted_tasks = self.scripts.resolve_dependencies(
                completed_task_id,
                current_time
            )
            
            if promoted_tasks:
                logger.info(
                    f"Resolved dependencies for {completed_task_id}",
                    extra={
                        "completed_task": completed_task_id,
                        "promoted_tasks": promoted_tasks,
                        "count": len(promoted_tasks)
                    }
                )
            
            return promoted_tasks
            
        except Exception as e:
            logger.error(
                f"Failed to resolve dependencies for {completed_task_id}: {str(e)}",
                exc_info=True
            )
            return []

    def get_dependency_status(self, task_id: str) -> Dict[str, any]:
        """
        Get status of all dependencies for a task.
        
        Args:
            task_id: Task identifier
        
        Returns:
            Dictionary with dependency information
        """
        task = self.queue_manager.get_task(task_id)
        if not task:
            return {}
        
        result = {
            "task_id": task_id,
            "total_dependencies": len(task.dependencies),
            "pending_dependencies": task.pending_dependencies,
            "dependencies": []
        }
        
        for dep_id in task.dependencies:
            dep_task = self.queue_manager.get_task(dep_id)
            if dep_task:
                result["dependencies"].append({
                    "task_id": dep_id,
                    "status": dep_task.status,
                    "completed": dep_task.status == TaskStatus.COMPLETED
                })
        
        return result

    def get_dependents(self, task_id: str) -> List[str]:
        """
        Get list of tasks that depend on this task.
        
        Args:
            task_id: Task identifier
        
        Returns:
            List of dependent task IDs
        """
        dependents_key = f"task:{task_id}:dependents"
        
        try:
            return list(self.redis.client.smembers(dependents_key))
        except Exception as e:
            logger.error(f"Failed to get dependents for {task_id}: {str(e)}")
            return []

    def visualize_dag(self, root_task_id: str, max_depth: int = 5) -> str:
        """
        Generate ASCII visualization of dependency DAG.
        
        Args:
            root_task_id: Root task to visualize from
            max_depth: Maximum depth to traverse
        
        Returns:
            ASCII representation of DAG
        """
        lines = []
        visited = set()
        
        def traverse(task_id: str, depth: int, prefix: str = "") -> None:
            """Recursively traverse and build visualization."""
            if depth > max_depth or task_id in visited:
                return
            
            visited.add(task_id)
            task = self.queue_manager.get_task(task_id)
            if not task:
                return
            
            # Add task line
            status_symbol = {
                TaskStatus.PENDING: "⏸",
                TaskStatus.READY: "⏳",
                TaskStatus.RUNNING: "▶",
                TaskStatus.COMPLETED: "✓",
                TaskStatus.FAILED: "✗",
                TaskStatus.CANCELLED: "⊗",
            }.get(task.status, "?")
            
            # Safely get priority name (handles both enum and int)
            priority_name = task.priority.name if hasattr(task.priority, 'name') else str(task.priority)
            lines.append(
                f"{prefix}{status_symbol} {task_id[:8]} "
                f"[{task.task_type}] ({priority_name})"
            )
            
            # Traverse dependencies
            if task.dependencies:
                for i, dep_id in enumerate(task.dependencies):
                    is_last = i == len(task.dependencies) - 1
                    new_prefix = prefix + ("    " if is_last else "│   ")
                    connector = "└── " if is_last else "├── "
                    
                    lines.append(f"{prefix}{connector}")
                    traverse(dep_id, depth + 1, new_prefix)
        
        traverse(root_task_id, 0)
        return "\n".join(lines)
