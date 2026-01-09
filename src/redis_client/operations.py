"""
Lua Scripts for Atomic Redis Operations.

Implements critical distributed system operations using Lua scripts
for atomicity. These scripts run on Redis server, eliminating race
conditions in multi-worker scenarios.

Key Scripts:
1. atomic_claim_task: Atomically claim a task from priority queues
2. atomic_state_transition: Update task status with optimistic locking
3. atomic_dependency_resolution: Decrement dependencies on completion
4. atomic_dedup_check: Check and register task for deduplication
5. atomic_enqueue: Safely enqueue task with validation

Design Decisions:
- All state changes must be atomic to prevent race conditions
- Scripts pre-loaded at startup and executed via EVALSHA for performance
- Scripts include validation to maintain data consistency
- Return structured data for error handling
"""

from typing import Any, Dict, List

from src.redis_client.connection import RedisClient
from src.utils.logger import get_logger

logger = get_logger(__name__)


# ============================================================================
# Lua Script: Atomic Task Claiming
# ============================================================================

LUA_ATOMIC_CLAIM_TASK = """
-- Atomically claim highest priority task from queues
-- KEYS: queue:0, queue:1, queue:2, queue:3, queue:4, paused_queues
-- ARGV: current_time, worker_id, heartbeat_timeout

local current_time = tonumber(ARGV[1])
local worker_id = ARGV[2]
local heartbeat_timeout = tonumber(ARGV[3])

-- Check paused queues
local paused_queues = redis.call('SMEMBERS', KEYS[6])
local paused_set = {}
for _, queue in ipairs(paused_queues) do
    paused_set[queue] = true
end

-- Iterate through priority levels (0 = highest)
for i = 1, 5 do
    local queue_key = KEYS[i]
    local priority = i - 1
    
    -- Skip if queue is paused
    if not paused_set[tostring(priority)] then
        -- Get oldest task from this priority (lowest score = oldest)
        local tasks = redis.call('ZRANGE', queue_key, 0, 0, 'WITHSCORES')
        
        if #tasks > 0 then
            local task_id = tasks[1]
            local task_key = 'task:' .. task_id
            
            -- Check if task still exists
            if redis.call('EXISTS', task_key) == 1 then
                -- Check task is ready and dependencies met
                local status = redis.call('HGET', task_key, 'status')
                local pending_deps = tonumber(redis.call('HGET', task_key, 'pending_dependencies') or 0)
                local scheduled_for = redis.call('HGET', task_key, 'scheduled_for')
                
                -- Check if task is ready
                local is_ready = status == 'ready' and pending_deps == 0
                
                -- Check if scheduled time has passed
                if scheduled_for and scheduled_for ~= '' then
                    local scheduled_time = scheduled_for
                    if scheduled_time > tostring(current_time) then
                        is_ready = false
                    end
                end
                
                if is_ready then
                    -- Remove from queue
                    redis.call('ZREM', queue_key, task_id)
                    
                    -- Update task status
                    redis.call('HSET', task_key, 'status', 'running')
                    redis.call('HSET', task_key, 'worker_id', worker_id)
                    redis.call('HSET', task_key, 'started_at', current_time)
                    redis.call('HSET', task_key, 'updated_at', current_time)
                    
                    -- Add to pending tasks set
                    redis.call('SADD', 'pending_tasks', task_id)
                    
                    -- Update worker heartbeat
                    redis.call('SETEX', 'worker:' .. worker_id .. ':heartbeat', 
                              heartbeat_timeout, current_time)
                    
                    return task_id
                end
            else
                -- Task doesn't exist, remove from queue
                redis.call('ZREM', queue_key, task_id)
            end
        end
    end
end

-- No task available
return nil
"""


# ============================================================================
# Lua Script: Atomic State Transition
# ============================================================================

LUA_ATOMIC_STATE_TRANSITION = """
-- Atomically transition task state with validation
-- KEYS: task:{task_id}
-- ARGV: expected_status, new_status, current_time, error_msg (optional)

local task_key = KEYS[1]
local expected_status = ARGV[1]
local new_status = ARGV[2]
local current_time = ARGV[3]
local error_msg = ARGV[4] or ''

-- Check if task exists
if redis.call('EXISTS', task_key) == 0 then
    return redis.error_reply('Task not found')
end

-- Get current status
local current_status = redis.call('HGET', task_key, 'status')

-- Validate state transition
if current_status ~= expected_status then
    return redis.error_reply('Invalid state transition: ' .. current_status .. ' -> ' .. new_status)
end

-- Update status
redis.call('HSET', task_key, 'status', new_status)
redis.call('HSET', task_key, 'updated_at', current_time)

-- Additional updates based on new status
if new_status == 'completed' then
    redis.call('HSET', task_key, 'completed_at', current_time)
    redis.call('SREM', 'pending_tasks', task_key)
    
    -- Add to completed tasks (sorted by completion time)
    local date = os.date('%Y-%m-%d', current_time)
    redis.call('ZADD', 'completed_tasks:' .. date, current_time, task_key)
    
elseif new_status == 'failed' then
    if error_msg ~= '' then
        redis.call('HSET', task_key, 'error', error_msg)
    end
    redis.call('SREM', 'pending_tasks', task_key)
    
    -- Check if should retry
    local retry_count = tonumber(redis.call('HGET', task_key, 'retry_count') or 0)
    local max_retries = tonumber(redis.call('HGET', task_key, 'max_retries') or 3)
    
    if retry_count >= max_retries then
        -- Move to dead letter queue
        redis.call('HSET', task_key, 'status', 'dead_letter')
        redis.call('LPUSH', 'dead_letter_queue', task_key)
    else
        -- Increment retry count
        redis.call('HINCRBY', task_key, 'retry_count', 1)
        redis.call('LPUSH', 'retry_queue', task_key)
    end
    
elseif new_status == 'cancelled' then
    redis.call('SREM', 'pending_tasks', task_key)
end

return 'OK'
"""


# ============================================================================
# Lua Script: Atomic Dependency Resolution
# ============================================================================

LUA_ATOMIC_DEPENDENCY_RESOLUTION = """
-- Resolve dependencies when a task completes
-- KEYS: completed_task_id
-- ARGV: current_time

local completed_task_id = KEYS[1]
local current_time = ARGV[1]

-- Get dependent tasks
local dependents_key = 'task:' .. completed_task_id .. ':dependents'
local dependent_tasks = redis.call('SMEMBERS', dependents_key)

local promoted_tasks = {}

for _, dependent_task_id in ipairs(dependent_tasks) do
    local task_key = 'task:' .. dependent_task_id
    
    if redis.call('EXISTS', task_key) == 1 then
        -- Decrement pending dependencies
        local pending = redis.call('HINCRBY', task_key, 'pending_dependencies', -1)
        
        -- If no pending dependencies, promote to ready
        if pending == 0 then
            local status = redis.call('HGET', task_key, 'status')
            if status == 'pending' then
                redis.call('HSET', task_key, 'status', 'ready')
                redis.call('HSET', task_key, 'updated_at', current_time)
                
                -- Add to appropriate priority queue
                local priority = redis.call('HGET', task_key, 'priority')
                local queue_key = 'queue:' .. priority
                redis.call('ZADD', queue_key, current_time, dependent_task_id)
                
                table.insert(promoted_tasks, dependent_task_id)
            end
        end
    end
end

-- Clean up dependents set
redis.call('DEL', dependents_key)

return promoted_tasks
"""


# ============================================================================
# Lua Script: Atomic Deduplication Check
# ============================================================================

LUA_ATOMIC_DEDUP_CHECK = """
-- Check and register task for deduplication
-- KEYS: dedup:{hash}
-- ARGV: task_id, ttl

local dedup_key = KEYS[1]
local task_id = ARGV[1]
local ttl = tonumber(ARGV[2])

-- Check if dedup key exists
local existing_task = redis.call('GET', dedup_key)

if existing_task then
    -- Duplicate task found
    return existing_task
else
    -- Register new task
    redis.call('SETEX', dedup_key, ttl, task_id)
    return nil
end
"""


# ============================================================================
# Lua Script: Atomic Task Enqueue
# ============================================================================

LUA_ATOMIC_ENQUEUE = """
-- Atomically enqueue task with validation
-- KEYS: task:{task_id}, queue:{priority}
-- ARGV: task_hash (serialized), priority, current_time, max_queue_size

local task_key = KEYS[1]
local queue_key = KEYS[2]
local task_data = cjson.decode(ARGV[1])
local priority = tonumber(ARGV[2])
local current_time = tonumber(ARGV[3])
local max_queue_size = tonumber(ARGV[4])

-- Check if task already exists
if redis.call('EXISTS', task_key) == 1 then
    return redis.error_reply('Task already exists')
end

-- Check queue size limit
local queue_size = redis.call('ZCARD', queue_key)
if queue_size >= max_queue_size then
    return redis.error_reply('Queue full')
end

-- Create task
for field, value in pairs(task_data) do
    redis.call('HSET', task_key, field, value)
end

-- Add to queue if status is ready
local status = task_data['status']
if status == 'ready' then
    redis.call('ZADD', queue_key, current_time, task_data['task_id'])
end

-- Set up dependencies
if task_data['dependencies'] and task_data['dependencies'] ~= '[]' then
    local deps = cjson.decode(task_data['dependencies'])
    for _, dep_id in ipairs(deps) do
        -- Add this task to dependency's dependents set
        local dependents_key = 'task:' .. dep_id .. ':dependents'
        redis.call('SADD', dependents_key, task_data['task_id'])
    end
end

return 'OK'
"""


# ============================================================================
# Lua Script: Orphaned Task Recovery
# ============================================================================

LUA_ATOMIC_RECOVER_ORPHANED = """
-- Recover orphaned tasks (worker died)
-- KEYS: pending_tasks
-- ARGV: current_time, max_task_time

local current_time = tonumber(ARGV[1])
local max_task_time = tonumber(ARGV[2])

local pending_tasks = redis.call('SMEMBERS', KEYS[1])
local recovered_tasks = {}

for _, task_id in ipairs(pending_tasks) do
    local task_key = 'task:' .. task_id
    
    if redis.call('EXISTS', task_key) == 1 then
        local started_at = redis.call('HGET', task_key, 'started_at')
        local worker_id = redis.call('HGET', task_key, 'worker_id')
        
        if started_at and started_at ~= '' then
            local elapsed = current_time - tonumber(started_at)
            
            -- Check if task exceeded max execution time
            if elapsed > max_task_time then
                -- Check if worker is still alive
                local worker_heartbeat = redis.call('GET', 'worker:' .. worker_id .. ':heartbeat')
                
                if not worker_heartbeat then
                    -- Worker is dead, recover task
                    redis.call('HSET', task_key, 'status', 'ready')
                    redis.call('HSET', task_key, 'worker_id', '')
                    redis.call('HSET', task_key, 'started_at', '')
                    redis.call('HSET', task_key, 'updated_at', current_time)
                    
                    -- Re-enqueue
                    local priority = redis.call('HGET', task_key, 'priority')
                    local queue_key = 'queue:' .. priority
                    redis.call('ZADD', queue_key, current_time, task_id)
                    
                    -- Remove from pending
                    redis.call('SREM', 'pending_tasks', task_id)
                    
                    table.insert(recovered_tasks, task_id)
                end
            end
        end
    else
        -- Task doesn't exist, remove from pending
        redis.call('SREM', 'pending_tasks', task_id)
    end
end

return recovered_tasks
"""


class LuaScriptManager:
    """
    Manager for loading and executing Lua scripts.
    
    Handles script registration, loading, and execution with
    proper error handling and script reload on cache miss.
    """

    def __init__(self, redis_client: RedisClient):
        """
        Initialize script manager.
        
        Args:
            redis_client: Redis client instance
        """
        self.redis_client = redis_client
        self.scripts: Dict[str, str] = {}
        
        # Register all scripts
        self._register_scripts()

    def _register_scripts(self) -> None:
        """Register all Lua scripts."""
        self.scripts = {
            "atomic_claim_task": LUA_ATOMIC_CLAIM_TASK,
            "atomic_state_transition": LUA_ATOMIC_STATE_TRANSITION,
            "atomic_dependency_resolution": LUA_ATOMIC_DEPENDENCY_RESOLUTION,
            "atomic_dedup_check": LUA_ATOMIC_DEDUP_CHECK,
            "atomic_enqueue": LUA_ATOMIC_ENQUEUE,
            "atomic_recover_orphaned": LUA_ATOMIC_RECOVER_ORPHANED,
        }

    def load_all_scripts(self) -> None:
        """Load all registered scripts into Redis."""
        logger.info(f"Loading {len(self.scripts)} Lua scripts into Redis")
        
        for script_name, script_code in self.scripts.items():
            try:
                sha = self.redis_client.load_script(script_name, script_code)
                logger.debug(f"Loaded script '{script_name}': {sha}")
            except Exception as e:
                logger.error(f"Failed to load script '{script_name}': {str(e)}")
                raise

        logger.info("All Lua scripts loaded successfully")

    def execute(
        self,
        script_name: str,
        keys: List[str],
        args: List[Any]
    ) -> Any:
        """
        Execute a Lua script.
        
        Args:
            script_name: Name of the script to execute
            keys: Redis keys for the script
            args: Additional arguments
        
        Returns:
            Script execution result
        """
        try:
            return self.redis_client.execute_script(script_name, keys, args)
        except Exception as e:
            logger.error(
                f"Failed to execute script '{script_name}': {str(e)}",
                extra={"keys": keys, "args": args}
            )
            raise

    def claim_task(
        self,
        current_time: float,
        worker_id: str,
        heartbeat_timeout: int
    ) -> str:
        """
        Atomically claim a task from priority queues.
        
        Args:
            current_time: Current Unix timestamp
            worker_id: Worker identifier
            heartbeat_timeout: Heartbeat timeout in seconds
        
        Returns:
            Task ID or None if no task available
        """
        keys = [
            "queue:0", "queue:1", "queue:2", "queue:3", "queue:4",
            "paused_queues"
        ]
        args = [str(current_time), worker_id, str(heartbeat_timeout)]
        
        result = self.execute("atomic_claim_task", keys, args)
        return result if result else None

    def transition_state(
        self,
        task_id: str,
        expected_status: str,
        new_status: str,
        current_time: float,
        error_msg: str = ""
    ) -> bool:
        """
        Atomically transition task state.
        
        Args:
            task_id: Task identifier
            expected_status: Expected current status
            new_status: Target status
            current_time: Current Unix timestamp
            error_msg: Optional error message
        
        Returns:
            True if successful, False otherwise
        """
        keys = [f"task:{task_id}"]
        args = [expected_status, new_status, str(current_time), error_msg]
        
        try:
            result = self.execute("atomic_state_transition", keys, args)
            return result == "OK"
        except Exception:
            return False

    def resolve_dependencies(
        self,
        completed_task_id: str,
        current_time: float
    ) -> List[str]:
        """
        Resolve dependencies for completed task.
        
        Args:
            completed_task_id: ID of completed task
            current_time: Current Unix timestamp
        
        Returns:
            List of promoted task IDs
        """
        keys = [completed_task_id]
        args = [str(current_time)]
        
        result = self.execute("atomic_dependency_resolution", keys, args)
        return result if result else []

    def check_dedup(
        self,
        dedup_hash: str,
        task_id: str,
        ttl: int
    ) -> str:
        """
        Check for duplicate task.
        
        Args:
            dedup_hash: Deduplication hash
            task_id: Task identifier
            ttl: TTL for dedup key
        
        Returns:
            Existing task ID if duplicate, None otherwise
        """
        keys = [f"dedup:{dedup_hash}"]
        args = [task_id, str(ttl)]
        
        result = self.execute("atomic_dedup_check", keys, args)
        return result if result else None

    def recover_orphaned_tasks(
        self,
        current_time: float,
        max_task_time: int
    ) -> List[str]:
        """
        Recover orphaned tasks.
        
        Args:
            current_time: Current Unix timestamp
            max_task_time: Maximum task execution time
        
        Returns:
            List of recovered task IDs
        """
        keys = ["pending_tasks"]
        args = [str(current_time), str(max_task_time)]
        
        result = self.execute("atomic_recover_orphaned", keys, args)
        return result if result else []
