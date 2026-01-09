# Task Scheduler Testing Guide

Complete guide to testing your distributed task scheduler.

## Prerequisites

1. **Redis Running**
   ```powershell
   docker ps  # Verify Redis container is running
   # If not running:
   docker start <redis-container-name>
   ```

2. **Application Running**
   ```powershell
   # Activate virtual environment
   .venv\Scripts\Activate.ps1
   
   # Start the application
   python -m uvicorn src.api.app:app --host 0.0.0.0 --port 8000
   ```

## Testing Methods

### Method 1: Web UI (Easiest)

1. **Open the UI**
   - Navigate to: http://localhost:8000
   - Or: http://localhost:8000/ui

2. **Test Features**
   - Submit tasks with different priorities
   - Check task status
   - View task list
   - Monitor system metrics

### Method 2: Swagger API Documentation

1. **Open Swagger UI**
   - Navigate to: http://localhost:8000/docs

2. **Available Endpoints**
   - `POST /api/v1/tasks` - Submit new task
   - `GET /api/v1/tasks/{task_id}` - Get task status
   - `GET /api/v1/tasks` - List all tasks
   - `DELETE /api/v1/tasks/{task_id}` - Cancel task
   - `GET /api/v1/health` - Health check
   - `GET /api/v1/metrics` - Prometheus metrics

### Method 3: Command Line with curl

```powershell
# Submit a task
curl -X POST http://localhost:8000/api/v1/tasks `
  -H "Content-Type: application/json" `
  -d '{
    "task_type": "data_processing",
    "priority": "HIGH",
    "payload": {"data": "test"},
    "timeout": 300,
    "max_retries": 3
  }'

# Check task status (replace TASK_ID)
curl http://localhost:8000/api/v1/tasks/TASK_ID

# List all tasks
curl http://localhost:8000/api/v1/tasks

# Check health
curl http://localhost:8000/api/v1/health

# Get metrics
curl http://localhost:8000/api/v1/metrics
```

### Method 4: Python Script

Create `test_scheduler.py`:

```python
import requests
import time
import json

BASE_URL = "http://localhost:8000/api/v1"

def test_basic_task():
    """Test submitting a basic task."""
    print("\\n=== Test 1: Submit Basic Task ===")
    
    task_data = {
        "task_type": "example_task",
        "priority": "MEDIUM",
        "payload": {"message": "Hello, World!"},
        "timeout": 300,
        "max_retries": 3
    }
    
    response = requests.post(f"{BASE_URL}/tasks", json=task_data)
    print(f"Status: {response.status_code}")
    result = response.json()
    print(f"Task ID: {result['task_id']}")
    
    return result['task_id']

def test_check_status(task_id):
    """Test checking task status."""
    print(f"\\n=== Test 2: Check Task Status ===")
    
    response = requests.get(f"{BASE_URL}/tasks/{task_id}")
    print(f"Status: {response.status_code}")
    print(json.dumps(response.json(), indent=2))

def test_priority_tasks():
    """Test tasks with different priorities."""
    print("\\n=== Test 3: Submit Tasks with Different Priorities ===")
    
    priorities = ["HIGH", "MEDIUM", "LOW"]
    task_ids = []
    
    for priority in priorities:
        task_data = {
            "task_type": f"priority_test_{priority.lower()}",
            "priority": priority,
            "payload": {"priority": priority},
            "timeout": 300,
            "max_retries": 3
        }
        
        response = requests.post(f"{BASE_URL}/tasks", json=task_data)
        result = response.json()
        task_ids.append(result['task_id'])
        print(f"{priority} priority task: {result['task_id']}")
    
    return task_ids

def test_dependencies():
    """Test task dependencies."""
    print("\\n=== Test 4: Task Dependencies ===")
    
    # Submit first task
    task1_data = {
        "task_type": "parent_task",
        "priority": "HIGH",
        "payload": {"step": 1},
        "timeout": 300,
        "max_retries": 3
    }
    
    response1 = requests.post(f"{BASE_URL}/tasks", json=task1_data)
    task1_id = response1.json()['task_id']
    print(f"Parent task: {task1_id}")
    
    # Submit dependent task
    task2_data = {
        "task_type": "child_task",
        "priority": "HIGH",
        "payload": {"step": 2},
        "dependencies": [task1_id],
        "timeout": 300,
        "max_retries": 3
    }
    
    response2 = requests.post(f"{BASE_URL}/tasks", json=task2_data)
    task2_id = response2.json()['task_id']
    print(f"Child task (depends on parent): {task2_id}")
    
    return task1_id, task2_id

def test_bulk_submission():
    """Test submitting multiple tasks."""
    print("\\n=== Test 5: Bulk Task Submission ===")
    
    task_ids = []
    for i in range(10):
        task_data = {
            "task_type": f"bulk_task_{i}",
            "priority": "MEDIUM",
            "payload": {"index": i, "timestamp": time.time()},
            "timeout": 300,
            "max_retries": 3
        }
        
        response = requests.post(f"{BASE_URL}/tasks", json=task_data)
        task_ids.append(response.json()['task_id'])
    
    print(f"Submitted {len(task_ids)} tasks")
    return task_ids

def test_list_tasks():
    """Test listing all tasks."""
    print("\\n=== Test 6: List All Tasks ===")
    
    response = requests.get(f"{BASE_URL}/tasks")
    result = response.json()
    print(f"Total tasks: {result['total']}")
    print(f"Showing {len(result['tasks'])} tasks")

def test_health_check():
    """Test health endpoint."""
    print("\\n=== Test 7: Health Check ===")
    
    response = requests.get(f"{BASE_URL}/health")
    health = response.json()
    print(f"Status: {health['status']}")
    print(f"Redis: {health['components']['redis']}")
    print(f"Workers: {health['components']['workers']}")

def test_metrics():
    """Test metrics endpoint."""
    print("\\n=== Test 8: Metrics ===")
    
    response = requests.get(f"{BASE_URL}/metrics")
    metrics = response.text
    
    # Parse some key metrics
    for line in metrics.split('\\n'):
        if line.startswith('tasks_submitted_total'):
            print(f"Tasks Submitted: {line.split()[1]}")
        elif line.startswith('tasks_completed_total'):
            print(f"Tasks Completed: {line.split()[1]}")
        elif line.startswith('active_workers'):
            print(f"Active Workers: {line.split()[1]}")

if __name__ == "__main__":
    print("=== Task Scheduler Testing Suite ===")
    
    try:
        # Run tests
        task_id = test_basic_task()
        time.sleep(1)
        
        test_check_status(task_id)
        test_priority_tasks()
        test_dependencies()
        test_bulk_submission()
        
        time.sleep(2)  # Wait for some tasks to process
        
        test_list_tasks()
        test_health_check()
        test_metrics()
        
        print("\\n=== All Tests Completed ===")
        
    except Exception as e:
        print(f"\\nError during testing: {e}")
```

Run it:
```powershell
python test_scheduler.py
```

## Comprehensive Test Scenarios

### Scenario 1: Basic Task Flow

1. Submit a simple task
2. Check its status immediately (should be PENDING or RUNNING)
3. Wait a few seconds
4. Check status again (should be COMPLETED or FAILED)

### Scenario 2: Priority Testing

1. Submit 3 tasks: HIGH, MEDIUM, LOW priority
2. Observe which gets processed first
3. HIGH should be picked up before MEDIUM and LOW

### Scenario 3: Dependency Testing

1. Submit Task A
2. Submit Task B with dependency on Task A
3. Task B should not run until Task A completes

### Scenario 4: Retry Testing

1. Submit a task that will fail (invalid task type or payload)
2. Check retry_count increases
3. After max_retries, status should be FAILED

### Scenario 5: Concurrent Load Testing

1. Submit 100 tasks simultaneously
2. Monitor metrics to see throughput
3. Check completion rates

### Scenario 6: Worker Scaling

1. Start with 1 worker
2. Submit many tasks
3. Stop application
4. Increase worker pool size in config
5. Restart and observe faster processing

## Expected Behaviors

### Task Lifecycle States

1. **PENDING** - Task submitted, waiting in queue
2. **RUNNING** - Worker picked up task, executing
3. **COMPLETED** - Task finished successfully
4. **FAILED** - Task failed after retries
5. **CANCELLED** - Task was cancelled

### Metrics to Monitor

- **tasks_submitted_total** - Total tasks submitted
- **tasks_completed_total** - Successfully completed
- **tasks_failed_total** - Failed tasks
- **active_workers** - Number of active workers
- **task_wait_time** - Time in queue before execution
- **task_execution_time** - Time to execute

## Troubleshooting

### Tasks Not Processing

```powershell
# Check if workers are running
curl http://localhost:8000/api/v1/health

# Check Redis connection
docker ps
docker logs <redis-container>

# Check application logs
# Look for "Worker pool started" message
```

### Connection Refused Errors

```powershell
# Verify application is running
netstat -ano | Select-String "8000"

# Check for errors in terminal where app is running
```

### Tasks Stuck in PENDING

```powershell
# Check worker configuration
# Verify workers are polling for tasks
# Check Redis connection

# In Python:
import redis
r = redis.Redis(host='localhost', port=6379, decode_responses=True)
r.ping()  # Should return True
```

## Performance Testing

### Load Test with Apache Bench (if installed)

```bash
# Install: choco install apache-httpd
ab -n 1000 -c 10 -p task.json -T application/json http://localhost:8000/api/v1/tasks
```

Where `task.json` contains:
```json
{
  "task_type": "load_test",
  "priority": "MEDIUM",
  "payload": {},
  "timeout": 300,
  "max_retries": 3
}
```

### Load Test with Python

```python
import concurrent.futures
import requests

def submit_task(i):
    response = requests.post(
        "http://localhost:8000/api/v1/tasks",
        json={
            "task_type": f"load_test_{i}",
            "priority": "MEDIUM",
            "payload": {"index": i}
        }
    )
    return response.status_code

# Submit 1000 tasks concurrently
with concurrent.futures.ThreadPoolExecutor(max_workers=50) as executor:
    results = list(executor.map(submit_task, range(1000)))

print(f"Success rate: {results.count(200)/len(results)*100}%")
```

## Monitoring & Observability

### View Real-time Metrics

1. **Prometheus** (if you set it up):
   - Navigate to: http://localhost:9090
   - Query: `tasks_submitted_total`

2. **Application Logs**:
   - Watch terminal where app is running
   - Look for task execution logs

3. **Redis CLI**:
   ```bash
   docker exec -it <redis-container> redis-cli
   KEYS *
   LLEN tasks:queue:priority:2  # Check queue length
   ```

## Success Criteria

✅ Application starts without errors
✅ Health endpoint returns "healthy"
✅ Can submit tasks via UI/API
✅ Tasks transition from PENDING → RUNNING → COMPLETED
✅ Metrics show increasing task counts
✅ Workers are actively processing tasks
✅ Dependencies are respected
✅ Priorities are honored (HIGH before LOW)
✅ Failed tasks retry according to configuration
✅ System handles concurrent requests

## Next Steps

After successful testing:

1. **Production Deployment**
   - Use Docker Compose (see docker-compose.yml)
   - Configure environment variables
   - Set up monitoring (Prometheus + Grafana)

2. **Scaling**
   - Increase worker pool size
   - Add more worker instances
   - Scale Redis with Redis Cluster

3. **Custom Task Executors**
   - Implement your own task logic
   - Register custom task types
   - Add business logic handlers

Enjoy testing your distributed task scheduler! 🚀
