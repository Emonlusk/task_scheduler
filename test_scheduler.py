"""
Comprehensive Test Suite for Distributed Task Scheduler

This script tests all features of the task scheduler including:
- Basic task submission
- Priority handling
- Task dependencies
- Bulk operations
- Health checks
- Metrics collection
"""

import requests
import time
import json
from typing import List, Tuple

BASE_URL = "http://localhost:8000/api/v1"

def print_section(title: str):
    """Print a formatted section header."""
    print(f"\n{'='*60}")
    print(f"  {title}")
    print(f"{'='*60}\n")

def test_basic_task() -> str:
    """Test 1: Submit a basic task."""
    print_section("Test 1: Submit Basic Task")
    
    task_data = {
        "task_type": "example_task",
        "priority": "MEDIUM",
        "payload": {"message": "Hello, World!", "timestamp": time.time()},
        "timeout": 300,
        "max_retries": 3
    }
    
    try:
        response = requests.post(f"{BASE_URL}/tasks", json=task_data)
        response.raise_for_status()
        result = response.json()
        
        print(f"✓ Task submitted successfully")
        print(f"  Task ID: {result['task_id']}")
        print(f"  Status: {result['status']}")
        
        return result['task_id']
    except Exception as e:
        print(f"✗ Failed: {e}")
        return None

def test_check_status(task_id: str):
    """Test 2: Check task status."""
    print_section("Test 2: Check Task Status")
    
    if not task_id:
        print("✗ No task ID provided")
        return
    
    try:
        response = requests.get(f"{BASE_URL}/tasks/{task_id}")
        response.raise_for_status()
        task = response.json()
        
        print(f"✓ Task status retrieved")
        print(f"  Task ID: {task['task_id']}")
        print(f"  Type: {task['task_type']}")
        print(f"  Status: {task['status']}")
        print(f"  Priority: {task['priority']}")
        print(f"  Retry Count: {task['retry_count']}/{task['max_retries']}")
        
        if task.get('started_at'):
            print(f"  Started: {time.ctime(task['started_at'])}")
        if task.get('completed_at'):
            print(f"  Completed: {time.ctime(task['completed_at'])}")
            
    except Exception as e:
        print(f"✗ Failed: {e}")

def test_priority_tasks() -> List[str]:
    """Test 3: Submit tasks with different priorities."""
    print_section("Test 3: Priority Tasks")
    
    priorities = ["HIGH", "MEDIUM", "LOW"]
    task_ids = []
    
    print("Submitting tasks with different priorities...")
    
    for priority in priorities:
        task_data = {
            "task_type": f"priority_test_{priority.lower()}",
            "priority": priority,
            "payload": {
                "priority": priority,
                "message": f"This is a {priority} priority task"
            },
            "timeout": 300,
            "max_retries": 3
        }
        
        try:
            response = requests.post(f"{BASE_URL}/tasks", json=task_data)
            response.raise_for_status()
            result = response.json()
            task_ids.append(result['task_id'])
            print(f"✓ {priority:6} priority task: {result['task_id']}")
        except Exception as e:
            print(f"✗ {priority} priority task failed: {e}")
    
    print(f"\n✓ Submitted {len(task_ids)} priority tasks")
    return task_ids

def test_dependencies() -> Tuple[str, str]:
    """Test 4: Task dependencies."""
    print_section("Test 4: Task Dependencies")
    
    # Submit parent task
    print("Submitting parent task...")
    task1_data = {
        "task_type": "parent_task",
        "priority": "HIGH",
        "payload": {"step": 1, "message": "I am the parent task"},
        "timeout": 300,
        "max_retries": 3
    }
    
    try:
        response1 = requests.post(f"{BASE_URL}/tasks", json=task1_data)
        response1.raise_for_status()
        task1_id = response1.json()['task_id']
        print(f"✓ Parent task submitted: {task1_id}")
        
        # Submit dependent task
        print("\nSubmitting child task (depends on parent)...")
        task2_data = {
            "task_type": "child_task",
            "priority": "HIGH",
            "payload": {"step": 2, "message": "I depend on the parent"},
            "dependencies": [task1_id],
            "timeout": 300,
            "max_retries": 3
        }
        
        response2 = requests.post(f"{BASE_URL}/tasks", json=task2_data)
        response2.raise_for_status()
        task2_id = response2.json()['task_id']
        print(f"✓ Child task submitted: {task2_id}")
        print(f"  Dependencies: [{task1_id}]")
        
        return task1_id, task2_id
        
    except Exception as e:
        print(f"✗ Failed: {e}")
        return None, None

def test_bulk_submission(count: int = 20) -> List[str]:
    """Test 5: Bulk task submission."""
    print_section(f"Test 5: Bulk Submission ({count} tasks)")
    
    task_ids = []
    failed = 0
    
    print(f"Submitting {count} tasks...")
    start_time = time.time()
    
    for i in range(count):
        task_data = {
            "task_type": f"bulk_task_{i}",
            "priority": "MEDIUM",
            "payload": {
                "index": i,
                "timestamp": time.time(),
                "data": f"Bulk task number {i}"
            },
            "timeout": 300,
            "max_retries": 3
        }
        
        try:
            response = requests.post(f"{BASE_URL}/tasks", json=task_data)
            response.raise_for_status()
            task_ids.append(response.json()['task_id'])
        except Exception as e:
            failed += 1
            if failed <= 3:  # Only print first 3 errors
                print(f"✗ Task {i} failed: {e}")
    
    elapsed = time.time() - start_time
    
    print(f"\n✓ Submitted {len(task_ids)}/{count} tasks in {elapsed:.2f}s")
    print(f"  Throughput: {len(task_ids)/elapsed:.2f} tasks/sec")
    if failed > 0:
        print(f"  Failed: {failed}")
    
    return task_ids

def test_list_tasks():
    """Test 6: List all tasks."""
    print_section("Test 6: List All Tasks")
    
    try:
        response = requests.get(f"{BASE_URL}/tasks")
        response.raise_for_status()
        result = response.json()
        
        print(f"✓ Retrieved task list")
        print(f"  Total tasks: {result['total']}")
        print(f"  Returned: {len(result['tasks'])}")
        
        # Count by status
        status_counts = {}
        for task in result['tasks']:
            status = task['status']
            status_counts[status] = status_counts.get(status, 0) + 1
        
        print(f"\n  Status breakdown:")
        for status, count in sorted(status_counts.items()):
            print(f"    {status:12}: {count}")
            
    except Exception as e:
        print(f"✗ Failed: {e}")

def test_health_check():
    """Test 7: Health check."""
    print_section("Test 7: Health Check")
    
    try:
        response = requests.get(f"{BASE_URL}/health")
        response.raise_for_status()
        health = response.json()
        
        print(f"✓ Health check completed")
        print(f"  Overall Status: {health['status']}")
        print(f"  Redis: {health['components']['redis']}")
        print(f"  Workers: {health['components']['workers']}")
        print(f"  Timestamp: {health['timestamp']}")
        
        if health['status'] == 'healthy':
            print(f"\n✓ System is healthy!")
        else:
            print(f"\n⚠ System health issues detected")
            
    except Exception as e:
        print(f"✗ Failed: {e}")

def test_metrics():
    """Test 8: Prometheus metrics."""
    print_section("Test 8: Metrics")
    
    try:
        response = requests.get(f"{BASE_URL}/metrics")
        response.raise_for_status()
        metrics = response.text
        
        print(f"✓ Metrics retrieved")
        
        # Parse key metrics
        metrics_dict = {}
        for line in metrics.split('\n'):
            if line and not line.startswith('#'):
                parts = line.split()
                if len(parts) >= 2:
                    key = parts[0]
                    value = parts[1]
                    
                    if 'tasks_submitted_total' in key:
                        metrics_dict['tasks_submitted'] = float(value)
                    elif 'tasks_completed_total' in key:
                        metrics_dict['tasks_completed'] = float(value)
                    elif 'tasks_failed_total' in key:
                        metrics_dict['tasks_failed'] = float(value)
                    elif key == 'active_workers':
                        metrics_dict['active_workers'] = float(value)
        
        print(f"\n  Key Metrics:")
        print(f"    Tasks Submitted: {metrics_dict.get('tasks_submitted', 0):.0f}")
        print(f"    Tasks Completed: {metrics_dict.get('tasks_completed', 0):.0f}")
        print(f"    Tasks Failed: {metrics_dict.get('tasks_failed', 0):.0f}")
        print(f"    Active Workers: {metrics_dict.get('active_workers', 0):.0f}")
        
        if metrics_dict.get('tasks_submitted', 0) > 0:
            success_rate = (metrics_dict.get('tasks_completed', 0) / 
                          metrics_dict.get('tasks_submitted', 1)) * 100
            print(f"    Success Rate: {success_rate:.1f}%")
            
    except Exception as e:
        print(f"✗ Failed: {e}")

def test_cancel_task(task_id: str):
    """Test 9: Cancel a task."""
    print_section("Test 9: Cancel Task")
    
    if not task_id:
        print("✗ No task ID provided")
        return
    
    try:
        response = requests.delete(f"{BASE_URL}/tasks/{task_id}")
        response.raise_for_status()
        result = response.json()
        
        print(f"✓ Task cancelled")
        print(f"  Message: {result.get('message', 'Task cancelled successfully')}")
        
    except Exception as e:
        print(f"✗ Failed: {e}")

def main():
    """Run all tests."""
    print("\n" + "="*60)
    print("  DISTRIBUTED TASK SCHEDULER - TEST SUITE")
    print("="*60)
    
    # Check if server is running
    try:
        response = requests.get(f"{BASE_URL}/health", timeout=5)
        if response.status_code != 200:
            print("\n✗ Server is not responding correctly")
            print("  Make sure the application is running on http://localhost:8000")
            return
    except requests.exceptions.RequestException:
        print("\n✗ Cannot connect to server")
        print("  Make sure the application is running on http://localhost:8000")
        print("\n  Start with: python -m uvicorn src.api.app:app --host 0.0.0.0 --port 8000")
        return
    
    print("\n✓ Server is running\n")
    
    try:
        # Run tests
        task_id = test_basic_task()
        
        if task_id:
            time.sleep(1)
            test_check_status(task_id)
        
        priority_task_ids = test_priority_tasks()
        parent_id, child_id = test_dependencies()
        bulk_task_ids = test_bulk_submission(20)
        
        # Wait for some processing
        print("\n⏳ Waiting 3 seconds for tasks to process...")
        time.sleep(3)
        
        test_list_tasks()
        test_health_check()
        test_metrics()
        
        # Optional: Test cancellation (uncomment if you want to test this)
        # if bulk_task_ids and len(bulk_task_ids) > 0:
        #     test_cancel_task(bulk_task_ids[0])
        
        print_section("TEST SUITE COMPLETED")
        print("✓ All tests executed successfully!")
        print("\n📊 Next steps:")
        print("  1. Check the Web UI at http://localhost:8000")
        print("  2. View API docs at http://localhost:8000/docs")
        print("  3. Monitor metrics at http://localhost:8000/api/v1/metrics")
        
    except KeyboardInterrupt:
        print("\n\n⚠ Tests interrupted by user")
    except Exception as e:
        print(f"\n\n✗ Test suite failed: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()
