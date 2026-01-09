"""
Example Client - Demonstrates Task Scheduler API Usage.

This script shows common patterns for interacting with the task scheduler:
- Submitting tasks
- Checking task status
- Managing queues
- Monitoring system health
"""

import requests
import time
from typing import Dict, List, Optional
from datetime import datetime, timedelta


class TaskSchedulerClient:
    """Client for interacting with the task scheduler API."""
    
    def __init__(self, base_url: str = "http://localhost:8000"):
        self.base_url = base_url.rstrip('/')
        self.api_base = f"{self.base_url}/api/v1"
    
    def submit_task(
        self,
        task_type: str,
        payload: Dict,
        priority: int = 2,
        timeout: int = 300,
        dependencies: List[str] = None,
        scheduled_for: datetime = None,
        max_retries: int = 3,
        dedup_key: str = None,
        rate_limit_key: str = None
    ) -> Dict:
        """
        Submit a task for execution.
        
        Args:
            task_type: Type of task (e.g., "send_email", "process_data")
            payload: Task-specific data
            priority: 0 (CRITICAL) to 4 (BACKGROUND), default 2 (NORMAL)
            timeout: Max execution time in seconds
            dependencies: List of task IDs this task depends on
            scheduled_for: Schedule for future execution
            max_retries: Max retry attempts on failure
            dedup_key: Custom deduplication key
            rate_limit_key: Rate limit grouping key
        
        Returns:
            Response with task_id
        """
        data = {
            "task_type": task_type,
            "payload": payload,
            "priority": priority,
            "timeout": timeout
        }
        
        if dependencies:
            data["dependencies"] = dependencies
        if scheduled_for:
            data["scheduled_for"] = scheduled_for.isoformat()
        if max_retries is not None:
            data["max_retries"] = max_retries
        if dedup_key:
            data["dedup_key"] = dedup_key
        if rate_limit_key:
            data["rate_limit_key"] = rate_limit_key
        
        response = requests.post(f"{self.api_base}/tasks", json=data)
        response.raise_for_status()
        return response.json()
    
    def get_task(self, task_id: str) -> Dict:
        """Get task status and details."""
        response = requests.get(f"{self.api_base}/tasks/{task_id}")
        response.raise_for_status()
        return response.json()
    
    def cancel_task(self, task_id: str) -> Dict:
        """Cancel a pending task."""
        response = requests.delete(f"{self.api_base}/tasks/{task_id}")
        response.raise_for_status()
        return response.json()
    
    def get_queue_stats(self) -> Dict:
        """Get statistics for all queues."""
        response = requests.get(f"{self.api_base}/queues")
        response.raise_for_status()
        return response.json()
    
    def pause_queue(self, priority: int) -> Dict:
        """Pause a priority queue."""
        response = requests.post(f"{self.api_base}/queues/{priority}/pause")
        response.raise_for_status()
        return response.json()
    
    def resume_queue(self, priority: int) -> Dict:
        """Resume a paused queue."""
        response = requests.post(f"{self.api_base}/queues/{priority}/resume")
        response.raise_for_status()
        return response.json()
    
    def get_health(self) -> Dict:
        """Get comprehensive health status."""
        response = requests.get(f"{self.api_base}/health")
        response.raise_for_status()
        return response.json()
    
    def get_readiness(self) -> Dict:
        """Check if service is ready for traffic."""
        response = requests.get(f"{self.api_base}/ready")
        response.raise_for_status()
        return response.json()
    
    def get_metrics(self) -> str:
        """Get Prometheus metrics."""
        response = requests.get(f"{self.api_base}/metrics")
        response.raise_for_status()
        return response.text
    
    def wait_for_task(
        self,
        task_id: str,
        timeout: int = 60,
        poll_interval: float = 1.0
    ) -> Dict:
        """
        Wait for task to complete.
        
        Args:
            task_id: Task to wait for
            timeout: Max wait time in seconds
            poll_interval: Time between status checks
        
        Returns:
            Final task status
        """
        start_time = time.time()
        
        while True:
            task = self.get_task(task_id)
            status = task.get("status")
            
            # Terminal states
            if status in ["completed", "failed", "cancelled"]:
                return task
            
            # Check timeout
            if time.time() - start_time > timeout:
                raise TimeoutError(f"Task {task_id} did not complete within {timeout}s")
            
            time.sleep(poll_interval)


def example_simple_task():
    """Example: Submit a simple task."""
    print("\n" + "="*60)
    print("Example 1: Simple Task Submission")
    print("="*60)
    
    client = TaskSchedulerClient()
    
    # Submit task
    result = client.submit_task(
        task_type="send_email",
        payload={
            "to": "user@example.com",
            "subject": "Hello",
            "body": "Test email"
        },
        priority=2  # NORMAL
    )
    
    print(f"✓ Task submitted: {result['task_id']}")
    print(f"  Status: {result['status']}")
    
    # Check status
    time.sleep(1)
    task = client.get_task(result['task_id'])
    print(f"✓ Task status: {task['status']}")


def example_with_dependencies():
    """Example: Task with dependencies (DAG)."""
    print("\n" + "="*60)
    print("Example 2: Task with Dependencies")
    print("="*60)
    
    client = TaskSchedulerClient()
    
    # Submit first task
    task1 = client.submit_task(
        task_type="download_data",
        payload={"url": "https://example.com/data.csv"}
    )
    print(f"✓ Task 1 submitted: {task1['task_id']}")
    
    # Submit second task depending on first
    task2 = client.submit_task(
        task_type="process_data",
        payload={"format": "json"},
        dependencies=[task1['task_id']]
    )
    print(f"✓ Task 2 submitted: {task2['task_id']}")
    print(f"  Dependencies: {[task1['task_id']]}")
    
    # Submit third task depending on second
    task3 = client.submit_task(
        task_type="upload_results",
        payload={"destination": "s3://bucket/results"},
        dependencies=[task2['task_id']]
    )
    print(f"✓ Task 3 submitted: {task3['task_id']}")
    print(f"  Dependencies: {[task2['task_id']]}")
    
    print("\nDAG created:")
    print("  download_data → process_data → upload_results")


def example_scheduled_task():
    """Example: Schedule task for future execution."""
    print("\n" + "="*60)
    print("Example 3: Scheduled Task")
    print("="*60)
    
    client = TaskSchedulerClient()
    
    # Schedule for 30 seconds from now
    scheduled_time = datetime.utcnow() + timedelta(seconds=30)
    
    result = client.submit_task(
        task_type="cleanup_old_files",
        payload={"older_than_days": 7},
        scheduled_for=scheduled_time
    )
    
    print(f"✓ Task scheduled: {result['task_id']}")
    print(f"  Will execute at: {scheduled_time.isoformat()}")


def example_high_priority_task():
    """Example: Submit high-priority task."""
    print("\n" + "="*60)
    print("Example 4: High Priority Task")
    print("="*60)
    
    client = TaskSchedulerClient()
    
    result = client.submit_task(
        task_type="critical_alert",
        payload={"message": "System error detected"},
        priority=0  # CRITICAL - highest priority
    )
    
    print(f"✓ Critical task submitted: {result['task_id']}")
    print(f"  Priority: CRITICAL (0)")


def example_queue_management():
    """Example: Manage queues."""
    print("\n" + "="*60)
    print("Example 5: Queue Management")
    print("="*60)
    
    client = TaskSchedulerClient()
    
    # Get queue stats
    stats = client.get_queue_stats()
    print(f"✓ Queue statistics:")
    print(f"  Total pending: {stats['total_pending']}")
    print(f"  Total running: {stats['total_running']}")
    
    for priority_name, queue_info in stats['queues'].items():
        print(f"  {priority_name}: {queue_info['size']} tasks "
              f"({'paused' if queue_info['paused'] else 'active'})")
    
    # Pause LOW priority queue for maintenance
    print("\n✓ Pausing LOW priority queue...")
    result = client.pause_queue(3)  # LOW = 3
    print(f"  {result['message']}")
    
    # Resume after 5 seconds
    time.sleep(5)
    print("\n✓ Resuming LOW priority queue...")
    result = client.resume_queue(3)
    print(f"  {result['message']}")


def example_health_monitoring():
    """Example: Monitor system health."""
    print("\n" + "="*60)
    print("Example 6: Health Monitoring")
    print("="*60)
    
    client = TaskSchedulerClient()
    
    # Check health
    health = client.get_health()
    print(f"✓ System health: {health['status']}")
    print(f"  Uptime: {health['uptime_seconds']:.0f} seconds")
    
    print("\n  Component status:")
    for component in health['components']:
        print(f"    {component['name']}: {component['status']}")
    
    # Check readiness
    readiness = client.get_readiness()
    print(f"\n✓ Service ready: {readiness['ready']}")


def example_batch_submission():
    """Example: Submit multiple tasks efficiently."""
    print("\n" + "="*60)
    print("Example 7: Batch Task Submission")
    print("="*60)
    
    client = TaskSchedulerClient()
    
    # Submit batch of tasks
    task_ids = []
    for i in range(10):
        result = client.submit_task(
            task_type="process_batch_item",
            payload={"item_id": i},
            rate_limit_key="batch_processing"  # Group for rate limiting
        )
        task_ids.append(result['task_id'])
    
    print(f"✓ Submitted {len(task_ids)} tasks")
    print(f"  Task IDs: {task_ids[:3]}... (showing first 3)")


def main():
    """Run all examples."""
    print("\n" + "="*60)
    print("Task Scheduler Client Examples")
    print("="*60)
    print("\nMake sure the task scheduler is running at http://localhost:8000")
    input("Press Enter to continue...")
    
    try:
        # Run examples
        example_simple_task()
        example_with_dependencies()
        example_scheduled_task()
        example_high_priority_task()
        example_queue_management()
        example_health_monitoring()
        example_batch_submission()
        
        print("\n" + "="*60)
        print("All examples completed successfully!")
        print("="*60 + "\n")
        
    except requests.exceptions.ConnectionError:
        print("\n✗ Error: Could not connect to task scheduler")
        print("  Make sure it's running at http://localhost:8000")
    except Exception as e:
        print(f"\n✗ Error: {str(e)}")


if __name__ == "__main__":
    main()
