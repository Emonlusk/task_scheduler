"""
Load Test - Performance Testing for Task Scheduler.

Tests system performance under high load to verify it meets
the 10,000+ tasks/second requirement.

Requirements:
- aiohttp (async HTTP client)
- asyncio (async I/O)
- Task scheduler running at specified URL

Usage:
    python load_test.py --url http://localhost:8000 --tasks 100000 --concurrency 100
"""

import asyncio
import time
import argparse
import statistics
from typing import List, Dict
from datetime import datetime
import json

try:
    import aiohttp
except ImportError:
    print("Please install aiohttp: pip install aiohttp")
    exit(1)


class LoadTester:
    """Load tester for task scheduler."""
    
    def __init__(self, base_url: str, concurrency: int = 100):
        self.base_url = base_url.rstrip('/')
        self.concurrency = concurrency
        self.results: List[Dict] = []
        self.errors: List[Dict] = []
    
    async def submit_task(
        self,
        session: aiohttp.ClientSession,
        task_index: int
    ) -> Dict:
        """Submit a single task and measure response time."""
        start_time = time.time()
        
        task_data = {
            "task_type": f"load_test_task",
            "payload": {
                "index": task_index,
                "timestamp": datetime.utcnow().isoformat()
            },
            "priority": task_index % 5,  # Distribute across all priorities
            "timeout": 60
        }
        
        try:
            async with session.post(
                f"{self.base_url}/api/v1/tasks",
                json=task_data,
                timeout=aiohttp.ClientTimeout(total=10)
            ) as response:
                duration = time.time() - start_time
                
                result = {
                    "index": task_index,
                    "status": response.status,
                    "duration": duration,
                    "success": response.status in [200, 202]
                }
                
                if response.status in [200, 202]:
                    data = await response.json()
                    result["task_id"] = data.get("task_id")
                else:
                    result["error"] = await response.text()
                
                return result
                
        except asyncio.TimeoutError:
            return {
                "index": task_index,
                "status": 0,
                "duration": time.time() - start_time,
                "success": False,
                "error": "Timeout"
            }
        except Exception as e:
            return {
                "index": task_index,
                "status": 0,
                "duration": time.time() - start_time,
                "success": False,
                "error": str(e)
            }
    
    async def run_batch(
        self,
        session: aiohttp.ClientSession,
        start_index: int,
        batch_size: int
    ) -> List[Dict]:
        """Run a batch of concurrent task submissions."""
        tasks = [
            self.submit_task(session, start_index + i)
            for i in range(batch_size)
        ]
        return await asyncio.gather(*tasks)
    
    async def run_load_test(
        self,
        total_tasks: int,
        batch_size: int = None
    ) -> Dict:
        """
        Run complete load test.
        
        Args:
            total_tasks: Total number of tasks to submit
            batch_size: Tasks per batch (defaults to concurrency)
        
        Returns:
            Test results dictionary
        """
        if batch_size is None:
            batch_size = self.concurrency
        
        print(f"\n{'='*60}")
        print(f"Load Test Configuration")
        print(f"{'='*60}")
        print(f"Target URL: {self.base_url}")
        print(f"Total Tasks: {total_tasks:,}")
        print(f"Concurrency: {self.concurrency}")
        print(f"Batch Size: {batch_size}")
        print(f"{'='*60}\n")
        
        # Check health before starting
        print("Checking server health...")
        async with aiohttp.ClientSession() as session:
            try:
                async with session.get(
                    f"{self.base_url}/api/v1/health",
                    timeout=aiohttp.ClientTimeout(total=5)
                ) as response:
                    if response.status == 200:
                        print("✓ Server is healthy\n")
                    else:
                        print(f"⚠ Server returned status {response.status}\n")
            except Exception as e:
                print(f"✗ Server health check failed: {e}\n")
                return None
        
        # Run load test
        print("Starting load test...")
        start_time = time.time()
        
        async with aiohttp.ClientSession() as session:
            num_batches = (total_tasks + batch_size - 1) // batch_size
            
            for batch_num in range(num_batches):
                batch_start = batch_num * batch_size
                current_batch_size = min(batch_size, total_tasks - batch_start)
                
                batch_results = await self.run_batch(
                    session,
                    batch_start,
                    current_batch_size
                )
                
                self.results.extend(batch_results)
                
                # Progress update every 1000 tasks
                if (batch_num + 1) % max(1, num_batches // 10) == 0:
                    elapsed = time.time() - start_time
                    completed = len(self.results)
                    rate = completed / elapsed if elapsed > 0 else 0
                    print(f"Progress: {completed:,}/{total_tasks:,} tasks "
                          f"({rate:.0f} tasks/sec)")
        
        end_time = time.time()
        total_duration = end_time - start_time
        
        # Analyze results
        return self.analyze_results(total_duration)
    
    def analyze_results(self, total_duration: float) -> Dict:
        """Analyze test results and generate report."""
        successful = [r for r in self.results if r["success"]]
        failed = [r for r in self.results if not r["success"]]
        
        durations = [r["duration"] for r in self.results]
        success_durations = [r["duration"] for r in successful]
        
        report = {
            "summary": {
                "total_tasks": len(self.results),
                "successful": len(successful),
                "failed": len(failed),
                "success_rate": len(successful) / len(self.results) * 100 if self.results else 0,
                "total_duration": total_duration,
                "throughput": len(self.results) / total_duration if total_duration > 0 else 0
            },
            "latency": {
                "min": min(durations) if durations else 0,
                "max": max(durations) if durations else 0,
                "mean": statistics.mean(durations) if durations else 0,
                "median": statistics.median(durations) if durations else 0,
                "p95": self.percentile(durations, 95) if durations else 0,
                "p99": self.percentile(durations, 99) if durations else 0,
            },
            "errors": {}
        }
        
        # Count error types
        for result in failed:
            error = result.get("error", "Unknown")
            report["errors"][error] = report["errors"].get(error, 0) + 1
        
        return report
    
    @staticmethod
    def percentile(data: List[float], percentile: int) -> float:
        """Calculate percentile of data."""
        if not data:
            return 0
        sorted_data = sorted(data)
        index = int(len(sorted_data) * percentile / 100)
        return sorted_data[min(index, len(sorted_data) - 1)]
    
    def print_report(self, report: Dict):
        """Print formatted test report."""
        print(f"\n{'='*60}")
        print("Load Test Results")
        print(f"{'='*60}\n")
        
        summary = report["summary"]
        print("Summary:")
        print(f"  Total Tasks:    {summary['total_tasks']:,}")
        print(f"  Successful:     {summary['successful']:,} ({summary['success_rate']:.2f}%)")
        print(f"  Failed:         {summary['failed']:,}")
        print(f"  Duration:       {summary['total_duration']:.2f} seconds")
        print(f"  Throughput:     {summary['throughput']:.2f} tasks/sec")
        
        # Check if meets requirement
        if summary['throughput'] >= 10000:
            print(f"\n  ✓ PASSED: Exceeds 10,000 tasks/sec requirement!")
        else:
            print(f"\n  ✗ FAILED: Below 10,000 tasks/sec requirement")
        
        latency = report["latency"]
        print(f"\nLatency (seconds):")
        print(f"  Min:      {latency['min']:.4f}")
        print(f"  Max:      {latency['max']:.4f}")
        print(f"  Mean:     {latency['mean']:.4f}")
        print(f"  Median:   {latency['median']:.4f}")
        print(f"  P95:      {latency['p95']:.4f}")
        print(f"  P99:      {latency['p99']:.4f}")
        
        if report["errors"]:
            print(f"\nErrors:")
            for error, count in report["errors"].items():
                print(f"  {error}: {count}")
        
        print(f"\n{'='*60}\n")


async def main():
    """Main function."""
    parser = argparse.ArgumentParser(
        description="Load test for distributed task scheduler"
    )
    parser.add_argument(
        "--url",
        default="http://localhost:8000",
        help="Base URL of task scheduler API"
    )
    parser.add_argument(
        "--tasks",
        type=int,
        default=10000,
        help="Total number of tasks to submit"
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=100,
        help="Number of concurrent requests"
    )
    parser.add_argument(
        "--output",
        help="Output file for JSON results (optional)"
    )
    
    args = parser.parse_args()
    
    # Create tester
    tester = LoadTester(
        base_url=args.url,
        concurrency=args.concurrency
    )
    
    # Run test
    report = await tester.run_load_test(
        total_tasks=args.tasks,
        batch_size=args.concurrency
    )
    
    if report:
        # Print report
        tester.print_report(report)
        
        # Save to file if requested
        if args.output:
            with open(args.output, 'w') as f:
                json.dump(report, f, indent=2)
            print(f"Results saved to {args.output}")


if __name__ == "__main__":
    asyncio.run(main())
