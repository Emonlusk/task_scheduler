# Getting Started with Task Scheduler

This guide will help you get the distributed task scheduler up and running in 5 minutes.

## Prerequisites

- Python 3.9 or higher
- Redis 6.0 or higher (or Docker to run Redis)
- 2GB+ RAM
- Git (to clone the repository)

## Installation Methods

### Method 1: Quick Start Script (Recommended for First-Time Users)

This is the easiest way to get started. The script will handle everything automatically.

```bash
# From the project root directory
python quickstart.py
```

The script will:
1. ✅ Check Python version
2. ✅ Check if Redis is running (offers to start via Docker if not)
3. ✅ Install Python dependencies
4. ✅ Create .env configuration file
5. ✅ Optionally run tests
6. ✅ Start the API server

After starting, access the API documentation at:
- **Swagger UI**: http://localhost:8000/docs
- **ReDoc**: http://localhost:8000/redoc

### Method 2: Docker Compose (Recommended for Production-Like Setup)

This method runs the complete stack including Redis, API, workers, Prometheus, and Grafana.

```bash
# Start all services
docker-compose up -d

# View logs
docker-compose logs -f task-scheduler

# Check status
docker-compose ps

# Stop all services
docker-compose down
```

Services will be available at:
- **API**: http://localhost:8000
- **API Docs**: http://localhost:8000/docs
- **Prometheus**: http://localhost:9090
- **Grafana**: http://localhost:3000 (admin/admin)

### Method 3: Manual Setup (For Development)

For more control over the setup process:

#### Step 1: Start Redis

**Option A: Using Docker**
```bash
docker run -d --name redis -p 6379:6379 redis:7-alpine
```

**Option B: Local Installation**
```bash
# On Ubuntu/Debian
sudo apt-get install redis-server
redis-server

# On macOS
brew install redis
redis-server

# On Windows
# Download from https://redis.io/download
```

#### Step 2: Clone and Setup Python Environment

```bash
# Create virtual environment
python -m venv venv

# Activate virtual environment
# On Linux/Mac:
source venv/bin/activate
# On Windows:
venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

#### Step 3: Configure Environment

```bash
# Copy example environment file
cp .env.example .env

# Edit .env with your settings (optional - defaults work for local development)
# Key settings:
# - REDIS_HOST=localhost
# - REDIS_PORT=6379
# - WORKER_AUTO_START=true
# - WORKER_POOL_SIZE=10
```

#### Step 4: Run Tests (Optional)

```bash
# Unit tests (no Redis required)
pytest tests/unit/ -v

# Integration tests (requires Redis)
pytest tests/integration/ -v

# All tests with coverage
pytest tests/ --cov=src --cov-report=html
```

#### Step 5: Start the Server

```bash
# Development mode (auto-reload on code changes)
python -m uvicorn src.api.app:app --reload --host 0.0.0.0 --port 8000

# Production mode
python -m uvicorn src.api.app:app --host 0.0.0.0 --port 8000 --workers 4
```

## Verifying Installation

### 1. Check Health

```bash
curl http://localhost:8000/api/v1/health
```

Expected response:
```json
{
  "status": "healthy",
  "timestamp": "2024-01-01T00:00:00.000000",
  "uptime_seconds": 10.5,
  "components": [
    {
      "name": "redis",
      "status": "healthy",
      "message": "Redis is responding",
      "details": {"latency_ms": 1.2}
    },
    {
      "name": "queues",
      "status": "healthy",
      "message": "All queues operational",
      "details": {"total_pending": 0}
    }
  ]
}
```

### 2. View API Documentation

Open http://localhost:8000/docs in your browser. You'll see interactive API documentation with all available endpoints.

### 3. Submit Your First Task

Using curl:
```bash
curl -X POST http://localhost:8000/api/v1/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "task_type": "hello_world",
    "payload": {"message": "Hello from task scheduler!"},
    "priority": 2
  }'
```

Using Python:
```python
import requests

response = requests.post(
    "http://localhost:8000/api/v1/tasks",
    json={
        "task_type": "hello_world",
        "payload": {"message": "Hello from task scheduler!"},
        "priority": 2
    }
)

task = response.json()
print(f"Task created: {task['task_id']}")
print(f"Status: {task['status']}")
```

### 4. Check Task Status

```bash
# Replace TASK_ID with the ID from previous step
curl http://localhost:8000/api/v1/tasks/TASK_ID
```

### 5. View Queue Statistics

```bash
curl http://localhost:8000/api/v1/queues
```

## Example Usage

### Running the Example Client

We provide a comprehensive example client that demonstrates all features:

```bash
python example_client.py
```

This will run 7 examples:
1. Simple task submission
2. Task with dependencies (DAG)
3. Scheduled task
4. High-priority task
5. Queue management
6. Health monitoring
7. Batch submission

### Common Use Cases

#### Use Case 1: Processing User Uploads

```python
from datetime import datetime, timedelta

# Submit video processing task
result = client.submit_task(
    task_type="process_video",
    payload={
        "video_id": "12345",
        "format": "mp4",
        "quality": "1080p"
    },
    priority=1,  # HIGH priority
    timeout=3600,  # 1 hour timeout
    max_retries=2
)
```

#### Use Case 2: ETL Pipeline

```python
# Step 1: Extract
extract_task = client.submit_task(
    task_type="extract_data",
    payload={"source": "database_a"}
)

# Step 2: Transform (depends on extract)
transform_task = client.submit_task(
    task_type="transform_data",
    payload={"operations": ["clean", "normalize"]},
    dependencies=[extract_task['task_id']]
)

# Step 3: Load (depends on transform)
load_task = client.submit_task(
    task_type="load_data",
    payload={"destination": "warehouse"},
    dependencies=[transform_task['task_id']]
)
```

#### Use Case 3: Scheduled Reports

```python
from datetime import datetime, timedelta

# Schedule daily report for 3 AM tomorrow
tomorrow_3am = datetime.utcnow().replace(
    hour=3, minute=0, second=0, microsecond=0
) + timedelta(days=1)

result = client.submit_task(
    task_type="generate_daily_report",
    payload={"report_type": "sales"},
    scheduled_for=tomorrow_3am,
    dedup_key="daily_report_2024-01-01"  # Prevent duplicates
)
```

## Load Testing

To verify the system can handle high throughput:

```bash
# Test with 100,000 tasks and 100 concurrent requests
python tests/load/load_test.py --tasks 100000 --concurrency 100

# Expected output:
# ✓ Throughput: 15,000+ tasks/sec (exceeds 10,000 requirement)
# ✓ P99 Latency: <50ms
```

## Monitoring

### Prometheus Metrics

View metrics at http://localhost:8000/api/v1/metrics

Key metrics:
- `tasks_submitted_total` - Total tasks submitted
- `tasks_completed_total` - Total tasks completed
- `task_execution_duration_seconds` - Task execution time
- `queue_depth` - Current queue sizes
- `active_workers` - Number of active workers

### Grafana Dashboard

If using Docker Compose:
1. Open http://localhost:3000
2. Login with admin/admin
3. Add Prometheus data source: http://prometheus:9090
4. Create dashboards for your metrics

## Configuration

All configuration is done via environment variables. Key settings:

### Redis
- `REDIS_HOST` - Redis hostname (default: localhost)
- `REDIS_PORT` - Redis port (default: 6379)
- `REDIS_PASSWORD` - Redis password (optional)
- `REDIS_MAX_CONNECTIONS` - Connection pool size (default: 50)

### Workers
- `WORKER_AUTO_START` - Auto-start workers with API (default: true)
- `WORKER_POOL_SIZE` - Thread pool size (default: 10)
- `WORKER_POLLING_INTERVAL` - Polling interval in seconds (default: 0.1)

### Rate Limiting
- `RATE_LIMIT_ENABLED` - Enable rate limiting (default: true)
- `RATE_LIMIT_MAX_REQUESTS` - Max requests per window (default: 1000)
- `RATE_LIMIT_WINDOW` - Time window in seconds (default: 60)

### Queue
- `QUEUE_MAX_SIZE` - Max tasks per queue (default: 100000)
- `QUEUE_ALGORITHM` - Scheduling algorithm (fifo/weighted/deadline/round_robin)
- `QUEUE_AGING_ENABLED` - Prevent starvation (default: true)

See `.env.example` for all configuration options.

## Troubleshooting

### Issue: "Connection refused" when starting

**Solution**: Make sure Redis is running
```bash
# Check Redis
docker ps | grep redis

# Or test connection
redis-cli ping
```

### Issue: Tasks not being processed

**Solution**: Check worker status
```bash
# View health
curl http://localhost:8000/api/v1/health

# Check logs
docker-compose logs task-scheduler
```

### Issue: High memory usage

**Solution**: 
1. Check queue sizes: `curl http://localhost:8000/api/v1/queues`
2. Increase workers: Set `WORKER_POOL_SIZE=20`
3. Set Redis maxmemory: `redis-cli CONFIG SET maxmemory 2gb`

### Issue: Import errors

**Solution**: Reinstall dependencies
```bash
pip install --upgrade -r requirements.txt
```

## Next Steps

1. **Read the full documentation**: [DEPLOYMENT.md](DEPLOYMENT.md)
2. **Review the architecture**: [PROJECT_SUMMARY.md](PROJECT_SUMMARY.md)
3. **Explore the API**: http://localhost:8000/docs
4. **Run the examples**: `python example_client.py`
5. **Deploy to production**: See [DEPLOYMENT.md](DEPLOYMENT.md) for Kubernetes deployment

## Support

- **Issues**: Check [Troubleshooting](#troubleshooting) section
- **API Reference**: http://localhost:8000/docs
- **Configuration**: See `.env.example`

## Quick Reference

### Common Commands

```bash
# Start with quickstart
python quickstart.py

# Start with Docker
docker-compose up -d

# Stop Docker
docker-compose down

# View logs
docker-compose logs -f task-scheduler

# Run tests
pytest tests/unit/ -v

# Load test
python tests/load/load_test.py --tasks 10000

# Check health
curl http://localhost:8000/api/v1/health
```

### API Endpoints

- `POST /api/v1/tasks` - Submit task
- `GET /api/v1/tasks/{id}` - Get task status
- `DELETE /api/v1/tasks/{id}` - Cancel task
- `GET /api/v1/queues` - Queue statistics
- `GET /api/v1/health` - Health check
- `GET /api/v1/metrics` - Prometheus metrics

---

**You're all set!** 🎉 The task scheduler is now running and ready to process tasks.
