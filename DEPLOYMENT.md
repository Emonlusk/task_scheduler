# Deployment Guide - Production Task Scheduler

This guide covers deploying the distributed task scheduler to production environments.

## Table of Contents

1. [Quick Start](#quick-start)
2. [Architecture Overview](#architecture-overview)
3. [Prerequisites](#prerequisites)
4. [Local Development](#local-development)
5. [Docker Deployment](#docker-deployment)
6. [Kubernetes Deployment](#kubernetes-deployment)
7. [Configuration](#configuration)
8. [Monitoring](#monitoring)
9. [Scaling](#scaling)
10. [Troubleshooting](#troubleshooting)

---

## Quick Start

### Option 1: Python Script

```bash
python quickstart.py
```

This script will:
- Check prerequisites
- Start Redis (if needed)
- Install dependencies
- Run tests
- Start the server

### Option 2: Docker Compose

```bash
docker-compose up -d
```

Access the API at `http://localhost:8000/docs`

---

## Architecture Overview

```
┌─────────────────┐
│   Load Balancer │
└────────┬────────┘
         │
    ┌────┴────┐
    │  FastAPI│  (Multiple instances)
    │   API   │
    └────┬────┘
         │
    ┌────┴────────────────────┐
    │                         │
┌───┴──────┐         ┌────────┴──────┐
│  Master  │         │  Worker Pool  │  (Scalable)
│Scheduler │         │   (Threads)   │
└───┬──────┘         └────────┬──────┘
    │                         │
    └────────┬────────────────┘
             │
        ┌────┴─────┐
        │  Redis   │  (Single or Cluster)
        │ (State)  │
        └──────────┘
```

### Components:

- **FastAPI API**: REST API for task submission and management
- **Master Scheduler**: Task orchestration, monitoring, and maintenance
- **Worker Pool**: Multi-threaded task execution
- **Redis**: Distributed state store and message broker

---

## Prerequisites

### Required:
- Python 3.9+
- Redis 6.0+
- 2GB+ RAM (per instance)
- Linux/Windows/macOS

### Optional:
- Docker 20.10+
- Kubernetes 1.20+
- Prometheus (monitoring)
- Grafana (visualization)

---

## Local Development

### 1. Clone Repository

```bash
git clone <repository>
cd Task_scheduler
```

### 2. Create Virtual Environment

```bash
python -m venv venv
source venv/bin/activate  # Linux/Mac
# or
venv\Scripts\activate  # Windows
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Start Redis

**Option A: Docker**
```bash
docker run -d -p 6379:6379 redis:7-alpine
```

**Option B: Local Install**
```bash
redis-server
```

### 5. Configure Environment

```bash
cp .env.example .env
# Edit .env with your settings
```

### 6. Run Tests

```bash
pytest tests/unit/ -v
pytest tests/integration/ -v  # Requires Redis
```

### 7. Start Server

```bash
python -m uvicorn src.api.app:app --reload --host 0.0.0.0 --port 8000
```

### 8. Access API

- **Swagger UI**: http://localhost:8000/docs
- **ReDoc**: http://localhost:8000/redoc
- **Health**: http://localhost:8000/api/v1/health
- **Metrics**: http://localhost:8000/api/v1/metrics

---

## Docker Deployment

### Single Container

```bash
# Build image
docker build -t task-scheduler:latest .

# Run container
docker run -d \
  --name task-scheduler \
  -p 8000:8000 \
  -e REDIS_HOST=redis \
  -e REDIS_PORT=6379 \
  task-scheduler:latest
```

### Docker Compose (Recommended)

```bash
# Start all services
docker-compose up -d

# View logs
docker-compose logs -f task-scheduler

# Stop services
docker-compose down

# Scale workers
docker-compose up -d --scale worker=5
```

Services included:
- **redis**: State store (port 6379)
- **task-scheduler**: API server (port 8000)
- **worker**: Worker pool (3 replicas by default)
- **prometheus**: Metrics collection (port 9090)
- **grafana**: Dashboards (port 3000)

---

## Kubernetes Deployment

### 1. Create Namespace

```bash
kubectl create namespace task-scheduler
```

### 2. Deploy Redis

```yaml
# redis-deployment.yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: redis
  namespace: task-scheduler
spec:
  serviceName: redis
  replicas: 1
  selector:
    matchLabels:
      app: redis
  template:
    metadata:
      labels:
        app: redis
    spec:
      containers:
      - name: redis
        image: redis:7-alpine
        ports:
        - containerPort: 6379
        volumeMounts:
        - name: redis-data
          mountPath: /data
  volumeClaimTemplates:
  - metadata:
      name: redis-data
    spec:
      accessModes: [ "ReadWriteOnce" ]
      resources:
        requests:
          storage: 10Gi
---
apiVersion: v1
kind: Service
metadata:
  name: redis
  namespace: task-scheduler
spec:
  ports:
  - port: 6379
  selector:
    app: redis
```

### 3. Deploy API

```yaml
# api-deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: task-scheduler-api
  namespace: task-scheduler
spec:
  replicas: 3
  selector:
    matchLabels:
      app: task-scheduler-api
  template:
    metadata:
      labels:
        app: task-scheduler-api
    spec:
      containers:
      - name: api
        image: task-scheduler:latest
        ports:
        - containerPort: 8000
        env:
        - name: REDIS_HOST
          value: redis
        - name: REDIS_PORT
          value: "6379"
        - name: WORKER_AUTO_START
          value: "false"  # Workers separate
        livenessProbe:
          httpGet:
            path: /api/v1/live
            port: 8000
          initialDelaySeconds: 10
          periodSeconds: 30
        readinessProbe:
          httpGet:
            path: /api/v1/ready
            port: 8000
          initialDelaySeconds: 5
          periodSeconds: 10
        resources:
          requests:
            memory: "512Mi"
            cpu: "500m"
          limits:
            memory: "1Gi"
            cpu: "1000m"
---
apiVersion: v1
kind: Service
metadata:
  name: task-scheduler-api
  namespace: task-scheduler
spec:
  type: LoadBalancer
  ports:
  - port: 80
    targetPort: 8000
  selector:
    app: task-scheduler-api
```

### 4. Deploy Workers

```yaml
# worker-deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: task-scheduler-worker
  namespace: task-scheduler
spec:
  replicas: 5
  selector:
    matchLabels:
      app: task-scheduler-worker
  template:
    metadata:
      labels:
        app: task-scheduler-worker
    spec:
      containers:
      - name: worker
        image: task-scheduler:latest
        env:
        - name: REDIS_HOST
          value: redis
        - name: REDIS_PORT
          value: "6379"
        - name: WORKER_AUTO_START
          value: "true"
        - name: WORKER_POOL_SIZE
          value: "20"
        resources:
          requests:
            memory: "512Mi"
            cpu: "1000m"
          limits:
            memory: "1Gi"
            cpu: "2000m"
```

### 5. Apply Configurations

```bash
kubectl apply -f redis-deployment.yaml
kubectl apply -f api-deployment.yaml
kubectl apply -f worker-deployment.yaml
```

### 6. Verify Deployment

```bash
kubectl get pods -n task-scheduler
kubectl get services -n task-scheduler
kubectl logs -f deployment/task-scheduler-api -n task-scheduler
```

---

## Configuration

### Environment Variables

Key configuration options (see `.env.example` for all):

#### Redis
- `REDIS_HOST`: Redis hostname (default: localhost)
- `REDIS_PORT`: Redis port (default: 6379)
- `REDIS_PASSWORD`: Redis password (optional)
- `REDIS_MAX_CONNECTIONS`: Max connection pool size (default: 50)

#### Workers
- `WORKER_AUTO_START`: Auto-start workers with API (default: true)
- `WORKER_POOL_SIZE`: Thread pool size (default: 10)
- `WORKER_HEARTBEAT_INTERVAL`: Heartbeat interval in seconds (default: 15)

#### Queue
- `QUEUE_MAX_SIZE`: Max tasks per queue (default: 100000)
- `QUEUE_ALGORITHM`: Scheduling algorithm (fifo/weighted/deadline/round_robin)
- `QUEUE_AGING_ENABLED`: Enable task aging (default: true)

#### Rate Limiting
- `RATE_LIMIT_ENABLED`: Enable rate limiting (default: true)
- `RATE_LIMIT_MAX_REQUESTS`: Max requests per window (default: 1000)
- `RATE_LIMIT_WINDOW`: Time window in seconds (default: 60)

---

## Monitoring

### Health Checks

```bash
# Liveness (is process alive?)
curl http://localhost:8000/api/v1/live

# Readiness (ready for traffic?)
curl http://localhost:8000/api/v1/ready

# Comprehensive health
curl http://localhost:8000/api/v1/health
```

### Prometheus Metrics

Metrics exposed at `/api/v1/metrics`:

**Task Metrics:**
- `tasks_submitted_total`: Total tasks submitted
- `tasks_completed_total`: Total tasks completed
- `tasks_failed_total`: Total tasks failed
- `task_execution_duration_seconds`: Execution time histogram
- `task_queue_wait_seconds`: Queue wait time histogram

**Queue Metrics:**
- `queue_depth`: Current queue sizes by priority
- `pending_tasks_total`: Total pending tasks

**Worker Metrics:**
- `active_workers`: Number of active workers
- `worker_tasks_executed`: Tasks executed per worker

**System Metrics:**
- `redis_connections_active`: Active Redis connections
- `circuit_breaker_state`: Circuit breaker state (0/1/2)

### Grafana Dashboard

1. Access Grafana: http://localhost:3000
2. Login: admin/admin
3. Add Prometheus data source: http://prometheus:9090
4. Import dashboard from `docs/grafana-dashboard.json`

---

## Scaling

### Horizontal Scaling

#### API Servers
```bash
# Docker Compose
docker-compose up -d --scale task-scheduler=5

# Kubernetes
kubectl scale deployment task-scheduler-api --replicas=5 -n task-scheduler
```

#### Workers
```bash
# Docker Compose
docker-compose up -d --scale worker=10

# Kubernetes
kubectl scale deployment task-scheduler-worker --replicas=10 -n task-scheduler
```

### Vertical Scaling

Increase worker thread pool size:
```bash
# Environment variable
export WORKER_POOL_SIZE=50

# Or in docker-compose.yml
environment:
  - WORKER_POOL_SIZE=50
```

### Redis Scaling

For high throughput (>100k tasks/sec):

1. **Redis Cluster**: Shard data across multiple nodes
2. **Redis Sentinel**: High availability with automatic failover
3. **Read Replicas**: Offload read operations

---

## Troubleshooting

### Common Issues

#### 1. Redis Connection Failed

**Symptoms**: `REDIS_CONNECTION_ERROR` in logs

**Solutions**:
```bash
# Check Redis is running
docker ps | grep redis
redis-cli ping

# Verify connection settings
echo $REDIS_HOST
echo $REDIS_PORT

# Check network connectivity
telnet localhost 6379
```

#### 2. Tasks Not Being Processed

**Symptoms**: Tasks stuck in READY state

**Solutions**:
```bash
# Check worker pool is running
curl http://localhost:8000/api/v1/health

# Check queue stats
curl http://localhost:8000/api/v1/queues

# Check worker logs
docker-compose logs worker

# Verify workers are registered
redis-cli KEYS "worker:*:heartbeat"
```

#### 3. High Memory Usage

**Symptoms**: OOM kills, slow performance

**Solutions**:
```bash
# Check Redis memory
redis-cli INFO memory

# Check task queue sizes
redis-cli ZCARD queue:0
redis-cli ZCARD queue:1

# Purge completed tasks
curl -X DELETE http://localhost:8000/api/v1/queues/completed

# Increase Redis maxmemory
redis-cli CONFIG SET maxmemory 4gb
```

#### 4. Circuit Breaker Open

**Symptoms**: `CIRCUIT_BREAKER_OPEN` errors

**Solutions**:
```bash
# Check circuit breaker state (0=closed, 1=open, 2=half-open)
curl http://localhost:8000/api/v1/metrics | grep circuit_breaker_state

# Wait for recovery timeout (default 60s)
# Or restart service to reset
docker-compose restart task-scheduler
```

### Debug Mode

Enable detailed logging:

```bash
export LOG_LEVEL=DEBUG
export LOG_FORMAT=text  # Human-readable format

python -m uvicorn src.api.app:app --reload
```

### Performance Tuning

#### High Throughput (>10k tasks/sec)

```bash
# Increase Redis connection pool
export REDIS_MAX_CONNECTIONS=200

# Increase worker threads
export WORKER_POOL_SIZE=50

# Disable aging (reduces overhead)
export QUEUE_AGING_ENABLED=false

# Use FIFO algorithm (fastest)
export QUEUE_ALGORITHM=fifo
```

#### Low Latency (<100ms)

```bash
# Reduce polling interval
export WORKER_POLLING_INTERVAL=0.01

# Increase heartbeat frequency
export WORKER_HEARTBEAT_INTERVAL=5

# Use deadline scheduling
export QUEUE_ALGORITHM=deadline
```

---

## Security Considerations

1. **Redis Password**: Set `REDIS_PASSWORD` in production
2. **API Authentication**: Add auth middleware (not included by default)
3. **Network Isolation**: Use private networks in Docker/K8s
4. **Rate Limiting**: Tune limits based on your requirements
5. **Input Validation**: All payloads validated by Pydantic

---

## Support

- **Documentation**: [README.md](README.md)
- **API Docs**: http://localhost:8000/docs
- **Architecture**: [docs/architecture.md](docs/architecture.md)

---

## License

MIT License - See LICENSE file for details.
