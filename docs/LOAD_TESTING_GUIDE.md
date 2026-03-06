# Fittbot Load Testing Guide

This guide explains how to perform load testing on Fittbot's infrastructure without hitting external API rate limits (OpenAI, Groq, Razorpay).

## Table of Contents

1. [Overview](#overview)
2. [Quick Start](#quick-start)
3. [Test Methods](#test-methods)
4. [Using the Load Test API](#using-the-load-test-api)
5. [Using Locust](#using-locust)
6. [Testing Auto-Scaling](#testing-auto-scaling)
7. [Monitoring During Tests](#monitoring-during-tests)
8. [Best Practices](#best-practices)

---

## Overview

### The Problem

```
Real Load Test → Hits OpenAI/Razorpay → Rate Limited → Test Fails
                                      → Costs $$$
                                      → May get account banned
```

### The Solution

```
Load Test → Mock Tasks (sleep + CPU work) → No External APIs → Safe Testing
                                          → Free
                                          → Tests real scaling behavior
```

### What We Test

| Component | Real Behavior | Mock Behavior |
|-----------|---------------|---------------|
| AI Tasks | Call OpenAI API (2-5s) | Sleep for 2-5s |
| Payment Tasks | Call Razorpay API (1-3s) | Sleep for 1-3s |
| Queue Behavior | Same | Same |
| Auto-Scaling | Same | Same |
| Database Connections | Same | Same |

---

## Quick Start

### Option 1: API-Based (Easiest)

```bash
# Start your FastAPI server
uvicorn main:app --reload --port 8000

# Start Celery workers
celery -A app.celery_app worker -Q ai -c 4 --loglevel=info
celery -A app.celery_app worker -Q payments -c 4 --loglevel=info

# Trigger load test via API
curl -X POST http://localhost:8000/api/v1/load-test/burst \
  -H "Content-Type: application/json" \
  -d '{"ai_tasks": 50, "payment_tasks": 20, "task_duration": 2.0}'

# Check queue status
curl http://localhost:8000/api/v1/load-test/status
```

### Option 2: Direct Python

```python
from app.tasks.load_test_tasks import run_scaling_trigger_test

# This will queue 60 AI + 30 payment tasks
run_scaling_trigger_test()
```

### Option 3: Locust (Most Comprehensive)

```bash
pip install locust
locust -f tests/load_testing/locustfile.py --host=http://localhost:8000
# Open http://localhost:8089 in browser
```

---

## Test Methods

### Method 1: Load Test API Endpoints

Available at `/api/v1/load-test/`:

| Endpoint | Method | Purpose |
|----------|--------|---------|
| `/ai` | POST | Queue single AI task |
| `/payment` | POST | Queue single payment task |
| `/burst` | POST | Queue multiple tasks |
| `/scaling-test` | POST | Trigger auto-scaling |
| `/status` | GET | Check queue depths |
| `/clear` | DELETE | Clear all queues |

### Method 2: Direct Task Calls

```python
from app.tasks.load_test_tasks import (
    simulate_ai_task,
    simulate_payment_task,
    simulate_heavy_ai_task,
    simulate_light_ai_task,
)

# Single task
simulate_ai_task.delay(task_id=1, duration=2.0)

# Burst
for i in range(100):
    simulate_ai_task.delay(task_id=i, duration=3.0)
```

### Method 3: Locust Load Testing

```bash
# Web UI mode
locust -f tests/load_testing/locustfile.py --host=http://localhost:8000

# Headless mode (for CI/CD)
locust -f tests/load_testing/locustfile.py \
    --host=http://localhost:8000 \
    --headless \
    -u 100 \      # 100 users
    -r 10 \       # 10 users/second spawn rate
    -t 5m         # 5 minute test
```

---

## Using the Load Test API

### Queue Single AI Task

```bash
curl -X POST http://localhost:8000/api/v1/load-test/ai \
  -H "Content-Type: application/json" \
  -d '{"task_id": 1, "duration": 2.5}'
```

**Response:**
```json
{
    "status": "queued",
    "tasks_queued": 1,
    "queue": "ai",
    "message": "Task abc-123 queued to AI queue"
}
```

### Queue Burst of Tasks

```bash
curl -X POST http://localhost:8000/api/v1/load-test/burst \
  -H "Content-Type: application/json" \
  -d '{
    "ai_tasks": 50,
    "payment_tasks": 20,
    "task_duration": 2.0
  }'
```

### Trigger Auto-Scaling Test

```bash
curl -X POST http://localhost:8000/api/v1/load-test/scaling-test
```

This sends:
- 60 AI tasks (triggers scale at 24)
- 30 payment tasks (triggers scale at 12)
- Each task takes 3s (slow, to build up queue)

### Check Status

```bash
curl http://localhost:8000/api/v1/load-test/status
```

**Response:**
```json
{
    "queues": {
        "ai": {
            "depth": 45,
            "scale_out_threshold": 24,
            "would_scale": true
        },
        "payments": {
            "depth": 18,
            "scale_out_threshold": 12,
            "would_scale": true
        }
    },
    "total_queued": 63,
    "recommendations": [
        "AI queue at 45 - auto-scaling should trigger",
        "Payments queue at 18 - auto-scaling should trigger"
    ]
}
```

### Clear Queues

```bash
curl -X DELETE http://localhost:8000/api/v1/load-test/clear
```

---

## Using Locust

### Installation

```bash
pip install locust
```

### Running Locust

```bash
# From project root
locust -f tests/load_testing/locustfile.py --host=http://localhost:8000
```

Open http://localhost:8089 in your browser.

### User Types

The locustfile includes 3 user types:

| User Type | Behavior | Use Case |
|-----------|----------|----------|
| `FittbotUser` | Simulates real app usage | General load testing |
| `LoadTestUser` | Fast mock task queueing | Queue stress testing |
| `ScalingTestUser` | Aggressive burst traffic | Auto-scaling testing |

### Running Specific User Types

```bash
# Only scaling tests
locust -f tests/load_testing/locustfile.py \
    --host=http://localhost:8000 \
    --tags scaling

# Only AI tests
locust -f tests/load_testing/locustfile.py \
    --host=http://localhost:8000 \
    --tags ai
```

---

## Testing Auto-Scaling

### Local Testing

1. **Start workers with limited capacity:**
```bash
# Only 2 workers (to see queue build up faster)
celery -A app.celery_app worker -Q ai -c 2 --loglevel=info
celery -A app.celery_app worker -Q payments -c 2 --loglevel=info
```

2. **Send burst traffic:**
```bash
curl -X POST http://localhost:8000/api/v1/load-test/scaling-test
```

3. **Watch queue depth:**
```bash
watch -n 1 'curl -s http://localhost:8000/api/v1/load-test/status | jq'
```

### AWS/Production Testing

1. **Ensure CloudWatch metrics are flowing:**
```bash
# Check Lambda is pushing metrics
aws cloudwatch get-metric-data \
    --metric-data-queries '[{
        "Id": "ai_queue",
        "MetricStat": {
            "Metric": {
                "Namespace": "Fittbot/Celery",
                "MetricName": "QueueDepth",
                "Dimensions": [{"Name": "QueueName", "Value": "ai"}]
            },
            "Period": 60,
            "Stat": "Average"
        }
    }]' \
    --start-time $(date -u -d '5 minutes ago' +%Y-%m-%dT%H:%M:%SZ) \
    --end-time $(date -u +%Y-%m-%dT%H:%M:%SZ)
```

2. **Send traffic to staging:**
```bash
curl -X POST https://api-staging.fittbot.com/api/v1/load-test/scaling-test
```

3. **Monitor in CloudWatch:**
- Go to CloudWatch → Metrics → Fittbot/Celery
- Watch QueueDepth increase
- Check Alarms for state changes
- Watch ECS service events for scaling

---

## Monitoring During Tests

### Terminal Dashboard

```bash
# Watch queue depths in real-time
watch -n 1 'curl -s http://localhost:8000/api/v1/load-test/status | python -m json.tool'
```

### Celery Flower (Optional)

```bash
pip install flower
celery -A app.celery_app flower --port=5555
# Open http://localhost:5555
```

### Key Metrics to Watch

| Metric | Location | What to Look For |
|--------|----------|------------------|
| Queue Depth | `/api/v1/load-test/status` | Should increase, then decrease |
| Task Processing | Celery worker logs | Tasks being processed |
| CPU Usage | `htop` or CloudWatch | Should increase with load |
| Scaling Events | ECS Console/CloudWatch | New tasks spinning up |

---

## Best Practices

### 1. Start Small

```bash
# Start with 10 tasks, not 1000
curl -X POST http://localhost:8000/api/v1/load-test/burst \
  -d '{"ai_tasks": 10, "payment_tasks": 5}'
```

### 2. Monitor Everything

Keep multiple terminals open:
```bash
# Terminal 1: Queue status
watch -n 1 'curl -s http://localhost:8000/api/v1/load-test/status | jq'

# Terminal 2: Celery AI worker
celery -A app.celery_app worker -Q ai -c 4 --loglevel=info

# Terminal 3: Celery Payments worker
celery -A app.celery_app worker -Q payments -c 4 --loglevel=info

# Terminal 4: System resources
htop
```

### 3. Test in Staging First

```bash
# NEVER run load tests directly in production
# Always use staging environment
export API_URL="https://api-staging.fittbot.com"
```

### 4. Clean Up After Tests

```bash
# Clear any remaining tasks
curl -X DELETE http://localhost:8000/api/v1/load-test/clear
```

### 5. Document Results

Record these metrics for each test:
- Number of tasks sent
- Peak queue depth reached
- Time to drain queue
- Whether scaling triggered
- Any errors observed

---

## Troubleshooting

### Tasks Not Processing

**Check:**
1. Are Celery workers running?
2. Are workers listening to correct queues?
3. Is Redis accessible?

```bash
# Check worker status
celery -A app.celery_app inspect active

# Check Redis
redis-cli ping
redis-cli LLEN ai
redis-cli LLEN payments
```

### Queue Not Building Up

**Cause:** Workers processing too fast
**Solution:** Increase task duration or reduce workers

```bash
# Slower tasks
curl -X POST http://localhost:8000/api/v1/load-test/burst \
  -d '{"ai_tasks": 50, "task_duration": 5.0}'

# Fewer workers
celery -A app.celery_app worker -Q ai -c 1 --loglevel=info
```

### Load Test Endpoints Return 403

**Cause:** Running in production environment
**Solution:** Load tests are disabled in production. Use staging.

### Rate Limiting Errors

**Cause:** Testing real endpoints, not mock endpoints
**Solution:** Use `/api/v1/load-test/` endpoints only

---

## Example Test Scenarios

### Scenario 1: Basic Scaling Test

```bash
# 1. Start with 4 workers
celery -A app.celery_app worker -Q ai -c 4 --loglevel=info

# 2. Send 60 tasks (should exceed 24 threshold)
curl -X POST http://localhost:8000/api/v1/load-test/burst \
  -d '{"ai_tasks": 60, "task_duration": 3.0}'

# 3. Watch queue depth exceed 24
curl http://localhost:8000/api/v1/load-test/status

# 4. In production, this would trigger auto-scaling
```

### Scenario 2: Sustained Load Test

```bash
# Use Locust for sustained traffic
locust -f tests/load_testing/locustfile.py \
    --host=http://localhost:8000 \
    --headless \
    -u 50 \
    -r 5 \
    -t 10m
```

### Scenario 3: Peak Load Simulation

```bash
# Simulate peak hours with burst traffic
for i in {1..5}; do
    curl -X POST http://localhost:8000/api/v1/load-test/burst \
      -d '{"ai_tasks": 100, "payment_tasks": 30}'
    sleep 10
done
```

---

## Security Notes

1. **Load test endpoints are disabled in production** - they check `ENVIRONMENT` env var
2. **Clear queues after testing** - don't leave mock tasks in queues
3. **Use staging for AWS testing** - never load test production directly
4. **Monitor costs** - even mock tasks use compute resources

---

**Document Version:** 1.0.0
**Last Updated:** January 2026
