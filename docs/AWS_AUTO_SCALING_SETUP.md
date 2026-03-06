# Fittbot Celery Auto-Scaling Setup Guide

This document provides step-by-step instructions for setting up auto-scaling for Fittbot's Celery workers based on Redis queue depth.

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Prerequisites](#prerequisites)
3. [Step 1: Create Lambda Function](#step-1-create-lambda-function)
4. [Step 2: Schedule Lambda Execution](#step-2-schedule-lambda-execution)
5. [Step 3: Create CloudWatch Alarms](#step-3-create-cloudwatch-alarms)
6. [Step 4: Configure ECS Auto Scaling](#step-4-configure-ecs-auto-scaling)
7. [Step 5: Verification & Testing](#step-5-verification--testing)
8. [Scaling Thresholds Reference](#scaling-thresholds-reference)
9. [Troubleshooting](#troubleshooting)

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         Auto-Scaling Flow                               │
│                                                                         │
│   ┌──────────┐     ┌─────────────┐     ┌──────────┐     ┌───────────┐  │
│   │  Lambda  │────▶│ CloudWatch  │────▶│  Alarms  │────▶│    ECS    │  │
│   │ (1 min)  │     │  Metrics    │     │          │     │ Auto Scale│  │
│   └────┬─────┘     └─────────────┘     └──────────┘     └─────┬─────┘  │
│        │                                                       │        │
│        ▼                                                       ▼        │
│   ┌──────────┐                                          ┌───────────┐  │
│   │  Redis   │                                          │  Fargate  │  │
│   │ (Queue)  │                                          │  Tasks    │  │
│   └──────────┘                                          │  (1-7)    │  │
│                                                         └───────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
```

### Components

| Component | Purpose |
|-----------|---------|
| Lambda Function | Reads queue depth from Redis every minute |
| CloudWatch Metrics | Stores queue depth as custom metric |
| CloudWatch Alarms | Triggers when thresholds are breached |
| ECS Auto Scaling | Adds/removes Fargate tasks based on alarms |

### Queue Configuration

| Queue Name | Workers | Min Tasks | Max Tasks | Scale Out Threshold | Scale In Threshold |
|------------|---------|-----------|-----------|---------------------|-------------------|
| `ai` | 4 per task | 1 | 7 | > 24 tasks | < 6 tasks |
| `payments` | 4 per task | 1 | 7 | > 12 tasks | < 3 tasks |

---

## Prerequisites

Before starting, ensure you have:

- [ ] AWS CLI installed and configured with appropriate credentials
- [ ] ECS cluster named `fittbot-cluster` (or update commands accordingly)
- [ ] ECS services: `fittbot-celery-ai` and `fittbot-celery-payments`
- [ ] ElastiCache Redis cluster accessible from Lambda
- [ ] VPC with private subnets for Lambda
- [ ] IAM permissions to create Lambda, CloudWatch alarms, and Auto Scaling policies

### Required IAM Permissions

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "lambda:CreateFunction",
                "lambda:UpdateFunctionCode",
                "lambda:AddPermission",
                "cloudwatch:PutMetricData",
                "cloudwatch:PutMetricAlarm",
                "application-autoscaling:RegisterScalableTarget",
                "application-autoscaling:PutScalingPolicy",
                "ecs:UpdateService",
                "ecs:DescribeServices"
            ],
            "Resource": "*"
        }
    ]
}
```

---

## Step 1: Create Lambda Function

### 1.1 Navigate to Lambda Console

```
AWS Console → Lambda → Create function
```

### 1.2 Function Configuration

| Setting | Value |
|---------|-------|
| Function name | `fittbot-celery-queue-monitor` |
| Runtime | Python 3.12 |
| Architecture | arm64 |
| Timeout | 30 seconds |
| Memory | 128 MB |

### 1.3 Lambda Code

Create a file named `lambda_function.py`:

```python
"""
Fittbot Celery Queue Monitor Lambda

This Lambda function runs every minute to:
1. Connect to ElastiCache Redis
2. Read queue depths for ai, payments, and celery queues
3. Push metrics to CloudWatch for auto-scaling decisions

Author: Fittbot Team
Version: 1.0.0
"""

import boto3
import os
from redis import Redis

# Initialize CloudWatch client
cloudwatch = boto3.client('cloudwatch', region_name='ap-south-2')

# Queue configuration
QUEUES_TO_MONITOR = ['ai', 'payments', 'celery']
CLOUDWATCH_NAMESPACE = 'Fittbot/Celery'


def lambda_handler(event, context):
    """
    Main Lambda handler.

    Args:
        event: Lambda event (unused for scheduled execution)
        context: Lambda context

    Returns:
        dict: Status and queue depths
    """
    redis_host = os.environ.get('REDIS_HOST')
    redis_port = int(os.environ.get('REDIS_PORT', 6379))

    if not redis_host:
        return {
            'statusCode': 500,
            'body': {'error': 'REDIS_HOST environment variable not set'}
        }

    # Connect to Redis
    r = Redis(
        host=redis_host,
        port=redis_port,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5
    )

    try:
        # Verify connection
        r.ping()

        # Collect queue depths
        queue_depths = {}
        metric_data = []

        for queue_name in QUEUES_TO_MONITOR:
            depth = r.llen(queue_name) or 0
            queue_depths[queue_name] = depth

            metric_data.append({
                'MetricName': 'QueueDepth',
                'Value': depth,
                'Unit': 'Count',
                'Dimensions': [
                    {'Name': 'QueueName', 'Value': queue_name}
                ]
            })

        # Push metrics to CloudWatch
        cloudwatch.put_metric_data(
            Namespace=CLOUDWATCH_NAMESPACE,
            MetricData=metric_data
        )

        # Log for debugging
        print(f"Queue depths: {queue_depths}")

        return {
            'statusCode': 200,
            'body': queue_depths
        }

    except Exception as e:
        print(f"Error: {str(e)}")
        return {
            'statusCode': 500,
            'body': {'error': str(e)}
        }

    finally:
        r.close()
```

### 1.4 Add Redis Layer

**Option A: Use Public Layer (if available)**

```
Layers → Add a layer → Specify an ARN
ARN: arn:aws:lambda:ap-south-2:770693421928:layer:Klayers-p312-redis:1
```

**Option B: Create Custom Layer**

```bash
# On local machine
mkdir -p lambda-layer/python
pip install redis -t lambda-layer/python/
cd lambda-layer
zip -r redis-layer.zip python/

# Upload via AWS Console or CLI
aws lambda publish-layer-version \
    --layer-name redis-python312 \
    --zip-file fileb://redis-layer.zip \
    --compatible-runtimes python3.12 \
    --region ap-south-2
```

### 1.5 Environment Variables

```
Configuration → Environment variables → Edit
```

| Key | Value |
|-----|-------|
| `REDIS_HOST` | `fittbot-dev-cluster-new.azdytp.0001.aps2.cache.amazonaws.com` |
| `REDIS_PORT` | `6379` |

### 1.6 VPC Configuration

```
Configuration → VPC → Edit
```

| Setting | Value |
|---------|-------|
| VPC | Same as ElastiCache |
| Subnets | Private subnets (at least 2 for HA) |
| Security Groups | Allow outbound to Redis (port 6379) |

### 1.7 IAM Role Permissions

Add this policy to the Lambda execution role:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Sid": "CloudWatchMetrics",
            "Effect": "Allow",
            "Action": [
                "cloudwatch:PutMetricData"
            ],
            "Resource": "*",
            "Condition": {
                "StringEquals": {
                    "cloudwatch:namespace": "Fittbot/Celery"
                }
            }
        },
        {
            "Sid": "VPCAccess",
            "Effect": "Allow",
            "Action": [
                "ec2:CreateNetworkInterface",
                "ec2:DescribeNetworkInterfaces",
                "ec2:DeleteNetworkInterface"
            ],
            "Resource": "*"
        }
    ]
}
```

### 1.8 Test the Lambda

Create a test event with empty JSON `{}` and run:

**Expected Output:**
```json
{
    "statusCode": 200,
    "body": {
        "ai": 0,
        "payments": 0,
        "celery": 0
    }
}
```

---

## Step 2: Schedule Lambda Execution

### 2.1 Create EventBridge Rule

```
Lambda → Configuration → Triggers → Add trigger
```

| Setting | Value |
|---------|-------|
| Source | EventBridge (CloudWatch Events) |
| Rule | Create a new rule |
| Rule name | `fittbot-queue-monitor-schedule` |
| Rule type | Schedule expression |
| Schedule | `rate(1 minute)` |

### 2.2 Verify Schedule

After creation, check:
- EventBridge → Rules → `fittbot-queue-monitor-schedule`
- Status should be "Enabled"

---

## Step 3: Create CloudWatch Alarms

### 3.1 AI Queue - Scale Out Alarm

```
CloudWatch → Alarms → Create alarm
```

**Select Metric:**
```
Custom Namespaces → Fittbot/Celery → QueueName → ai
Metric: QueueDepth
```

**Conditions:**
| Setting | Value |
|---------|-------|
| Statistic | Average |
| Period | 1 minute |
| Threshold type | Static |
| Condition | Greater than |
| Threshold value | 24 |
| Datapoints to alarm | 1 out of 1 |

**Alarm Name:** `fittbot-ai-queue-scale-out`

### 3.2 AI Queue - Scale In Alarm

**Same metric selection, different conditions:**

| Setting | Value |
|---------|-------|
| Statistic | Average |
| Period | 1 minute |
| Threshold type | Static |
| Condition | Less than |
| Threshold value | 6 |
| Datapoints to alarm | 5 out of 5 |

**Alarm Name:** `fittbot-ai-queue-scale-in`

### 3.3 Payments Queue - Scale Out Alarm

| Setting | Value |
|---------|-------|
| Metric | QueueDepth (payments dimension) |
| Condition | Greater than 12 |
| Datapoints | 1 out of 1 |

**Alarm Name:** `fittbot-payments-queue-scale-out`

### 3.4 Payments Queue - Scale In Alarm

| Setting | Value |
|---------|-------|
| Metric | QueueDepth (payments dimension) |
| Condition | Less than 3 |
| Datapoints | 5 out of 5 |

**Alarm Name:** `fittbot-payments-queue-scale-in`

---

## Step 4: Configure ECS Auto Scaling

### 4.1 Register Scalable Targets

**AI Service:**
```bash
aws application-autoscaling register-scalable-target \
    --service-namespace ecs \
    --resource-id service/fittbot-cluster/fittbot-celery-ai \
    --scalable-dimension ecs:service:DesiredCount \
    --min-capacity 1 \
    --max-capacity 7 \
    --region ap-south-2
```

**Payments Service:**
```bash
aws application-autoscaling register-scalable-target \
    --service-namespace ecs \
    --resource-id service/fittbot-cluster/fittbot-celery-payments \
    --scalable-dimension ecs:service:DesiredCount \
    --min-capacity 1 \
    --max-capacity 7 \
    --region ap-south-2
```

### 4.2 Create Scale Out Policies

**AI Service - Scale Out:**
```bash
aws application-autoscaling put-scaling-policy \
    --service-namespace ecs \
    --resource-id service/fittbot-cluster/fittbot-celery-ai \
    --scalable-dimension ecs:service:DesiredCount \
    --policy-name fittbot-ai-scale-out \
    --policy-type StepScaling \
    --region ap-south-2 \
    --step-scaling-policy-configuration '{
        "AdjustmentType": "ChangeInCapacity",
        "StepAdjustments": [
            {
                "MetricIntervalLowerBound": 0,
                "MetricIntervalUpperBound": 24,
                "ScalingAdjustment": 1
            },
            {
                "MetricIntervalLowerBound": 24,
                "ScalingAdjustment": 2
            }
        ],
        "Cooldown": 60
    }'
```

**Payments Service - Scale Out:**
```bash
aws application-autoscaling put-scaling-policy \
    --service-namespace ecs \
    --resource-id service/fittbot-cluster/fittbot-celery-payments \
    --scalable-dimension ecs:service:DesiredCount \
    --policy-name fittbot-payments-scale-out \
    --policy-type StepScaling \
    --region ap-south-2 \
    --step-scaling-policy-configuration '{
        "AdjustmentType": "ChangeInCapacity",
        "StepAdjustments": [
            {
                "MetricIntervalLowerBound": 0,
                "MetricIntervalUpperBound": 12,
                "ScalingAdjustment": 1
            },
            {
                "MetricIntervalLowerBound": 12,
                "ScalingAdjustment": 2
            }
        ],
        "Cooldown": 60
    }'
```

### 4.3 Create Scale In Policies

**AI Service - Scale In:**
```bash
aws application-autoscaling put-scaling-policy \
    --service-namespace ecs \
    --resource-id service/fittbot-cluster/fittbot-celery-ai \
    --scalable-dimension ecs:service:DesiredCount \
    --policy-name fittbot-ai-scale-in \
    --policy-type StepScaling \
    --region ap-south-2 \
    --step-scaling-policy-configuration '{
        "AdjustmentType": "ChangeInCapacity",
        "StepAdjustments": [
            {
                "MetricIntervalUpperBound": 0,
                "ScalingAdjustment": -1
            }
        ],
        "Cooldown": 300
    }'
```

**Payments Service - Scale In:**
```bash
aws application-autoscaling put-scaling-policy \
    --service-namespace ecs \
    --resource-id service/fittbot-cluster/fittbot-celery-payments \
    --scalable-dimension ecs:service:DesiredCount \
    --policy-name fittbot-payments-scale-in \
    --policy-type StepScaling \
    --region ap-south-2 \
    --step-scaling-policy-configuration '{
        "AdjustmentType": "ChangeInCapacity",
        "StepAdjustments": [
            {
                "MetricIntervalUpperBound": 0,
                "ScalingAdjustment": -1
            }
        ],
        "Cooldown": 300
    }'
```

### 4.4 Link Alarms to Scaling Policies

After creating the policies, note the Policy ARNs from the output. Then update the alarms:

**AI Scale Out Alarm:**
```bash
aws cloudwatch put-metric-alarm \
    --alarm-name fittbot-ai-queue-scale-out \
    --metric-name QueueDepth \
    --namespace Fittbot/Celery \
    --dimensions Name=QueueName,Value=ai \
    --statistic Average \
    --period 60 \
    --evaluation-periods 1 \
    --threshold 24 \
    --comparison-operator GreaterThanThreshold \
    --alarm-actions <SCALE_OUT_POLICY_ARN> \
    --region ap-south-2
```

**AI Scale In Alarm:**
```bash
aws cloudwatch put-metric-alarm \
    --alarm-name fittbot-ai-queue-scale-in \
    --metric-name QueueDepth \
    --namespace Fittbot/Celery \
    --dimensions Name=QueueName,Value=ai \
    --statistic Average \
    --period 60 \
    --evaluation-periods 5 \
    --threshold 6 \
    --comparison-operator LessThanThreshold \
    --alarm-actions <SCALE_IN_POLICY_ARN> \
    --region ap-south-2
```

Repeat for payments queue with appropriate ARNs and thresholds.

---

## Step 5: Verification & Testing

### 5.1 Verify Metrics in CloudWatch

```
CloudWatch → Metrics → Custom Namespaces → Fittbot/Celery
```

You should see `QueueDepth` metrics with dimensions for each queue.

### 5.2 Verify Alarms

```
CloudWatch → Alarms → All alarms
```

Check that all 4 alarms are in "OK" state (assuming empty queues).

### 5.3 Test Scale Out

Send tasks to fill the queue:

```python
# test_scaling.py
from app.celery_app import celery_app
from app.tasks.chatbot_tasks import process_chat_message

# Send 50 tasks to trigger scale out
for i in range(50):
    process_chat_message.delay(user_id=1, message=f"test message {i}")

print("Sent 50 tasks to AI queue")
```

**Monitor:**
1. CloudWatch Metrics → Watch QueueDepth increase
2. CloudWatch Alarms → Watch alarm trigger
3. ECS → Service → Events → Watch new tasks launch

### 5.4 Test Scale In

Wait for tasks to complete and queue to drain. After 5 minutes of low queue depth:
- Scale-in alarm should trigger
- ECS should reduce task count

---

## Scaling Thresholds Reference

### AI Queue

| Condition | Queue Depth | Action | Cooldown |
|-----------|-------------|--------|----------|
| Scale Out (moderate) | 24-48 | +1 task | 60s |
| Scale Out (heavy) | > 48 | +2 tasks | 60s |
| Scale In | < 6 for 5 min | -1 task | 300s |

### Payments Queue

| Condition | Queue Depth | Action | Cooldown |
|-----------|-------------|--------|----------|
| Scale Out (moderate) | 12-24 | +1 task | 60s |
| Scale Out (heavy) | > 24 | +2 tasks | 60s |
| Scale In | < 3 for 5 min | -1 task | 300s |

### Capacity Summary

| State | AI Tasks | AI Workers | Payments Tasks | Payments Workers |
|-------|----------|------------|----------------|------------------|
| Minimum | 1 | 4 | 1 | 4 |
| Default | 3 | 12 | 3 | 12 |
| Maximum | 7 | 28 | 7 | 28 |

---

## Troubleshooting

### Lambda Not Pushing Metrics

**Check:**
1. Lambda execution logs in CloudWatch Logs
2. VPC connectivity to Redis
3. Security group allows outbound to Redis port 6379
4. IAM role has `cloudwatch:PutMetricData` permission

**Test Redis connectivity:**
```python
# Add to Lambda temporarily
import socket
try:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(5)
    result = sock.connect_ex((redis_host, 6379))
    print(f"Connection result: {result}")  # 0 = success
except Exception as e:
    print(f"Socket error: {e}")
```

### Alarms Not Triggering

**Check:**
1. Metrics are being published (CloudWatch Metrics graph)
2. Alarm thresholds are correct
3. Evaluation periods match expected behavior
4. Alarm actions are linked to scaling policies

### Scaling Not Happening

**Check:**
1. Scalable target is registered correctly
2. Scaling policies exist and are active
3. Alarm actions point to correct policy ARNs
4. ECS service has capacity to scale (no deployment in progress)

**Verify scalable target:**
```bash
aws application-autoscaling describe-scalable-targets \
    --service-namespace ecs \
    --region ap-south-2
```

**Verify scaling policies:**
```bash
aws application-autoscaling describe-scaling-policies \
    --service-namespace ecs \
    --region ap-south-2
```

### Scaling Too Aggressively

Increase cooldown periods:
- Scale out: Increase from 60s to 120s
- Scale in: Increase from 300s to 600s

### Scaling Too Slowly

Decrease cooldown periods or increase step adjustments.

---

## Cost Estimates

### Lambda

- Invocations: ~43,200/month (1/min × 60 × 24 × 30)
- Duration: ~500ms average
- Cost: ~$0.50/month (mostly free tier)

### CloudWatch

- Custom metrics: 4 metrics × $0.30 = $1.20/month
- Alarms: 4 alarms × $0.10 = $0.40/month
- Total: ~$1.60/month

### ECS Scaling

Additional Fargate tasks (when scaled up):
- AI: 1 vCPU, 3GB = ~₹2,200/month per task
- Payments: 1 vCPU, 3GB = ~₹2,200/month per task

---

## Maintenance

### Monthly Review

1. Check Lambda error rate in CloudWatch Logs
2. Review scaling events in ECS service history
3. Analyze queue depth patterns in CloudWatch
4. Adjust thresholds based on traffic patterns

### Updating Thresholds

To update alarm thresholds, use the same `put-metric-alarm` commands with new threshold values.

To update scaling policy steps:
```bash
aws application-autoscaling put-scaling-policy \
    --service-namespace ecs \
    --resource-id service/fittbot-cluster/fittbot-celery-ai \
    --scalable-dimension ecs:service:DesiredCount \
    --policy-name fittbot-ai-scale-out \
    --policy-type StepScaling \
    --region ap-south-2 \
    --step-scaling-policy-configuration '...'  # Updated config
```

---

## Related Documentation

- [AWS ECS Auto Scaling](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/service-auto-scaling.html)
- [CloudWatch Custom Metrics](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/publishingMetrics.html)
- [Application Auto Scaling](https://docs.aws.amazon.com/autoscaling/application/userguide/what-is-application-auto-scaling.html)

---

**Document Version:** 1.0.0
**Last Updated:** January 2026
**Author:** Fittbot DevOps Team
