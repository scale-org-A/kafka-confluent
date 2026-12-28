# Cyber Incident Reporter - AWS Deployment Guide

This guide covers deploying the Cyber Incident Reporter system on AWS using various deployment strategies.

## Table of Contents
- [Architecture Overview](#architecture-overview)
- [Prerequisites](#prerequisites)
- [Deployment Options](#deployment-options)
- [Option 1: ECS with Fargate](#option-1-ecs-with-fargate)
- [Option 2: EKS (Kubernetes)](#option-2-eks-kubernetes)
- [Option 3: EC2 with Docker](#option-3-ec2-with-docker)
- [Option 4: AWS MSK (Managed Kafka)](#option-4-aws-msk-managed-kafka)
- [Monitoring and Logging](#monitoring-and-logging)
- [Security Considerations](#security-considerations)
- [Cost Optimization](#cost-optimization)

## Architecture Overview

The Cyber Incident Reporter system consists of:
- **Kafka Cluster**: Message streaming platform
- **Schema Registry**: Protocol buffer schema management
- **API Server**: REST API for incident submission/retrieval
- **Consumer Service**: Processes incidents from Kafka
- **SQLite Database**: Stores processed incidents
- **Web Interface**: Frontend for incident management

## Prerequisites

### AWS Account Setup
1. AWS CLI installed and configured
2. IAM user with appropriate permissions
3. VPC with public/private subnets
4. Security groups configured

### Required AWS Services
- **Compute**: ECS/EKS/EC2
- **Networking**: VPC, ALB, Route 53
- **Storage**: EFS/EBS for persistent data
- **Monitoring**: CloudWatch, X-Ray
- **Security**: IAM, Secrets Manager

### Local Tools
```bash
# Install required tools
aws --version
docker --version
kubectl version --client  # For EKS option
terraform --version       # Optional, for IaC
```

## Deployment Options

## Option 1: ECS with Fargate

### 1.1 Create Task Definition

Create `task-definition.json`:
```json
{
  "family": "incident-reporter",
  "networkMode": "awsvpc",
  "requiresCompatibilities": ["FARGATE"],
  "cpu": "1024",
  "memory": "2048",
  "executionRoleArn": "arn:aws:iam::ACCOUNT:role/ecsTaskExecutionRole",
  "taskRoleArn": "arn:aws:iam::ACCOUNT:role/ecsTaskRole",
  "containerDefinitions": [
    {
      "name": "zookeeper",
      "image": "confluentinc/cp-zookeeper:7.4.0",
      "essential": true,
      "portMappings": [
        {
          "containerPort": 2181,
          "protocol": "tcp"
        }
      ],
      "environment": [
        {
          "name": "ZOOKEEPER_CLIENT_PORT",
          "value": "2181"
        },
        {
          "name": "ZOOKEEPER_TICK_TIME",
          "value": "2000"
        }
      ],
      "logConfiguration": {
        "logDriver": "awslogs",
        "options": {
          "awslogs-group": "/ecs/incident-reporter",
          "awslogs-region": "us-east-1",
          "awslogs-stream-prefix": "zookeeper"
        }
      }
    },
    {
      "name": "kafka",
      "image": "confluentinc/cp-kafka:7.4.0",
      "essential": true,
      "dependsOn": [
        {
          "containerName": "zookeeper",
          "condition": "HEALTHY"
        }
      ],
      "portMappings": [
        {
          "containerPort": 9092,
          "protocol": "tcp"
        }
      ],
      "environment": [
        {
          "name": "KAFKA_BROKER_ID",
          "value": "1"
        },
        {
          "name": "KAFKA_ZOOKEEPER_CONNECT",
          "value": "localhost:2181"
        },
        {
          "name": "KAFKA_ADVERTISED_LISTENERS",
          "value": "PLAINTEXT://localhost:9092"
        },
        {
          "name": "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR",
          "value": "1"
        }
      ],
      "logConfiguration": {
        "logDriver": "awslogs",
        "options": {
          "awslogs-group": "/ecs/incident-reporter",
          "awslogs-region": "us-east-1",
          "awslogs-stream-prefix": "kafka"
        }
      }
    },
    {
      "name": "incident-reporter",
      "image": "YOUR_ECR_REPO/incident-reporter:latest",
      "essential": true,
      "dependsOn": [
        {
          "containerName": "kafka",
          "condition": "HEALTHY"
        }
      ],
      "portMappings": [
        {
          "containerPort": 8080,
          "protocol": "tcp"
        }
      ],
      "environment": [
        {
          "name": "KAFKA_BOOTSTRAP_SERVERS",
          "value": "localhost:9092"
        }
      ],
      "mountPoints": [
        {
          "sourceVolume": "incident-data",
          "containerPath": "/app/data"
        }
      ],
      "logConfiguration": {
        "logDriver": "awslogs",
        "options": {
          "awslogs-group": "/ecs/incident-reporter",
          "awslogs-region": "us-east-1",
          "awslogs-stream-prefix": "app"
        }
      }
    }
  ],
  "volumes": [
    {
      "name": "incident-data",
      "efsVolumeConfiguration": {
        "fileSystemId": "fs-12345678",
        "transitEncryption": "ENABLED"
      }
    }
  ]
}
```

### 1.2 Deploy to ECS

```bash
# Create ECR repository
aws ecr create-repository --repository-name incident-reporter

# Build and push Docker image
docker build -t incident-reporter .
docker tag incident-reporter:latest ACCOUNT.dkr.ecr.REGION.amazonaws.com/incident-reporter:latest
aws ecr get-login-password --region REGION | docker login --username AWS --password-stdin ACCOUNT.dkr.ecr.REGION.amazonaws.com
docker push ACCOUNT.dkr.ecr.REGION.amazonaws.com/incident-reporter:latest

# Create ECS cluster
aws ecs create-cluster --cluster-name incident-reporter-cluster

# Register task definition
aws ecs register-task-definition --cli-input-json file://task-definition.json

# Create service
aws ecs create-service \
  --cluster incident-reporter-cluster \
  --service-name incident-reporter-service \
  --task-definition incident-reporter \
  --desired-count 1 \
  --launch-type FARGATE \
  --network-configuration "awsvpcConfiguration={subnets=[subnet-12345],securityGroups=[sg-12345],assignPublicIp=ENABLED}"
```

## Option 2: EKS (Kubernetes)

### 2.1 Create EKS Cluster

```bash
# Install eksctl
curl --silent --location "https://github.com/weaveworks/eksctl/releases/latest/download/eksctl_$(uname -s)_amd64.tar.gz" | tar xz -C /tmp
sudo mv /tmp/eksctl /usr/local/bin

# Create cluster
eksctl create cluster \
  --name incident-reporter \
  --region us-east-1 \
  --nodegroup-name standard-workers \
  --node-type t3.medium \
  --nodes 2 \
  --nodes-min 1 \
  --nodes-max 4 \
  --managed
```

### 2.2 Kubernetes Manifests

Create `k8s-deployment.yaml`:
```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: incident-reporter
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: kafka-config
  namespace: incident-reporter
data:
  KAFKA_BOOTSTRAP_SERVERS: "kafka:9092"
  SCHEMA_REGISTRY_URL: "http://schema-registry:8081"
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: zookeeper
  namespace: incident-reporter
spec:
  replicas: 1
  selector:
    matchLabels:
      app: zookeeper
  template:
    metadata:
      labels:
        app: zookeeper
    spec:
      containers:
      - name: zookeeper
        image: confluentinc/cp-zookeeper:7.4.0
        ports:
        - containerPort: 2181
        env:
        - name: ZOOKEEPER_CLIENT_PORT
          value: "2181"
        - name: ZOOKEEPER_TICK_TIME
          value: "2000"
        volumeMounts:
        - name: zookeeper-data
          mountPath: /var/lib/zookeeper/data
      volumes:
      - name: zookeeper-data
        persistentVolumeClaim:
          claimName: zookeeper-pvc
---
apiVersion: v1
kind: Service
metadata:
  name: zookeeper
  namespace: incident-reporter
spec:
  selector:
    app: zookeeper
  ports:
  - port: 2181
    targetPort: 2181
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kafka
  namespace: incident-reporter
spec:
  replicas: 1
  selector:
    matchLabels:
      app: kafka
  template:
    metadata:
      labels:
        app: kafka
    spec:
      containers:
      - name: kafka
        image: confluentinc/cp-kafka:7.4.0
        ports:
        - containerPort: 9092
        env:
        - name: KAFKA_BROKER_ID
          value: "1"
        - name: KAFKA_ZOOKEEPER_CONNECT
          value: "zookeeper:2181"
        - name: KAFKA_ADVERTISED_LISTENERS
          value: "PLAINTEXT://kafka:9092"
        - name: KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR
          value: "1"
        volumeMounts:
        - name: kafka-data
          mountPath: /var/lib/kafka/data
      volumes:
      - name: kafka-data
        persistentVolumeClaim:
          claimName: kafka-pvc
---
apiVersion: v1
kind: Service
metadata:
  name: kafka
  namespace: incident-reporter
spec:
  selector:
    app: kafka
  ports:
  - port: 9092
    targetPort: 9092
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: incident-reporter
  namespace: incident-reporter
spec:
  replicas: 2
  selector:
    matchLabels:
      app: incident-reporter
  template:
    metadata:
      labels:
        app: incident-reporter
    spec:
      containers:
      - name: incident-reporter
        image: YOUR_ECR_REPO/incident-reporter:latest
        ports:
        - containerPort: 8080
        env:
        - name: KAFKA_BOOTSTRAP_SERVERS
          value: "kafka:9092"
        volumeMounts:
        - name: incident-data
          mountPath: /app/data
        livenessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 60
          periodSeconds: 30
        readinessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 10
      volumes:
      - name: incident-data
        persistentVolumeClaim:
          claimName: incident-data-pvc
---
apiVersion: v1
kind: Service
metadata:
  name: incident-reporter
  namespace: incident-reporter
spec:
  selector:
    app: incident-reporter
  ports:
  - port: 80
    targetPort: 8080
  type: LoadBalancer
```

### 2.3 Deploy to EKS

```bash
# Apply manifests
kubectl apply -f k8s-deployment.yaml

# Check deployment status
kubectl get pods -n incident-reporter
kubectl get services -n incident-reporter

# Get external IP
kubectl get service incident-reporter -n incident-reporter
```

## Option 3: EC2 with Docker

### 3.1 Launch EC2 Instance

```bash
# Create security group
aws ec2 create-security-group \
  --group-name incident-reporter-sg \
  --description "Security group for Incident Reporter"

# Add inbound rules
aws ec2 authorize-security-group-ingress \
  --group-name incident-reporter-sg \
  --protocol tcp \
  --port 8080 \
  --cidr 0.0.0.0/0

aws ec2 authorize-security-group-ingress \
  --group-name incident-reporter-sg \
  --protocol tcp \
  --port 22 \
  --cidr 0.0.0.0/0

# Launch instance
aws ec2 run-instances \
  --image-id ami-0abcdef1234567890 \
  --count 1 \
  --instance-type t3.medium \
  --key-name your-key-pair \
  --security-groups incident-reporter-sg \
  --user-data file://user-data.sh
```

### 3.2 User Data Script

Create `user-data.sh`:
```bash
#!/bin/bash
yum update -y
yum install -y docker git

# Start Docker
systemctl start docker
systemctl enable docker
usermod -a -G docker ec2-user

# Install Docker Compose
curl -L "https://github.com/docker/compose/releases/download/1.29.2/docker-compose-$(uname -s)-$(uname -m)" -o /usr/local/bin/docker-compose
chmod +x /usr/local/bin/docker-compose

# Clone repository (replace with your repo)
cd /home/ec2-user
git clone https://github.com/your-repo/incident-reporter.git
cd incident-reporter

# Start services
docker-compose up -d

# Setup log rotation
cat > /etc/logrotate.d/incident-reporter << EOF
/home/ec2-user/incident-reporter/logs/*.log {
    daily
    rotate 7
    compress
    delaycompress
    missingok
    notifempty
    create 644 ec2-user ec2-user
}
EOF
```

## Option 4: AWS MSK (Managed Kafka)

### 4.1 Create MSK Cluster

```bash
# Create MSK cluster configuration
aws kafka create-configuration \
  --name incident-reporter-config \
  --server-properties file://msk-config.properties

# Create MSK cluster
aws kafka create-cluster \
  --cluster-name incident-reporter-msk \
  --broker-node-group-info file://broker-info.json \
  --kafka-version 2.8.1 \
  --number-of-broker-nodes 3
```

### 4.2 MSK Configuration Files

Create `msk-config.properties`:
```properties
auto.create.topics.enable=true
default.replication.factor=3
min.insync.replicas=2
num.partitions=3
```

Create `broker-info.json`:
```json
{
  "InstanceType": "kafka.t3.small",
  "ClientSubnets": [
    "subnet-12345678",
    "subnet-87654321",
    "subnet-11223344"
  ],
  "SecurityGroups": [
    "sg-12345678"
  ],
  "StorageInfo": {
    "EBSStorageInfo": {
      "VolumeSize": 100
    }
  }
}
```

### 4.3 Update Application for MSK

Modify your application configuration to use MSK endpoints:
```bash
# Get MSK bootstrap servers
aws kafka get-bootstrap-brokers --cluster-arn arn:aws:kafka:region:account:cluster/name

# Update environment variables
export KAFKA_BOOTSTRAP_SERVERS="b-1.msk-cluster.kafka.region.amazonaws.com:9092,b-2.msk-cluster.kafka.region.amazonaws.com:9092"
```

## Monitoring and Logging

### CloudWatch Setup

```bash
# Create log group
aws logs create-log-group --log-group-name /aws/incident-reporter

# Create CloudWatch dashboard
aws cloudwatch put-dashboard \
  --dashboard-name IncidentReporter \
  --dashboard-body file://dashboard.json
```

### Prometheus and Grafana (EKS)

```yaml
# prometheus-config.yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: prometheus-config
data:
  prometheus.yml: |
    global:
      scrape_interval: 15s
    scrape_configs:
    - job_name: 'incident-reporter'
      static_configs:
      - targets: ['incident-reporter:8080']
```

## Security Considerations

### IAM Roles and Policies

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "kafka:DescribeCluster",
        "kafka:GetBootstrapBrokers"
      ],
      "Resource": "*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogGroup",
        "logs:CreateLogStream",
        "logs:PutLogEvents"
      ],
      "Resource": "arn:aws:logs:*:*:*"
    }
  ]
}
```

### Network Security

1. **VPC Configuration**:
   - Private subnets for Kafka/databases
   - Public subnets for load balancers
   - NAT Gateway for outbound internet access

2. **Security Groups**:
   - Restrict Kafka access to application tier
   - Allow HTTP/HTTPS from ALB only
   - SSH access from bastion hosts only

3. **Encryption**:
   - Enable encryption in transit (TLS)
   - Enable encryption at rest (EBS/EFS)
   - Use AWS Secrets Manager for credentials

## Cost Optimization

### Right-sizing Recommendations

1. **Development Environment**:
   - t3.small instances
   - Single AZ deployment
   - Spot instances where possible

2. **Production Environment**:
   - t3.medium or larger
   - Multi-AZ deployment
   - Reserved instances for predictable workloads

### Auto Scaling Configuration

```bash
# ECS Auto Scaling
aws application-autoscaling register-scalable-target \
  --service-namespace ecs \
  --resource-id service/incident-reporter-cluster/incident-reporter-service \
  --scalable-dimension ecs:service:DesiredCount \
  --min-capacity 1 \
  --max-capacity 10

# Create scaling policy
aws application-autoscaling put-scaling-policy \
  --policy-name incident-reporter-scale-up \
  --service-namespace ecs \
  --resource-id service/incident-reporter-cluster/incident-reporter-service \
  --scalable-dimension ecs:service:DesiredCount \
  --policy-type TargetTrackingScaling \
  --target-tracking-scaling-policy-configuration file://scaling-policy.json
```

## Troubleshooting

### Common Issues

1. **Service Discovery**: Ensure proper DNS resolution between services
2. **Health Checks**: Configure appropriate health check endpoints
3. **Resource Limits**: Monitor CPU/memory usage and adjust accordingly
4. **Network Connectivity**: Verify security group rules and NACLs

### Debugging Commands

```bash
# ECS
aws ecs describe-services --cluster incident-reporter-cluster --services incident-reporter-service
aws logs get-log-events --log-group-name /ecs/incident-reporter --log-stream-name app/incident-reporter/task-id

# EKS
kubectl logs -n incident-reporter deployment/incident-reporter
kubectl describe pod -n incident-reporter

# EC2
docker-compose logs -f
docker exec -it incident-reporter-app /bin/bash
```

## Backup and Disaster Recovery

### Database Backup

```bash
# Automated EBS snapshots
aws ec2 create-snapshot --volume-id vol-12345678 --description "Incident DB backup"

# S3 backup script
#!/bin/bash
DATE=$(date +%Y%m%d_%H%M%S)
sqlite3 /app/data/incidents.db ".backup /tmp/incidents_backup_$DATE.db"
aws s3 cp /tmp/incidents_backup_$DATE.db s3://your-backup-bucket/database/
```

### Multi-Region Setup

For disaster recovery, consider deploying to multiple AWS regions with:
- Cross-region replication for Kafka topics
- Database replication or regular backups to w let me create a simple health endpoint for the health check and update the README-UBUNTU.md file for Ubuntu-specific deployment instructions:

Read file(s)

IncidentApiServer.java
I need to add a health endpoint to the API server. Let me add it:

Accepted edits to

IncidentApiServer.java


Now let me add the HealthServlet class to the API server:

Accepted edits to

IncidentApiServer.java


Now let me create the Ubuntu-specific README and add the missing health check method to the IncidentProducer:

Editing

S3
- Route 53 health checks for automatic failover

## Next Steps

1. Set up CI/CD pipeline with AWS CodePipeline
2. Implement infrastructure as code with Terraform or CloudFormation
3. Add comprehensive monitoring and alerting
4. Implement automated testing and deployment
5. Set up disaster recovery procedures

For questions or issues, refer to the main README.md or create an issue in the repository.