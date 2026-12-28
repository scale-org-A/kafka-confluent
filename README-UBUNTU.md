# Cyber Incident Reporter - Ubuntu Deployment Guide

This guide covers deploying the Cyber Incident Reporter system on Ubuntu using Docker and Docker Compose.

## Table of Contents
- [Prerequisites](#prerequisites)
- [Quick Start with Docker](#quick-start-with-docker)
- [Manual Installation](#manual-installation)
- [Configuration](#configuration)
- [Running the System](#running-the-system)
- [Monitoring and Logs](#monitoring-and-logs)
- [Troubleshooting](#troubleshooting)
- [Performance Tuning](#performance-tuning)

## Prerequisites

### System Requirements
- Ubuntu 18.04 LTS or later
- Minimum 4GB RAM
- 10GB free disk space
- Internet connection for downloading dependencies

### Required Software
```bash
# Update system packages
sudo apt update && sudo apt upgrade -y

# Install Docker
sudo apt install -y docker.io docker-compose
sudo systemctl start docker
sudo systemctl enable docker
sudo usermod -aG docker $USER

# Install Java 11 (if running without Docker)
sudo apt install -y openjdk-11-jdk maven

# Install utilities
sudo apt install -y curl wget git netcat-openbsd
```

### Verify Installation
```bash
# Check Docker
docker --version
docker-compose --version

# Check Java (if installed)
java -version
mvn -version

# Log out and back in for Docker group changes to take effect
```

## Quick Start with Docker

### 1. Clone the Repository
```bash
git clone <your-repository-url>
cd cyber-incident-reporter
```

### 2. Build and Start Services
```bash
# Build the application image
docker-compose build

# Start all services
docker-compose up -d

# Check service status
docker-compose ps
```

### 3. Verify Deployment
```bash
# Check health endpoint
curl http://localhost:8080/health

# Access web interface
firefox http://localhost:8080
```

### 4. Test the System
```bash
# Submit a test incident
curl -X POST http://localhost:8080/incidents \
  -H "Content-Type: application/json" \
  -d '{
    "description": "Test security incident",
    "severity": "MEDIUM",
    "reporter": "test-user"
  }'

# Retrieve incidents
curl http://localhost:8080/incidents
```

## Manual Installation

### 1. Install Kafka
```bash
# Download and install Confluent Platform
wget -qO - https://packages.confluent.io/deb/7.4/archive.key | sudo apt-key add -
sudo add-apt-repository "deb [arch=amd64] https://packages.confluent.io/deb/7.4 stable main"
sudo apt update
sudo apt install -y confluent-platform

# Or install Apache Kafka
cd /opt
sudo wget https://downloads.apache.org/kafka/2.8.2/kafka_2.13-2.8.2.tgz
sudo tar -xzf kafka_2.13-2.8.2.tgz
sudo mv kafka_2.13-2.8.2 kafka
sudo chown -R $USER:$USER /opt/kafka
```

### 2. Configure Kafka Services
```bash
# For Confluent Platform
sudo systemctl enable confluent-zookeeper
sudo systemctl enable confluent-kafka
sudo systemctl enable confluent-schema-registry

# Start services
sudo systemctl start confluent-zookeeper
sudo systemctl start confluent-kafka
sudo systemctl start confluent-schema-registry

# For Apache Kafka
export KAFKA_HOME=/opt/kafka
echo 'export KAFKA_HOME=/opt/kafka' >> ~/.bashrc
echo 'export PATH=$PATH:$KAFKA_HOME/bin' >> ~/.bashrc
source ~/.bashrc
```

### 3. Build the Application
```bash
# Clone repository
git clone <your-repository-url>
cd cyber-incident-reporter

# Build with Maven
mvn clean compile
mvn dependency:copy-dependencies -DoutputDirectory=target/lib
```

### 4. Setup Database
```bash
# Create database
java -cp "target/classes:target/lib/*" \
  com.tutorialspoint.kafka.DatabaseSetup
```

### 5. Start Application Services
```bash
# Start API server
./run-api-server.sh &

# Start consumer
./run-consumer.sh &
```

## Configuration

### Environment Variables
Create a `.env` file for Docker Compose:
```bash
# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=kafka:29092
SCHEMA_REGISTRY_URL=http://schema-registry:8081

# Database Configuration
DATABASE_PATH=/app/data/incidents.db

# Application Configuration
API_PORT=8080
LOG_LEVEL=INFO
```

### Kafka Configuration
Edit `docker-compose.yml` to customize Kafka settings:
```yaml
environment:
  KAFKA_HEAP_OPTS: "-Xmx1G -Xms1G"
  KAFKA_NUM_PARTITIONS: 4
  KAFKA_DEFAULT_REPLICATION_FACTOR: 1
  KAFKA_LOG_RETENTION_HOURS: 168
```

### Application Configuration
Create `application.properties`:
```properties
# Server Configuration
server.port=8080
server.host=0.0.0.0

# Kafka Configuration
kafka.bootstrap.servers=localhost:9092
kafka.topic.name=incidents-topic
kafka.consumer.group.id=incident-consumer-group

# Database Configuration
database.path=./incidents.db
database.pool.size=10

# Logging Configuration
logging.level=INFO
logging.file=./logs/application.log
```

## Running the System

### Using Docker Compose (Recommended)
```bash
# Start all services
docker-compose up -d

# View logs
docker-compose logs -f

# Stop services
docker-compose down

# Restart specific service
docker-compose restart incident-reporter
```

### Using Systemd Services
Create systemd service files for production deployment:

#### 1. Create Service Files
```bash
# API Server service
sudo tee /etc/systemd/system/incident-api.service > /dev/null <<EOF
[Unit]
Description=Cyber Incident Reporter API Server
After=network.target kafka.service

[Service]
Type=simple
User=ubuntu
WorkingDirectory=/home/ubuntu/cyber-incident-reporter
ExecStart=/usr/bin/java -cp "target/classes:target/lib/*" com.tutorialspoint.kafka.IncidentApiServer 8080
Restart=always
RestartSec=10
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
EOF

# Consumer service
sudo tee /etc/systemd/system/incident-consumer.service > /dev/null <<EOF
[Unit]
Description=Cyber Incident Reporter Consumer
After=network.target kafka.service

[Service]
Type=simple
User=ubuntu
WorkingDirectory=/home/ubuntu/cyber-incident-reporter
ExecStart=/usr/bin/java -cp "target/classes:target/lib/*" com.tutorialspoint.kafka.IncidentConsumer
Restart=always
RestartSec=10
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
EOF
```

#### 2. Enable and Start Services
```bash
sudo systemctl daemon-reload
sudo systemctl enable incident-api incident-consumer
sudo systemctl start incident-api incident-consumer

# Check status
sudo systemctl status incident-api
sudo systemctl status incident-consumer
```

### Using Screen/Tmux
```bash
# Start services in screen sessions
screen -dmS kafka-services ./setup-kafka.sh
screen -dmS api-server ./run-api-server.sh
screen -dmS consumer ./run-consumer.sh

# List sessions
screen -ls

# Attach to session
screen -r api-server
```

## Monitoring and Logs

### Docker Logs
```bash
# View all logs
docker-compose logs

# Follow specific service logs
docker-compose logs -f incident-reporter
docker-compose logs -f kafka

# View last 100 lines
docker-compose logs --tail=100 incident-reporter
```

### System Logs
```bash
# Application logs
tail -f /var/log/incident-reporter/application.log

# Systemd service logs
sudo journalctl -u incident-api -f
sudo journalctl -u incident-consumer -f

# Kafka logs
sudo journalctl -u confluent-kafka -f
```

### Health Monitoring
```bash
# Create health check script
cat > health-check.sh << 'EOF'
#!/bin/bash

# Check API health
API_HEALTH=$(curl -s http://localhost:8080/health | jq -r '.status')
if [ "$API_HEALTH" != "UP" ]; then
    echo "API Server is down!"
    exit 1
fi

# Check Kafka
if ! nc -z localhost 9092; then
    echo "Kafka is not accessible!"
    exit 1
fi

echo "All services are healthy"
EOF

chmod +x health-check.sh

# Run health check
./health-check.sh
```

### Performance Monitoring
```bash
# Install monitoring tools
sudo apt install -y htop iotop nethogs

# Monitor system resources
htop

# Monitor disk I/O
iotop

# Monitor network usage
nethogs

# Monitor Docker containers
docker stats
```

## Troubleshooting

### Common Issues

#### 1. Port Already in Use
```bash
# Find process using port 8080
sudo lsof -i :8080
sudo netstat -tulpn | grep :8080

# Kill process
sudo kill -9 <PID>
```

#### 2. Kafka Connection Issues
```bash
# Check Kafka status
sudo systemctl status confluent-kafka

# Test Kafka connectivity
kafka-topics --bootstrap-server localhost:9092 --list

# Check Kafka logs
sudo journalctl -u confluent-kafka --since "1 hour ago"
```

#### 3. Database Issues
```bash
# Check database file permissions
ls -la incidents.db

# Fix permissions
chmod 664 incidents.db
chown $USER:$USER incidents.db

# Test database connectivity
sqlite3 incidents.db ".tables"
```

#### 4. Memory Issues
```bash
# Check memory usage
free -h

# Adjust JVM heap size
export JAVA_OPTS="-Xmx2g -Xms1g"

# Monitor Java processes
jps -v
```

### Log Analysis
```bash
# Search for errors in logs
grep -i error /var/log/incident-reporter/*.log

# Check for connection timeouts
grep -i timeout /var/log/incident-reporter/*.log

# Monitor API requests
tail -f /var/log/incident-reporter/access.log
```

### Network Debugging
```bash
# Test API endpoints
curl -v http://localhost:8080/health
curl -v http://localhost:8080/incidents

# Check network connectivity
ping kafka-container
telnet localhost 9092

# Check firewall rules
sudo ufw status
sudo iptables -L
```

## Performance Tuning

### JVM Tuning
```bash
# Set JVM options
export JAVA_OPTS="-Xmx4g -Xms2g -XX:+UseG1GC -XX:MaxGCPauseMillis=200"

# For production workloads
export JAVA_OPTS="-Xmx8g -Xms4g -XX:+UseG1GC -XX:+UseStringDeduplication"
```

### Kafka Tuning
```bash
# Edit server.properties
sudo nano /etc/kafka/server.properties

# Key settings for performance
num.network.threads=8
num.io.threads=16
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600
log.segment.bytes=1073741824
log.retention.hours=168
log.cleanup.policy=delete
```

### Database Tuning
```bash
# SQLite pragma settings
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA cache_size=10000;
PRAGMA temp_store=memory;
```

### System Tuning
```bash
# Increase file descriptor limits
echo "* soft nofile 65536" | sudo tee -a /etc/security/limits.conf
echo "* hard nofile 65536" | sudo tee -a /etc/security/limits.conf

# Optimize network settings
echo "net.core.rmem_max = 134217728" | sudo tee -a /etc/sysctl.conf
echo "net.core.wmem_max = 134217728" | sudo tee -a /etc/sysctl.conf
sudo sysctl -p
```

## Backup and Recovery

### Database Backup
```bash
# Create backup script
cat > backup-database.sh << 'EOF'
#!/bin/bash
DATE=$(date +%Y%m%d_%H%M%S)
BACKUP_DIR="/backup/incident-reporter"
mkdir -p $BACKUP_DIR

# Backup SQLite database
sqlite3 incidents.db ".backup $BACKUP_DIR/incidents_$DATE.db"

# Compress backup
gzip $BACKUP_DIR/incidents_$DATE.db

# Keep only last 7 days of backups
find $BACKUP_DIR -name "incidents_*.db.gz" -mtime +7 -delete

echo "Backup completed: incidents_$DATE.db.gz"
EOF

chmod +x backup-database.sh

# Schedule with cron
echo "0 2 * * * /home/ubuntu/cyber-incident-reporter/backup-database.sh" | crontab -
```

### Configuration Backup
```bash
# Backup configuration files
tar -czf config-backup-$(date +%Y%m%d).tar.gz \
  docker-compose.yml \
  .env \
  application.properties \
  /etc/systemd/system/incident-*.service
```

## Security Hardening

### Firewall Configuration
```bash
# Configure UFW
sudo ufw enable
sudo ufw allow ssh
sudo ufw allow 8080/tcp
sudo ufw deny 9092/tcp  # Only allow internal access to Kafka
sudo ufw status
```

### SSL/TLS Configuration
```bash
# Generate self-signed certificate for testing
openssl req -x509 -newkey rsa:4096 -keyout key.pem -out cert.pem -days 365 -nodes

# For production, use Let's Encrypt
sudo apt install -y certbot
sudo certbot certonly --standalone -d your-domain.com
```

### User Security
```bash
# Create dedicated user
sudo useradd -r -s /bin/false incident-reporter
sudo mkdir -p /opt/incident-reporter
sudo chown incident-reporter:incident-reporter /opt/incident-reporter

# Run services as non-root user
sudo systemctl edit incident-api
# Add:
# [Service]
# User=incident-reporter
# Group=incident-reporter
```

## Maintenance

### Regular Maintenance Tasks
```bash
# Clean up old logs
find /var/log/incident-reporter -name "*.log" -mtime +30 -delete

# Clean up Docker images
docker system prune -f

# Update system packages
sudo apt update && sudo apt upgrade -y

# Restart services monthly
sudo systemctl restart incident-api incident-consumer
```

### Monitoring Scripts
```bash
# Create monitoring script
cat > monitor.sh << 'EOF'
#!/bin/bash

# Check disk space
DISK_USAGE=$(df / | awk 'NR==2 {print $5}' | sed 's/%//')
if [ $DISK_USAGE -gt 80 ]; then
    echo "WARNING: Disk usage is ${DISK_USAGE}%"
fi

# Check memory usage
MEM_USAGE=$(free | awk 'NR==2{printf "%.2f", $3*100/$2}')
if (( $(echo "$MEM_USAGE > 80" | bc -l) )); then
    echo "WARNING: Memory usage is ${MEM_USAGE}%"
fi

# Check service status
systemctl is-active --quiet incident-api || echo "ERROR: API service is down"
systemctl is-active --quiet incident-consumer || echo "ERROR: Consumer service is down"
EOF

chmod +x monitor.sh

# Schedule monitoring
echo "*/5 * * * * /home/ubuntu/cyber-incident-reporter/monitor.sh" | crontab -
```

For additional help or advanced configurations, refer to the main README.md or the AWS deployment guide (README-AWS.md).