# Cyber Incident Reporter System

A comprehensive cybersecurity incident reporting system built with Java, Kafka, and SQLite. The system provides real-time incident processing with severity-based partitioning and a modern web interface.

## 🏗️ Architecture Overview

```
┌─────────────────┐    ┌──────────────┐    ┌─────────────────┐    ┌──────────────┐
│   Web Frontend  │───▶│  API Server  │───▶│  Kafka Topics   │───▶│   Consumer   │
│  (HTML/CSS/JS)  │    │   (Jetty)    │    │  (4 Partitions) │    │ (4 Threads)  │
└─────────────────┘    └──────────────┘    └─────────────────┘    └──────────────┘
                                                    │                       │
                                                    ▼                       ▼
                                           ┌─────────────────┐    ┌──────────────┐
                                           │ Schema Registry │    │   Database   │
                                           │   (Protobuf)    │    │   (SQLite)   │
                                           └─────────────────┘    └──────────────┘
```

## 📋 Table of Contents

- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [System Components](#system-components)
- [Configuration](#configuration)
- [Usage](#usage)
- [Monitoring & Verification](#monitoring--verification)
- [API Documentation](#api-documentation)
- [Database Schema](#database-schema)
- [Kafka Topics & Partitions](#kafka-topics--partitions)
- [Troubleshooting](#troubleshooting)
- [Development](#development)

## 🔧 Prerequisites

### Required Software

1. **Java 11 or higher**
   ```bash
   java -version
   ```

2. **Maven 3.6+**
   ```bash
   mvn -version
   ```

3. **Kafka Infrastructure** (one of the following):
   - **Option A: Confluent Platform** (recommended)
     ```bash
     # Arch Linux
     yay -S confluent-platform
     
     # Ubuntu/Debian
     # Follow: https://docs.confluent.io/platform/current/installation/installing_cp/deb-ubuntu.html
     ```
   
   - **Option B: Apache Kafka**
     ```bash
     # Download from https://kafka.apache.org/downloads
     ```
   
   - **Option C: Docker**
     ```bash
     # Install Docker and Docker Compose
     sudo apt-get install docker.io docker-compose  # Ubuntu/Debian
     ```

4. **SQLite3** (for database inspection)
   ```bash
   sudo apt-get install sqlite3  # Ubuntu/Debian
   sudo pacman -S sqlite         # Arch Linux
   ```

### System Requirements

- **Memory**: Minimum 2GB RAM (4GB recommended)
- **Disk**: 1GB free space
- **Network**: Ports 2181, 8080, 8081, 9092 available

## 🚀 Quick Start

### 1. Clone and Setup

```bash
# Clone the repository (if applicable)
git clone <repository-url>
cd cyber-incident-reporter

# Or if you have the source files directly:
# Ensure all files are in the project directory
```

### 2. Start Required Services

The system needs Kafka infrastructure running. Choose one method:

#### Method A: Using the Automated Script (Recommended)

```bash
# Make scripts executable
chmod +x start-incident-reporter.sh
chmod +x inspect-system.sh
chmod +x check-kafka-status.sh

# Start the complete system
./start-incident-reporter.sh
```

#### Method B: Manual Service Startup

```bash
# Start ZooKeeper
sudo systemctl start confluent-zookeeper

# Start Kafka
sudo systemctl start kafka  # or confluent-server

# Start Schema Registry (optional)
sudo systemctl start confluent-schema-registry

# Verify services are running
./inspect-system.sh
```

### 3. Access the System

Once started, access the web interface at:
**http://localhost:8080**

## 🔧 System Components

### Core Services

| Service | Port | Purpose | Status Check |
|---------|------|---------|--------------|
| ZooKeeper | 2181 | Kafka coordination | `systemctl status confluent-zookeeper` |
| Kafka | 9092 | Message broker | `systemctl status kafka` |
| Schema Registry | 8081 | Protobuf schema management | `systemctl status confluent-schema-registry` |
| API Server | 8080 | REST API & Web interface | `curl http://localhost:8080/incidents` |

### Application Components

- **Web Frontend**: HTML/CSS/JavaScript interface for incident submission
- **API Server**: Jetty-based REST API with static file serving
- **Kafka Producer**: Publishes incidents to appropriate partitions
- **Kafka Consumer**: Multi-threaded consumer processing incidents by priority
- **Database**: SQLite database for incident storage

## ⚙️ Configuration

### Kafka Configuration

The system uses the following Kafka setup:

- **Topic**: `incidents-topic`
- **Partitions**: 4 (severity-based routing)
- **Replication Factor**: 1 (single broker setup)

### Partition Strategy

| Partition | Severity | Consumer Group | Thread Priority |
|-----------|----------|----------------|-----------------|
| 0 | CRITICAL | incident-consumer-critical | Highest |
| 1 | HIGH | incident-consumer-high | High |
| 2 | MEDIUM | incident-consumer-medium | Medium |
| 3 | LOW | incident-consumer-low | Normal |

### Database Configuration

- **Type**: SQLite
- **File**: `incidents.db`
- **Location**: Project root directory

## 📖 Usage

### Web Interface

1. **Open Browser**: Navigate to http://localhost:8080
2. **Submit Incident**:
   - Enter description (required, max 1000 characters)
   - Select severity level (LOW, MEDIUM, HIGH, CRITICAL)
   - Add reporter email (optional)
   - Click "Submit Incident"
3. **View Incidents**:
   - Browse incident list below the form
   - Filter by severity using dropdown
   - Click "Refresh" to update the list

### Command Line API

#### Submit an Incident
```bash
curl -X POST -H "Content-Type: application/json" \
  -d '{
    "description": "Unauthorized access detected in production server",
    "severity": "CRITICAL",
    "reporter": "security@company.com"
  }' \
  http://localhost:8080/incidents
```

#### Retrieve All Incidents
```bash
curl -s http://localhost:8080/incidents | jq .
```

#### Filter by Severity
```bash
curl -s "http://localhost:8080/incidents?severity=CRITICAL" | jq .
```

## 📊 Monitoring & Verification

### System Health Check

```bash
# Complete system inspection
./inspect-system.sh

# Check system status
./start-incident-reporter.sh status

# Check Kafka topics and partitions
./check-kafka-status.sh
```

### Database Inspection

#### Using SQLite Command Line
```bash
# Open database
sqlite3 incidents.db

# View all incidents
SELECT * FROM incidents;

# Count by severity
SELECT severity, COUNT(*) as count 
FROM incidents 
GROUP BY severity 
ORDER BY count DESC;

# Recent incidents with formatted time
SELECT 
  incident_id, 
  severity, 
  description, 
  reporter,
  datetime(timestamp/1000, 'unixepoch') as incident_time 
FROM incidents 
ORDER BY timestamp DESC 
LIMIT 10;

# Exit SQLite
.quit
```

#### Quick Database Queries
```bash
# Total incident count
sqlite3 incidents.db "SELECT COUNT(*) FROM incidents;"

# Incidents by severity
sqlite3 incidents.db "SELECT severity, COUNT(*) FROM incidents GROUP BY severity;"

# Recent incidents
sqlite3 incidents.db -header -column "SELECT incident_id, severity, SUBSTR(description,1,50) as desc, reporter FROM incidents ORDER BY timestamp DESC LIMIT 5;"
```

### Kafka Monitoring

#### Topics and Partitions
```bash
# List all topics
kafka-topics.sh --list --bootstrap-server localhost:9092

# Describe incidents topic
kafka-topics.sh --describe --topic incidents-topic --bootstrap-server localhost:9092

# Expected output:
# Topic: incidents-topic  PartitionCount: 4  ReplicationFactor: 1
#   Partition: 0  Leader: 1  Replicas: 1  Isr: 1
#   Partition: 1  Leader: 1  Replicas: 1  Isr: 1
#   Partition: 2  Leader: 1  Replicas: 1  Isr: 1
#   Partition: 3  Leader: 1  Replicas: 1  Isr: 1
```

#### Consumer Groups
```bash
# List consumer groups
kafka-consumer-groups.sh --list --bootstrap-server localhost:9092

# Check specific consumer group
kafka-consumer-groups.sh --describe --group incident-consumer-critical --bootstrap-server localhost:9092

# Expected consumer groups:
# - incident-consumer-critical
# - incident-consumer-high
# - incident-consumer-medium
# - incident-consumer-low
```

#### Schema Registry
```bash
# List schemas (if Schema Registry is running)
curl -s http://localhost:8081/subjects

# Get specific schema
curl -s http://localhost:8081/subjects/incidents-topic-value/versions/latest
```

### Log Monitoring

```bash
# Monitor API server logs
tail -f api-server.log

# Monitor consumer logs
tail -f consumer.log

# Monitor both simultaneously
tail -f api-server.log consumer.log
```

### Real-time Testing

```bash
# Submit test incident and monitor processing
curl -X POST -H "Content-Type: application/json" \
  -d '{"description": "Test incident for monitoring", "severity": "HIGH"}' \
  http://localhost:8080/incidents

# Check consumer logs immediately
tail -3 consumer.log

# Verify in database
sqlite3 incidents.db "SELECT * FROM incidents ORDER BY timestamp DESC LIMIT 1;"
```

## 📚 API Documentation

### Base URL
```
http://localhost:8080
```

### Endpoints

#### POST /incidents
Submit a new cybersecurity incident.

**Request Body:**
```json
{
  "description": "string (required, max 1000 chars)",
  "severity": "LOW|MEDIUM|HIGH|CRITICAL (required)",
  "reporter": "string (optional, email format)"
}
```

**Response (201 Created):**
```json
{
  "status": "success",
  "message": "Incident submitted successfully",
  "incidentId": "INC-20250805-001"
}
```

**Error Response (400 Bad Request):**
```json
{
  "status": "error",
  "error": "Validation Error",
  "message": "Description is required",
  "timestamp": 1754375929311
}
```

#### GET /incidents
Retrieve incidents with optional filtering.

**Query Parameters:**
- `severity` (optional): Filter by severity level

**Response (200 OK):**
```json
{
  "incidents": [
    {
      "incidentId": "INC-20250805-001",
      "description": "Unauthorized access detected",
      "severity": "CRITICAL",
      "timestamp": 1754375929311,
      "reporter": "security@company.com"
    }
  ],
  "count": 1
}
```

#### GET /
Web interface (HTML page)

**Response (200 OK):** HTML page with incident submission form and list

## 🗄️ Database Schema

### Table: incidents

```sql
CREATE TABLE incidents (
    incident_id VARCHAR(50) PRIMARY KEY,
    description TEXT NOT NULL,
    severity VARCHAR(10) NOT NULL,
    timestamp BIGINT NOT NULL,
    reporter VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### Field Descriptions

| Field | Type | Description |
|-------|------|-------------|
| `incident_id` | VARCHAR(50) | Unique identifier (format: INC-YYYYMMDD-XXX) |
| `description` | TEXT | Incident description (max 1000 chars) |
| `severity` | VARCHAR(10) | Severity level (LOW, MEDIUM, HIGH, CRITICAL) |
| `timestamp` | BIGINT | Unix timestamp in milliseconds |
| `reporter` | VARCHAR(100) | Reporter email (optional) |
| `created_at` | TIMESTAMP | Database insertion time |

### Indexes

- **Primary Key**: `incident_id`
- **Recommended Indexes** (for performance):
  ```sql
  CREATE INDEX idx_severity ON incidents(severity);
  CREATE INDEX idx_timestamp ON incidents(timestamp);
  ```

## 🔄 Kafka Topics & Partitions

### Topic Configuration

```bash
# Topic: incidents-topic
# Partitions: 4
# Replication Factor: 1
# Retention: Default (7 days)
```

### Partition Assignment Strategy

The system uses a custom partition strategy based on incident severity:

```java
// IncidentPartitionStrategy.java
public static final int CRITICAL_PARTITION = 0;  // Highest priority
public static final int HIGH_PARTITION = 1;
public static final int MEDIUM_PARTITION = 2;
public static final int LOW_PARTITION = 3;       // Lowest priority
```

### Message Format (Protobuf)

```protobuf
// incident.proto
message CyberIncident {
  string incident_id = 1;
  string description = 2;
  Severity severity = 3;
  int64 timestamp = 4;
  string reporter = 5;
  
  enum Severity {
    LOW = 0;
    MEDIUM = 1;
    HIGH = 2;
    CRITICAL = 3;
  }
}
```

### Consumer Configuration

Each partition has a dedicated consumer thread:

| Consumer Group | Partition | Processing Priority |
|----------------|-----------|-------------------|
| incident-consumer-critical | 0 | Real-time processing |
| incident-consumer-high | 1 | High priority |
| incident-consumer-medium | 2 | Normal priority |
| incident-consumer-low | 3 | Background processing |

## 🔧 Troubleshooting

### Common Issues

#### 1. Port Already in Use
```bash
# Check what's using port 8080
sudo lsof -i :8080

# Kill process if needed
sudo kill -9 <PID>
```

#### 2. Kafka Not Starting
```bash
# Check Kafka logs
sudo journalctl -u kafka -f

# Restart Kafka services
sudo systemctl restart confluent-zookeeper
sudo systemctl restart kafka
```

#### 3. Consumer Not Processing
```bash
# Check consumer logs
tail -f consumer.log

# Verify consumer groups
kafka-consumer-groups.sh --list --bootstrap-server localhost:9092

# Reset consumer group offsets (if needed)
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group incident-consumer-critical --reset-offsets \
  --to-earliest --topic incidents-topic --execute
```

#### 4. Database Issues
```bash
# Check database file permissions
ls -la incidents.db

# Recreate database
rm incidents.db
java -cp "target/classes:$(mvn dependency:build-classpath -q -Dmdep.outputFile=/dev/stdout)" \
  com.tutorialspoint.kafka.DatabaseSetup
```

#### 5. Web Interface Not Loading
```bash
# Check if static files are compiled
ls -la target/classes/web/

# Recompile project
mvn clean compile

# Check API server logs
tail -f api-server.log
```

### Service Management

#### Start Services
```bash
# Start all services
./start-incident-reporter.sh

# Start individual services
sudo systemctl start confluent-zookeeper
sudo systemctl start kafka
sudo systemctl start confluent-schema-registry
```

#### Stop Services
```bash
# Stop all services
./start-incident-reporter.sh stop

# Stop individual services
sudo systemctl stop confluent-schema-registry
sudo systemctl stop kafka
sudo systemctl stop confluent-zookeeper
```

#### Check Service Status
```bash
# Check all services
./start-incident-reporter.sh status

# Check individual services
systemctl status confluent-zookeeper
systemctl status kafka
systemctl status confluent-schema-registry
```

### Log Locations

| Component | Log File | Command |
|-----------|----------|---------|
| API Server | `api-server.log` | `tail -f api-server.log` |
| Consumer | `consumer.log` | `tail -f consumer.log` |
| ZooKeeper | System logs | `sudo journalctl -u confluent-zookeeper -f` |
| Kafka | System logs | `sudo journalctl -u kafka -f` |

## 🛠️ Development

### Project Structure

```
cyber-incident-reporter/
├── src/
│   ├── main/
│   │   ├── java/com/tutorialspoint/kafka/
│   │   │   ├── IncidentApiServer.java      # REST API server
│   │   │   ├── IncidentProducer.java       # Kafka producer
│   │   │   ├── IncidentConsumer.java       # Kafka consumer
│   │   │   ├── IncidentRepository.java     # Database operations
│   │   │   ├── IncidentPartitionStrategy.java # Partition logic
│   │   │   └── DatabaseSetup.java          # Database initialization
│   │   ├── proto/
│   │   │   └── incident.proto              # Protobuf schema
│   │   └── resources/
│   │       └── web/                        # Web frontend files
│   │           ├── index.html
│   │           ├── styles.css
│   │           └── app.js
│   └── test/                               # Unit tests
├── start-incident-reporter.sh              # Main startup script
├── inspect-system.sh                       # System inspection
├── check-kafka-status.sh                   # Kafka monitoring
├── test-incident-system.sh                 # System testing
├── pom.xml                                 # Maven configuration
└── README.md                               # This file
```

### Building the Project

```bash
# Clean and compile
mvn clean compile

# Run tests
mvn test

# Package (if needed)
mvn package
```

### Adding New Features

1. **New API Endpoints**: Modify `IncidentApiServer.java`
2. **Database Changes**: Update `DatabaseSetup.java` and `IncidentRepository.java`
3. **Frontend Changes**: Modify files in `src/main/resources/web/`
4. **Kafka Configuration**: Update `IncidentPartitionStrategy.java`

### Testing

```bash
# Run comprehensive system test
./test-incident-system.sh

# Manual API testing
curl -X POST -H "Content-Type: application/json" \
  -d '{"description": "Test incident", "severity": "HIGH"}' \
  http://localhost:8080/incidents

# Unit tests
mvn test
```

## 📈 Performance Considerations

### Scaling Guidelines

- **Single Node**: Handles ~1000 incidents/minute
- **Multiple Consumers**: Increase partition count for higher throughput
- **Database**: Consider PostgreSQL for production use
- **Kafka**: Add more brokers for high availability

### Monitoring Metrics

- **API Response Time**: Monitor via logs
- **Consumer Lag**: Check with `kafka-consumer-groups.sh`
- **Database Size**: Monitor `incidents.db` file size
- **Memory Usage**: Monitor Java processes

## 🔒 Security Considerations

- **API Authentication**: Not implemented (add JWT/OAuth for production)
- **Input Validation**: Basic validation implemented
- **SQL Injection**: Protected by prepared statements
- **XSS Protection**: Basic HTML escaping in frontend
- **Network Security**: Consider HTTPS for production

## 📝 License

This project is for educational and demonstration purposes.

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make changes and test thoroughly
4. Submit a pull request

## 📞 Support

For issues and questions:
1. Check the [Troubleshooting](#troubleshooting) section
2. Review log files for error messages
3. Use the inspection scripts for system diagnosis

---

**Happy Incident Reporting! 🚨**