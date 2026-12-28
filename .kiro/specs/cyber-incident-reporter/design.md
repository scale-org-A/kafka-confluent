# Design Document

## Overview

The cyber incident reporter is a minimal POC system that leverages the existing Kafka infrastructure to handle incident reporting workflows. The system consists of three main components: a simple web frontend for incident submission and viewing, a Kafka-based messaging layer for reliable incident processing, and a SQL database for persistent storage.

The design builds upon the existing Kafka-Protobuf setup in the project, extending it with incident-specific schemas and adding database persistence capabilities.

## Architecture

```mermaid
graph TB
    subgraph "Frontend Layer"
        WEB[Simple Web UI<br/>HTML + Basic JS]
    end
    
    subgraph "Application Layer"
        PROD[Incident Producer<br/>Java]
        CONS[Incident Consumer<br/>Java]
        API[Simple REST API<br/>Java]
    end
    
    subgraph "Messaging Layer"
        KAFKA[Kafka Broker<br/>incidents-topic<br/>4 partitions by severity]
    end
    
    subgraph "Storage Layer"
        DB[(SQLite Database<br/>incidents.db)]
    end
    
    WEB --> API
    API --> PROD
    PROD --> KAFKA
    KAFKA --> CONS
    CONS --> DB
    API --> DB
    
    style WEB fill:#e1f5fe
    style KAFKA fill:#fff3e0
    style DB fill:#f3e5f5
```

## Components and Interfaces

### 1. Data Model (Protocol Buffer Schema)

**File**: `src/main/proto/incident.proto`

```protobuf
syntax = "proto3";

package incident;

option java_package = "com.tutorialspoint.incident";
option java_outer_classname = "IncidentProtos";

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

### 2. Database Schema

**Table**: `incidents`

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

### 3. Core Components

#### Incident Producer
- **Purpose**: Receives incident data and publishes to Kafka with severity-based partitioning
- **Input**: Incident details from web form or CLI
- **Output**: Protobuf message to `incidents-topic` with partition key based on severity
- **Key Features**: Input validation, unique ID generation, severity-based partition routing, Kafka publishing
- **Partitioning Strategy**: 
  - CRITICAL incidents → Partition 0 (highest priority processing)
  - HIGH incidents → Partition 1
  - MEDIUM incidents → Partition 2  
  - LOW incidents → Partition 3

#### Incident Consumer
- **Purpose**: Consumes incidents from Kafka partitions and stores in database with priority handling
- **Input**: Protobuf messages from `incidents-topic` (all partitions)
- **Output**: Database records
- **Key Features**: Database persistence, duplicate handling, error logging, priority-based processing
- **Processing Strategy**: 
  - Multiple consumer threads, each assigned to specific partitions
  - CRITICAL (Partition 0) gets dedicated high-priority consumer thread
  - HIGH/MEDIUM/LOW partitions processed by separate consumer threads
  - Ensures critical incidents are processed first

#### Simple REST API
- **Purpose**: Provides HTTP endpoints for web frontend
- **Endpoints**:
  - `POST /incidents` - Submit new incident
  - `GET /incidents` - Retrieve incidents (with optional severity filter)
- **Technology**: Embedded Jetty server for simplicity

#### Web Frontend
- **Purpose**: Simple HTML interface for incident management
- **Features**:
  - Form for incident submission
  - Table for viewing incidents
  - Basic severity filtering
- **Technology**: Static HTML + vanilla JavaScript

## Data Models

### Incident Data Flow

1. **Input Format** (Web Form):
   ```json
   {
     "description": "Suspicious login attempt detected",
     "severity": "HIGH",
     "reporter": "analyst@company.com"
   }
   ```

2. **Kafka Message** (Protobuf):
   ```
   CyberIncident {
     incident_id: "INC-20250204-001"
     description: "Suspicious login attempt detected"
     severity: HIGH
     timestamp: 1738627200000
     reporter: "analyst@company.com"
   }
   ```

3. **Database Record**:
   ```sql
   INSERT INTO incidents VALUES (
     'INC-20250204-001',
     'Suspicious login attempt detected',
     'HIGH',
     1738627200000,
     'analyst@company.com',
     CURRENT_TIMESTAMP
   );
   ```

## Error Handling

### Producer Error Handling
- **Invalid Input**: Return HTTP 400 with validation errors
- **Kafka Unavailable**: Return HTTP 503 with retry message
- **Serialization Errors**: Log error and return HTTP 500

### Consumer Error Handling
- **Database Connection Issues**: Log error, continue processing other messages
- **Duplicate Incidents**: Log warning, skip insertion
- **Deserialization Errors**: Log error, move to dead letter queue (future enhancement)

### Web Interface Error Handling
- **Network Errors**: Display user-friendly error messages
- **Validation Errors**: Highlight invalid fields
- **Server Errors**: Show generic error message with retry option

## Testing Strategy

### Unit Tests
- **Protobuf Serialization**: Test incident message creation and parsing
- **Database Operations**: Test CRUD operations with in-memory database
- **Input Validation**: Test various input scenarios and edge cases

### Integration Tests
- **Kafka Integration**: Test producer-consumer flow with embedded Kafka
- **Database Integration**: Test with actual SQLite database
- **API Integration**: Test REST endpoints with test client

### Manual Testing
- **Web Interface**: Manual testing of form submission and incident viewing
- **CLI Tools**: Test command-line producer and consumer
- **End-to-End**: Complete workflow from web submission to database storage

## Implementation Notes

### Technology Choices
- **SQLite**: Chosen for simplicity, no server setup required
- **Embedded Jetty**: Lightweight HTTP server, easy to embed
- **Vanilla JavaScript**: No framework dependencies, keeps it minimal
- **Existing Kafka Setup**: Leverages current infrastructure

### Minimal Scope Decisions
- **No Authentication**: POC doesn't require user management
- **No Complex UI**: Basic HTML forms and tables only
- **Single Topic with Partitions**: All incidents go to one topic but partitioned by severity for priority processing
- **Local Database**: SQLite file, no distributed database
- **Basic Validation**: Essential field validation only

### Partitioning Strategy Details
- **Topic Configuration**: `incidents-topic` with 4 partitions (0-3)
- **Partition Assignment**: Based on severity enum ordinal value
- **Consumer Assignment**: Manual partition assignment for priority processing
- **Benefits**: Critical incidents processed immediately, prevents low-priority incidents from blocking high-priority ones

### Development Approach
- **Incremental**: Build and test each component separately
- **Reuse Existing**: Leverage current Kafka and Protobuf setup
- **Keep Simple**: Avoid over-engineering for POC requirements