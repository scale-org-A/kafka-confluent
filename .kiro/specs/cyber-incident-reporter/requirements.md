# Requirements Document

## Introduction

A minimal proof-of-concept cyber incident reporter that allows security analysts to submit incident reports through a simple interface. The system uses Kafka for message streaming and SQL database for persistent storage, designed for basic incident tracking and retrieval.

## Requirements

### Requirement 1

**User Story:** As a security analyst, I want to submit incident reports with basic details, so that incidents can be tracked and stored for analysis.

#### Acceptance Criteria

1. WHEN an analyst submits an incident report THEN the system SHALL accept incident ID, severity level, description, and timestamp
2. WHEN an incident is submitted THEN the system SHALL validate that all required fields are present
3. WHEN an incident is submitted THEN the system SHALL assign a unique incident ID if not provided
4. WHEN an incident is submitted THEN the system SHALL publish the incident to a Kafka topic

### Requirement 2

**User Story:** As a security analyst, I want to retrieve stored incident reports, so that I can review past incidents and their details.

#### Acceptance Criteria

1. WHEN an analyst requests incident data THEN the system SHALL return incidents from the SQL database
2. WHEN querying incidents THEN the system SHALL support filtering by severity level
3. WHEN querying incidents THEN the system SHALL return incident ID, severity, description, and timestamp
4. WHEN no incidents match the query THEN the system SHALL return an empty result set

### Requirement 3

**User Story:** As a system administrator, I want incidents to be persisted to a database, so that data is not lost and can be queried later.

#### Acceptance Criteria

1. WHEN an incident message is consumed from Kafka THEN the system SHALL store it in the SQL database
2. WHEN storing an incident THEN the system SHALL ensure data integrity and handle duplicate submissions
3. WHEN the database is unavailable THEN the system SHALL log errors and continue processing other messages
4. WHEN an incident is stored THEN the system SHALL confirm successful persistence

### Requirement 4

**User Story:** As a security analyst, I want a simple web interface to submit and view incidents, so that I can easily interact with the system without using command-line tools.

#### Acceptance Criteria

1. WHEN accessing the web interface THEN the system SHALL display a form to submit new incidents
2. WHEN submitting an incident through the web form THEN the system SHALL validate input and show confirmation
3. WHEN viewing incidents THEN the system SHALL display a list of stored incidents with basic details
4. WHEN filtering incidents THEN the system SHALL provide simple controls to filter by severity level

### Requirement 5

**User Story:** As a developer, I want a simple command-line interface, so that the POC can be easily tested and demonstrated.

#### Acceptance Criteria

1. WHEN running the producer THEN the system SHALL provide a CLI to input incident details
2. WHEN running the consumer THEN the system SHALL display consumed incidents in readable format
3. WHEN running queries THEN the system SHALL provide a simple interface to retrieve stored incidents
4. WHEN errors occur THEN the system SHALL display clear error messages to the user

### Requirement 6

**User Story:** As a DevOps engineer, I want to containerize the entire system using Docker, so that it can be deployed consistently across different environments.

#### Acceptance Criteria

1. WHEN building the Docker image THEN the system SHALL include all required services (Kafka, ZooKeeper, API server, consumer)
2. WHEN running the Docker container THEN the system SHALL start all services automatically
3. WHEN the container starts THEN the system SHALL initialize the database and Kafka topics
4. WHEN accessing the containerized system THEN the web interface SHALL be available on the exposed port

### Requirement 7

**User Story:** As a cloud engineer, I want to deploy the system on AWS, so that it can be accessed remotely and scaled as needed.

#### Acceptance Criteria

1. WHEN deploying on AWS THEN the system SHALL run on an EC2 instance with appropriate security groups
2. WHEN configuring AWS deployment THEN the system SHALL use environment variables for configuration
3. WHEN accessing the AWS deployment THEN the system SHALL be reachable via public IP or domain name
4. WHEN scaling is needed THEN the system SHALL support horizontal scaling through multiple container instances