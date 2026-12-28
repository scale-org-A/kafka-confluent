# Implementation Plan

- [x] 1. Set up incident data model and database schema
  - Create Protocol Buffer schema for cyber incidents with severity levels
  - Set up SQLite database with incidents table
  - Generate Java classes from protobuf schema
  - _Requirements: 1.1, 1.2, 3.1, 3.2_

- [x] 2. Implement database access layer
  - Create database connection utility class for SQLite
  - Implement incident repository with CRUD operations
  - Add methods for severity-based filtering and duplicate handling
  - Write unit tests for database operations
  - _Requirements: 2.1, 2.2, 2.3, 3.1, 3.2, 3.3_

- [x] 3. Create Kafka topic with partitioning strategy
  - Create incidents-topic with 4 partitions for severity-based routing
  - Implement partition key strategy based on incident severity
  - Write utility methods for partition assignment logic
  - _Requirements: 1.4, 3.1_

- [x] 4. Implement incident producer with partition routing
  - Create incident producer class that publishes to correct partitions
  - Add input validation for incident fields
  - Implement unique incident ID generation
  - Add error handling for Kafka publishing failures
  - Write unit tests for producer functionality
  - _Requirements: 1.1, 1.2, 1.3, 1.4_

- [x] 5. Implement priority-based incident consumer
  - Create consumer class with manual partition assignment
  - Implement separate consumer threads for different priority levels
  - Add database persistence logic with duplicate handling
  - Implement error handling and logging for consumer operations
  - Write unit tests for consumer functionality
  - _Requirements: 3.1, 3.2, 3.3, 3.4_
 
- [x] 6. Create simple REST API for web interface
  - Set up embedded Jetty server for HTTP endpoints
  - Implement POST /incidents endpoint for incident submission
  - Implement GET /incidents endpoint with severity filtering
  - Add request validation and error response handling
  - Write integration tests for API endpoints
  - _Requirements: 4.1, 4.2, 2.1, 2.2, 2.3_

- [x] 7. Build simple web frontend
  - Create HTML form for incident submission with severity dropdown
  - Implement JavaScript for form submission and validation
  - Create incident list view with severity filtering controls
  - Add basic CSS styling for minimal but functional UI
  - Implement error handling and user feedback in frontend
  - _Requirements: 4.1, 4.2, 4.3, 4.4_

- [ ] 8. Create command-line interface tools
  - Implement CLI producer for testing incident submission
  - Implement CLI consumer for viewing consumed incidents
  - Add CLI query tool for retrieving stored incidents
  - Implement proper error messages and help text
  - _Requirements: 5.1, 5.2, 5.3, 5.4_

- [ ] 9. Add Maven dependencies and build configuration
  - Update pom.xml with SQLite JDBC driver dependency
  - Add Jetty server dependencies for web interface
  - Configure protobuf plugin for incident schema compilation
  - Update build scripts to include new components
  - _Requirements: All requirements (build support)_

- [ ] 10. Create integration tests and setup scripts
  - Write end-to-end integration tests covering full workflow
  - Create setup script for topic creation and database initialization
  - Add test data generation utilities
  - Create demo script showing complete incident reporting flow
  - _Requirements: All requirements (testing and validation)_