# Multi-stage build for Cyber Incident Reporter System
FROM maven:3.8.6-openjdk-11-slim AS builder

# Set working directory
WORKDIR /app

# Copy Maven files first for better caching
COPY pom.xml .

# Download dependencies
RUN mvn dependency:go-offline -B

# Copy source code
COPY src ./src

# Build the application and copy dependencies
RUN mvn clean compile -B -q && \
    mvn dependency:copy-dependencies -DoutputDirectory=target/lib -B -q

# Runtime stage
FROM openjdk:11-jre-slim

# Install required packages
RUN apt-get update && apt-get install -y \
    curl \
    netcat \
    sqlite3 \
    && rm -rf /var/lib/apt/lists/*

# Create app user
RUN useradd -r -s /bin/false appuser

# Set working directory
WORKDIR /app

# Copy built application from builder stage
COPY --from=builder /app/target/classes ./target/classes
COPY --from=builder /app/target/lib ./target/lib

# Copy Maven dependencies to a location accessible by appuser
COPY --from=builder /root/.m2/repository ./m2/repository

# Copy web resources
COPY src/main/resources/web ./src/main/resources/web

# Copy startup scripts
COPY docker-entrypoint.sh .
COPY start-incident-reporter.sh .
COPY run-api-server.sh .
COPY run-consumer.sh .
COPY setup-incident-topic.sh .

# Make scripts executable
RUN chmod +x *.sh

# Create directories for logs and data
RUN mkdir -p /app/logs /app/data && \
    chown -R appuser:appuser /app

# Expose ports
EXPOSE 8080

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD curl -f http://localhost:8080/health || exit 1

# Switch to app user
USER appuser

# Default command
CMD ["./docker-entrypoint.sh"]