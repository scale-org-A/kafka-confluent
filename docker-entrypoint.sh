#!/bin/bash

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

print_status() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Function to wait for a service to be ready
wait_for_service() {
    local host=$1
    local port=$2
    local service_name=$3
    local max_attempts=30
    local attempt=1
    
    print_status "Waiting for $service_name to be ready at $host:$port..."
    
    while [ $attempt -le $max_attempts ]; do
        if nc -z $host $port 2>/dev/null; then
            print_success "$service_name is ready!"
            return 0
        fi
        echo -n "."
        sleep 2
        ((attempt++))
    done
    
    print_error "$service_name failed to start within timeout"
    return 1
}

# Set default values for environment variables (using Docker internal networking)
KAFKA_BOOTSTRAP_SERVERS=${KAFKA_BOOTSTRAP_SERVERS:-"kafka:29092"}
SCHEMA_REGISTRY_URL=${SCHEMA_REGISTRY_URL:-"http://schema-registry:8081"}
DATABASE_PATH=${DATABASE_PATH:-"/app/data/incidents.db"}

print_status "Starting Cyber Incident Reporter System"
print_status "Kafka Bootstrap Servers: $KAFKA_BOOTSTRAP_SERVERS"
print_status "Schema Registry URL: $SCHEMA_REGISTRY_URL"
print_status "Database Path: $DATABASE_PATH"

# Extract host and port from Kafka bootstrap servers (take first server)
KAFKA_HOST=$(echo $KAFKA_BOOTSTRAP_SERVERS | cut -d',' -f1 | cut -d':' -f1)
KAFKA_PORT=$(echo $KAFKA_BOOTSTRAP_SERVERS | cut -d',' -f1 | cut -d':' -f2)

# Extract host and port from Schema Registry URL
SCHEMA_HOST=$(echo $SCHEMA_REGISTRY_URL | sed 's|http://||' | cut -d':' -f1)
SCHEMA_PORT=$(echo $SCHEMA_REGISTRY_URL | sed 's|http://||' | cut -d':' -f2 | cut -d'/' -f1)

# Wait for Kafka to be ready
wait_for_service $KAFKA_HOST $KAFKA_PORT "Kafka"

# Wait for Schema Registry to be ready (optional)
if [ "$SCHEMA_REGISTRY_URL" != "none" ]; then
    wait_for_service $SCHEMA_HOST $SCHEMA_PORT "Schema Registry" || print_status "Schema Registry not available, continuing without it"
fi

# Create data directory if it doesn't exist
mkdir -p $(dirname $DATABASE_PATH)

# Setup database
print_status "Setting up database..."
java -cp "target/classes:target/lib/*" \
    com.tutorialspoint.kafka.DatabaseSetup

# Create Kafka topic if needed
print_status "Creating Kafka topic..."
# Use Kafka admin tools to create topic
timeout 30 bash -c 'until nc -z kafka 29092; do sleep 1; done' || print_error "Kafka not ready"

# Create topic using kafka-topics command from Kafka container
docker exec incident-kafka kafka-topics --create \
    --topic incidents-topic \
    --partitions 4 \
    --replication-factor 1 \
    --bootstrap-server localhost:9092 \
    --if-not-exists 2>/dev/null || print_status "Topic creation failed or already exists"

# Start consumer in background
print_status "Starting incident consumer..."
java -cp "target/classes:target/lib/*" \
    com.tutorialspoint.kafka.IncidentConsumer > /app/logs/consumer.log 2>&1 &

CONSUMER_PID=$!
echo $CONSUMER_PID > /app/consumer.pid

# Start API server
print_status "Starting API server on port 8080..."
exec java -cp "target/classes:target/lib/*" \
    com.tutorialspoint.kafka.IncidentApiServer 8080