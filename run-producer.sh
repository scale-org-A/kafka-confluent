#!/bin/bash

set -e  # Exit on any error

echo "🚀 Starting Kafka Protobuf Producer..."

# Function to detect service names based on system
detect_service_names() {
    if systemctl list-unit-files | grep -q confluent-zookeeper; then
        ZOOKEEPER_SERVICE="confluent-zookeeper"
        KAFKA_SERVICE="confluent-kafka"
        SCHEMA_REGISTRY_SERVICE="confluent-schema-registry"
    elif systemctl list-unit-files | grep -q "^kafka.service" && systemctl list-unit-files | grep -q "^zookeeper.service"; then
        ZOOKEEPER_SERVICE="zookeeper"
        KAFKA_SERVICE="kafka"
        SCHEMA_REGISTRY_SERVICE=""  # Not available in Arch package
    else
        echo "❌ No supported Kafka services found. Please use ./setup-kafka.sh first."
        exit 1
    fi
}

# Function to check if a service is running
check_service() {
    local service_name=$1
    if [ -z "$service_name" ]; then
        return 1  # Service not available
    fi
    if systemctl is-active --quiet $service_name; then
        echo "✅ $service_name is already running"
        return 0
    else
        echo "⚠️  $service_name is not running"
        return 1
    fi
}

# Function to start a service
start_service() {
    local service_name=$1
    echo "🔄 Starting $service_name..."
    sudo systemctl start $service_name
    
    # Wait for service to be active
    local max_attempts=30
    local attempt=1
    while [ $attempt -le $max_attempts ]; do
        if systemctl is-active --quiet $service_name; then
            echo "✅ $service_name started successfully"
            return 0
        fi
        echo "⏳ Waiting for $service_name to start (attempt $attempt/$max_attempts)..."
        sleep 2
        ((attempt++))
    done
    
    echo "❌ Failed to start $service_name after $max_attempts attempts"
    return 1
}

# Function to check if a port is open
check_port() {
    local port=$1
    local service_name=$2
    if nc -z localhost $port 2>/dev/null; then
        echo "✅ $service_name is listening on port $port"
        return 0
    else
        echo "⚠️  Port $port is not open ($service_name not ready)"
        return 1
    fi
}

# Function to wait for a service to be ready on a specific port
wait_for_service() {
    local port=$1
    local service_name=$2
    local max_attempts=30
    local attempt=1
    
    echo "⏳ Waiting for $service_name to be ready on port $port..."
    while [ $attempt -le $max_attempts ]; do
        if check_port $port "$service_name"; then
            return 0
        fi
        sleep 2
        ((attempt++))
    done
    
    echo "❌ $service_name did not become ready on port $port after $max_attempts attempts"
    return 1
}

echo "🔍 Detecting service names..."
detect_service_names

echo "🔍 Checking required services..."

# Check and start ZooKeeper
if ! check_service $ZOOKEEPER_SERVICE; then
    start_service $ZOOKEEPER_SERVICE
fi
wait_for_service 2181 "ZooKeeper"

# Check and start Kafka
if ! check_service $KAFKA_SERVICE; then
    start_service $KAFKA_SERVICE
fi
wait_for_service 9092 "Kafka"

# Check and start Schema Registry (if available)
if [ -n "$SCHEMA_REGISTRY_SERVICE" ]; then
    if ! check_service $SCHEMA_REGISTRY_SERVICE; then
        start_service $SCHEMA_REGISTRY_SERVICE
    fi
    wait_for_service 8081 "Schema Registry"
else
    echo "⚠️  Schema Registry not available with this Kafka installation"
    echo "💡 Consider using Docker setup for full Confluent Platform features"
    echo "🔄 Continuing without Schema Registry (may cause issues)..."
fi

echo "🏗️  Building the project..."
mvn clean install -q

echo "📦 Copying dependencies..."
mvn dependency:copy-dependencies -DoutputDirectory=target/lib -q

echo "🎬 Running the producer..."
java -cp "target/kafka-protobuf-example-1.0-SNAPSHOT.jar:target/lib/*" com.tutorialspoint.kafka.KafkaProtobufProducer