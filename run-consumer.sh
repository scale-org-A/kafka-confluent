#!/bin/bash

set -e  # Exit on any error

echo "🚀 Starting Kafka Protobuf Consumer..."

# Function to check if a service is running
check_service() {
    local service_name=$1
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
    
    echo " $service_name did not become ready on port $port after $max_attempts attempts"
    return 1
}

echo "🔍 Checking required services..."

# Check and start ZooKeeper
if ! check_service confluent-zookeeper; then
    start_service confluent-zookeeper
fi
wait_for_service 2181 "ZooKeeper"

# Check and start Kafka
if ! check_service confluent-kafka; then
    start_service confluent-kafka
fi
wait_for_service 9092 "Kafka"

# Check and start Schema Registry
if ! check_service confluent-schema-registry; then
    start_service confluent-schema-registry
fi
wait_for_service 8081 "Schema Registry"

echo "🏗️  Building the project..."
mvn clean install -q

echo "📦 Copying dependencies..."
mvn dependency:copy-dependencies -DoutputDirectory=target/lib -q

echo "📺 Running the consumer..."
java -cp "target/kafka-protobuf-example-1.0-SNAPSHOT.jar:target/lib/*" com.tutorialspoint.kafka.KafkaProtobufConsumer
