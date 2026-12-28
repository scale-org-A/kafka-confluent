#!/bin/bash

set -e

echo "🔧 Kafka Setup and Service Manager"
echo "=================================="

# Function to detect Kafka installation type
detect_kafka_installation() {
    if command -v confluent &> /dev/null; then
        echo "confluent-platform"
    elif systemctl list-unit-files | grep -q confluent-zookeeper; then
        echo "confluent-systemd"
    elif systemctl list-unit-files | grep -q "^kafka.service" && systemctl list-unit-files | grep -q "^zookeeper.service"; then
        echo "arch-kafka"
    elif command -v kafka-server-start.sh &> /dev/null; then
        echo "apache-kafka"
    elif command -v docker &> /dev/null && docker ps &> /dev/null; then
        echo "docker"
    else
        echo "none"
    fi
}

# Function to start services based on installation type
start_kafka_services() {
    local installation_type=$1
    
    case $installation_type in
        "confluent-platform")
            echo "🚀 Starting Confluent Platform services..."
            confluent local services start
            ;;
        "confluent-systemd")
            echo "🚀 Starting Confluent services via systemd..."
            sudo systemctl start confluent-zookeeper
            sleep 5
            sudo systemctl start confluent-kafka
            sleep 5
            sudo systemctl start confluent-schema-registry
            ;;
        "arch-kafka")
            echo "🚀 Starting Arch Linux Kafka services..."
            sudo systemctl start zookeeper
            sleep 5
            sudo systemctl start kafka
            sleep 5
            echo "⚠️  Note: Schema Registry not available with Arch Kafka package"
            echo "💡 Consider using Docker for full Confluent Platform features"
            ;;
        "apache-kafka")
            echo "🚀 Starting Apache Kafka services..."
            # Start ZooKeeper
            if ! pgrep -f "org.apache.zookeeper.server.quorum.QuorumPeerMain" > /dev/null; then
                echo "Starting ZooKeeper..."
                zookeeper-server-start.sh -daemon $KAFKA_HOME/config/zookeeper.properties
                sleep 5
            fi
            
            # Start Kafka
            if ! pgrep -f "kafka.Kafka" > /dev/null; then
                echo "Starting Kafka..."
                kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties
                sleep 5
            fi
            
            echo "⚠️  Note: Schema Registry needs to be installed separately for Apache Kafka"
            ;;
        "docker")
            echo "🚀 Starting Kafka services with Docker..."
            cat > docker-compose.yml << EOF
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.0.1
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.0.1
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

  schema-registry:
    image: confluentinc/cp-schema-registry:7.0.1
    depends_on:
      - kafka
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka:9092
EOF
            docker-compose up -d
            ;;
        *)
            echo "❌ No supported Kafka installation found!"
            echo ""
            echo "Please install one of the following:"
            echo "1. Confluent Platform: https://docs.confluent.io/platform/current/installation/installing_cp/index.html"
            echo "2. Apache Kafka: https://kafka.apache.org/downloads"
            echo "3. Docker: https://docs.docker.com/get-docker/"
            echo ""
            echo "For quick setup with Docker, run:"
            echo "  curl -sSL https://raw.githubusercontent.com/confluentinc/cp-all-in-one/7.0.1-post/cp-all-in-one/docker-compose.yml -o docker-compose.yml"
            echo "  docker-compose up -d"
            exit 1
            ;;
    esac
}

# Function to check service health
check_service_health() {
    echo "🔍 Checking service health..."
    
    # Check ZooKeeper
    if nc -z localhost 2181 2>/dev/null; then
        echo "✅ ZooKeeper is running on port 2181"
    else
        echo "❌ ZooKeeper is not accessible on port 2181"
        return 1
    fi
    
    # Check Kafka
    if nc -z localhost 9092 2>/dev/null; then
        echo "✅ Kafka is running on port 9092"
    else
        echo "❌ Kafka is not accessible on port 9092"
        return 1
    fi
    
    # Check Schema Registry
    if nc -z localhost 8081 2>/dev/null; then
        echo "✅ Schema Registry is running on port 8081"
    else
        echo "❌ Schema Registry is not accessible on port 8081"
        return 1
    fi
    
    return 0
}

# Function to wait for services
wait_for_services() {
    echo "⏳ Waiting for services to be ready..."
    local max_attempts=60
    local attempt=1
    
    while [ $attempt -le $max_attempts ]; do
        if check_service_health; then
            echo "🎉 All services are ready!"
            return 0
        fi
        echo "⏳ Attempt $attempt/$max_attempts - waiting 5 seconds..."
        sleep 5
        ((attempt++))
    done
    
    echo "❌ Services did not become ready within the timeout period"
    return 1
}

# Main execution
echo "🔍 Detecting Kafka installation..."
INSTALLATION_TYPE=$(detect_kafka_installation)
echo "📋 Detected installation type: $INSTALLATION_TYPE"

if [ "$INSTALLATION_TYPE" != "none" ]; then
    start_kafka_services $INSTALLATION_TYPE
    wait_for_services
else
    echo "❌ No Kafka installation detected. Please install Kafka first."
    exit 1
fi

echo ""
echo "🎉 Kafka services are ready!"
echo "You can now run:"
echo "  ./run-producer.sh"
echo "  ./run-consumer.sh"