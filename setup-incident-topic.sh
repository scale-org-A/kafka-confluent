#!/bin/bash

set -e

echo "🔧 Setting up Incident Topic"
echo "============================"

# Function to detect Kafka installation type and get appropriate command
get_kafka_topics_command() {
    if command -v confluent &> /dev/null; then
        echo "confluent local services kafka topics"
    elif command -v kafka-topics.sh &> /dev/null; then
        echo "kafka-topics.sh"
    elif command -v docker &> /dev/null && docker ps | grep -q kafka; then
        echo "docker exec -it \$(docker ps | grep kafka | awk '{print \$1}' | head -1) kafka-topics"
    else
        echo "none"
    fi
}

# Function to create the incidents topic
create_incidents_topic() {
    local kafka_cmd=$1
    local topic_name="incidents-topic"
    local partitions=4
    local replication_factor=1
    
    echo "🚀 Creating topic: $topic_name with $partitions partitions..."
    
    case $kafka_cmd in
        "confluent local services kafka topics")
            confluent local services kafka topics create $topic_name \
                --partitions $partitions \
                --replication-factor $replication_factor
            ;;
        "kafka-topics.sh")
            kafka-topics.sh --create \
                --topic $topic_name \
                --partitions $partitions \
                --replication-factor $replication_factor \
                --bootstrap-server localhost:9092
            ;;
        "docker exec"*)
            docker exec -it $(docker ps | grep kafka | awk '{print $1}' | head -1) \
                kafka-topics --create \
                --topic $topic_name \
                --partitions $partitions \
                --replication-factor $replication_factor \
                --bootstrap-server localhost:9092
            ;;
        *)
            echo "❌ No supported Kafka command found!"
            exit 1
            ;;
    esac
}

# Function to verify topic creation
verify_topic() {
    local kafka_cmd=$1
    local topic_name="incidents-topic"
    
    echo "🔍 Verifying topic creation..."
    
    case $kafka_cmd in
        "confluent local services kafka topics")
            confluent local services kafka topics list | grep $topic_name
            confluent local services kafka topics describe $topic_name
            ;;
        "kafka-topics.sh")
            kafka-topics.sh --list --bootstrap-server localhost:9092 | grep $topic_name
            kafka-topics.sh --describe --topic $topic_name --bootstrap-server localhost:9092
            ;;
        "docker exec"*)
            docker exec -it $(docker ps | grep kafka | awk '{print $1}' | head -1) \
                kafka-topics --list --bootstrap-server localhost:9092 | grep $topic_name
            docker exec -it $(docker ps | grep kafka | awk '{print $1}' | head -1) \
                kafka-topics --describe --topic $topic_name --bootstrap-server localhost:9092
            ;;
    esac
}

# Main execution
echo "🔍 Detecting Kafka installation..."
KAFKA_CMD=$(get_kafka_topics_command)

if [ "$KAFKA_CMD" != "none" ]; then
    echo "📋 Using command: $KAFKA_CMD"
    
    # Check if Kafka is running
    if ! nc -z localhost 9092 2>/dev/null; then
        echo "❌ Kafka is not running on localhost:9092"
        echo "💡 Please run ./setup-kafka.sh first"
        exit 1
    fi
    
    create_incidents_topic "$KAFKA_CMD"
    echo ""
    verify_topic "$KAFKA_CMD"
    
    echo ""
    echo "🎉 Incident topic setup complete!"
    echo ""
    echo "Topic Details:"
    echo "  Name: incidents-topic"
    echo "  Partitions: 4 (for severity-based routing)"
    echo "  Partition Strategy:"
    echo "    - Partition 0: CRITICAL incidents (highest priority)"
    echo "    - Partition 1: HIGH incidents"
    echo "    - Partition 2: MEDIUM incidents"
    echo "    - Partition 3: LOW incidents"
    
else
    echo "❌ No supported Kafka installation found!"
    echo "Please ensure Kafka is installed and running."
    exit 1
fi