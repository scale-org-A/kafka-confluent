#!/bin/bash

# Script to check Kafka topics, partitions, and messages

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
PURPLE='\033[0;35m'
NC='\033[0m' # No Color

print_header() {
    echo -e "${PURPLE}$1${NC}"
}

print_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

# Function to get Kafka topics command
get_kafka_command() {
    if command -v kafka-topics.sh &> /dev/null; then
        echo "kafka-topics.sh"
    elif command -v docker &> /dev/null && docker ps | grep -q kafka; then
        echo "docker"
    else
        echo "none"
    fi
}

# Function to get Kafka console consumer command
get_kafka_console_consumer() {
    if command -v kafka-console-consumer.sh &> /dev/null; then
        echo "kafka-console-consumer.sh"
    elif command -v docker &> /dev/null && docker ps | grep -q kafka; then
        echo "docker"
    else
        echo "none"
    fi
}

# Main execution
print_header "=== Kafka Status Check ==="
echo ""

# Check if Kafka is running
if ! timeout 3 bash -c 'cat < /dev/null > /dev/tcp/localhost/9092' 2>/dev/null; then
    echo "❌ Kafka is not running on localhost:9092"
    exit 1
fi

print_success "✅ Kafka is running on localhost:9092"
echo ""

KAFKA_CMD=$(get_kafka_command)

if [ "$KAFKA_CMD" != "none" ]; then
    print_header "1. List All Topics"
    echo "=================="
    
    if [ "$KAFKA_CMD" = "kafka-topics.sh" ]; then
        kafka-topics.sh --list --bootstrap-server localhost:9092
    elif [ "$KAFKA_CMD" = "docker" ]; then
        docker exec -it $(docker ps | grep kafka | awk '{print $1}' | head -1) \
            kafka-topics --list --bootstrap-server localhost:9092
    fi
    
    echo ""
    
    print_header "2. Incidents Topic Details"
    echo "=========================="
    
    if [ "$KAFKA_CMD" = "kafka-topics.sh" ]; then
        kafka-topics.sh --describe --topic incidents-topic --bootstrap-server localhost:9092
    elif [ "$KAFKA_CMD" = "docker" ]; then
        docker exec -it $(docker ps | grep kafka | awk '{print $1}' | head -1) \
            kafka-topics --describe --topic incidents-topic --bootstrap-server localhost:9092
    fi
    
    echo ""
    
    print_header "3. Consumer Group Information"
    echo "============================="
    
    if command -v kafka-consumer-groups.sh &> /dev/null; then
        print_info "Consumer groups:"
        kafka-consumer-groups.sh --list --bootstrap-server localhost:9092
        
        echo ""
        print_info "Consumer group details for incident consumers:"
        for group in $(kafka-consumer-groups.sh --list --bootstrap-server localhost:9092 | grep incident); do
            echo ""
            echo "Group: $group"
            kafka-consumer-groups.sh --describe --group $group --bootstrap-server localhost:9092
        done
    elif [ "$KAFKA_CMD" = "docker" ]; then
        print_info "Consumer groups:"
        docker exec -it $(docker ps | grep kafka | awk '{print $1}' | head -1) \
            kafka-consumer-groups --list --bootstrap-server localhost:9092
    fi
    
    echo ""
    
    print_header "4. Partition Message Counts"
    echo "==========================="
    
    print_info "Messages per partition in incidents-topic:"
    
    if command -v kafka-run-class.sh &> /dev/null; then
        kafka-run-class.sh kafka.tools.GetOffsetShell \
            --broker-list localhost:9092 \
            --topic incidents-topic \
            --time -1
    elif [ "$KAFKA_CMD" = "docker" ]; then
        docker exec -it $(docker ps | grep kafka | awk '{print $1}' | head -1) \
            kafka-run-class kafka.tools.GetOffsetShell \
            --broker-list localhost:9092 \
            --topic incidents-topic \
            --time -1
    fi
    
    echo ""
    
    print_header "5. Recent Messages Sample"
    echo "========================="
    
    print_info "Showing last 5 messages from each partition (if available):"
    
    CONSUMER_CMD=$(get_kafka_console_consumer)
    
    if [ "$CONSUMER_CMD" = "kafka-console-consumer.sh" ]; then
        for partition in 0 1 2 3; do
            echo ""
            echo "Partition $partition (last 5 messages):"
            timeout 5s kafka-console-consumer.sh \
                --bootstrap-server localhost:9092 \
                --topic incidents-topic \
                --partition $partition \
                --from-beginning \
                --max-messages 5 2>/dev/null || echo "No messages or timeout"
        done
    elif [ "$CONSUMER_CMD" = "docker" ]; then
        for partition in 0 1 2 3; do
            echo ""
            echo "Partition $partition (last 5 messages):"
            timeout 5s docker exec -i $(docker ps | grep kafka | awk '{print $1}' | head -1) \
                kafka-console-consumer \
                --bootstrap-server localhost:9092 \
                --topic incidents-topic \
                --partition $partition \
                --from-beginning \
                --max-messages 5 2>/dev/null || echo "No messages or timeout"
        done
    fi
    
else
    echo "❌ No Kafka command-line tools found"
    echo "Install kafka tools or use Docker to inspect topics"
fi

echo ""
print_header "=== Summary ==="
echo "Topic: incidents-topic"
echo "Partitions: 4 (0=CRITICAL, 1=HIGH, 2=MEDIUM, 3=LOW)"
echo "Consumer Groups: incident-consumer-critical, incident-consumer-high, incident-consumer-medium, incident-consumer-low"
echo ""
echo "Use this script to monitor Kafka status: ./check-kafka-status.sh"