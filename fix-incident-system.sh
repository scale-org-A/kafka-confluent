#!/bin/bash

# Fix script for incident system with correct container names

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

print_header() {
    echo -e "${YELLOW}=== $1 ===${NC}"
}

print_header "Fixing Incident System"

# Step 1: Create Kafka Topic
print_status "Creating Kafka topic..."
if sudo docker exec incident-kafka kafka-topics --create \
  --topic incidents-topic \
  --partitions 4 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092 \
  --if-not-exists 2>/dev/null; then
    print_success "Kafka topic created or already exists"
else
    print_error "Failed to create Kafka topic"
fi

# Verify topic exists
print_status "Verifying Kafka topic..."
sudo docker exec incident-kafka kafka-topics --list --bootstrap-server localhost:9092 | grep incidents-topic && print_success "Topic verified" || print_error "Topic not found"

echo ""

# Step 2: Initialize Database
print_status "Initializing database..."
if sudo docker exec incident-reporter-app java -cp "target/classes:target/lib/*" \
  com.tutorialspoint.kafka.DatabaseSetup 2>/dev/null; then
    print_success "Database initialized"
else
    print_error "Failed to initialize database"
fi

# Verify database table
print_status "Verifying database table..."
if sudo docker exec incident-reporter-app sqlite3 /app/data/incidents.db ".tables" 2>/dev/null | grep -q incidents; then
    print_success "Database table exists"
else
    print_error "Database table not found"
fi

echo ""

# Step 3: Start Consumer
print_status "Starting consumer..."
# Kill any existing consumer processes
sudo docker exec incident-reporter-app pkill -f IncidentConsumer || true
sleep 2

# Start new consumer
sudo docker exec -d incident-reporter-app bash -c "java -cp 'target/classes:target/lib/*' com.tutorialspoint.kafka.IncidentConsumer > /app/logs/consumer.log 2>&1"
print_success "Consumer started"

echo ""

# Step 4: Test the system
print_status "Testing system with a sample incident..."
RESPONSE=$(curl -s -X POST -H "Content-Type: application/json" \
  -d '{"description": "System test incident after fixes", "severity": "CRITICAL", "reporter": "system-test@example.com"}' \
  http://localhost:8080/incidents)

echo "API Response: $RESPONSE"

# Wait for processing
print_status "Waiting 10 seconds for processing..."
sleep 10

# Check database
DB_COUNT=$(sudo docker exec incident-reporter-app sqlite3 /app/data/incidents.db "SELECT COUNT(*) FROM incidents;" 2>/dev/null || echo "0")
print_status "Database incident count: $DB_COUNT"

# Check API
API_COUNT=$(curl -s http://localhost:8080/incidents | jq -r '.count // 0')
print_status "API incident count: $API_COUNT"

echo ""

if [ "$DB_COUNT" -gt "0" ] && [ "$API_COUNT" -gt "0" ]; then
    print_success "System is working! Database and API are in sync."
else
    print_error "System still has issues. Check logs:"
    echo "Database logs: sudo docker exec incident-reporter-app cat /app/logs/consumer.log"
    echo "Application logs: sudo docker logs incident-reporter-app"
fi

print_header "Fix Complete"