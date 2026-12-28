#!/bin/bash

# Debug script for form submission issues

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

print_header "Debugging Form Submission Issues"

# Check container status
print_status "Checking container status..."
sudo docker-compose ps

echo ""

# Check application health
print_status "Testing application health..."
if curl -s -f http://localhost:8080/health > /dev/null; then
    print_success "Application is responding"
    curl -s http://localhost:8080/health | jq .
else
    print_error "Application health check failed"
fi

echo ""

# Check network connectivity from app container
print_status "Testing network connectivity from app container..."
if sudo docker-compose exec incident-reporter nc -z kafka 29092; then
    print_success "Kafka connectivity OK"
else
    print_error "Cannot connect to Kafka from app container"
fi

if sudo docker-compose exec incident-reporter nc -z schema-registry 8081; then
    print_success "Schema Registry connectivity OK"
else
    print_error "Cannot connect to Schema Registry from app container"
fi

echo ""

# Check database
print_status "Checking database..."
DB_COUNT=$(sudo docker-compose exec incident-reporter sqlite3 /app/data/incidents.db "SELECT COUNT(*) FROM incidents;" 2>/dev/null || echo "ERROR")
if [ "$DB_COUNT" != "ERROR" ]; then
    print_success "Database accessible. Current incident count: $DB_COUNT"
else
    print_error "Database access failed"
fi

echo ""

# Check Kafka topics
print_status "Checking Kafka topics..."
sudo docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null || print_error "Failed to list Kafka topics"

echo ""

# Check consumer groups
print_status "Checking consumer groups..."
sudo docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list 2>/dev/null || print_error "Failed to list consumer groups"

echo ""

# Test form submission with detailed output
print_status "Testing form submission with detailed logging..."
echo "Submitting test incident..."

RESPONSE=$(curl -s -w "\nHTTP_CODE:%{http_code}\nTIME_TOTAL:%{time_total}\n" \
  -X POST -H "Content-Type: application/json" \
  -d '{"description": "Debug test incident - checking submission flow", "severity": "HIGH", "reporter": "debug@test.com"}' \
  http://localhost:8080/incidents)

echo "Response:"
echo "$RESPONSE"

echo ""

# Check if incident was added to database
print_status "Checking if incident was saved to database..."
sleep 2
NEW_DB_COUNT=$(sudo docker-compose exec incident-reporter sqlite3 /app/data/incidents.db "SELECT COUNT(*) FROM incidents;" 2>/dev/null || echo "ERROR")
if [ "$NEW_DB_COUNT" != "ERROR" ] && [ "$NEW_DB_COUNT" -gt "$DB_COUNT" ]; then
    print_success "Incident was saved! New count: $NEW_DB_COUNT"
else
    print_error "Incident was not saved. Count unchanged: $NEW_DB_COUNT"
fi

echo ""

# Check recent application logs
print_status "Recent application logs (last 20 lines)..."
sudo docker-compose logs --tail=20 incident-reporter

echo ""

# Check recent Kafka logs
print_status "Recent Kafka logs (last 10 lines)..."
sudo docker-compose logs --tail=10 kafka

print_header "Debug Complete"
print_status "If submission is still failing, check the logs above for specific error messages."