#!/bin/bash

# Comprehensive test script for the incident system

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

print_header "Testing Complete Incident Flow"

# Step 1: Check initial database state
print_status "Checking initial database state..."
INITIAL_COUNT=$(sudo docker-compose exec incident-reporter sqlite3 /app/data/incidents.db "SELECT COUNT(*) FROM incidents;" 2>/dev/null || echo "0")
print_status "Initial incident count: $INITIAL_COUNT"

echo ""

# Step 2: Submit a test incident
print_status "Submitting test incident..."
RESPONSE=$(curl -s -X POST -H "Content-Type: application/json" \
  -d '{"description": "System test incident - checking complete flow", "severity": "HIGH", "reporter": "system-test@example.com"}' \
  http://localhost:8080/incidents)

echo "API Response: $RESPONSE"

# Extract incident ID from response
INCIDENT_ID=$(echo "$RESPONSE" | jq -r '.incidentId // "UNKNOWN"')
print_status "Submitted incident ID: $INCIDENT_ID"

echo ""

# Step 3: Wait and check if it appears in database
print_status "Waiting 10 seconds for consumer to process..."
sleep 10

NEW_COUNT=$(sudo docker-compose exec incident-reporter sqlite3 /app/data/incidents.db "SELECT COUNT(*) FROM incidents;" 2>/dev/null || echo "0")
print_status "New incident count: $NEW_COUNT"

if [ "$NEW_COUNT" -gt "$INITIAL_COUNT" ]; then
    print_success "Incident was saved to database!"
else
    print_error "Incident was NOT saved to database!"
fi

echo ""

# Step 4: Check if incident appears in API
print_status "Checking if incident appears in API response..."
API_RESPONSE=$(curl -s http://localhost:8080/incidents)
API_COUNT=$(echo "$API_RESPONSE" | jq -r '.count // 0')
print_status "API reports $API_COUNT incidents"

if echo "$API_RESPONSE" | jq -e ".incidents[] | select(.incidentId == \"$INCIDENT_ID\")" > /dev/null 2>&1; then
    print_success "Incident found in API response!"
else
    print_error "Incident NOT found in API response!"
fi

echo ""

# Step 5: Check database contents directly
print_status "Recent incidents in database:"
sudo docker-compose exec incident-reporter sqlite3 /app/data/incidents.db \
  "SELECT incident_id, severity, substr(description, 1, 50) as description, reporter FROM incidents ORDER BY timestamp DESC LIMIT 3;" \
  2>/dev/null || print_error "Failed to query database"

echo ""

# Step 6: Check Kafka consumer status
print_status "Checking Kafka consumer groups..."
sudo docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list 2>/dev/null || print_error "Failed to list consumer groups"

echo ""

# Step 7: Check for any errors in logs
print_status "Checking for errors in application logs..."
ERROR_COUNT=$(sudo docker-compose logs incident-reporter 2>/dev/null | grep -i error | wc -l)
if [ "$ERROR_COUNT" -gt 0 ]; then
    print_error "Found $ERROR_COUNT error messages in logs:"
    sudo docker-compose logs incident-reporter | grep -i error | tail -5
else
    print_success "No errors found in application logs"
fi

echo ""

# Step 8: Test Kafka connectivity
print_status "Testing Kafka connectivity from app container..."
if sudo docker-compose exec incident-reporter nc -z kafka 29092 2>/dev/null; then
    print_success "Kafka connectivity OK"
else
    print_error "Cannot connect to Kafka from app container"
fi

print_header "Test Complete"

if [ "$NEW_COUNT" -gt "$INITIAL_COUNT" ] && [ "$API_COUNT" -gt "$INITIAL_COUNT" ]; then
    print_success "System is working correctly!"
else
    print_error "System has issues - check the details above"
    
    print_status "Troubleshooting suggestions:"
    echo "1. Check consumer logs: sudo docker-compose logs incident-reporter | grep -i consumer"
    echo "2. Check Kafka logs: sudo docker-compose logs kafka"
    echo "3. Restart consumer: sudo docker-compose restart incident-reporter"
    echo "4. Check database permissions: sudo docker-compose exec incident-reporter ls -la /app/data/"
fi