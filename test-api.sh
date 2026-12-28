#!/bin/bash

# Test script for the Cyber Incident Reporter API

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

API_BASE="http://localhost:8080"

print_header "API Testing Suite"

# Test 1: Health Check
print_status "Testing health endpoint..."
if curl -s -f "$API_BASE/health" > /dev/null; then
    print_success "Health endpoint is responding"
    curl -s "$API_BASE/health" | jq .
else
    print_error "Health endpoint failed"
    exit 1
fi

echo ""

# Test 2: Web Interface
print_status "Testing web interface..."
HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" "$API_BASE/")
if [ "$HTTP_CODE" = "200" ]; then
    print_success "Web interface is accessible (HTTP $HTTP_CODE)"
else
    print_error "Web interface failed (HTTP $HTTP_CODE)"
fi

echo ""

# Test 3: Submit Test Incident
print_status "Submitting test incident..."
RESPONSE=$(curl -s -X POST -H "Content-Type: application/json" \
  -d '{
    "description": "Test security incident - unauthorized access attempt detected",
    "severity": "HIGH",
    "reporter": "test@company.com"
  }' \
  "$API_BASE/incidents")

echo "Response: $RESPONSE"

if echo "$RESPONSE" | jq -e '.status == "success"' > /dev/null 2>&1; then
    INCIDENT_ID=$(echo "$RESPONSE" | jq -r '.incidentId')
    print_success "Incident submitted successfully: $INCIDENT_ID"
else
    print_error "Failed to submit incident"
    echo "Response: $RESPONSE"
fi

echo ""

# Test 4: Retrieve Incidents
print_status "Retrieving all incidents..."
INCIDENTS=$(curl -s "$API_BASE/incidents")
echo "Incidents: $INCIDENTS"

INCIDENT_COUNT=$(echo "$INCIDENTS" | jq -r '.count // 0')
print_status "Found $INCIDENT_COUNT incidents"

echo ""

# Test 5: Filter by Severity
print_status "Testing severity filter (HIGH)..."
HIGH_INCIDENTS=$(curl -s "$API_BASE/incidents?severity=HIGH")
HIGH_COUNT=$(echo "$HIGH_INCIDENTS" | jq -r '.count // 0')
print_status "Found $HIGH_COUNT HIGH severity incidents"

echo ""

# Test 6: Submit Multiple Incidents with Different Severities
print_status "Submitting incidents with different severities..."

SEVERITIES=("CRITICAL" "HIGH" "MEDIUM" "LOW")
for severity in "${SEVERITIES[@]}"; do
    print_status "Submitting $severity incident..."
    curl -s -X POST -H "Content-Type: application/json" \
      -d "{
        \"description\": \"Test $severity incident - automated test\",
        \"severity\": \"$severity\",
        \"reporter\": \"automated-test@company.com\"
      }" \
      "$API_BASE/incidents" | jq -r '.incidentId // "FAILED"'
done

echo ""

# Test 7: Final Count
print_status "Final incident count..."
FINAL_INCIDENTS=$(curl -s "$API_BASE/incidents")
FINAL_COUNT=$(echo "$FINAL_INCIDENTS" | jq -r '.count // 0')
print_success "Total incidents in system: $FINAL_COUNT"

print_header "API Testing Complete"