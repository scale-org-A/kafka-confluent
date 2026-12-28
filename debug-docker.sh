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

print_header() {
    echo -e "${YELLOW}=== $1 ===${NC}"
}

print_header "Docker Container Status"
docker-compose ps

print_header "Container Logs - Last 20 lines each"

print_status "ZooKeeper logs:"
docker-compose logs --tail=20 zookeeper

print_status "Kafka logs:"
docker-compose logs --tail=20 kafka

print_status "Schema Registry logs:"
docker-compose logs --tail=20 schema-registry

print_status "Application logs:"
docker-compose logs --tail=20 incident-reporter

print_header "Network Connectivity Tests"

print_status "Testing ZooKeeper connectivity..."
docker-compose exec incident-reporter nc -z zookeeper 2181 && print_success "ZooKeeper OK" || print_error "ZooKeeper FAILED"

print_status "Testing Kafka connectivity..."
docker-compose exec incident-reporter nc -z kafka 29092 && print_success "Kafka OK" || print_error "Kafka FAILED"

print_status "Testing Schema Registry connectivity..."
docker-compose exec incident-reporter nc -z schema-registry 8081 && print_success "Schema Registry OK" || print_error "Schema Registry FAILED"

print_header "API Tests"

print_status "Testing health endpoint..."
curl -s http://localhost:8080/health | jq . || print_error "Health endpoint failed"

print_status "Testing web interface..."
curl -s -o /dev/null -w "%{http_code}" http://localhost:8080/ && print_success "Web interface OK" || print_error "Web interface FAILED"

print_header "Kafka Topic Information"
docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list

print_status "Incidents topic details:"
docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic incidents-topic || print_error "Topic not found"

print_header "Test Form Submission"
print_status "Submitting test incident..."
curl -X POST -H "Content-Type: application/json" \
  -d '{"description": "Test incident from debug script", "severity": "HIGH", "reporter": "debug@test.com"}' \
  http://localhost:8080/incidents

print_status "Checking if incident was saved..."
sleep 2
curl -s http://localhost:8080/incidents | jq .

print_header "Database Check"
print_status "Checking database contents..."
docker-compose exec incident-reporter sqlite3 /app/data/incidents.db "SELECT COUNT(*) as total_incidents FROM incidents;" || print_error "Database query failed"

print_header "Debug Complete"
print_status "If the form submission still gets stuck, check the application logs above for errors."