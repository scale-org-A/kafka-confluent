#!/bin/bash

# Simple script to start all services properly

set -e

echo "=== Starting Incident Reporter Services ==="

# Step 1: Ensure Kafka topic exists
echo "Creating Kafka topic..."
sudo docker exec incident-kafka kafka-topics --create \
  --topic incidents-topic \
  --partitions 4 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092 \
  --if-not-exists || echo "Topic creation failed"

# Step 2: Verify topic exists
echo "Verifying topic..."
sudo docker exec incident-kafka kafka-topics --list --bootstrap-server localhost:9092 | grep incidents-topic || echo "Topic not found!"

# Step 3: Initialize database
echo "Initializing database..."
sudo docker exec incident-reporter-app java -cp "target/classes:target/lib/*" \
  com.tutorialspoint.kafka.DatabaseSetup || echo "Database setup failed"

# Step 4: Check database
echo "Checking database..."
sudo docker exec incident-reporter-app ls -la /app/data/incidents.db

# Step 5: Start consumer
echo "Starting consumer..."
sudo docker exec -d incident-reporter-app java -cp "target/classes:target/lib/*" \
  com.tutorialspoint.kafka.IncidentConsumer || echo "Consumer start failed"

# Step 6: Wait and test
echo "Waiting 5 seconds..."
sleep 5

# Step 7: Test health
echo "Testing health endpoint..."
curl -m 5 http://localhost:8080/health || echo "Health check failed"

# Step 8: Test API
echo "Testing API..."
curl -m 10 -X POST -H "Content-Type: application/json" \
  -d '{"description": "Startup test incident", "severity": "HIGH", "reporter": "startup-test@example.com"}' \
  http://localhost:8080/incidents || echo "API test failed"

echo "Checking API response..."
curl -s http://localhost:8080/incidents | jq '.count' || echo "API query failed"

echo "=== Startup Complete ==="