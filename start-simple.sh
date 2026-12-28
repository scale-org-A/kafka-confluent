#!/bin/bash

set -e

echo "=== Starting Simple Incident Reporter ==="

# Wait for Kafka to be ready
echo "Waiting for Kafka..."
while ! nc -z simple-kafka 29092; do
  echo "Kafka not ready, waiting..."
  sleep 2
done
echo "Kafka is ready!"

# Wait for Schema Registry to be ready
echo "Waiting for Schema Registry..."
while ! nc -z simple-schema-registry 8081; do
  echo "Schema Registry not ready, waiting..."
  sleep 2
done
echo "Schema Registry is ready!"

# Initialize database
echo "Setting up database..."
java -cp "target/classes:target/lib/*" com.tutorialspoint.kafka.DatabaseSetup

# Create Kafka topic
echo "Creating Kafka topic..."
timeout 30 bash -c 'until nc -z simple-kafka 29092; do sleep 1; done'

# Try to create topic using kafka container
docker exec simple-kafka kafka-topics --create \
  --topic incidents-topic \
  --partitions 4 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092 \
  --if-not-exists 2>/dev/null || echo "Topic creation skipped"

# Start consumer in background
echo "Starting consumer..."
java -cp "target/classes:target/lib/*" com.tutorialspoint.kafka.IncidentConsumer > /app/logs/consumer.log 2>&1 &

# Start API server
echo "Starting API server..."
exec java -cp "target/classes:target/lib/*" com.tutorialspoint.kafka.SimpleApiServer 8080