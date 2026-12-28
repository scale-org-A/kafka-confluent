#!/bin/bash

echo "🧪 Testing Protocol Buffer serialization (without Kafka)..."

# Build the project first
mvn clean install -q

# Copy dependencies to target/lib
mvn dependency:copy-dependencies -DoutputDirectory=target/lib -q

# Run the protobuf test
java -cp "target/kafka-protobuf-example-1.0-SNAPSHOT.jar:target/lib/*" com.tutorialspoint.kafka.ProtobufTest