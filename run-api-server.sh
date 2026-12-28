#!/bin/bash

# Script to run the Incident API Server

echo "Starting Incident API Server..."
echo "The server will be available at http://localhost:8080"
echo "Endpoints:"
echo "  POST /incidents - Submit a new incident"
echo "  GET /incidents - Retrieve all incidents"
echo "  GET /incidents?severity=HIGH - Filter incidents by severity"
echo ""
echo "Press Ctrl+C to stop the server"
echo ""

# Compile the project first
mvn compile -q

# Run the API server
java -cp "target/classes:$(mvn dependency:build-classpath -q -Dmdep.outputFile=/dev/stdout)" \
    com.tutorialspoint.kafka.IncidentApiServer 8080