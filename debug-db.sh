#!/bin/bash

echo "=== Database Debug Script ==="

# Check environment variables
echo "Environment variables:"
sudo docker exec incident-reporter-app env | grep -E "(DATABASE|JDBC)"

# Check database files
echo -e "\nDatabase files in container:"
sudo docker exec incident-reporter-app find /app -name "*.db" -type f -exec ls -la {} \;

# Check database path from Java
echo -e "\nTesting database connection from Java:"
sudo docker exec incident-reporter-app java -cp "target/classes:target/lib/*" \
  com.tutorialspoint.kafka.DatabaseSetup 2>&1

# Check database contents
echo -e "\nDatabase contents:"
sudo docker exec incident-reporter-app sqlite3 /app/data/incidents.db "SELECT COUNT(*) FROM incidents;" 2>/dev/null || echo "Cannot query database"

# Check table structure
echo -e "\nTable structure:"
sudo docker exec incident-reporter-app sqlite3 /app/data/incidents.db ".schema incidents" 2>/dev/null || echo "Cannot get schema"

# Test API database connection
echo -e "\nTesting API database connection:"
curl -s http://localhost:8080/health | jq '.database' || echo "Cannot check API health"

# Submit test incident and check logs
echo -e "\nSubmitting test incident:"
curl -X POST -H "Content-Type: application/json" \
  -d '{"description": "Database debug test", "severity": "CRITICAL", "reporter": "debug@test.com"}' \
  http://localhost:8080/incidents

echo -e "\nRecent application logs:"
sudo docker logs incident-reporter-app --tail=5

echo -e "\nFinal database check:"
sudo docker exec incident-reporter-app sqlite3 /app/data/incidents.db "SELECT incident_id, description FROM incidents ORDER BY timestamp DESC LIMIT 3;" 2>/dev/null || echo "Cannot query final state"

echo "=== Debug Complete ==="