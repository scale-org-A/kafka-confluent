#!/bin/bash

# Script to inspect the Cyber Incident Reporter system

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
PURPLE='\033[0;35m'
NC='\033[0m' # No Color

print_header() {
    echo -e "${PURPLE}$1${NC}"
}

print_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_header "=== Cyber Incident Reporter System Inspection ==="
echo ""

# 1. Database Inspection
print_header "1. Database Tables and Data"
echo "==========================="

if [ -f "incidents.db" ]; then
    print_info "Database file exists: incidents.db"
    
    echo ""
    print_info "Database schema:"
    sqlite3 incidents.db ".schema incidents"
    
    echo ""
    print_info "Total incidents count:"
    sqlite3 incidents.db "SELECT COUNT(*) as total_incidents FROM incidents;"
    
    echo ""
    print_info "Incidents by severity:"
    sqlite3 incidents.db "SELECT severity, COUNT(*) as count FROM incidents GROUP BY severity ORDER BY count DESC;"
    
    echo ""
    print_info "Recent incidents (last 10):"
    sqlite3 incidents.db -header -column "SELECT 
        incident_id, 
        severity, 
        SUBSTR(description, 1, 50) || '...' as description_preview,
        reporter,
        datetime(timestamp/1000, 'unixepoch') as incident_time 
    FROM incidents 
    ORDER BY timestamp DESC 
    LIMIT 10;"
    
    echo ""
    print_info "Incidents by hour (last 24 hours):"
    sqlite3 incidents.db -header -column "SELECT 
        strftime('%Y-%m-%d %H:00', timestamp/1000, 'unixepoch') as hour,
        COUNT(*) as incidents_count
    FROM incidents 
    WHERE timestamp > (strftime('%s', 'now') - 86400) * 1000
    GROUP BY hour 
    ORDER BY hour DESC;"
    
else
    echo "❌ Database file not found: incidents.db"
fi

echo ""

# 2. Kafka Topics and Partitions
print_header "2. Kafka Topics and Partitions"
echo "==============================="

if timeout 3 bash -c 'cat < /dev/null > /dev/tcp/localhost/9092' 2>/dev/null; then
    print_success "✅ Kafka is running on localhost:9092"
    
    if command -v kafka-topics.sh &> /dev/null; then
        echo ""
        print_info "Available topics:"
        kafka-topics.sh --list --bootstrap-server localhost:9092
        
        echo ""
        print_info "Incidents topic details:"
        kafka-topics.sh --describe --topic incidents-topic --bootstrap-server localhost:9092
        
        echo ""
        print_info "Consumer groups:"
        if command -v kafka-consumer-groups.sh &> /dev/null; then
            kafka-consumer-groups.sh --list --bootstrap-server localhost:9092 | grep incident || echo "No incident consumer groups found"
        fi
        
    else
        print_info "Kafka command-line tools not available"
    fi
else
    echo "❌ Kafka is not running on localhost:9092"
fi

echo ""

# 3. System Processes
print_header "3. System Processes"
echo "==================="

print_info "API Server process:"
if [ -f "api-server.pid" ]; then
    api_pid=$(cat api-server.pid)
    if kill -0 $api_pid 2>/dev/null; then
        print_success "✅ API Server running (PID: $api_pid)"
        ps -p $api_pid -o pid,ppid,cmd --no-headers
    else
        echo "❌ API Server not running (stale PID file)"
    fi
else
    echo "❌ No API Server PID file found"
fi

echo ""
print_info "Consumer process:"
if [ -f "consumer.pid" ]; then
    consumer_pid=$(cat consumer.pid)
    if kill -0 $consumer_pid 2>/dev/null; then
        print_success "✅ Consumer running (PID: $consumer_pid)"
        ps -p $consumer_pid -o pid,ppid,cmd --no-headers
    else
        echo "❌ Consumer not running (stale PID file)"
    fi
else
    echo "❌ No Consumer PID file found"
fi

echo ""

# 4. Log Analysis
print_header "4. Recent Log Activity"
echo "======================"

if [ -f "api-server.log" ]; then
    print_info "Recent API Server activity (last 5 lines):"
    tail -5 api-server.log
else
    echo "❌ No API Server log file found"
fi

echo ""

if [ -f "consumer.log" ]; then
    print_info "Recent Consumer activity (last 5 lines):"
    tail -5 consumer.log
else
    echo "❌ No Consumer log file found"
fi

echo ""

# 5. System Health Check
print_header "5. System Health Check"
echo "======================"

services=("2181:ZooKeeper" "9092:Kafka" "8081:Schema Registry" "8080:API Server")

for service in "${services[@]}"; do
    port=$(echo $service | cut -d: -f1)
    name=$(echo $service | cut -d: -f2)
    
    if timeout 3 bash -c "cat < /dev/null > /dev/tcp/localhost/$port" 2>/dev/null; then
        print_success "✅ $name running on port $port"
    else
        echo "❌ $name not running on port $port"
    fi
done

echo ""

# 6. Quick API Test
print_header "6. Quick API Test"
echo "================="

if timeout 3 bash -c 'cat < /dev/null > /dev/tcp/localhost/8080' 2>/dev/null; then
    print_info "Testing API endpoints:"
    
    # Test GET /incidents
    response=$(curl -s -w "\n%{http_code}" http://localhost:8080/incidents)
    status_code=$(echo "$response" | tail -n1)
    
    if [ "$status_code" = "200" ]; then
        incident_count=$(echo "$response" | head -n -1 | grep -o '"count":[0-9]*' | cut -d':' -f2)
        print_success "✅ GET /incidents - Status: $status_code, Incidents: $incident_count"
    else
        echo "❌ GET /incidents - Status: $status_code"
    fi
    
    # Test web interface
    web_status=$(curl -s -o /dev/null -w "%{http_code}" http://localhost:8080/)
    if [ "$web_status" = "200" ]; then
        print_success "✅ Web interface - Status: $web_status"
    else
        echo "❌ Web interface - Status: $web_status"
    fi
    
else
    echo "❌ API Server not accessible for testing"
fi

echo ""
print_header "=== Inspection Complete ==="
echo ""
echo "💡 Useful commands:"
echo "  - View database: sqlite3 incidents.db"
echo "  - Monitor API logs: tail -f api-server.log"
echo "  - Monitor consumer logs: tail -f consumer.log"
echo "  - Check system status: ./start-incident-reporter.sh status"
echo "  - Access web interface: http://localhost:8080"