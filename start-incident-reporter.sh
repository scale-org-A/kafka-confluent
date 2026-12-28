#!/bin/bash

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
PURPLE='\033[0;35m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

print_header() {

    echo -e "${PURPLE}$1${NC}"
}

# Function to check if a port is in use
check_port() {
    local port=$1
    if timeout 3 bash -c "cat < /dev/null > /dev/tcp/localhost/$port" 2>/dev/null; then
        return 0  # Port is in use
    else
        return 1  # Port is free
    fi
}

# Function to wait for a service to be ready
wait_for_service() {
    local port=$1
    local service_name=$2
    local max_attempts=30
    local attempt=1
    
    print_status "Waiting for $service_name to be ready on port $port..."
    
    while [ $attempt -le $max_attempts ]; do
        if check_port $port; then
            print_success "$service_name is ready!"
            return 0
        fi
        echo -n "."
        sleep 2
        ((attempt++))
    done
    
    print_error "$service_name failed to start within timeout"
    return 1
}

# Function to detect Kafka installation
detect_kafka_installation() {
    # Check for systemd services first (more reliable on Arch)
    if systemctl list-unit-files 2>/dev/null | grep -q "confluent-zookeeper.service"; then
        echo "confluent-systemd"
    elif systemctl list-unit-files 2>/dev/null | grep -q "^kafka.service" && systemctl list-unit-files 2>/dev/null | grep -q "^zookeeper.service"; then
        echo "arch-kafka"
    elif command -v kafka-server-start.sh &> /dev/null; then
        echo "apache-kafka"
    elif command -v confluent &> /dev/null && [ -n "$CONFLUENT_HOME" ]; then
        echo "confluent-platform"
    elif command -v docker &> /dev/null && docker ps &> /dev/null; then
        echo "docker"
    else
        echo "none"
    fi
}

# Function to start Kafka with Docker
start_kafka_docker() {
    print_status "Starting Kafka services with Docker..."
    
    # Create docker-compose.yml if it doesn't exist
    if [ ! -f docker-compose.yml ]; then
        print_status "Creating docker-compose.yml..."
        cat > docker-compose.yml << 'EOF'
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    container_name: incident-zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"
    networks:
      - incident-network

  kafka:
    image: confluentinc/cp-kafka:7.4.0
    container_name: incident-kafka
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'true'
    networks:
      - incident-network

  schema-registry:
    image: confluentinc/cp-schema-registry:7.4.0
    container_name: incident-schema-registry
    depends_on:
      - kafka
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka:9092
      SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8081
    networks:
      - incident-network

networks:
  incident-network:
    driver: bridge
EOF
    fi
    
    # Start services
    docker-compose up -d
    
    # Wait for services
    wait_for_service 2181 "ZooKeeper"
    wait_for_service 9092 "Kafka"
    wait_for_service 8081 "Schema Registry"
}

# Function to start Kafka based on installation type
start_kafka_services() {
    local installation_type=$1
    
    case $installation_type in
        "confluent-platform")
            print_status "Starting Confluent Platform services..."
            confluent local services start
            ;;
        "confluent-systemd")
            print_status "Starting Confluent services via systemd..."
            
            # Check if ZooKeeper is already running
            if ! timeout 3 bash -c 'cat < /dev/null > /dev/tcp/localhost/2181' 2>/dev/null; then
                print_status "Starting ZooKeeper..."
                sudo systemctl start confluent-zookeeper
                wait_for_service 2181 "ZooKeeper"
            else
                print_success "ZooKeeper already running"
            fi
            
            # Check if Kafka is already running
            if ! timeout 3 bash -c 'cat < /dev/null > /dev/tcp/localhost/9092' 2>/dev/null; then
                print_status "Starting Kafka..."
                # Try regular kafka service first, then confluent-server
                if systemctl list-unit-files | grep -q "^kafka.service"; then
                    sudo systemctl start kafka
                else
                    sudo systemctl start confluent-server
                fi
                wait_for_service 9092 "Kafka"
            else
                print_success "Kafka already running"
            fi
            
            # Start Schema Registry (optional)
            if ! timeout 3 bash -c 'cat < /dev/null > /dev/tcp/localhost/8081' 2>/dev/null; then
                print_status "Starting Schema Registry..."
                sudo systemctl start confluent-schema-registry || print_warning "Schema Registry failed to start (optional)"
            else
                print_success "Schema Registry already running"
            fi
            ;;
        "arch-kafka")
            print_status "Starting Arch Linux Kafka services..."
            sudo systemctl start zookeeper
            wait_for_service 2181 "ZooKeeper"
            sudo systemctl start kafka
            wait_for_service 9092 "Kafka"
            print_warning "Schema Registry not available with Arch Kafka package"
            ;;
        "apache-kafka")
            print_status "Starting Apache Kafka services..."
            # Start ZooKeeper
            if ! pgrep -f "org.apache.zookeeper.server.quorum.QuorumPeerMain" > /dev/null; then
                print_status "Starting ZooKeeper..."
                zookeeper-server-start.sh -daemon $KAFKA_HOME/config/zookeeper.properties
                wait_for_service 2181 "ZooKeeper"
            fi
            
            # Start Kafka
            if ! pgrep -f "kafka.Kafka" > /dev/null; then
                print_status "Starting Kafka..."
                kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties
                wait_for_service 9092 "Kafka"
            fi
            ;;
        "docker")
            start_kafka_docker
            ;;
        *)
            print_error "No supported Kafka installation found!"
            echo ""
            echo "Please install one of the following:"
            echo "1. Docker (recommended for quick setup)"
            echo "2. Confluent Platform"
            echo "3. Apache Kafka"
            echo ""
            echo "For Docker installation:"
            echo "  - Ubuntu/Debian: sudo apt-get install docker.io docker-compose"
            echo "  - CentOS/RHEL: sudo yum install docker docker-compose"
            echo "  - macOS: brew install docker docker-compose"
            exit 1
            ;;
    esac
}

# Function to create the incidents topic
create_incidents_topic() {
    print_status "Creating incidents topic..."
    
    local topic_name="incidents-topic"
    local partitions=4
    local replication_factor=1
    
    # Try different Kafka commands based on installation
    if command -v kafka-topics.sh &> /dev/null; then
        kafka-topics.sh --create \
            --topic $topic_name \
            --partitions $partitions \
            --replication-factor $replication_factor \
            --bootstrap-server localhost:9092 \
            --if-not-exists
    elif command -v docker &> /dev/null && docker ps | grep -q kafka; then
        docker exec incident-kafka kafka-topics \
            --create \
            --topic $topic_name \
            --partitions $partitions \
            --replication-factor $replication_factor \
            --bootstrap-server localhost:9092 \
            --if-not-exists
    elif command -v confluent &> /dev/null; then
        confluent local services kafka topics create $topic_name \
            --partitions $partitions \
            --replication-factor $replication_factor
    else
        print_warning "Could not create topic automatically. Topic will be auto-created on first message."
    fi
    
    print_success "Topic setup complete!"
}

# Function to setup database
setup_database() {
    print_status "Setting up SQLite database..."
    
    # Compile the project to ensure DatabaseSetup class is available
    mvn compile -q
    
    # Run database setup
    java -cp "target/classes:$(mvn dependency:build-classpath -q -Dmdep.outputFile=/dev/stdout)" \
        com.tutorialspoint.kafka.DatabaseSetup
    
    print_success "Database setup complete!"
}

# Function to compile the project
compile_project() {
    print_status "Compiling the project..."
    
    if ! command -v mvn &> /dev/null; then
        print_error "Maven is not installed. Please install Maven first."
        echo "  - Ubuntu/Debian: sudo apt-get install maven"
        echo "  - CentOS/RHEL: sudo yum install maven"
        echo "  - macOS: brew install maven"
        exit 1
    fi
    
    mvn compile -q
    print_success "Project compiled successfully!"
}

# Function to start the API server
start_api_server() {
    print_status "Starting Incident API Server..."
    
    # Check if port 8080 is already in use
    if check_port 8080; then
        print_warning "Port 8080 is already in use. Trying to stop existing process..."
        pkill -f "IncidentApiServer" || true
        sleep 2
    fi
    
    # Start the API server in background
    java -cp "target/classes:$(mvn dependency:build-classpath -q -Dmdep.outputFile=/dev/stdout)" \
        com.tutorialspoint.kafka.IncidentApiServer 8080 > api-server.log 2>&1 &
    
    local api_pid=$!
    echo $api_pid > api-server.pid
    
    # Wait for API server to be ready
    wait_for_service 8080 "API Server"
    
    print_success "API Server started with PID $api_pid"
}

# Function to start a consumer in background
start_consumer() {
    print_status "Starting Incident Consumer..."
    
    java -cp "target/classes:$(mvn dependency:build-classpath -q -Dmdep.outputFile=/dev/stdout)" \
        com.tutorialspoint.kafka.IncidentConsumer > consumer.log 2>&1 &
    
    local consumer_pid=$!
    echo $consumer_pid > consumer.pid
    
    print_success "Consumer started with PID $consumer_pid"
}

# Function to show system status
show_status() {
    print_header "=== Cyber Incident Reporter System Status ==="
    echo ""
    
    # Check services
    if check_port 2181; then
        print_success "✅ ZooKeeper running on port 2181"
    else
        print_error "❌ ZooKeeper not running"
    fi
    
    if check_port 9092; then
        print_success "✅ Kafka running on port 9092"
    else
        print_error "❌ Kafka not running"
    fi
    
    if check_port 8081; then
        print_success "✅ Schema Registry running on port 8081"
    else
        print_warning "⚠️  Schema Registry not running (optional)"
    fi
    
    if check_port 8080; then
        print_success "✅ API Server running on port 8080"
    else
        print_error "❌ API Server not running"
    fi
    
    # Check database
    if [ -f "incidents.db" ]; then
        print_success "✅ Database file exists"
    else
        print_warning "⚠️  Database file not found"
    fi
    
    echo ""
    print_header "=== Access Information ==="
    echo ""
    echo "🌐 Web Interface: http://localhost:8080"
    echo "📡 API Endpoint: http://localhost:8080/incidents"
    echo "📊 Kafka Broker: localhost:9092"
    echo "🗄️  Database: incidents.db"
    echo ""
    
    if [ -f "api-server.pid" ]; then
        echo "📋 API Server PID: $(cat api-server.pid)"
    fi
    
    if [ -f "consumer.pid" ]; then
        echo "📋 Consumer PID: $(cat consumer.pid)"
    fi
    
    echo ""
    print_header "=== Log Files ==="
    echo "📄 API Server logs: api-server.log"
    echo "📄 Consumer logs: consumer.log"
    echo ""
    echo "Use 'tail -f api-server.log' to monitor API server logs"
    echo "Use 'tail -f consumer.log' to monitor consumer logs"
}

# Function to stop all services
stop_services() {
    print_status "Stopping Cyber Incident Reporter services..."
    
    # Stop API server
    if [ -f "api-server.pid" ]; then
        local api_pid=$(cat api-server.pid)
        if kill -0 $api_pid 2>/dev/null; then
            kill $api_pid
            print_success "API Server stopped"
        fi
        rm -f api-server.pid
    fi
    
    # Stop consumer
    if [ -f "consumer.pid" ]; then
        local consumer_pid=$(cat consumer.pid)
        if kill -0 $consumer_pid 2>/dev/null; then
            kill $consumer_pid
            print_success "Consumer stopped"
        fi
        rm -f consumer.pid
    fi
    
    # Stop Kafka services if using Docker
    if [ -f "docker-compose.yml" ]; then
        print_status "Stopping Docker services..."
        docker-compose down
    fi
    
    print_success "All services stopped"
}

# Function to show usage
show_usage() {
    echo "Usage: $0 [COMMAND]"
    echo ""
    echo "Commands:"
    echo "  start     Start all services (default)"
    echo "  stop      Stop all services"
    echo "  restart   Restart all services"
    echo "  status    Show system status"
    echo "  logs      Show recent logs"
    echo "  help      Show this help message"
    echo ""
    echo "Examples:"
    echo "  $0                # Start all services"
    echo "  $0 start          # Start all services"
    echo "  $0 status         # Check system status"
    echo "  $0 stop           # Stop all services"
}

# Function to show logs
show_logs() {
    print_header "=== Recent API Server Logs ==="
    if [ -f "api-server.log" ]; then
        tail -20 api-server.log
    else
        print_warning "No API server logs found"
    fi
    
    echo ""
    print_header "=== Recent Consumer Logs ==="
    if [ -f "consumer.log" ]; then
        tail -20 consumer.log
    else
        print_warning "No consumer logs found"
    fi
}

# Main execution
main() {
    local command=${1:-start}
    
    case $command in
        "start")
            print_header "🚀 Starting Cyber Incident Reporter System"
            echo ""
            
            # Detect and start Kafka
            print_status "Detecting Kafka installation..."
            INSTALLATION_TYPE=$(detect_kafka_installation)
            print_status "Detected installation type: $INSTALLATION_TYPE"
            
            start_kafka_services $INSTALLATION_TYPE
            
            # Create topic
            create_incidents_topic
            
            # Compile project
            compile_project
            
            # Setup database
            setup_database
            
            # Start services
            start_api_server
            start_consumer
            
            echo ""
            show_status
            
            echo ""
            print_success "🎉 Cyber Incident Reporter System is ready!"
            echo ""
            print_header "Next Steps:"
            echo "1. Open your browser and go to http://localhost:8080"
            echo "2. Submit test incidents using the web interface"
            echo "3. Monitor logs with: tail -f api-server.log"
            echo "4. Stop the system with: $0 stop"
            ;;
        "stop")
            stop_services
            ;;
        "restart")
            stop_services
            sleep 2
            main start
            ;;
        "status")
            show_status
            ;;
        "logs")
            show_logs
            ;;
        "help"|"-h"|"--help")
            show_usage
            ;;
        *)
            print_error "Unknown command: $command"
            echo ""
            show_usage
            exit 1
            ;;
    esac
}

# Handle Ctrl+C gracefully
trap 'echo ""; print_warning "Interrupted by user"; stop_services; exit 1' INT

# Run main function
main "$@"