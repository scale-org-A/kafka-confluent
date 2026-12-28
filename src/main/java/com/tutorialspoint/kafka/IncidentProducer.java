package com.tutorialspoint.kafka;

import com.tutorialspoint.incident.IncidentProtos.CyberIncident;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident.Severity;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Kafka producer for cyber incidents with severity-based partition routing.
 * Handles incident validation, unique ID generation, and error handling.
 */
public class IncidentProducer {
    private static final Logger logger = LoggerFactory.getLogger(IncidentProducer.class);
    
    // Configuration constants with environment variable support
    private static final String SCHEMA_REGISTRY_URL = System.getenv().getOrDefault("SCHEMA_REGISTRY_URL", "http://localhost:8081");
    private static final String BOOTSTRAP_SERVERS = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    
    // ID generation
    private static final AtomicLong idCounter = new AtomicLong(1);
    private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ofPattern("yyyyMMdd");
    
    private final Producer<String, CyberIncident> producer;
    private final String topicName;
    
    /**
     * Creates a new incident producer with default configuration.
     */
    public IncidentProducer() {
        this(createDefaultProperties(), IncidentPartitionStrategy.INCIDENTS_TOPIC);
    }
    
    /**
     * Creates a new incident producer with custom configuration.
     * 
     * @param properties Kafka producer properties
     * @param topicName The topic name to publish to
     */
    public IncidentProducer(Properties properties, String topicName) {
        this.producer = new KafkaProducer<>(properties);
        this.topicName = topicName;
        logger.info("IncidentProducer initialized for topic: {}", topicName);
    }
    
    /**
     * Creates default Kafka producer properties.
     * 
     * @return Properties configured for protobuf serialization
     */
    private static Properties createDefaultProperties() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaProtobufSerializer.class.getName());
        props.put("schema.registry.url", SCHEMA_REGISTRY_URL);
        props.put("auto.register.schemas", "true");
        
        // Additional producer configurations for reliability
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        
        return props;
    }
    
    /**
     * Publishes an incident to Kafka with automatic partition routing based on severity.
     * 
     * @param description The incident description (required)
     * @param severity The incident severity (required)
     * @param reporter The reporter's identifier (optional)
     * @return Future containing the record metadata
     * @throws IncidentValidationException if validation fails
     * @throws IncidentPublishingException if publishing fails
     */
    public Future<RecordMetadata> publishIncident(String description, Severity severity, String reporter) 
            throws IncidentValidationException, IncidentPublishingException {
        
        // Generate unique incident ID
        String incidentId = generateIncidentId();
        
        // Create incident with current timestamp
        CyberIncident incident = CyberIncident.newBuilder()
                .setIncidentId(incidentId)
                .setDescription(description != null ? description : "")
                .setSeverity(severity != null ? severity : Severity.LOW)
                .setTimestamp(Instant.now().toEpochMilli())
                .setReporter(reporter != null ? reporter : "")
                .build();
        
        return publishIncident(incident);
    }
    
    /**
     * Publishes a pre-built incident to Kafka.
     * 
     * @param incident The cyber incident to publish
     * @return Future containing the record metadata
     * @throws IncidentValidationException if validation fails
     * @throws IncidentPublishingException if publishing fails
     */
    public Future<RecordMetadata> publishIncident(CyberIncident incident) 
            throws IncidentValidationException, IncidentPublishingException {
        
        // Validate incident
        validateIncident(incident);
        
        // Create partition key for routing
        String partitionKey = IncidentPartitionStrategy.createPartitionKey(incident);
        
        // Determine target partition
        int targetPartition = IncidentPartitionStrategy.getPartitionForIncident(incident);
        
        // Create producer record with explicit partition
        ProducerRecord<String, CyberIncident> record = new ProducerRecord<>(
                topicName, 
                targetPartition, 
                partitionKey, 
                incident
        );
        
        logger.info("Publishing incident {} to partition {} (severity: {})", 
                incident.getIncidentId(), targetPartition, incident.getSeverity());
        
        try {
            // Send with callback for error handling
            Future<RecordMetadata> future = producer.send(record, new ProducerCallback(incident));
            return future;
            
        } catch (Exception e) {
            String errorMsg = String.format("Failed to publish incident %s: %s", 
                    incident.getIncidentId(), e.getMessage());
            logger.error(errorMsg, e);
            throw new IncidentPublishingException(errorMsg, e);
        }
    }
    
    /**
     * Validates an incident before publishing.
     * 
     * @param incident The incident to validate
     * @throws IncidentValidationException if validation fails
     */
    private void validateIncident(CyberIncident incident) throws IncidentValidationException {
        if (incident == null) {
            throw new IncidentValidationException("Incident cannot be null");
        }
        
        if (incident.getIncidentId() == null || incident.getIncidentId().trim().isEmpty()) {
            throw new IncidentValidationException("Incident ID is required");
        }
        
        if (incident.getDescription() == null || incident.getDescription().trim().isEmpty()) {
            throw new IncidentValidationException("Incident description is required");
        }
        
        if (incident.getDescription().length() > 1000) {
            throw new IncidentValidationException("Incident description cannot exceed 1000 characters");
        }
        
        if (incident.getSeverity() == null) {
            throw new IncidentValidationException("Incident severity is required");
        }
        
        if (incident.getTimestamp() <= 0) {
            throw new IncidentValidationException("Incident timestamp must be positive");
        }
        
        // Validate timestamp is not too far in the future (within 1 hour)
        long currentTime = Instant.now().toEpochMilli();
        long oneHourFromNow = currentTime + (60 * 60 * 1000);
        if (incident.getTimestamp() > oneHourFromNow) {
            throw new IncidentValidationException("Incident timestamp cannot be more than 1 hour in the future");
        }
    }
    
    /**
     * Generates a unique incident ID in the format: INC-YYYYMMDD-XXX
     * 
     * @return A unique incident ID
     */
    private String generateIncidentId() {
        String dateStr = LocalDateTime.now().format(DATE_FORMAT);
        long counter = idCounter.getAndIncrement();
        return String.format("INC-%s-%03d", dateStr, counter % 1000);
    }
    
    /**
     * Flushes any pending messages and ensures they are sent.
     */
    public void flush() {
        producer.flush();
        logger.debug("Producer flushed");
    }
    
    /**
     * Checks if the producer is healthy and can connect to Kafka.
     * 
     * @return true if healthy, false otherwise
     */
    public boolean isHealthy() {
        // If Kafka is disabled, always return true
        if ("true".equals(System.getenv("DISABLE_KAFKA"))) {
            return true;
        }
        
        try {
            // Try to get metadata for the topic - this will fail if Kafka is not accessible
            producer.partitionsFor(topicName);
            return true;
        } catch (Exception e) {
            logger.warn("Health check failed: {}", e.getMessage());
            return false;
        }
    }
    
    /**
     * Closes the producer and releases resources.
     */
    public void close() {
        try {
            producer.close();
            logger.info("IncidentProducer closed");
        } catch (Exception e) {
            logger.error("Error closing producer", e);
        }
    }
    
    /**
     * Callback for handling producer send results.
     */
    private static class ProducerCallback implements Callback {
        private final CyberIncident incident;
        
        public ProducerCallback(CyberIncident incident) {
            this.incident = incident;
        }
        
        @Override
        public void onCompletion(RecordMetadata metadata, Exception exception) {
            if (exception != null) {
                logger.error("Failed to send incident {}: {}", 
                        incident.getIncidentId(), exception.getMessage(), exception);
            } else {
                logger.info("Successfully sent incident {} to partition {} at offset {}", 
                        incident.getIncidentId(), metadata.partition(), metadata.offset());
            }
        }
    }
    
    /**
     * Exception thrown when incident validation fails.
     */
    public static class IncidentValidationException extends Exception {
        public IncidentValidationException(String message) {
            super(message);
        }
        
        public IncidentValidationException(String message, Throwable cause) {
            super(message, cause);
        }
    }
    
    /**
     * Exception thrown when incident publishing fails.
     */
    public static class IncidentPublishingException extends Exception {
        public IncidentPublishingException(String message) {
            super(message);
        }
        
        public IncidentPublishingException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}