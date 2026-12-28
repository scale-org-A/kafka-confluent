package com.tutorialspoint.kafka;

import com.tutorialspoint.incident.IncidentProtos.CyberIncident;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident.Severity;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Future;

/**
 * Demo class showing how to use the IncidentProducer.
 * This demonstrates the incident producer functionality with various severity levels.
 */
public class IncidentProducerDemo {
    private static final Logger logger = LoggerFactory.getLogger(IncidentProducerDemo.class);
    
    public static void main(String[] args) {
        IncidentProducer producer = new IncidentProducer();
        
        try {
            // Demo incidents with different severity levels
            publishDemoIncidents(producer);
            
            // Wait a moment for async operations to complete
            Thread.sleep(1000);
            
        } catch (Exception e) {
            logger.error("Error in demo", e);
        } finally {
            producer.close();
        }
    }
    
    private static void publishDemoIncidents(IncidentProducer producer) {
        try {
            // Critical incident - goes to partition 0 (highest priority)
            logger.info("Publishing CRITICAL incident...");
            Future<RecordMetadata> criticalFuture = producer.publishIncident(
                "System breach detected - unauthorized access to sensitive data",
                Severity.CRITICAL,
                "security-team@company.com"
            );
            
            // High severity incident - goes to partition 1
            logger.info("Publishing HIGH severity incident...");
            Future<RecordMetadata> highFuture = producer.publishIncident(
                "Suspicious login attempts from multiple IP addresses",
                Severity.HIGH,
                "analyst@company.com"
            );
            
            // Medium severity incident - goes to partition 2
            logger.info("Publishing MEDIUM severity incident...");
            Future<RecordMetadata> mediumFuture = producer.publishIncident(
                "Unusual network traffic patterns detected",
                Severity.MEDIUM,
                "network-admin@company.com"
            );
            
            // Low severity incident - goes to partition 3
            logger.info("Publishing LOW severity incident...");
            Future<RecordMetadata> lowFuture = producer.publishIncident(
                "Minor configuration drift detected on server",
                Severity.LOW,
                "ops-team@company.com"
            );
            
            // Example with pre-built incident
            logger.info("Publishing pre-built incident...");
            CyberIncident customIncident = CyberIncident.newBuilder()
                .setIncidentId("CUSTOM-001")
                .setDescription("Custom incident created programmatically")
                .setSeverity(Severity.HIGH)
                .setTimestamp(System.currentTimeMillis())
                .setReporter("automated-system")
                .build();
            
            Future<RecordMetadata> customFuture = producer.publishIncident(customIncident);
            
            // Flush to ensure all messages are sent
            producer.flush();
            
            // Print results
            printResult("CRITICAL", criticalFuture);
            printResult("HIGH", highFuture);
            printResult("MEDIUM", mediumFuture);
            printResult("LOW", lowFuture);
            printResult("CUSTOM", customFuture);
            
            logger.info("All incidents published successfully!");
            
        } catch (IncidentProducer.IncidentValidationException e) {
            logger.error("Validation error: {}", e.getMessage());
        } catch (IncidentProducer.IncidentPublishingException e) {
            logger.error("Publishing error: {}", e.getMessage());
        } catch (Exception e) {
            logger.error("Unexpected error: {}", e.getMessage(), e);
        }
    }
    
    private static void printResult(String type, Future<RecordMetadata> future) {
        try {
            RecordMetadata metadata = future.get();
            logger.info("{} incident sent to partition {} at offset {}", 
                type, metadata.partition(), metadata.offset());
        } catch (Exception e) {
            logger.error("Failed to get result for {} incident: {}", type, e.getMessage());
        }
    }
    
    /**
     * Demo showing validation errors
     */
    public static void demoValidationErrors() {
        IncidentProducer producer = new IncidentProducer();
        
        try {
            // This will fail - empty description
            producer.publishIncident("", Severity.HIGH, "reporter");
        } catch (IncidentProducer.IncidentValidationException e) {
            logger.info("Expected validation error: {}", e.getMessage());
        } catch (Exception e) {
            logger.error("Unexpected error", e);
        }
        
        try {
            // This will fail - description too long
            StringBuilder longDesc = new StringBuilder();
            for (int i = 0; i < 1001; i++) {
                longDesc.append("a");
            }
            producer.publishIncident(longDesc.toString(), Severity.HIGH, "reporter");
        } catch (IncidentProducer.IncidentValidationException e) {
            logger.info("Expected validation error: {}", e.getMessage());
        } catch (Exception e) {
            logger.error("Unexpected error", e);
        }
        
        producer.close();
    }
}