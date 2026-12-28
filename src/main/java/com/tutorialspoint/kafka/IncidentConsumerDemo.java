package com.tutorialspoint.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Demo application for the priority-based incident consumer
 */
public class IncidentConsumerDemo {
    private static final Logger logger = LoggerFactory.getLogger(IncidentConsumerDemo.class);
    
    public static void main(String[] args) {
        // Initialize database
        try {
            DatabaseSetup.initializeDatabase();
            logger.info("Database initialized successfully");
        } catch (Exception e) {
            logger.error("Failed to initialize database", e);
            System.exit(1);
        }
        
        // Create and start the consumer
        IncidentConsumer consumer = new IncidentConsumer();
        
        // Add shutdown hook to gracefully stop the consumer
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutdown signal received, stopping consumer...");
            consumer.stop();
        }));
        
        // Start the consumer
        consumer.start();
        
        logger.info("Incident consumer is running. Press Ctrl+C to stop.");
        
        // Keep the main thread alive
        try {
            while (consumer.isRunning()) {
                Thread.sleep(1000);
            }
        } catch (InterruptedException e) {
            logger.info("Main thread interrupted, stopping consumer");
            consumer.stop();
            Thread.currentThread().interrupt();
        }
        
        logger.info("Consumer demo finished");
    }
}