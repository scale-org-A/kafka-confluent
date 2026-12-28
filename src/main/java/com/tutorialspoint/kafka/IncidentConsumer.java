package com.tutorialspoint.kafka;

import com.tutorialspoint.incident.IncidentProtos.CyberIncident;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident.Severity;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializerConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Priority-based incident consumer that processes incidents from different partitions
 * with separate threads for different priority levels.
 */
public class IncidentConsumer {
    private static final Logger logger = LoggerFactory.getLogger(IncidentConsumer.class);
    
    private static final String SCHEMA_REGISTRY_URL = System.getenv().getOrDefault("SCHEMA_REGISTRY_URL", "http://localhost:8081");
    private static final String BOOTSTRAP_SERVERS = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(1000);
    
    private final IncidentRepository repository;
    private final ExecutorService executorService;
    private final AtomicBoolean running = new AtomicBoolean(false);
    
    public IncidentConsumer() {
        this.repository = new IncidentRepository();
        // Create thread pool with 4 threads - one for each partition/priority level
        this.executorService = Executors.newFixedThreadPool(4);
    }
    
    public IncidentConsumer(IncidentRepository repository) {
        this.repository = repository;
        this.executorService = Executors.newFixedThreadPool(4);
    }
    
    /**
     * Start the consumer with separate threads for each priority level
     */
    public void start() {
        if (running.compareAndSet(false, true)) {
            logger.info("Starting priority-based incident consumer");
            
            // Start consumer thread for each partition/priority level
            executorService.submit(new PartitionConsumerTask(IncidentPartitionStrategy.CRITICAL_PARTITION, "CRITICAL"));
            executorService.submit(new PartitionConsumerTask(IncidentPartitionStrategy.HIGH_PARTITION, "HIGH"));
            executorService.submit(new PartitionConsumerTask(IncidentPartitionStrategy.MEDIUM_PARTITION, "MEDIUM"));
            executorService.submit(new PartitionConsumerTask(IncidentPartitionStrategy.LOW_PARTITION, "LOW"));
            
            logger.info("All consumer threads started");
        } else {
            logger.warn("Consumer is already running");
        }
    }
    
    /**
     * Stop the consumer and all consumer threads
     */
    public void stop() {
        if (running.compareAndSet(true, false)) {
            logger.info("Stopping incident consumer");
            
            executorService.shutdown();
            try {
                if (!executorService.awaitTermination(10, TimeUnit.SECONDS)) {
                    logger.warn("Consumer threads did not terminate gracefully, forcing shutdown");
                    executorService.shutdownNow();
                }
            } catch (InterruptedException e) {
                logger.error("Interrupted while waiting for consumer threads to terminate", e);
                executorService.shutdownNow();
                Thread.currentThread().interrupt();
            }
            
            logger.info("Incident consumer stopped");
        }
    }
    
    /**
     * Check if the consumer is currently running
     */
    public boolean isRunning() {
        return running.get();
    }
    
    /**
     * Consumer task that processes incidents from a specific partition
     */
    private class PartitionConsumerTask implements Runnable {
        private final int partition;
        private final String priorityLevel;
        private final Logger taskLogger;
        
        public PartitionConsumerTask(int partition, String priorityLevel) {
            this.partition = partition;
            this.priorityLevel = priorityLevel;
            this.taskLogger = LoggerFactory.getLogger(PartitionConsumerTask.class.getName() + "." + priorityLevel);
        }
        
        @Override
        public void run() {
            KafkaConsumer<String, CyberIncident> consumer = null;
            
            try {
                consumer = createConsumer();
                
                // Manual partition assignment for priority-based processing
                TopicPartition topicPartition = new TopicPartition(IncidentPartitionStrategy.INCIDENTS_TOPIC, partition);
                consumer.assign(Collections.singletonList(topicPartition));
                
                taskLogger.info("Started {} priority consumer for partition {}", priorityLevel, partition);
                
                while (running.get()) {
                    try {
                        ConsumerRecords<String, CyberIncident> records = consumer.poll(POLL_TIMEOUT);
                        
                        for (ConsumerRecord<String, CyberIncident> record : records) {
                            processIncident(record);
                        }
                        
                        // Commit offsets after processing batch
                        if (!records.isEmpty()) {
                            consumer.commitSync();
                        }
                        
                    } catch (Exception e) {
                        taskLogger.error("Error processing incidents in {} priority consumer", priorityLevel, e);
                        // Continue processing other messages even if one fails
                    }
                }
                
            } catch (Exception e) {
                taskLogger.error("Fatal error in {} priority consumer", priorityLevel, e);
            } finally {
                if (consumer != null) {
                    try {
                        consumer.close();
                        taskLogger.info("{} priority consumer closed", priorityLevel);
                    } catch (Exception e) {
                        taskLogger.error("Error closing {} priority consumer", priorityLevel, e);
                    }
                }
            }
        }
        
        /**
         * Process a single incident record
         */
        private void processIncident(ConsumerRecord<String, CyberIncident> record) {
            CyberIncident incident = record.value();
            
            if (incident == null) {
                taskLogger.warn("Received null incident in partition {}, offset {}", partition, record.offset());
                return;
            }
            
            taskLogger.debug("Processing {} incident: {} from partition {}, offset {}", 
                    priorityLevel, incident.getIncidentId(), partition, record.offset());
            
            try {
                // Attempt to save the incident to database
                boolean saved = repository.saveIncident(incident);
                
                if (saved) {
                    taskLogger.info("Successfully saved {} incident: {}", priorityLevel, incident.getIncidentId());
                } else {
                    // Incident already exists (duplicate)
                    taskLogger.warn("Duplicate {} incident detected and skipped: {}", priorityLevel, incident.getIncidentId());
                }
                
            } catch (Exception e) {
                taskLogger.error("Failed to save {} incident: {} - Error: {}", 
                        priorityLevel, incident.getIncidentId(), e.getMessage(), e);
                
                // In a production system, you might want to:
                // 1. Send to dead letter queue
                // 2. Retry with exponential backoff
                // 3. Alert monitoring systems
                // For this POC, we log and continue
            }
        }
        
        /**
         * Create a Kafka consumer with appropriate configuration
         */
        private KafkaConsumer<String, CyberIncident> createConsumer() {
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, "incident-consumer-" + priorityLevel.toLowerCase());
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"); // Manual commit for better control
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaProtobufDeserializer.class.getName());
            props.put("schema.registry.url", SCHEMA_REGISTRY_URL);
            
            // Specify the specific Protobuf message type for deserialization
            props.put(KafkaProtobufDeserializerConfig.SPECIFIC_PROTOBUF_VALUE_TYPE, CyberIncident.class.getName());
            
            return new KafkaConsumer<>(props);
        }
    }
    
    /**
     * Main method to run the consumer as a standalone application
     */
    public static void main(String[] args) {
        IncidentConsumer consumer = new IncidentConsumer();
        
        // Add shutdown hook to gracefully stop the consumer
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutdown signal received, stopping consumer...");
            consumer.stop();
        }));
        
        try {
            consumer.start();
            
            // Keep the main thread alive while consumer threads are running
            while (consumer.isRunning()) {
                Thread.sleep(1000);
            }
            
        } catch (InterruptedException e) {
            logger.info("Consumer interrupted, shutting down...");
            consumer.stop();
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            logger.error("Unexpected error in consumer", e);
            consumer.stop();
            System.exit(1);
        }
        
        logger.info("Consumer application terminated");
    }
}