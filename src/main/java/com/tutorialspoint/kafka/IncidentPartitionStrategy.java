package com.tutorialspoint.kafka;

import com.tutorialspoint.incident.IncidentProtos.CyberIncident;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident.Severity;

/**
 * Utility class for managing partition assignment strategy for cyber incidents.
 * Implements severity-based routing to ensure critical incidents are processed first.
 */
public class IncidentPartitionStrategy {
    
    // Topic configuration
    public static final String INCIDENTS_TOPIC = "incidents-topic";
    public static final int TOTAL_PARTITIONS = 4;
    
    // Partition assignments based on severity
    public static final int CRITICAL_PARTITION = 0;  // Highest priority
    public static final int HIGH_PARTITION = 1;
    public static final int MEDIUM_PARTITION = 2;
    public static final int LOW_PARTITION = 3;       // Lowest priority
    
    /**
     * Determines the partition number for an incident based on its severity.
     * 
     * @param incident The cyber incident to route
     * @return The partition number (0-3) for the incident
     */
    public static int getPartitionForIncident(CyberIncident incident) {
        if (incident == null) {
            // Default to LOW partition for null incident
            return LOW_PARTITION;
        }
        
        return getPartitionForSeverity(incident.getSeverity());
    }
    
    /**
     * Determines the partition number based on severity level.
     * 
     * @param severity The severity level
     * @return The partition number (0-3) for the severity
     */
    public static int getPartitionForSeverity(Severity severity) {
        if (severity == null) {
            return LOW_PARTITION;
        }
        
        switch (severity) {
            case CRITICAL:
                return CRITICAL_PARTITION;
            case HIGH:
                return HIGH_PARTITION;
            case MEDIUM:
                return MEDIUM_PARTITION;
            case LOW:
            default:
                return LOW_PARTITION;
        }
    }
    
    /**
     * Creates a partition key string for Kafka producer.
     * The key ensures incidents with the same severity go to the same partition.
     * 
     * @param incident The cyber incident
     * @return A partition key string
     */
    public static String createPartitionKey(CyberIncident incident) {
        if (incident == null) {
            return "severity-LOW";
        }
        
        return "severity-" + incident.getSeverity().name();
    }
    
    /**
     * Creates a partition key string based on severity level.
     * 
     * @param severity The severity level
     * @return A partition key string
     */
    public static String createPartitionKey(Severity severity) {
        if (severity == null) {
            return "severity-LOW";
        }
        
        return "severity-" + severity.name();
    }
    
    /**
     * Gets the severity level for a given partition number.
     * Useful for consumers that want to know what severity they're processing.
     * 
     * @param partition The partition number (0-3)
     * @return The severity level for that partition
     */
    public static Severity getSeverityForPartition(int partition) {
        switch (partition) {
            case CRITICAL_PARTITION:
                return Severity.CRITICAL;
            case HIGH_PARTITION:
                return Severity.HIGH;
            case MEDIUM_PARTITION:
                return Severity.MEDIUM;
            case LOW_PARTITION:
            default:
                return Severity.LOW;
        }
    }
    
    /**
     * Validates if a partition number is valid for the incidents topic.
     * 
     * @param partition The partition number to validate
     * @return true if the partition is valid (0-3), false otherwise
     */
    public static boolean isValidPartition(int partition) {
        return partition >= 0 && partition < TOTAL_PARTITIONS;
    }
    
    /**
     * Gets a human-readable description of the partitioning strategy.
     * 
     * @return A string describing the partition assignments
     */
    public static String getPartitioningDescription() {
        return String.format(
            "Incident Partitioning Strategy:\n" +
            "  Topic: %s (%d partitions)\n" +
            "  Partition %d: CRITICAL incidents (highest priority)\n" +
            "  Partition %d: HIGH incidents\n" +
            "  Partition %d: MEDIUM incidents\n" +
            "  Partition %d: LOW incidents (lowest priority)",
            INCIDENTS_TOPIC, TOTAL_PARTITIONS,
            CRITICAL_PARTITION, HIGH_PARTITION, MEDIUM_PARTITION, LOW_PARTITION
        );
    }
}