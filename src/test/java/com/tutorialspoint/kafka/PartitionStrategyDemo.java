package com.tutorialspoint.kafka;

import com.tutorialspoint.incident.IncidentProtos.CyberIncident;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident.Severity;

/**
 * Demo class to show the partition strategy in action.
 */
public class PartitionStrategyDemo {
    
    public static void main(String[] args) {
        System.out.println("=== Incident Partition Strategy Demo ===\n");
        
        // Display the partitioning strategy
        System.out.println(IncidentPartitionStrategy.getPartitioningDescription());
        System.out.println();
        
        // Create sample incidents with different severities
        CyberIncident[] incidents = {
            createIncident("INC-001", "Critical security breach detected", Severity.CRITICAL),
            createIncident("INC-002", "High priority malware detected", Severity.HIGH),
            createIncident("INC-003", "Medium priority suspicious activity", Severity.MEDIUM),
            createIncident("INC-004", "Low priority policy violation", Severity.LOW)
        };
        
        System.out.println("=== Partition Assignment Demo ===");
        for (CyberIncident incident : incidents) {
            int partition = IncidentPartitionStrategy.getPartitionForIncident(incident);
            String partitionKey = IncidentPartitionStrategy.createPartitionKey(incident);
            
            System.out.printf("Incident: %s | Severity: %s | Partition: %d | Key: %s%n",
                incident.getIncidentId(),
                incident.getSeverity(),
                partition,
                partitionKey
            );
        }
        
        System.out.println("\n=== Reverse Mapping Demo ===");
        for (int partition = 0; partition < IncidentPartitionStrategy.TOTAL_PARTITIONS; partition++) {
            Severity severity = IncidentPartitionStrategy.getSeverityForPartition(partition);
            System.out.printf("Partition %d processes %s severity incidents%n", partition, severity);
        }
        
        System.out.println("\n=== Validation Demo ===");
        int[] testPartitions = {-1, 0, 1, 2, 3, 4, 100};
        for (int partition : testPartitions) {
            boolean isValid = IncidentPartitionStrategy.isValidPartition(partition);
            System.out.printf("Partition %d is %s%n", partition, isValid ? "valid" : "invalid");
        }
    }
    
    private static CyberIncident createIncident(String id, String description, Severity severity) {
        return CyberIncident.newBuilder()
            .setIncidentId(id)
            .setDescription(description)
            .setSeverity(severity)
            .setTimestamp(System.currentTimeMillis())
            .setReporter("demo@company.com")
            .build();
    }
}