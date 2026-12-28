package com.tutorialspoint.kafka;

import com.tutorialspoint.incident.IncidentProtos.CyberIncident;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident.Severity;
import org.junit.Test;
import static org.junit.Assert.*;

/**
 * Unit tests for IncidentPartitionStrategy utility class.
 */
public class IncidentPartitionStrategyTest {
    
    @Test
    public void testGetPartitionForSeverity() {
        // Test each severity level maps to correct partition
        assertEquals(0, IncidentPartitionStrategy.getPartitionForSeverity(Severity.CRITICAL));
        assertEquals(1, IncidentPartitionStrategy.getPartitionForSeverity(Severity.HIGH));
        assertEquals(2, IncidentPartitionStrategy.getPartitionForSeverity(Severity.MEDIUM));
        assertEquals(3, IncidentPartitionStrategy.getPartitionForSeverity(Severity.LOW));
        
        // Test null severity defaults to LOW partition
        assertEquals(3, IncidentPartitionStrategy.getPartitionForSeverity(null));
    }
    
    @Test
    public void testGetPartitionForIncident() {
        // Test with valid incidents
        CyberIncident criticalIncident = CyberIncident.newBuilder()
            .setIncidentId("INC-001")
            .setDescription("Critical security breach")
            .setSeverity(Severity.CRITICAL)
            .setTimestamp(System.currentTimeMillis())
            .build();
        assertEquals(0, IncidentPartitionStrategy.getPartitionForIncident(criticalIncident));
        
        CyberIncident highIncident = CyberIncident.newBuilder()
            .setIncidentId("INC-002")
            .setDescription("High priority incident")
            .setSeverity(Severity.HIGH)
            .setTimestamp(System.currentTimeMillis())
            .build();
        assertEquals(1, IncidentPartitionStrategy.getPartitionForIncident(highIncident));
        
        CyberIncident mediumIncident = CyberIncident.newBuilder()
            .setIncidentId("INC-003")
            .setDescription("Medium priority incident")
            .setSeverity(Severity.MEDIUM)
            .setTimestamp(System.currentTimeMillis())
            .build();
        assertEquals(2, IncidentPartitionStrategy.getPartitionForIncident(mediumIncident));
        
        CyberIncident lowIncident = CyberIncident.newBuilder()
            .setIncidentId("INC-004")
            .setDescription("Low priority incident")
            .setSeverity(Severity.LOW)
            .setTimestamp(System.currentTimeMillis())
            .build();
        assertEquals(3, IncidentPartitionStrategy.getPartitionForIncident(lowIncident));
        
        // Test with null incident
        assertEquals(3, IncidentPartitionStrategy.getPartitionForIncident(null));
        
        // Test with incident without severity
        CyberIncident incidentWithoutSeverity = CyberIncident.newBuilder()
            .setIncidentId("INC-005")
            .setDescription("Incident without severity")
            .setTimestamp(System.currentTimeMillis())
            .build();
        assertEquals(3, IncidentPartitionStrategy.getPartitionForIncident(incidentWithoutSeverity));
    }
    
    @Test
    public void testCreatePartitionKey() {
        // Test partition key creation for incidents
        CyberIncident criticalIncident = CyberIncident.newBuilder()
            .setIncidentId("INC-001")
            .setSeverity(Severity.CRITICAL)
            .build();
        assertEquals("severity-CRITICAL", IncidentPartitionStrategy.createPartitionKey(criticalIncident));
        
        CyberIncident highIncident = CyberIncident.newBuilder()
            .setIncidentId("INC-002")
            .setSeverity(Severity.HIGH)
            .build();
        assertEquals("severity-HIGH", IncidentPartitionStrategy.createPartitionKey(highIncident));
        
        // Test with null incident
        assertEquals("severity-LOW", IncidentPartitionStrategy.createPartitionKey((CyberIncident) null));
        
        // Test partition key creation for severity levels
        assertEquals("severity-CRITICAL", IncidentPartitionStrategy.createPartitionKey(Severity.CRITICAL));
        assertEquals("severity-HIGH", IncidentPartitionStrategy.createPartitionKey(Severity.HIGH));
        assertEquals("severity-MEDIUM", IncidentPartitionStrategy.createPartitionKey(Severity.MEDIUM));
        assertEquals("severity-LOW", IncidentPartitionStrategy.createPartitionKey(Severity.LOW));
        assertEquals("severity-LOW", IncidentPartitionStrategy.createPartitionKey((Severity) null));
    }
    
    @Test
    public void testGetSeverityForPartition() {
        // Test reverse mapping from partition to severity
        assertEquals(Severity.CRITICAL, IncidentPartitionStrategy.getSeverityForPartition(0));
        assertEquals(Severity.HIGH, IncidentPartitionStrategy.getSeverityForPartition(1));
        assertEquals(Severity.MEDIUM, IncidentPartitionStrategy.getSeverityForPartition(2));
        assertEquals(Severity.LOW, IncidentPartitionStrategy.getSeverityForPartition(3));
        
        // Test invalid partition numbers default to LOW
        assertEquals(Severity.LOW, IncidentPartitionStrategy.getSeverityForPartition(-1));
        assertEquals(Severity.LOW, IncidentPartitionStrategy.getSeverityForPartition(4));
        assertEquals(Severity.LOW, IncidentPartitionStrategy.getSeverityForPartition(100));
    }
    
    @Test
    public void testIsValidPartition() {
        // Test valid partitions
        assertTrue(IncidentPartitionStrategy.isValidPartition(0));
        assertTrue(IncidentPartitionStrategy.isValidPartition(1));
        assertTrue(IncidentPartitionStrategy.isValidPartition(2));
        assertTrue(IncidentPartitionStrategy.isValidPartition(3));
        
        // Test invalid partitions
        assertFalse(IncidentPartitionStrategy.isValidPartition(-1));
        assertFalse(IncidentPartitionStrategy.isValidPartition(4));
        assertFalse(IncidentPartitionStrategy.isValidPartition(100));
    }
    
    @Test
    public void testConstants() {
        // Verify the constants are set correctly
        assertEquals("incidents-topic", IncidentPartitionStrategy.INCIDENTS_TOPIC);
        assertEquals(4, IncidentPartitionStrategy.TOTAL_PARTITIONS);
        assertEquals(0, IncidentPartitionStrategy.CRITICAL_PARTITION);
        assertEquals(1, IncidentPartitionStrategy.HIGH_PARTITION);
        assertEquals(2, IncidentPartitionStrategy.MEDIUM_PARTITION);
        assertEquals(3, IncidentPartitionStrategy.LOW_PARTITION);
    }
    
    @Test
    public void testPartitioningDescription() {
        String description = IncidentPartitionStrategy.getPartitioningDescription();
        
        // Verify the description contains key information
        assertTrue(description.contains("incidents-topic"));
        assertTrue(description.contains("4 partitions"));
        assertTrue(description.contains("Partition 0: CRITICAL"));
        assertTrue(description.contains("Partition 1: HIGH"));
        assertTrue(description.contains("Partition 2: MEDIUM"));
        assertTrue(description.contains("Partition 3: LOW"));
        assertTrue(description.contains("highest priority"));
        assertTrue(description.contains("lowest priority"));
    }
}