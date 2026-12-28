package com.tutorialspoint.kafka;

import com.tutorialspoint.incident.IncidentProtos.CyberIncident;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident.Severity;

/**
 * Test class to verify protobuf incident model functionality
 */
public class IncidentProtobufTest {
    
    public static void main(String[] args) {
        // Test creating a CyberIncident protobuf message
        CyberIncident incident = CyberIncident.newBuilder()
            .setIncidentId("INC-20250204-001")
            .setDescription("Suspicious login attempt detected")
            .setSeverity(Severity.HIGH)
            .setTimestamp(System.currentTimeMillis())
            .setReporter("analyst@company.com")
            .build();
        
        System.out.println("Created incident protobuf message:");
        System.out.println("ID: " + incident.getIncidentId());
        System.out.println("Description: " + incident.getDescription());
        System.out.println("Severity: " + incident.getSeverity());
        System.out.println("Timestamp: " + incident.getTimestamp());
        System.out.println("Reporter: " + incident.getReporter());
        
        // Test serialization
        byte[] serialized = incident.toByteArray();
        System.out.println("Serialized size: " + serialized.length + " bytes");
        
        // Test deserialization
        try {
            CyberIncident deserialized = CyberIncident.parseFrom(serialized);
            System.out.println("Deserialization successful!");
            System.out.println("Deserialized ID: " + deserialized.getIncidentId());
            
            // Test all severity levels
            System.out.println("\nTesting all severity levels:");
            for (Severity severity : Severity.values()) {
                if (severity != Severity.UNRECOGNIZED) {
                    System.out.println(severity.name() + " = " + severity.getNumber());
                }
            }
            
        } catch (Exception e) {
            System.err.println("Error during deserialization: " + e.getMessage());
        }
    }
}