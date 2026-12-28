package com.tutorialspoint.kafka;

import com.tutorialspoint.incident.IncidentProtos.CyberIncident;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident.Severity;

import java.util.List;
import java.util.Optional;

/**
 * Demo class to test the IncidentRepository functionality
 */
public class IncidentRepositoryDemo {
    
    public static void main(String[] args) {
        // Initialize database
        System.out.println("Initializing database...");
        DatabaseSetup.initializeDatabase();
        
        // Create repository instance
        IncidentRepository repository = new IncidentRepository();
        
        // Create test incidents
        System.out.println("\nCreating test incidents...");
        
        CyberIncident incident1 = CyberIncident.newBuilder()
                .setIncidentId("INC-2025-001")
                .setDescription("Suspicious login attempt from unknown IP address")
                .setSeverity(Severity.HIGH)
                .setTimestamp(System.currentTimeMillis())
                .setReporter("security.analyst@company.com")
                .build();
        
        CyberIncident incident2 = CyberIncident.newBuilder()
                .setIncidentId("INC-2025-002")
                .setDescription("Malware detected on workstation")
                .setSeverity(Severity.CRITICAL)
                .setTimestamp(System.currentTimeMillis() + 1000)
                .setReporter("it.admin@company.com")
                .build();
        
        CyberIncident incident3 = CyberIncident.newBuilder()
                .setIncidentId("INC-2025-003")
                .setDescription("Phishing email reported by user")
                .setSeverity(Severity.MEDIUM)
                .setTimestamp(System.currentTimeMillis() + 2000)
                .setReporter("user@company.com")
                .build();
        
        // Test saving incidents
        System.out.println("Saving incidents...");
        boolean saved1 = repository.saveIncident(incident1);
        boolean saved2 = repository.saveIncident(incident2);
        boolean saved3 = repository.saveIncident(incident3);
        
        System.out.println("Incident 1 saved: " + saved1);
        System.out.println("Incident 2 saved: " + saved2);
        System.out.println("Incident 3 saved: " + saved3);
        
        // Test duplicate handling
        System.out.println("\nTesting duplicate handling...");
        boolean duplicateSave = repository.saveIncident(incident1);
        System.out.println("Duplicate incident save result: " + duplicateSave);
        
        // Test finding by ID
        System.out.println("\nTesting find by ID...");
        Optional<CyberIncident> foundIncident = repository.findById("INC-2025-001");
        if (foundIncident.isPresent()) {
            System.out.println("Found incident: " + foundIncident.get().getIncidentId() + 
                             " - " + foundIncident.get().getDescription());
        }
        
        // Test finding all incidents
        System.out.println("\nAll incidents:");
        List<CyberIncident> allIncidents = repository.findAll();
        for (CyberIncident incident : allIncidents) {
            System.out.println("- " + incident.getIncidentId() + " [" + incident.getSeverity() + "] " + 
                             incident.getDescription());
        }
        
        // Test severity-based filtering
        System.out.println("\nHigh severity incidents:");
        List<CyberIncident> highIncidents = repository.findBySeverity(Severity.HIGH);
        for (CyberIncident incident : highIncidents) {
            System.out.println("- " + incident.getIncidentId() + " [" + incident.getSeverity() + "] " + 
                             incident.getDescription());
        }
        
        System.out.println("\nCritical severity incidents:");
        List<CyberIncident> criticalIncidents = repository.findBySeverity(Severity.CRITICAL);
        for (CyberIncident incident : criticalIncidents) {
            System.out.println("- " + incident.getIncidentId() + " [" + incident.getSeverity() + "] " + 
                             incident.getDescription());
        }
        
        // Test exists check
        System.out.println("\nTesting existence checks...");
        System.out.println("INC-2025-001 exists: " + repository.existsById("INC-2025-001"));
        System.out.println("INC-2025-999 exists: " + repository.existsById("INC-2025-999"));
        
        System.out.println("\nDemo completed successfully!");
    }
}