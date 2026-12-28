package com.tutorialspoint.kafka;

import com.tutorialspoint.incident.IncidentProtos.CyberIncident;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident.Severity;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Optional;

import static org.junit.Assert.*;

/**
 * Unit tests for IncidentRepository
 */
public class IncidentRepositoryTest {
    
    private IncidentRepository repository;
    private static final String TEST_DB_FILE = "test_incidents.db";
    
    @Before
    public void setUp() {
        // Clean up any existing test database
        deleteTestDatabase();
        
        // Set test database URL
        DatabaseSetup.setDatabaseUrl("jdbc:sqlite:" + TEST_DB_FILE);
        
        // Initialize test database
        DatabaseSetup.initializeDatabase();
        repository = new IncidentRepository();
    }
    
    @After
    public void tearDown() {
        // Reset to default database URL
        DatabaseSetup.resetDatabaseUrl();
        
        // Clean up test database after each test
        deleteTestDatabase();
    }
    
    private void deleteTestDatabase() {
        File dbFile = new File(TEST_DB_FILE);
        if (dbFile.exists()) {
            dbFile.delete();
        }
    }
    
    @Test
    public void testSaveIncident_Success() {
        // Given
        CyberIncident incident = createTestIncident("INC-001", "Test incident", Severity.HIGH, "analyst@test.com");
        
        // When
        boolean result = repository.saveIncident(incident);
        
        // Then
        assertTrue("Incident should be saved successfully", result);
    }
    
    @Test
    public void testSaveIncident_Duplicate() {
        // Given
        CyberIncident incident = createTestIncident("INC-001", "Test incident", Severity.HIGH, "analyst@test.com");
        repository.saveIncident(incident);
        
        // When - try to save the same incident again
        boolean result = repository.saveIncident(incident);
        
        // Then
        assertFalse("Duplicate incident should not be saved", result);
    }
    
    @Test
    public void testFindById_ExistingIncident() {
        // Given
        CyberIncident incident = createTestIncident("INC-001", "Test incident", Severity.HIGH, "analyst@test.com");
        repository.saveIncident(incident);
        
        // When
        Optional<CyberIncident> result = repository.findById("INC-001");
        
        // Then
        assertTrue("Incident should be found", result.isPresent());
        CyberIncident foundIncident = result.get();
        assertEquals("INC-001", foundIncident.getIncidentId());
        assertEquals("Test incident", foundIncident.getDescription());
        assertEquals(Severity.HIGH, foundIncident.getSeverity());
        assertEquals("analyst@test.com", foundIncident.getReporter());
    }
    
    @Test
    public void testFindById_NonExistingIncident() {
        // When
        Optional<CyberIncident> result = repository.findById("NON-EXISTING");
        
        // Then
        assertFalse("Non-existing incident should not be found", result.isPresent());
    }
    
    @Test
    public void testFindAll_EmptyDatabase() {
        // When
        List<CyberIncident> incidents = repository.findAll();
        
        // Then
        assertTrue("Empty database should return empty list", incidents.isEmpty());
    }
    
    @Test
    public void testFindAll_MultipleIncidents() {
        // Given
        CyberIncident incident1 = createTestIncident("INC-001", "First incident", Severity.HIGH, "analyst1@test.com");
        CyberIncident incident2 = createTestIncident("INC-002", "Second incident", Severity.LOW, "analyst2@test.com");
        CyberIncident incident3 = createTestIncident("INC-003", "Third incident", Severity.CRITICAL, "analyst3@test.com");
        
        repository.saveIncident(incident1);
        repository.saveIncident(incident2);
        repository.saveIncident(incident3);
        
        // When
        List<CyberIncident> incidents = repository.findAll();
        
        // Then
        assertEquals("Should return all 3 incidents", 3, incidents.size());
        // Verify incidents are ordered by timestamp (newest first)
        assertTrue("Incidents should be ordered by timestamp", 
                   incidents.get(0).getTimestamp() >= incidents.get(1).getTimestamp());
    }
    
    @Test
    public void testFindBySeverity_HighSeverity() {
        // Given
        CyberIncident highIncident1 = createTestIncident("INC-001", "High incident 1", Severity.HIGH, "analyst1@test.com");
        CyberIncident highIncident2 = createTestIncident("INC-002", "High incident 2", Severity.HIGH, "analyst2@test.com");
        CyberIncident lowIncident = createTestIncident("INC-003", "Low incident", Severity.LOW, "analyst3@test.com");
        
        repository.saveIncident(highIncident1);
        repository.saveIncident(highIncident2);
        repository.saveIncident(lowIncident);
        
        // When
        List<CyberIncident> highIncidents = repository.findBySeverity(Severity.HIGH);
        
        // Then
        assertEquals("Should return 2 HIGH severity incidents", 2, highIncidents.size());
        for (CyberIncident incident : highIncidents) {
            assertEquals("All incidents should have HIGH severity", Severity.HIGH, incident.getSeverity());
        }
    }
    
    @Test
    public void testFindBySeverity_NoMatches() {
        // Given
        CyberIncident lowIncident = createTestIncident("INC-001", "Low incident", Severity.LOW, "analyst@test.com");
        repository.saveIncident(lowIncident);
        
        // When
        List<CyberIncident> criticalIncidents = repository.findBySeverity(Severity.CRITICAL);
        
        // Then
        assertTrue("Should return empty list when no matches", criticalIncidents.isEmpty());
    }
    
    @Test
    public void testUpdateIncident_ExistingIncident() {
        // Given
        CyberIncident originalIncident = createTestIncident("INC-001", "Original description", Severity.LOW, "analyst@test.com");
        repository.saveIncident(originalIncident);
        
        CyberIncident updatedIncident = createTestIncident("INC-001", "Updated description", Severity.HIGH, "updated@test.com");
        
        // When
        boolean result = repository.updateIncident(updatedIncident);
        
        // Then
        assertTrue("Update should be successful", result);
        
        Optional<CyberIncident> retrieved = repository.findById("INC-001");
        assertTrue("Updated incident should exist", retrieved.isPresent());
        assertEquals("Updated description", retrieved.get().getDescription());
        assertEquals(Severity.HIGH, retrieved.get().getSeverity());
        assertEquals("updated@test.com", retrieved.get().getReporter());
    }
    
    @Test
    public void testUpdateIncident_NonExistingIncident() {
        // Given
        CyberIncident incident = createTestIncident("NON-EXISTING", "Description", Severity.HIGH, "analyst@test.com");
        
        // When
        boolean result = repository.updateIncident(incident);
        
        // Then
        assertFalse("Update should fail for non-existing incident", result);
    }
    
    @Test
    public void testDeleteIncident_ExistingIncident() {
        // Given
        CyberIncident incident = createTestIncident("INC-001", "Test incident", Severity.HIGH, "analyst@test.com");
        repository.saveIncident(incident);
        
        // When
        boolean result = repository.deleteIncident("INC-001");
        
        // Then
        assertTrue("Delete should be successful", result);
        
        Optional<CyberIncident> retrieved = repository.findById("INC-001");
        assertFalse("Deleted incident should not exist", retrieved.isPresent());
    }
    
    @Test
    public void testDeleteIncident_NonExistingIncident() {
        // When
        boolean result = repository.deleteIncident("NON-EXISTING");
        
        // Then
        assertFalse("Delete should fail for non-existing incident", result);
    }
    
    @Test
    public void testExistsById_ExistingIncident() {
        // Given
        CyberIncident incident = createTestIncident("INC-001", "Test incident", Severity.HIGH, "analyst@test.com");
        repository.saveIncident(incident);
        
        // When
        boolean exists = repository.existsById("INC-001");
        
        // Then
        assertTrue("Incident should exist", exists);
    }
    
    @Test
    public void testExistsById_NonExistingIncident() {
        // When
        boolean exists = repository.existsById("NON-EXISTING");
        
        // Then
        assertFalse("Non-existing incident should not exist", exists);
    }
    
    @Test
    public void testDuplicateHandling_SaveAndExists() {
        // Given
        CyberIncident incident = createTestIncident("INC-001", "Test incident", Severity.HIGH, "analyst@test.com");
        
        // When
        boolean firstSave = repository.saveIncident(incident);
        boolean exists = repository.existsById("INC-001");
        boolean secondSave = repository.saveIncident(incident);
        
        // Then
        assertTrue("First save should succeed", firstSave);
        assertTrue("Incident should exist after first save", exists);
        assertFalse("Second save should fail (duplicate)", secondSave);
        
        // Verify only one record exists
        List<CyberIncident> allIncidents = repository.findAll();
        assertEquals("Should have only one incident", 1, allIncidents.size());
    }
    
    /**
     * Helper method to create test incidents
     */
    private CyberIncident createTestIncident(String id, String description, Severity severity, String reporter) {
        return CyberIncident.newBuilder()
                .setIncidentId(id)
                .setDescription(description)
                .setSeverity(severity)
                .setTimestamp(System.currentTimeMillis())
                .setReporter(reporter)
                .build();
    }
}