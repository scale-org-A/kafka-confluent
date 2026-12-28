package com.tutorialspoint.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident.Severity;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.*;

/**
 * Integration tests for the IncidentApiServer.
 * Tests the server functionality with actual database operations.
 */
public class IncidentApiServerTest {
    
    private IncidentApiServer server;
    private IncidentRepository repository;
    private ObjectMapper objectMapper;
    
    @Before
    public void setUp() throws Exception {
        // Initialize database for testing
        DatabaseSetup.initializeDatabase();
        
        // Create repository for direct testing
        repository = new IncidentRepository();
        objectMapper = new ObjectMapper();
        
        // Create server instance (but don't start it for unit tests)
        server = new IncidentApiServer(8082);
    }
    
    @After
    public void tearDown() throws Exception {
        if (server != null) {
            server.stop();
        }
    }
    
    @Test
    public void testIncidentRequestValidation_ValidRequest() {
        // Test that a valid request can be created and serialized
        IncidentApiServer.IncidentRequest request = new IncidentApiServer.IncidentRequest(
            "Test security incident", Severity.HIGH, "test@example.com");
        
        assertNotNull(request);
        assertEquals("Test security incident", request.description);
        assertEquals(Severity.HIGH, request.severity);
        assertEquals("test@example.com", request.reporter);
    }
    
    @Test
    public void testIncidentRequestSerialization() throws Exception {
        // Test JSON serialization/deserialization
        IncidentApiServer.IncidentRequest originalRequest = new IncidentApiServer.IncidentRequest(
            "Test incident", Severity.CRITICAL, "admin@example.com");
        
        // Serialize to JSON
        String json = objectMapper.writeValueAsString(originalRequest);
        assertNotNull(json);
        assertTrue(json.contains("Test incident"));
        assertTrue(json.contains("CRITICAL"));
        
        // Deserialize back
        IncidentApiServer.IncidentRequest deserializedRequest = 
            objectMapper.readValue(json, IncidentApiServer.IncidentRequest.class);
        
        assertEquals(originalRequest.description, deserializedRequest.description);
        assertEquals(originalRequest.severity, deserializedRequest.severity);
        assertEquals(originalRequest.reporter, deserializedRequest.reporter);
    }
    
    @Test
    public void testIncidentResponseSerialization() throws Exception {
        // Test response model serialization
        IncidentApiServer.IncidentResponse response = new IncidentApiServer.IncidentResponse();
        response.incidentId = "INC-20250204-001";
        response.description = "Test incident";
        response.severity = Severity.HIGH;
        response.timestamp = System.currentTimeMillis();
        response.reporter = "test@example.com";
        
        String json = objectMapper.writeValueAsString(response);
        assertNotNull(json);
        assertTrue(json.contains("INC-20250204-001"));
        assertTrue(json.contains("Test incident"));
        assertTrue(json.contains("HIGH"));
    }
    
    @Test
    public void testIncidentListResponseSerialization() throws Exception {
        // Create test incidents
        IncidentApiServer.IncidentResponse incident1 = new IncidentApiServer.IncidentResponse();
        incident1.incidentId = "INC-001";
        incident1.description = "First incident";
        incident1.severity = Severity.HIGH;
        incident1.timestamp = System.currentTimeMillis();
        incident1.reporter = "user1@example.com";
        
        IncidentApiServer.IncidentResponse incident2 = new IncidentApiServer.IncidentResponse();
        incident2.incidentId = "INC-002";
        incident2.description = "Second incident";
        incident2.severity = Severity.LOW;
        incident2.timestamp = System.currentTimeMillis();
        incident2.reporter = "user2@example.com";
        
        // Create list response
        IncidentApiServer.IncidentListResponse listResponse = new IncidentApiServer.IncidentListResponse();
        listResponse.incidents = new IncidentApiServer.IncidentResponse[]{incident1, incident2};
        listResponse.count = 2;
        
        String json = objectMapper.writeValueAsString(listResponse);
        assertNotNull(json);
        assertTrue(json.contains("INC-001"));
        assertTrue(json.contains("INC-002"));
        assertTrue(json.contains("\"count\":2"));
    }
    
    @Test
    public void testRepositoryIntegration_SaveAndRetrieve() {
        // Create a test incident
        CyberIncident incident = CyberIncident.newBuilder()
                .setIncidentId("TEST-001")
                .setDescription("Test repository integration")
                .setSeverity(Severity.MEDIUM)
                .setTimestamp(System.currentTimeMillis())
                .setReporter("test@example.com")
                .build();
        
        // Save incident
        boolean saved = repository.saveIncident(incident);
        assertTrue("Incident should be saved successfully", saved);
        
        // Retrieve all incidents
        List<CyberIncident> allIncidents = repository.findAll();
        assertFalse("Should have at least one incident", allIncidents.isEmpty());
        
        // Find the specific incident
        boolean found = allIncidents.stream()
                .anyMatch(i -> "TEST-001".equals(i.getIncidentId()));
        assertTrue("Should find the saved incident", found);
    }
    
    @Test
    public void testRepositoryIntegration_FilterBySeverity() {
        // Create incidents with different severities
        CyberIncident highIncident = CyberIncident.newBuilder()
                .setIncidentId("HIGH-001")
                .setDescription("High severity incident")
                .setSeverity(Severity.HIGH)
                .setTimestamp(System.currentTimeMillis())
                .setReporter("admin@example.com")
                .build();
        
        CyberIncident lowIncident = CyberIncident.newBuilder()
                .setIncidentId("LOW-001")
                .setDescription("Low severity incident")
                .setSeverity(Severity.LOW)
                .setTimestamp(System.currentTimeMillis())
                .setReporter("user@example.com")
                .build();
        
        // Save both incidents
        repository.saveIncident(highIncident);
        repository.saveIncident(lowIncident);
        
        // Filter by HIGH severity
        List<CyberIncident> highIncidents = repository.findBySeverity(Severity.HIGH);
        assertFalse("Should have HIGH severity incidents", highIncidents.isEmpty());
        
        // Verify all returned incidents are HIGH severity
        for (CyberIncident incident : highIncidents) {
            assertEquals("All incidents should be HIGH severity", Severity.HIGH, incident.getSeverity());
        }
        
        // Filter by LOW severity
        List<CyberIncident> lowIncidents = repository.findBySeverity(Severity.LOW);
        assertFalse("Should have LOW severity incidents", lowIncidents.isEmpty());
        
        // Verify all returned incidents are LOW severity
        for (CyberIncident incident : lowIncidents) {
            assertEquals("All incidents should be LOW severity", Severity.LOW, incident.getSeverity());
        }
    }
    
    @Test
    public void testServerCreation() {
        // Test that server can be created without errors
        assertNotNull("Server should be created successfully", server);
    }
    
    @Test
    public void testValidationException() {
        // Test that validation exception works correctly
        IncidentApiServer.IncidentValidationException exception = 
            new IncidentApiServer.IncidentValidationException("Test validation error");
        
        assertEquals("Test validation error", exception.getMessage());
    }
    
    @Test
    public void testEmptyIncidentList() {
        // Test handling of empty incident list
        IncidentApiServer.IncidentListResponse emptyResponse = new IncidentApiServer.IncidentListResponse();
        emptyResponse.incidents = new IncidentApiServer.IncidentResponse[0];
        emptyResponse.count = 0;
        
        assertEquals(0, emptyResponse.count);
        assertEquals(0, emptyResponse.incidents.length);
    }
}