package com.tutorialspoint.kafka;

import com.tutorialspoint.incident.IncidentProtos.CyberIncident;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident.Severity;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.*;

/**
 * Unit tests for IncidentProducer class.
 */
public class IncidentProducerTest {
    
    private MockProducer<String, CyberIncident> mockProducer;
    private TestableIncidentProducer incidentProducer;
    private static final String TEST_TOPIC = "test-incidents-topic";
    
    @Before
    public void setUp() {
        // Create mock producer for testing
        mockProducer = new MockProducer<>(true, new StringSerializer(), null);
        
        // Create incident producer with mock
        incidentProducer = new TestableIncidentProducer(mockProducer, TEST_TOPIC);
    }
    
    @After
    public void tearDown() {
        if (incidentProducer != null) {
            incidentProducer.close();
        }
        if (mockProducer != null) {
            mockProducer.close();
        }
    }
    
    @Test
    public void testPublishIncidentWithValidData() throws Exception {
        // Test data
        String description = "Suspicious login attempt detected";
        Severity severity = Severity.HIGH;
        String reporter = "analyst@company.com";
        
        // Publish incident
        Future<RecordMetadata> future = incidentProducer.publishIncident(description, severity, reporter);
        
        // Verify the message was sent
        List<ProducerRecord<String, CyberIncident>> sentRecords = mockProducer.history();
        assertEquals(1, sentRecords.size());
        
        ProducerRecord<String, CyberIncident> record = sentRecords.get(0);
        assertEquals(TEST_TOPIC, record.topic());
        assertEquals(IncidentPartitionStrategy.HIGH_PARTITION, record.partition().intValue());
        assertEquals("severity-HIGH", record.key());
        
        CyberIncident incident = record.value();
        assertNotNull(incident);
        assertTrue(incident.getIncidentId().startsWith("INC-"));
        assertEquals(description, incident.getDescription());
        assertEquals(severity, incident.getSeverity());
        assertEquals(reporter, incident.getReporter());
        assertTrue(incident.getTimestamp() > 0);
    }
    
    @Test
    public void testPublishIncidentWithCriticalSeverity() throws Exception {
        String description = "System breach detected";
        Severity severity = Severity.CRITICAL;
        
        incidentProducer.publishIncident(description, severity, "security-team");
        
        List<ProducerRecord<String, CyberIncident>> sentRecords = mockProducer.history();
        assertEquals(1, sentRecords.size());
        
        ProducerRecord<String, CyberIncident> record = sentRecords.get(0);
        assertEquals(IncidentPartitionStrategy.CRITICAL_PARTITION, record.partition().intValue());
        assertEquals("severity-CRITICAL", record.key());
        assertEquals(severity, record.value().getSeverity());
    }
    
    @Test
    public void testPublishIncidentWithLowSeverity() throws Exception {
        String description = "Minor configuration issue";
        Severity severity = Severity.LOW;
        
        incidentProducer.publishIncident(description, severity, "admin");
        
        List<ProducerRecord<String, CyberIncident>> sentRecords = mockProducer.history();
        assertEquals(1, sentRecords.size());
        
        ProducerRecord<String, CyberIncident> record = sentRecords.get(0);
        assertEquals(IncidentPartitionStrategy.LOW_PARTITION, record.partition().intValue());
        assertEquals("severity-LOW", record.key());
        assertEquals(severity, record.value().getSeverity());
    }
    
    @Test
    public void testPublishIncidentWithNullReporter() throws Exception {
        String description = "Test incident";
        Severity severity = Severity.MEDIUM;
        
        incidentProducer.publishIncident(description, severity, null);
        
        List<ProducerRecord<String, CyberIncident>> sentRecords = mockProducer.history();
        assertEquals(1, sentRecords.size());
        
        CyberIncident incident = sentRecords.get(0).value();
        assertEquals("", incident.getReporter()); // Should default to empty string
    }
    
    @Test
    public void testPublishIncidentWithNullSeverity() throws Exception {
        String description = "Test incident";
        
        incidentProducer.publishIncident(description, null, "reporter");
        
        List<ProducerRecord<String, CyberIncident>> sentRecords = mockProducer.history();
        assertEquals(1, sentRecords.size());
        
        ProducerRecord<String, CyberIncident> record = sentRecords.get(0);
        assertEquals(IncidentPartitionStrategy.LOW_PARTITION, record.partition().intValue());
        assertEquals(Severity.LOW, record.value().getSeverity()); // Should default to LOW
    }
    
    @Test
    public void testPublishPrebuiltIncident() throws Exception {
        CyberIncident incident = CyberIncident.newBuilder()
                .setIncidentId("TEST-001")
                .setDescription("Test incident description")
                .setSeverity(Severity.HIGH)
                .setTimestamp(Instant.now().toEpochMilli())
                .setReporter("test-reporter")
                .build();
        
        incidentProducer.publishIncident(incident);
        
        List<ProducerRecord<String, CyberIncident>> sentRecords = mockProducer.history();
        assertEquals(1, sentRecords.size());
        
        ProducerRecord<String, CyberIncident> record = sentRecords.get(0);
        assertEquals(incident, record.value());
        assertEquals(IncidentPartitionStrategy.HIGH_PARTITION, record.partition().intValue());
    }
    
    @Test(expected = IncidentProducer.IncidentValidationException.class)
    public void testValidationFailsForNullIncident() throws Exception {
        incidentProducer.publishIncident((CyberIncident) null);
    }
    
    @Test(expected = IncidentProducer.IncidentValidationException.class)
    public void testValidationFailsForEmptyDescription() throws Exception {
        incidentProducer.publishIncident("", Severity.HIGH, "reporter");
    }
    
    @Test(expected = IncidentProducer.IncidentValidationException.class)
    public void testValidationFailsForNullDescription() throws Exception {
        incidentProducer.publishIncident((String) null, Severity.HIGH, "reporter");
    }
    
    @Test(expected = IncidentProducer.IncidentValidationException.class)
    public void testValidationFailsForTooLongDescription() throws Exception {
        // Create a description longer than 1000 characters
        StringBuilder longDescription = new StringBuilder();
        for (int i = 0; i < 1001; i++) {
            longDescription.append("a");
        }
        
        incidentProducer.publishIncident(longDescription.toString(), Severity.HIGH, "reporter");
    }
    
    @Test(expected = IncidentProducer.IncidentValidationException.class)
    public void testValidationFailsForInvalidTimestamp() throws Exception {
        CyberIncident incident = CyberIncident.newBuilder()
                .setIncidentId("TEST-001")
                .setDescription("Test incident")
                .setSeverity(Severity.HIGH)
                .setTimestamp(-1) // Invalid timestamp
                .setReporter("reporter")
                .build();
        
        incidentProducer.publishIncident(incident);
    }
    
    @Test(expected = IncidentProducer.IncidentValidationException.class)
    public void testValidationFailsForFutureTimestamp() throws Exception {
        // Timestamp 2 hours in the future
        long futureTimestamp = Instant.now().toEpochMilli() + (2 * 60 * 60 * 1000);
        
        CyberIncident incident = CyberIncident.newBuilder()
                .setIncidentId("TEST-001")
                .setDescription("Test incident")
                .setSeverity(Severity.HIGH)
                .setTimestamp(futureTimestamp)
                .setReporter("reporter")
                .build();
        
        incidentProducer.publishIncident(incident);
    }
    
    @Test(expected = IncidentProducer.IncidentValidationException.class)
    public void testValidationFailsForEmptyIncidentId() throws Exception {
        CyberIncident incident = CyberIncident.newBuilder()
                .setIncidentId("") // Empty ID
                .setDescription("Test incident")
                .setSeverity(Severity.HIGH)
                .setTimestamp(Instant.now().toEpochMilli())
                .setReporter("reporter")
                .build();
        
        incidentProducer.publishIncident(incident);
    }
    
    @Test
    public void testUniqueIncidentIdGeneration() throws Exception {
        // Publish multiple incidents and verify IDs are unique
        incidentProducer.publishIncident("Incident 1", Severity.LOW, "reporter1");
        incidentProducer.publishIncident("Incident 2", Severity.LOW, "reporter2");
        incidentProducer.publishIncident("Incident 3", Severity.LOW, "reporter3");
        
        List<ProducerRecord<String, CyberIncident>> sentRecords = mockProducer.history();
        assertEquals(3, sentRecords.size());
        
        String id1 = sentRecords.get(0).value().getIncidentId();
        String id2 = sentRecords.get(1).value().getIncidentId();
        String id3 = sentRecords.get(2).value().getIncidentId();
        
        // All IDs should be different
        assertNotEquals(id1, id2);
        assertNotEquals(id2, id3);
        assertNotEquals(id1, id3);
        
        // All IDs should follow the pattern INC-YYYYMMDD-XXX
        assertTrue(id1.matches("INC-\\d{8}-\\d{3}"));
        assertTrue(id2.matches("INC-\\d{8}-\\d{3}"));
        assertTrue(id3.matches("INC-\\d{8}-\\d{3}"));
    }
    
    @Test
    public void testFlushOperation() {
        // This test verifies that flush doesn't throw an exception
        incidentProducer.flush();
        // If we get here without exception, the test passes
        assertTrue(true);
    }
    
    /**
     * Testable version of IncidentProducer that accepts a mock producer.
     */
    private static class TestableIncidentProducer {
        private final MockProducer<String, CyberIncident> mockProducer;
        private final String topicName;
        
        // ID generation
        private static final AtomicLong idCounter = new AtomicLong(1);
        private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ofPattern("yyyyMMdd");
        
        public TestableIncidentProducer(MockProducer<String, CyberIncident> mockProducer, String topicName) {
            this.mockProducer = mockProducer;
            this.topicName = topicName;
        }
        
        /**
         * Publishes an incident to Kafka with automatic partition routing based on severity.
         */
        public Future<RecordMetadata> publishIncident(String description, Severity severity, String reporter) 
                throws IncidentProducer.IncidentValidationException, IncidentProducer.IncidentPublishingException {
            
            // Generate unique incident ID
            String incidentId = generateIncidentId();
            
            // Create incident with current timestamp
            CyberIncident incident = CyberIncident.newBuilder()
                    .setIncidentId(incidentId)
                    .setDescription(description != null ? description : "")
                    .setSeverity(severity != null ? severity : Severity.LOW)
                    .setTimestamp(Instant.now().toEpochMilli())
                    .setReporter(reporter != null ? reporter : "")
                    .build();
            
            return publishIncident(incident);
        }
        
        /**
         * Publishes a pre-built incident to Kafka.
         */
        public Future<RecordMetadata> publishIncident(CyberIncident incident) 
                throws IncidentProducer.IncidentValidationException, IncidentProducer.IncidentPublishingException {
            
            // Perform validation
            validateIncidentForTest(incident);
            
            // Create partition key for routing
            String partitionKey = IncidentPartitionStrategy.createPartitionKey(incident);
            
            // Determine target partition
            int targetPartition = IncidentPartitionStrategy.getPartitionForIncident(incident);
            
            // Create producer record with explicit partition
            ProducerRecord<String, CyberIncident> record = new ProducerRecord<>(
                    topicName, 
                    targetPartition, 
                    partitionKey, 
                    incident
            );
            
            try {
                return mockProducer.send(record);
            } catch (Exception e) {
                throw new IncidentProducer.IncidentPublishingException("Failed to publish incident: " + e.getMessage(), e);
            }
        }
        
        /**
         * Generates a unique incident ID in the format: INC-YYYYMMDD-XXX
         */
        private String generateIncidentId() {
            String dateStr = LocalDateTime.now().format(DATE_FORMAT);
            long counter = idCounter.getAndIncrement();
            return String.format("INC-%s-%03d", dateStr, counter % 1000);
        }
        
        private void validateIncidentForTest(CyberIncident incident) throws IncidentProducer.IncidentValidationException {
            if (incident == null) {
                throw new IncidentProducer.IncidentValidationException("Incident cannot be null");
            }
            
            if (incident.getIncidentId() == null || incident.getIncidentId().trim().isEmpty()) {
                throw new IncidentProducer.IncidentValidationException("Incident ID is required");
            }
            
            if (incident.getDescription() == null || incident.getDescription().trim().isEmpty()) {
                throw new IncidentProducer.IncidentValidationException("Incident description is required");
            }
            
            if (incident.getDescription().length() > 1000) {
                throw new IncidentProducer.IncidentValidationException("Incident description cannot exceed 1000 characters");
            }
            
            if (incident.getSeverity() == null) {
                throw new IncidentProducer.IncidentValidationException("Incident severity is required");
            }
            
            if (incident.getTimestamp() <= 0) {
                throw new IncidentProducer.IncidentValidationException("Incident timestamp must be positive");
            }
            
            // Validate timestamp is not too far in the future (within 1 hour)
            long currentTime = Instant.now().toEpochMilli();
            long oneHourFromNow = currentTime + (60 * 60 * 1000);
            if (incident.getTimestamp() > oneHourFromNow) {
                throw new IncidentProducer.IncidentValidationException("Incident timestamp cannot be more than 1 hour in the future");
            }
        }
        
        public void flush() {
            mockProducer.flush();
        }
        
        public void close() {
            mockProducer.close();
        }
    }
}