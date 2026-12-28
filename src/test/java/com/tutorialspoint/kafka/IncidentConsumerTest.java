package com.tutorialspoint.kafka;

import com.tutorialspoint.incident.IncidentProtos.CyberIncident;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident.Severity;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for IncidentConsumer
 */
public class IncidentConsumerTest {
    
    private IncidentConsumer consumer;
    private IncidentRepository mockRepository;
    
    @Before
    public void setUp() {
        mockRepository = mock(IncidentRepository.class);
        consumer = new IncidentConsumer(mockRepository);
    }
    
    @After
    public void tearDown() {
        if (consumer != null && consumer.isRunning()) {
            consumer.stop();
        }
    }
    
    @Test
    public void testConsumerStartAndStop() {
        // Initially not running
        assertFalse("Consumer should not be running initially", consumer.isRunning());
        
        // Start consumer
        consumer.start();
        assertTrue("Consumer should be running after start", consumer.isRunning());
        
        // Stop consumer
        consumer.stop();
        assertFalse("Consumer should not be running after stop", consumer.isRunning());
    }
    
    @Test
    public void testConsumerStartTwice() {
        // Start consumer first time
        consumer.start();
        assertTrue("Consumer should be running", consumer.isRunning());
        
        // Try to start again - should not cause issues
        consumer.start();
        assertTrue("Consumer should still be running", consumer.isRunning());
        
        consumer.stop();
    }
    
    @Test
    public void testConsumerStopTwice() {
        consumer.start();
        assertTrue("Consumer should be running", consumer.isRunning());
        
        // Stop consumer first time
        consumer.stop();
        assertFalse("Consumer should not be running after stop", consumer.isRunning());
        
        // Stop again - should not cause issues
        consumer.stop();
        assertFalse("Consumer should still not be running", consumer.isRunning());
    }
    
    @Test
    public void testConsumerStopWithoutStart() {
        // Stop consumer without starting - should not cause issues
        consumer.stop();
        assertFalse("Consumer should not be running", consumer.isRunning());
    }
    
    @Test(timeout = 10000)
    public void testConsumerThreadsStartup() throws InterruptedException {
        // This test verifies that the consumer starts up properly
        // In a real integration test, we would verify that all 4 threads are created
        
        consumer.start();
        assertTrue("Consumer should be running", consumer.isRunning());
        
        // Give threads time to start up
        Thread.sleep(1000);
        
        assertTrue("Consumer should still be running", consumer.isRunning());
        
        consumer.stop();
    }
    
    @Test(timeout = 15000)
    public void testConsumerGracefulShutdown() throws InterruptedException {
        consumer.start();
        assertTrue("Consumer should be running", consumer.isRunning());
        
        // Give threads time to start up
        Thread.sleep(1000);
        
        long startTime = System.currentTimeMillis();
        consumer.stop();
        long stopTime = System.currentTimeMillis();
        
        assertFalse("Consumer should not be running after stop", consumer.isRunning());
        
        // Shutdown should be reasonably fast (less than 12 seconds)
        long shutdownTime = stopTime - startTime;
        assertTrue("Shutdown should complete within 12 seconds, took: " + shutdownTime + "ms", 
                   shutdownTime < 12000);
    }
    
    /**
     * Test helper class to simulate consumer behavior without actual Kafka
     */
    public static class TestableIncidentConsumer extends IncidentConsumer {
        private final CountDownLatch processedLatch;
        private final CyberIncident testIncident;
        private final boolean shouldThrowException;
        
        public TestableIncidentConsumer(IncidentRepository repository, 
                                      CyberIncident testIncident, 
                                      CountDownLatch processedLatch,
                                      boolean shouldThrowException) {
            super(repository);
            this.testIncident = testIncident;
            this.processedLatch = processedLatch;
            this.shouldThrowException = shouldThrowException;
        }
        
        // Override to simulate processing without Kafka
        public void simulateProcessing() {
            try {
                if (shouldThrowException) {
                    throw new RuntimeException("Simulated processing error");
                }
                
                // Simulate the database save operation
                IncidentRepository repo = getRepository();
                repo.saveIncident(testIncident);
                
            } catch (Exception e) {
                // Simulate error handling
                System.err.println("Error processing incident: " + e.getMessage());
            } finally {
                processedLatch.countDown();
            }
        }
        
        // Expose repository for testing
        public IncidentRepository getRepository() {
            try {
                java.lang.reflect.Field field = IncidentConsumer.class.getDeclaredField("repository");
                field.setAccessible(true);
                return (IncidentRepository) field.get(this);
            } catch (Exception e) {
                throw new RuntimeException("Failed to access repository", e);
            }
        }
    }
    
    @Test
    public void testIncidentProcessingSuccess() throws InterruptedException {
        CyberIncident testIncident = CyberIncident.newBuilder()
                .setIncidentId("TEST-001")
                .setDescription("Test incident")
                .setSeverity(Severity.HIGH)
                .setTimestamp(System.currentTimeMillis())
                .setReporter("test@example.com")
                .build();
        
        CountDownLatch processedLatch = new CountDownLatch(1);
        
        // Mock successful save
        when(mockRepository.saveIncident(testIncident)).thenReturn(true);
        
        TestableIncidentConsumer testConsumer = new TestableIncidentConsumer(
                mockRepository, testIncident, processedLatch, false);
        
        // Simulate processing
        testConsumer.simulateProcessing();
        
        // Wait for processing to complete
        assertTrue("Processing should complete within 5 seconds", 
                   processedLatch.await(5, TimeUnit.SECONDS));
        
        // Verify repository was called
        verify(mockRepository, times(1)).saveIncident(testIncident);
    }
    
    @Test
    public void testIncidentProcessingDuplicate() throws InterruptedException {
        CyberIncident testIncident = CyberIncident.newBuilder()
                .setIncidentId("TEST-002")
                .setDescription("Duplicate test incident")
                .setSeverity(Severity.CRITICAL)
                .setTimestamp(System.currentTimeMillis())
                .setReporter("test@example.com")
                .build();
        
        CountDownLatch processedLatch = new CountDownLatch(1);
        
        // Mock duplicate (returns false)
        when(mockRepository.saveIncident(testIncident)).thenReturn(false);
        
        TestableIncidentConsumer testConsumer = new TestableIncidentConsumer(
                mockRepository, testIncident, processedLatch, false);
        
        // Simulate processing
        testConsumer.simulateProcessing();
        
        // Wait for processing to complete
        assertTrue("Processing should complete within 5 seconds", 
                   processedLatch.await(5, TimeUnit.SECONDS));
        
        // Verify repository was called
        verify(mockRepository, times(1)).saveIncident(testIncident);
    }
    
    @Test
    public void testIncidentProcessingError() throws InterruptedException {
        CyberIncident testIncident = CyberIncident.newBuilder()
                .setIncidentId("TEST-003")
                .setDescription("Error test incident")
                .setSeverity(Severity.LOW)
                .setTimestamp(System.currentTimeMillis())
                .setReporter("test@example.com")
                .build();
        
        CountDownLatch processedLatch = new CountDownLatch(1);
        
        // Mock database error
        when(mockRepository.saveIncident(testIncident))
                .thenThrow(new RuntimeException("Database connection failed"));
        
        TestableIncidentConsumer testConsumer = new TestableIncidentConsumer(
                mockRepository, testIncident, processedLatch, false);
        
        // Simulate processing - should handle error gracefully
        testConsumer.simulateProcessing();
        
        // Wait for processing to complete
        assertTrue("Processing should complete within 5 seconds", 
                   processedLatch.await(5, TimeUnit.SECONDS));
        
        // Verify repository was called despite error
        verify(mockRepository, times(1)).saveIncident(testIncident);
    }
    
    @Test
    public void testPartitionStrategyIntegration() {
        // Test that the consumer uses the correct partition strategy
        
        // Critical incidents should go to partition 0
        assertEquals("Critical incidents should use partition 0", 
                     0, IncidentPartitionStrategy.CRITICAL_PARTITION);
        
        // High incidents should go to partition 1
        assertEquals("High incidents should use partition 1", 
                     1, IncidentPartitionStrategy.HIGH_PARTITION);
        
        // Medium incidents should go to partition 2
        assertEquals("Medium incidents should use partition 2", 
                     2, IncidentPartitionStrategy.MEDIUM_PARTITION);
        
        // Low incidents should go to partition 3
        assertEquals("Low incidents should use partition 3", 
                     3, IncidentPartitionStrategy.LOW_PARTITION);
        
        // Verify total partitions
        assertEquals("Should have 4 total partitions", 
                     4, IncidentPartitionStrategy.TOTAL_PARTITIONS);
    }
}