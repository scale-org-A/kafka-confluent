package com.tutorialspoint.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident.Severity;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.servlet.DefaultServlet;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.eclipse.jetty.util.resource.Resource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.RecordMetadata;

/**
 * Simple REST API server for cyber incident reporting using embedded Jetty.
 * Provides endpoints for incident submission and retrieval.
 */
public class IncidentApiServer {
    private static final Logger logger = LoggerFactory.getLogger(IncidentApiServer.class);
    
    private final Server server;
    private final IncidentProducer producer;
    private final IncidentRepository repository;
    private final ObjectMapper objectMapper;
    
    // For generating incident IDs
    private static final AtomicLong idCounter = new AtomicLong(1);
    private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ofPattern("yyyyMMdd");
    
    /**
     * Creates a new API server on the specified port.
     * 
     * @param port The port to run the server on
     */
    public IncidentApiServer(int port) {
        this.server = new Server(port);
        this.producer = new IncidentProducer();
        this.repository = new IncidentRepository();
        this.objectMapper = new ObjectMapper();
        
        setupServlets();
        logger.info("IncidentApiServer initialized on port {}", port);
    }
    
    /**
     * Sets up the servlet context and handlers.
     */
    private void setupServlets() {
        ServletContextHandler context = new ServletContextHandler(ServletContextHandler.SESSIONS);
        context.setContextPath("/");
        
        // Add incident servlet for /incidents endpoint
        context.addServlet(new ServletHolder(new IncidentServlet()), "/incidents");
        
        // Add health check endpoint
        context.addServlet(new ServletHolder(new HealthServlet()), "/health");
        
        // Add static file serving for web frontend
        try {
            // Set up resource base for static files
            Resource webResource = Resource.newClassPathResource("/web");
            if (webResource != null && webResource.exists()) {
                context.setBaseResource(webResource);
                
                // Add default servlet for static files with proper configuration
                ServletHolder defaultServlet = new ServletHolder("default", DefaultServlet.class);
                defaultServlet.setInitParameter("dirAllowed", "false");
                defaultServlet.setInitParameter("welcomeServlets", "false");
                defaultServlet.setInitParameter("redirectWelcome", "false");
                defaultServlet.setInitParameter("gzip", "true");
                context.addServlet(defaultServlet, "/*");
                
                logger.info("Static web files will be served from classpath:/web");
            } else {
                logger.warn("Web resource directory not found at classpath:/web");
            }
        } catch (Exception e) {
            logger.error("Failed to setup static file serving", e);
        }
        
        server.setHandler(context);
    }
    
    /**
     * Starts the server.
     * 
     * @throws Exception if server fails to start
     */
    public void start() throws Exception {
        server.start();
        logger.info("IncidentApiServer started on port {}", server.getURI().getPort());
    }
    
    /**
     * Stops the server.
     * 
     * @throws Exception if server fails to stop
     */
    public void stop() throws Exception {
        if (producer != null) {
            producer.close();
        }
        server.stop();
        logger.info("IncidentApiServer stopped");
    }
    
    /**
     * Joins the server thread (blocks until server stops).
     * 
     * @throws InterruptedException if interrupted while waiting
     */
    public void join() throws InterruptedException {
        server.join();
    }
    
    /**
     * Health check servlet.
     */
    private class HealthServlet extends HttpServlet {
        @Override
        protected void doGet(HttpServletRequest request, HttpServletResponse response) 
                throws ServletException, IOException {
            
            response.setContentType("application/json");
            response.setCharacterEncoding("UTF-8");
            
            ObjectNode healthResponse = objectMapper.createObjectNode();
            healthResponse.put("status", "UP");
            healthResponse.put("timestamp", Instant.now().toEpochMilli());
            healthResponse.put("service", "Cyber Incident Reporter");
            
            // Check database connectivity
            try {
                repository.findAll(); // Simple connectivity test
                healthResponse.put("database", "UP");
            } catch (Exception e) {
                healthResponse.put("database", "DOWN");
                logger.warn("Database health check failed", e);
            }
            
            // Check Kafka connectivity
            try {
                producer.isHealthy(); // We'll need to add this method
                healthResponse.put("kafka", "UP");
            } catch (Exception e) {
                healthResponse.put("kafka", "DOWN");
                logger.warn("Kafka health check failed", e);
            }
            
            response.setStatus(HttpServletResponse.SC_OK);
            objectMapper.writeValue(response.getWriter(), healthResponse);
        }
    }
    
    /**
     * Servlet handling incident-related HTTP requests.
     */
    private class IncidentServlet extends HttpServlet {
        
        @Override
        protected void doPost(HttpServletRequest request, HttpServletResponse response) 
                throws ServletException, IOException {
            
            // Add CORS headers
            response.setHeader("Access-Control-Allow-Origin", "*");
            response.setHeader("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
            response.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization");
            
            response.setContentType("application/json");
            response.setCharacterEncoding("UTF-8");
            
            try {
                // Parse request body
                IncidentRequest incidentRequest = objectMapper.readValue(
                    request.getInputStream(), IncidentRequest.class);
                
                // Validate request
                validateIncidentRequest(incidentRequest);
                
                // Create incident directly instead of using producer for simplicity
                String incidentId = generateIncidentId();
                CyberIncident incident = CyberIncident.newBuilder()
                        .setIncidentId(incidentId)
                        .setDescription(incidentRequest.description)
                        .setSeverity(incidentRequest.severity)
                        .setTimestamp(Instant.now().toEpochMilli())
                        .setReporter(incidentRequest.reporter != null ? incidentRequest.reporter : "")
                        .build();
                
                // Save directly to database for immediate response
                try {
                    logger.info("Attempting to save incident {} to database", incidentId);
                    boolean saved = repository.saveIncident(incident);
                    if (saved) {
                        logger.info("Incident {} successfully saved to database", incidentId);
                    } else {
                        logger.warn("Incident {} was not saved (possibly duplicate)", incidentId);
                    }
                } catch (Exception e) {
                    logger.error("Failed to save incident {} to database: {}", incidentId, e.getMessage(), e);
                    throw new RuntimeException("Database save failed", e);
                }
                
                // Check if Kafka is disabled
                boolean kafkaDisabled = "true".equals(System.getenv("DISABLE_KAFKA"));
                if (!kafkaDisabled) {
                    // Try to publish to Kafka asynchronously (optional)
                    try {
                        CompletableFuture.runAsync(() -> {
                            try {
                                producer.publishIncident(incident);
                                logger.info("Incident {} queued for Kafka publishing", incidentId);
                            } catch (Exception e) {
                                logger.warn("Failed to queue incident {} for Kafka: {}", incidentId, e.getMessage());
                            }
                        });
                    } catch (Exception e) {
                        logger.warn("Failed to start async Kafka publishing for incident {}: {}", incidentId, e.getMessage());
                    }
                } else {
                    logger.info("Incident {} saved successfully (Kafka publishing disabled)", incidentId);
                }
                
                // Return success response with incident ID
                ObjectNode successResponse = objectMapper.createObjectNode();
                successResponse.put("status", "success");
                successResponse.put("message", "Incident submitted successfully");
                successResponse.put("incidentId", incidentId);
                
                response.setStatus(HttpServletResponse.SC_CREATED);
                objectMapper.writeValue(response.getWriter(), successResponse);
                
            } catch (IncidentValidationException e) {
                logger.warn("Validation error: {}", e.getMessage());
                sendErrorResponse(response, HttpServletResponse.SC_BAD_REQUEST, 
                    "Validation Error", e.getMessage());
                
            } catch (Exception e) {
                logger.error("Error processing incident submission", e);
                sendErrorResponse(response, HttpServletResponse.SC_INTERNAL_SERVER_ERROR, 
                    "Server Error", "Failed to process incident submission");
            }
        }
        
        @Override
        protected void doGet(HttpServletRequest request, HttpServletResponse response) 
                throws ServletException, IOException {
            
            // Add CORS headers
            response.setHeader("Access-Control-Allow-Origin", "*");
            response.setHeader("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
            response.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization");
            
            response.setContentType("application/json");
            response.setCharacterEncoding("UTF-8");
            
            try {
                // Get severity filter parameter
                String severityParam = request.getParameter("severity");
                
                List<CyberIncident> incidents;
                if (severityParam != null && !severityParam.trim().isEmpty()) {
                    // Filter by severity
                    try {
                        Severity severity = Severity.valueOf(severityParam.toUpperCase());
                        incidents = repository.findBySeverity(severity);
                    } catch (IllegalArgumentException e) {
                        sendErrorResponse(response, HttpServletResponse.SC_BAD_REQUEST, 
                            "Invalid Parameter", "Invalid severity value: " + severityParam);
                        return;
                    }
                } else {
                    // Get all incidents
                    incidents = repository.findAll();
                }
                
                // Convert to response format
                IncidentListResponse responseData = new IncidentListResponse();
                responseData.incidents = incidents.stream()
                    .map(this::convertToResponseIncident)
                    .toArray(IncidentResponse[]::new);
                responseData.count = incidents.size();
                
                response.setStatus(HttpServletResponse.SC_OK);
                objectMapper.writeValue(response.getWriter(), responseData);
                
            } catch (Exception e) {
                logger.error("Error retrieving incidents", e);
                sendErrorResponse(response, HttpServletResponse.SC_INTERNAL_SERVER_ERROR, 
                    "Server Error", "Failed to retrieve incidents");
            }
        }
        
        /**
         * Validates an incident request.
         */
        private void validateIncidentRequest(IncidentRequest request) throws IncidentValidationException {
            if (request == null) {
                throw new IncidentValidationException("Request body is required");
            }
            
            if (request.description == null || request.description.trim().isEmpty()) {
                throw new IncidentValidationException("Description is required");
            }
            
            if (request.description.length() > 1000) {
                throw new IncidentValidationException("Description cannot exceed 1000 characters");
            }
            
            if (request.severity == null) {
                throw new IncidentValidationException("Severity is required");
            }
        }
        
        /**
         * Converts a CyberIncident to response format.
         */
        private IncidentResponse convertToResponseIncident(CyberIncident incident) {
            IncidentResponse response = new IncidentResponse();
            response.incidentId = incident.getIncidentId();
            response.description = incident.getDescription();
            response.severity = incident.getSeverity();
            response.timestamp = incident.getTimestamp();
            response.reporter = incident.getReporter();
            return response;
        }
        
        /**
         * Sends an error response.
         */
        private void sendErrorResponse(HttpServletResponse response, int statusCode, 
                String error, String message) throws IOException {
            
            ObjectNode errorResponse = objectMapper.createObjectNode();
            errorResponse.put("status", "error");
            errorResponse.put("error", error);
            errorResponse.put("message", message);
            errorResponse.put("timestamp", Instant.now().toEpochMilli());
            
            response.setStatus(statusCode);
            objectMapper.writeValue(response.getWriter(), errorResponse);
        }
    }
    
    /**
     * Request model for incident submission.
     */
    public static class IncidentRequest {
        public String description;
        public Severity severity;
        public String reporter;
        
        // Default constructor for Jackson
        public IncidentRequest() {}
        
        public IncidentRequest(String description, Severity severity, String reporter) {
            this.description = description;
            this.severity = severity;
            this.reporter = reporter;
        }
    }
    
    /**
     * Response model for individual incidents.
     */
    public static class IncidentResponse {
        public String incidentId;
        public String description;
        public Severity severity;
        public long timestamp;
        public String reporter;
    }
    
    /**
     * Response model for incident lists.
     */
    public static class IncidentListResponse {
        public IncidentResponse[] incidents;
        public int count;
    }
    
    /**
     * Generates a unique incident ID in the format: INC-YYYYMMDD-XXX
     * 
     * @return A unique incident ID
     */
    private String generateIncidentId() {
        String dateStr = LocalDateTime.now().format(DATE_FORMAT);
        long counter = idCounter.getAndIncrement();
        return String.format("INC-%s-%03d", dateStr, counter % 1000);
    }
    
    /**
     * Exception for incident validation errors.
     */
    public static class IncidentValidationException extends Exception {
        public IncidentValidationException(String message) {
            super(message);
        }
    }
    
    /**
     * Main method for running the server standalone.
     */
    public static void main(String[] args) {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 8080;
        
        IncidentApiServer server = new IncidentApiServer(port);
        
        try {
            server.start();
            logger.info("Server started. Press Ctrl+C to stop.");
            server.join();
        } catch (Exception e) {
            logger.error("Server error", e);
            System.exit(1);
        }
    }
}