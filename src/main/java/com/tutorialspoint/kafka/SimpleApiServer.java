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

import java.io.IOException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

public class SimpleApiServer {
    private final Server server;
    private final IncidentRepository repository;
    private final IncidentProducer producer;
    private final ObjectMapper objectMapper;
    
    private static final AtomicLong idCounter = new AtomicLong(1);
    private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ofPattern("yyyyMMdd");
    
    public SimpleApiServer(int port) {
        this.server = new Server(port);
        this.repository = new IncidentRepository();
        this.producer = new IncidentProducer();
        this.objectMapper = new ObjectMapper();
        setupServlets();
    }
    
    private void setupServlets() {
        ServletContextHandler context = new ServletContextHandler(ServletContextHandler.SESSIONS);
        context.setContextPath("/");
        
        // API endpoints
        context.addServlet(new ServletHolder(new IncidentServlet()), "/incidents");
        context.addServlet(new ServletHolder(new HealthServlet()), "/health");
        
        // Static files
        try {
            Resource webResource = Resource.newClassPathResource("/web");
            if (webResource != null && webResource.exists()) {
                context.setBaseResource(webResource);
                ServletHolder defaultServlet = new ServletHolder("default", DefaultServlet.class);
                defaultServlet.setInitParameter("dirAllowed", "false");
                context.addServlet(defaultServlet, "/*");
            }
        } catch (Exception e) {
            System.err.println("Failed to setup static files: " + e.getMessage());
        }
        
        server.setHandler(context);
    }
    
    public void start() throws Exception {
        server.start();
        System.out.println("Simple API Server started on port " + server.getURI().getPort());
    }
    
    public void join() throws InterruptedException {
        server.join();
    }
    
    private class HealthServlet extends HttpServlet {
        @Override
        protected void doGet(HttpServletRequest request, HttpServletResponse response) 
                throws ServletException, IOException {
            response.setContentType("application/json");
            response.setHeader("Access-Control-Allow-Origin", "*");
            
            ObjectNode health = objectMapper.createObjectNode();
            health.put("status", "UP");
            health.put("timestamp", Instant.now().toEpochMilli());
            health.put("service", "Simple Incident Reporter");
            
            // Check database
            try {
                repository.findAll();
                health.put("database", "UP");
            } catch (Exception e) {
                health.put("database", "DOWN");
            }
            
            // Check Kafka (optional)
            try {
                if (producer.isHealthy()) {
                    health.put("kafka", "UP");
                } else {
                    health.put("kafka", "DOWN");
                }
            } catch (Exception e) {
                health.put("kafka", "DOWN");
            }
            
            response.setStatus(HttpServletResponse.SC_OK);
            objectMapper.writeValue(response.getWriter(), health);
        }
    }
    
    private class IncidentServlet extends HttpServlet {
        @Override
        protected void doPost(HttpServletRequest request, HttpServletResponse response) 
                throws ServletException, IOException {
            
            response.setContentType("application/json");
            response.setHeader("Access-Control-Allow-Origin", "*");
            response.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
            response.setHeader("Access-Control-Allow-Headers", "Content-Type");
            
            try {
                // Parse request
                IncidentRequest incidentRequest = objectMapper.readValue(
                    request.getInputStream(), IncidentRequest.class);
                
                // Validate
                if (incidentRequest.description == null || incidentRequest.description.trim().isEmpty()) {
                    sendError(response, 400, "Description is required");
                    return;
                }
                if (incidentRequest.severity == null) {
                    sendError(response, 400, "Severity is required");
                    return;
                }
                
                // Create incident
                String incidentId = generateIncidentId();
                CyberIncident incident = CyberIncident.newBuilder()
                        .setIncidentId(incidentId)
                        .setDescription(incidentRequest.description.trim())
                        .setSeverity(incidentRequest.severity)
                        .setTimestamp(Instant.now().toEpochMilli())
                        .setReporter(incidentRequest.reporter != null ? incidentRequest.reporter.trim() : "")
                        .build();
                
                // Save to database FIRST (immediate response)
                System.out.println("Saving incident: " + incidentId);
                boolean saved = repository.saveIncident(incident);
                System.out.println("Incident saved: " + saved);
                
                if (!saved) {
                    sendError(response, 500, "Failed to save incident");
                    return;
                }
                
                // Try to publish to Kafka asynchronously (fire and forget)
                CompletableFuture.runAsync(() -> {
                    try {
                        producer.publishIncident(incident);
                        System.out.println("Incident published to Kafka: " + incidentId);
                    } catch (Exception e) {
                        System.err.println("Failed to publish to Kafka: " + e.getMessage());
                        // Don't fail the request - database save succeeded
                    }
                });
                
                // Return success immediately
                ObjectNode success = objectMapper.createObjectNode();
                success.put("status", "success");
                success.put("message", "Incident submitted successfully");
                success.put("incidentId", incidentId);
                
                response.setStatus(HttpServletResponse.SC_CREATED);
                objectMapper.writeValue(response.getWriter(), success);
                
            } catch (Exception e) {
                System.err.println("Error processing incident: " + e.getMessage());
                e.printStackTrace();
                sendError(response, 500, "Internal server error");
            }
        }
        
        @Override
        protected void doGet(HttpServletRequest request, HttpServletResponse response) 
                throws ServletException, IOException {
            
            response.setContentType("application/json");
            response.setHeader("Access-Control-Allow-Origin", "*");
            
            try {
                String severityParam = request.getParameter("severity");
                List<CyberIncident> incidents;
                
                if (severityParam != null && !severityParam.trim().isEmpty()) {
                    try {
                        Severity severity = Severity.valueOf(severityParam.toUpperCase());
                        incidents = repository.findBySeverity(severity);
                    } catch (IllegalArgumentException e) {
                        sendError(response, 400, "Invalid severity: " + severityParam);
                        return;
                    }
                } else {
                    incidents = repository.findAll();
                }
                
                ObjectNode result = objectMapper.createObjectNode();
                result.put("count", incidents.size());
                result.set("incidents", objectMapper.valueToTree(incidents.stream()
                    .map(this::convertToResponse).toArray()));
                
                response.setStatus(HttpServletResponse.SC_OK);
                objectMapper.writeValue(response.getWriter(), result);
                
            } catch (Exception e) {
                System.err.println("Error retrieving incidents: " + e.getMessage());
                sendError(response, 500, "Failed to retrieve incidents");
            }
        }
        
        @Override
        protected void doOptions(HttpServletRequest request, HttpServletResponse response) {
            response.setHeader("Access-Control-Allow-Origin", "*");
            response.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
            response.setHeader("Access-Control-Allow-Headers", "Content-Type");
            response.setStatus(HttpServletResponse.SC_OK);
        }
        
        private void sendError(HttpServletResponse response, int status, String message) throws IOException {
            ObjectNode error = objectMapper.createObjectNode();
            error.put("status", "error");
            error.put("message", message);
            error.put("timestamp", Instant.now().toEpochMilli());
            
            response.setStatus(status);
            objectMapper.writeValue(response.getWriter(), error);
        }
        
        private Object convertToResponse(CyberIncident incident) {
            ObjectNode response = objectMapper.createObjectNode();
            response.put("incidentId", incident.getIncidentId());
            response.put("description", incident.getDescription());
            response.put("severity", incident.getSeverity().name());
            response.put("timestamp", incident.getTimestamp());
            response.put("reporter", incident.getReporter());
            return response;
        }
    }
    
    public static class IncidentRequest {
        public String description;
        public Severity severity;
        public String reporter;
    }
    
    private String generateIncidentId() {
        String dateStr = LocalDateTime.now().format(DATE_FORMAT);
        long counter = idCounter.getAndIncrement();
        return String.format("INC-%s-%03d", dateStr, counter % 1000);
    }
    
    public static void main(String[] args) {
        try {
            SimpleApiServer server = new SimpleApiServer(8080);
            server.start();
            server.join();
        } catch (Exception e) {
            e.printStackTrace();
            System.exit(1);
        }
    }
}