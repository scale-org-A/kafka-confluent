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
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;

import java.io.IOException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

public class SimpleIncidentServer {
    private final Server server;
    private final IncidentRepository repository;
    private final ObjectMapper objectMapper;
    
    private static final AtomicLong idCounter = new AtomicLong(1);
    private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ofPattern("yyyyMMdd");
    
    public SimpleIncidentServer(int port) {
        this.server = new Server(port);
        this.repository = new IncidentRepository();
        this.objectMapper = new ObjectMapper();
        setupServlets();
    }
    
    private void setupServlets() {
        ServletContextHandler context = new ServletContextHandler(ServletContextHandler.SESSIONS);
        context.setContextPath("/");
        context.addServlet(new ServletHolder(new SimpleIncidentServlet()), "/incidents");
        server.setHandler(context);
    }
    
    public void start() throws Exception {
        server.start();
        System.out.println("Simple Incident Server started on port " + server.getURI().getPort());
    }
    
    public void join() throws InterruptedException {
        server.join();
    }
    
    private class SimpleIncidentServlet extends HttpServlet {
        @Override
        protected void doPost(HttpServletRequest request, HttpServletResponse response) 
                throws ServletException, IOException {
            
            response.setContentType("application/json");
            response.setCharacterEncoding("UTF-8");
            response.setHeader("Access-Control-Allow-Origin", "*");
            
            try {
                IncidentRequest incidentRequest = objectMapper.readValue(
                    request.getInputStream(), IncidentRequest.class);
                
                String incidentId = generateIncidentId();
                CyberIncident incident = CyberIncident.newBuilder()
                        .setIncidentId(incidentId)
                        .setDescription(incidentRequest.description)
                        .setSeverity(incidentRequest.severity)
                        .setTimestamp(Instant.now().toEpochMilli())
                        .setReporter(incidentRequest.reporter != null ? incidentRequest.reporter : "")
                        .build();
                
                System.out.println("Saving incident: " + incidentId);
                boolean saved = repository.saveIncident(incident);
                System.out.println("Incident saved: " + saved);
                
                ObjectNode successResponse = objectMapper.createObjectNode();
                successResponse.put("status", "success");
                successResponse.put("message", "Incident submitted successfully");
                successResponse.put("incidentId", incidentId);
                
                response.setStatus(HttpServletResponse.SC_CREATED);
                objectMapper.writeValue(response.getWriter(), successResponse);
                
            } catch (Exception e) {
                System.err.println("Error: " + e.getMessage());
                e.printStackTrace();
                response.setStatus(HttpServletResponse.SC_INTERNAL_SERVER_ERROR);
            }
        }
        
        @Override
        protected void doGet(HttpServletRequest request, HttpServletResponse response) 
                throws ServletException, IOException {
            
            response.setContentType("application/json");
            response.setCharacterEncoding("UTF-8");
            response.setHeader("Access-Control-Allow-Origin", "*");
            
            try {
                List<CyberIncident> incidents = repository.findAll();
                
                ObjectNode responseData = objectMapper.createObjectNode();
                responseData.put("count", incidents.size());
                responseData.set("incidents", objectMapper.valueToTree(incidents.stream()
                    .map(this::convertToResponse).toArray()));
                
                response.setStatus(HttpServletResponse.SC_OK);
                objectMapper.writeValue(response.getWriter(), responseData);
                
            } catch (Exception e) {
                System.err.println("Error retrieving incidents: " + e.getMessage());
                response.setStatus(HttpServletResponse.SC_INTERNAL_SERVER_ERROR);
            }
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
            SimpleIncidentServer server = new SimpleIncidentServer(8080);
            server.start();
            server.join();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}