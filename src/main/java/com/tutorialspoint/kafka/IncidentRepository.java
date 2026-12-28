package com.tutorialspoint.kafka;

import com.tutorialspoint.incident.IncidentProtos.CyberIncident;
import com.tutorialspoint.incident.IncidentProtos.CyberIncident.Severity;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Repository class for managing cyber incident data in SQLite database
 */
public class IncidentRepository {
    
    private static final String INSERT_INCIDENT = 
        "INSERT OR IGNORE INTO incidents (incident_id, description, severity, timestamp, reporter) VALUES (?, ?, ?, ?, ?)";
    
    private static final String SELECT_ALL_INCIDENTS = 
        "SELECT incident_id, description, severity, timestamp, reporter FROM incidents ORDER BY timestamp DESC";
    
    private static final String SELECT_INCIDENT_BY_ID = 
        "SELECT incident_id, description, severity, timestamp, reporter FROM incidents WHERE incident_id = ?";
    
    private static final String SELECT_INCIDENTS_BY_SEVERITY = 
        "SELECT incident_id, description, severity, timestamp, reporter FROM incidents WHERE severity = ? ORDER BY timestamp DESC";
    
    private static final String UPDATE_INCIDENT = 
        "UPDATE incidents SET description = ?, severity = ?, timestamp = ?, reporter = ? WHERE incident_id = ?";
    
    private static final String DELETE_INCIDENT = 
        "DELETE FROM incidents WHERE incident_id = ?";
    
    private static final String COUNT_INCIDENTS_BY_ID = 
        "SELECT COUNT(*) FROM incidents WHERE incident_id = ?";

    /**
     * Save an incident to the database
     * @param incident The cyber incident to save
     * @return true if the incident was saved, false if it already exists (duplicate)
     */
    public boolean saveIncident(CyberIncident incident) {
        try (Connection conn = DatabaseSetup.getConnection();
             PreparedStatement stmt = conn.prepareStatement(INSERT_INCIDENT)) {
            
            stmt.setString(1, incident.getIncidentId());
            stmt.setString(2, incident.getDescription());
            stmt.setString(3, incident.getSeverity().name());
            stmt.setLong(4, incident.getTimestamp());
            stmt.setString(5, incident.getReporter());
            
            int rowsAffected = stmt.executeUpdate();
            return rowsAffected > 0;
            
        } catch (SQLException e) {
            throw new RuntimeException("Error saving incident: " + incident.getIncidentId(), e);
        }
    }

    /**
     * Find an incident by its ID
     * @param incidentId The incident ID to search for
     * @return Optional containing the incident if found, empty otherwise
     */
    public Optional<CyberIncident> findById(String incidentId) {
        try (Connection conn = DatabaseSetup.getConnection();
             PreparedStatement stmt = conn.prepareStatement(SELECT_INCIDENT_BY_ID)) {
            
            stmt.setString(1, incidentId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(buildIncidentFromResultSet(rs));
                }
                return Optional.empty();
            }
            
        } catch (SQLException e) {
            throw new RuntimeException("Error finding incident by ID: " + incidentId, e);
        }
    }

    /**
     * Get all incidents from the database
     * @return List of all incidents ordered by timestamp (newest first)
     */
    public List<CyberIncident> findAll() {
        List<CyberIncident> incidents = new ArrayList<>();
        
        try (Connection conn = DatabaseSetup.getConnection();
             PreparedStatement stmt = conn.prepareStatement(SELECT_ALL_INCIDENTS);
             ResultSet rs = stmt.executeQuery()) {
            
            while (rs.next()) {
                incidents.add(buildIncidentFromResultSet(rs));
            }
            
        } catch (SQLException e) {
            throw new RuntimeException("Error retrieving all incidents", e);
        }
        
        return incidents;
    }

    /**
     * Find incidents by severity level
     * @param severity The severity level to filter by
     * @return List of incidents with the specified severity
     */
    public List<CyberIncident> findBySeverity(Severity severity) {
        List<CyberIncident> incidents = new ArrayList<>();
        
        try (Connection conn = DatabaseSetup.getConnection();
             PreparedStatement stmt = conn.prepareStatement(SELECT_INCIDENTS_BY_SEVERITY)) {
            
            stmt.setString(1, severity.name());
            
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    incidents.add(buildIncidentFromResultSet(rs));
                }
            }
            
        } catch (SQLException e) {
            throw new RuntimeException("Error finding incidents by severity: " + severity, e);
        }
        
        return incidents;
    }

    /**
     * Update an existing incident
     * @param incident The incident with updated information
     * @return true if the incident was updated, false if not found
     */
    public boolean updateIncident(CyberIncident incident) {
        try (Connection conn = DatabaseSetup.getConnection();
             PreparedStatement stmt = conn.prepareStatement(UPDATE_INCIDENT)) {
            
            stmt.setString(1, incident.getDescription());
            stmt.setString(2, incident.getSeverity().name());
            stmt.setLong(3, incident.getTimestamp());
            stmt.setString(4, incident.getReporter());
            stmt.setString(5, incident.getIncidentId());
            
            int rowsAffected = stmt.executeUpdate();
            return rowsAffected > 0;
            
        } catch (SQLException e) {
            throw new RuntimeException("Error updating incident: " + incident.getIncidentId(), e);
        }
    }

    /**
     * Delete an incident by ID
     * @param incidentId The ID of the incident to delete
     * @return true if the incident was deleted, false if not found
     */
    public boolean deleteIncident(String incidentId) {
        try (Connection conn = DatabaseSetup.getConnection();
             PreparedStatement stmt = conn.prepareStatement(DELETE_INCIDENT)) {
            
            stmt.setString(1, incidentId);
            
            int rowsAffected = stmt.executeUpdate();
            return rowsAffected > 0;
            
        } catch (SQLException e) {
            throw new RuntimeException("Error deleting incident: " + incidentId, e);
        }
    }

    /**
     * Check if an incident with the given ID already exists
     * @param incidentId The incident ID to check
     * @return true if the incident exists, false otherwise
     */
    public boolean existsById(String incidentId) {
        try (Connection conn = DatabaseSetup.getConnection();
             PreparedStatement stmt = conn.prepareStatement(COUNT_INCIDENTS_BY_ID)) {
            
            stmt.setString(1, incidentId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getInt(1) > 0;
                }
                return false;
            }
            
        } catch (SQLException e) {
            throw new RuntimeException("Error checking if incident exists: " + incidentId, e);
        }
    }

    /**
     * Build a CyberIncident object from a ResultSet
     */
    private CyberIncident buildIncidentFromResultSet(ResultSet rs) throws SQLException {
        return CyberIncident.newBuilder()
                .setIncidentId(rs.getString("incident_id"))
                .setDescription(rs.getString("description"))
                .setSeverity(Severity.valueOf(rs.getString("severity")))
                .setTimestamp(rs.getLong("timestamp"))
                .setReporter(rs.getString("reporter"))
                .build();
    }
}