package com.tutorialspoint.kafka;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * Database setup utility for creating SQLite database and incidents table
 */
public class DatabaseSetup {
    
    private static String DB_URL = "jdbc:sqlite:" + System.getenv().getOrDefault("DATABASE_PATH", "incidents.db");
    
    private static final String CREATE_INCIDENTS_TABLE = 
        "CREATE TABLE IF NOT EXISTS incidents (" +
        "incident_id VARCHAR(50) PRIMARY KEY, " +
        "description TEXT NOT NULL, " +
        "severity VARCHAR(10) NOT NULL, " +
        "timestamp BIGINT NOT NULL, " +
        "reporter VARCHAR(100), " +
        "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP" +
        ")";
    
    /**
     * Initialize the database and create the incidents table
     */
    public static void initializeDatabase() {
        try (Connection conn = DriverManager.getConnection(DB_URL);
             Statement stmt = conn.createStatement()) {
            
            // Create the incidents table
            stmt.execute(CREATE_INCIDENTS_TABLE);
            System.out.println("Database initialized successfully. Incidents table created.");
            
        } catch (SQLException e) {
            System.err.println("Error initializing database: " + e.getMessage());
            throw new RuntimeException("Failed to initialize database", e);
        }
    }
    
    /**
     * Get a database connection
     */
    public static Connection getConnection() throws SQLException {
        return DriverManager.getConnection(DB_URL);
    }
    
    /**
     * Set the database URL (useful for testing)
     */
    public static void setDatabaseUrl(String url) {
        DB_URL = url;
    }
    
    /**
     * Reset to default database URL
     */
    public static void resetDatabaseUrl() {
        DB_URL = "jdbc:sqlite:incidents.db";
    }
    
    /**
     * Main method for standalone database setup
     */
    public static void main(String[] args) {
        initializeDatabase();
    }
}