/**
 * Cyber Incident Reporter Frontend Application
 * Handles form submission, validation, and incident list management
 */

class IncidentReporter {
    constructor() {
        this.apiBaseUrl = '/incidents';
        this.init();
    }

    /**
     * Initialize the application
     */
    init() {
        this.bindEventListeners();
        this.loadIncidents();
        this.updateCharacterCount();
    }

    /**
     * Bind event listeners to DOM elements
     */
    bindEventListeners() {
        // Form submission
        const form = document.getElementById('incident-form');
        form.addEventListener('submit', (e) => this.handleFormSubmit(e));

        // Form reset
        const resetBtn = document.getElementById('reset-btn');
        resetBtn.addEventListener('click', () => this.handleFormReset());

        // Character counter for description
        const descriptionField = document.getElementById('description');
        descriptionField.addEventListener('input', () => this.updateCharacterCount());

        // Severity filter
        const severityFilter = document.getElementById('severity-filter');
        severityFilter.addEventListener('change', () => this.loadIncidents());

        // Refresh button
        const refreshBtn = document.getElementById('refresh-btn');
        refreshBtn.addEventListener('click', () => this.loadIncidents());

        // Real-time form validation
        const requiredFields = ['description', 'severity'];
        requiredFields.forEach(fieldId => {
            const field = document.getElementById(fieldId);
            field.addEventListener('blur', () => this.validateField(field));
            field.addEventListener('input', () => this.clearFieldError(field));
        });
    }

    /**
     * Handle form submission
     */
    async handleFormSubmit(event) {
        event.preventDefault();
        
        const submitBtn = document.getElementById('submit-btn');
        const originalText = submitBtn.textContent;
        
        try {
            // Disable submit button and show loading state
            submitBtn.disabled = true;
            submitBtn.textContent = 'Submitting...';
            
            // Clear previous messages
            this.clearMessages();
            
            // Validate form
            if (!this.validateForm()) {
                return;
            }
            
            // Get form data
            const formData = this.getFormData();
            
            // Submit incident
            const response = await this.submitIncident(formData);
            
            if (response.status === 'success') {
                this.showSuccessMessage(`Incident submitted successfully! ID: ${response.incidentId}`);
                this.resetForm();
                this.loadIncidents(); // Refresh the incident list
            } else {
                throw new Error(response.message || 'Unknown error occurred');
            }
            
        } catch (error) {
            console.error('Error submitting incident:', error);
            this.showErrorMessage(this.getErrorMessage(error));
        } finally {
            // Re-enable submit button
            submitBtn.disabled = false;
            submitBtn.textContent = originalText;
        }
    }

    /**
     * Handle form reset
     */
    handleFormReset() {
        this.clearMessages();
        this.updateCharacterCount();
        this.clearAllFieldErrors();
    }

    /**
     * Get form data as an object
     */
    getFormData() {
        const form = document.getElementById('incident-form');
        const formData = new FormData(form);
        
        return {
            description: formData.get('description').trim(),
            severity: formData.get('severity'),
            reporter: formData.get('reporter').trim() || null
        };
    }

    /**
     * Validate the entire form
     */
    validateForm() {
        let isValid = true;
        
        // Validate description
        const description = document.getElementById('description');
        if (!this.validateField(description)) {
            isValid = false;
        }
        
        // Validate severity
        const severity = document.getElementById('severity');
        if (!this.validateField(severity)) {
            isValid = false;
        }
        
        // Validate reporter email if provided
        const reporter = document.getElementById('reporter');
        if (reporter.value.trim() && !this.isValidEmail(reporter.value.trim())) {
            this.showFieldError(reporter, 'Please enter a valid email address');
            isValid = false;
        }
        
        return isValid;
    }

    /**
     * Validate individual field
     */
    validateField(field) {
        const value = field.value.trim();
        
        switch (field.id) {
            case 'description':
                if (!value) {
                    this.showFieldError(field, 'Description is required');
                    return false;
                }
                if (value.length > 1000) {
                    this.showFieldError(field, 'Description cannot exceed 1000 characters');
                    return false;
                }
                break;
                
            case 'severity':
                if (!value) {
                    this.showFieldError(field, 'Severity level is required');
                    return false;
                }
                break;
        }
        
        this.clearFieldError(field);
        return true;
    }

    /**
     * Show field-specific error
     */
    showFieldError(field, message) {
        this.clearFieldError(field);
        
        field.style.borderColor = '#e74c3c';
        
        const errorDiv = document.createElement('div');
        errorDiv.className = 'field-error';
        errorDiv.style.color = '#e74c3c';
        errorDiv.style.fontSize = '0.9rem';
        errorDiv.style.marginTop = '5px';
        errorDiv.textContent = message;
        
        field.parentNode.appendChild(errorDiv);
    }

    /**
     * Clear field-specific error
     */
    clearFieldError(field) {
        field.style.borderColor = '#ddd';
        
        const existingError = field.parentNode.querySelector('.field-error');
        if (existingError) {
            existingError.remove();
        }
    }

    /**
     * Clear all field errors
     */
    clearAllFieldErrors() {
        const errorElements = document.querySelectorAll('.field-error');
        errorElements.forEach(error => error.remove());
        
        const fields = document.querySelectorAll('input, select, textarea');
        fields.forEach(field => {
            field.style.borderColor = '#ddd';
        });
    }

    /**
     * Update character count for description field
     */
    updateCharacterCount() {
        const description = document.getElementById('description');
        const charCount = document.getElementById('char-count');
        const count = description.value.length;
        
        charCount.textContent = count;
        
        // Change color based on character count
        if (count > 900) {
            charCount.style.color = '#e74c3c';
        } else if (count > 800) {
            charCount.style.color = '#f39c12';
        } else {
            charCount.style.color = '#666';
        }
    }

    /**
     * Submit incident to the API
     */
    async submitIncident(incidentData) {
        const response = await fetch(this.apiBaseUrl, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
            },
            body: JSON.stringify(incidentData)
        });
        
        if (!response.ok) {
            const errorData = await response.json().catch(() => ({}));
            throw new Error(errorData.message || `HTTP ${response.status}: ${response.statusText}`);
        }
        
        return await response.json();
    }

    /**
     * Load incidents from the API
     */
    async loadIncidents() {
        const loading = document.getElementById('loading');
        const table = document.getElementById('incidents-table');
        const emptyState = document.getElementById('empty-state');
        
        try {
            // Show loading state
            loading.classList.remove('hidden');
            table.style.display = 'none';
            emptyState.classList.add('hidden');
            
            // Get filter value
            const severityFilter = document.getElementById('severity-filter').value;
            
            // Build URL with filter
            let url = this.apiBaseUrl;
            if (severityFilter) {
                url += `?severity=${encodeURIComponent(severityFilter)}`;
            }
            
            // Fetch incidents
            const response = await fetch(url);
            
            if (!response.ok) {
                throw new Error(`HTTP ${response.status}: ${response.statusText}`);
            }
            
            const data = await response.json();
            
            // Update the incidents table
            this.updateIncidentsTable(data.incidents || []);
            
        } catch (error) {
            console.error('Error loading incidents:', error);
            this.showErrorMessage('Failed to load incidents. Please try again.');
            
            // Show empty state on error
            this.updateIncidentsTable([]);
        } finally {
            // Hide loading state
            loading.classList.add('hidden');
        }
    }

    /**
     * Update the incidents table with data
     */
    updateIncidentsTable(incidents) {
        const tbody = document.getElementById('incidents-tbody');
        const table = document.getElementById('incidents-table');
        const emptyState = document.getElementById('empty-state');
        
        // Clear existing rows
        tbody.innerHTML = '';
        
        if (incidents.length === 0) {
            // Show empty state
            table.style.display = 'none';
            emptyState.classList.remove('hidden');
            return;
        }
        
        // Show table and hide empty state
        table.style.display = 'table';
        emptyState.classList.add('hidden');
        
        // Populate table rows
        incidents.forEach(incident => {
            const row = this.createIncidentRow(incident);
            tbody.appendChild(row);
        });
    }

    /**
     * Create a table row for an incident
     */
    createIncidentRow(incident) {
        const row = document.createElement('tr');
        
        // Incident ID
        const idCell = document.createElement('td');
        idCell.textContent = incident.incidentId;
        idCell.style.fontFamily = 'monospace';
        idCell.style.fontWeight = '600';
        row.appendChild(idCell);
        
        // Severity with badge
        const severityCell = document.createElement('td');
        const severityBadge = document.createElement('span');
        severityBadge.className = `severity-badge severity-${incident.severity.toLowerCase()}`;
        severityBadge.textContent = incident.severity;
        severityCell.appendChild(severityBadge);
        row.appendChild(severityCell);
        
        // Description
        const descCell = document.createElement('td');
        descCell.className = 'description-cell';
        descCell.textContent = incident.description;
        descCell.title = incident.description; // Show full text on hover
        row.appendChild(descCell);
        
        // Reporter
        const reporterCell = document.createElement('td');
        reporterCell.textContent = incident.reporter || 'Anonymous';
        row.appendChild(reporterCell);
        
        // Timestamp
        const timestampCell = document.createElement('td');
        timestampCell.className = 'timestamp-cell';
        timestampCell.textContent = this.formatTimestamp(incident.timestamp);
        timestampCell.title = new Date(incident.timestamp).toLocaleString(); // Full timestamp on hover
        row.appendChild(timestampCell);
        
        return row;
    }

    /**
     * Format timestamp for display
     */
    formatTimestamp(timestamp) {
        const date = new Date(timestamp);
        const now = new Date();
        const diffMs = now - date;
        const diffMins = Math.floor(diffMs / 60000);
        const diffHours = Math.floor(diffMs / 3600000);
        const diffDays = Math.floor(diffMs / 86400000);
        
        if (diffMins < 1) {
            return 'Just now';
        } else if (diffMins < 60) {
            return `${diffMins}m ago`;
        } else if (diffHours < 24) {
            return `${diffHours}h ago`;
        } else if (diffDays < 7) {
            return `${diffDays}d ago`;
        } else {
            return date.toLocaleDateString();
        }
    }

    /**
     * Reset the form
     */
    resetForm() {
        const form = document.getElementById('incident-form');
        form.reset();
        this.clearAllFieldErrors();
        this.updateCharacterCount();
    }

    /**
     * Show success message
     */
    showSuccessMessage(message) {
        const messageArea = document.getElementById('message-area');
        messageArea.className = 'message-area success';
        messageArea.textContent = message;
        
        // Auto-hide after 5 seconds
        setTimeout(() => {
            this.clearMessages();
        }, 5000);
    }

    /**
     * Show error message
     */
    showErrorMessage(message) {
        const messageArea = document.getElementById('message-area');
        messageArea.className = 'message-area error';
        messageArea.textContent = message;
    }

    /**
     * Clear all messages
     */
    clearMessages() {
        const messageArea = document.getElementById('message-area');
        messageArea.className = 'message-area';
        messageArea.textContent = '';
    }

    /**
     * Get user-friendly error message
     */
    getErrorMessage(error) {
        if (error.message.includes('Failed to fetch')) {
            return 'Unable to connect to the server. Please check your connection and try again.';
        } else if (error.message.includes('400')) {
            return 'Invalid input data. Please check your form and try again.';
        } else if (error.message.includes('500')) {
            return 'Server error occurred. Please try again later.';
        } else {
            return error.message || 'An unexpected error occurred. Please try again.';
        }
    }

    /**
     * Validate email format
     */
    isValidEmail(email) {
        const emailRegex = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
        return emailRegex.test(email);
    }
}

// Initialize the application when DOM is loaded
document.addEventListener('DOMContentLoaded', () => {
    new IncidentReporter();
});