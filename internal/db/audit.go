package db

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
)

// AuditLogEntry represents a message publish audit log
type AuditLogEntry struct {
	ID          uuid.UUID `json:"id"`
	Timestamp   time.Time `json:"timestamp"`
	TenantID    uuid.UUID `json:"tenant_id"`
	Topic       string    `json:"topic"`
	MessageSize int       `json:"message_size"`
	Status      string    `json:"status"` // success, failed, rejected
	Error       *string   `json:"error,omitempty"`
	ClientIP    string    `json:"client_ip"`
}

// LogPublishAttempt logs a message publish attempt to the database
func (d *DB) LogPublishAttempt(ctx context.Context, tenantID uuid.UUID, topic string, messageSize int, status string, errorMsg *string, clientIP string) error {
	query := `
		INSERT INTO message_audit_log (tenant_id, topic, message_size, status, error, client_ip)
		VALUES ($1, $2, $3, $4, $5, $6)
	`

	_, err := d.Conn.ExecContext(ctx, query, tenantID, topic, messageSize, status, errorMsg, clientIP)
	if err != nil {
		// Log error but don't fail the publish operation
		slog.Error("Failed to log audit entry", "error", err)
		return fmt.Errorf("failed to log audit entry: %w", err)
	}

	return nil
}

// CreateAuditLogTable creates the audit log table if it doesn't exist
func (d *DB) CreateAuditLogTable(ctx context.Context) error {
	query := `
		CREATE TABLE IF NOT EXISTS message_audit_log (
			id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
			timestamp TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
			tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
			topic VARCHAR(255) NOT NULL,
			message_size INTEGER NOT NULL,
			status VARCHAR(50) NOT NULL,
			error TEXT,
			client_ip INET,
			created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
		);

		CREATE INDEX IF NOT EXISTS idx_audit_log_tenant ON message_audit_log(tenant_id);
		CREATE INDEX IF NOT EXISTS idx_audit_log_topic ON message_audit_log(topic);
		CREATE INDEX IF NOT EXISTS idx_audit_log_timestamp ON message_audit_log(timestamp);
		CREATE INDEX IF NOT EXISTS idx_audit_log_status ON message_audit_log(status);
	`

	_, err := d.Conn.ExecContext(ctx, query)
	if err != nil {
		return fmt.Errorf("failed to create audit log table: %w", err)
	}

	slog.Info("Audit log table created/verified")
	return nil
}

// GetAuditLogs retrieves audit logs for a tenant with optional filters
func (d *DB) GetAuditLogs(ctx context.Context, tenantID uuid.UUID, topic *string, status *string, limit int) ([]AuditLogEntry, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}

	query := `
		SELECT id, timestamp, tenant_id, topic, message_size, status, error, client_ip
		FROM message_audit_log
		WHERE tenant_id = $1
	`
	args := []interface{}{tenantID}
	argCount := 1

	if topic != nil {
		argCount++
		query += fmt.Sprintf(" AND topic = $%d", argCount)
		args = append(args, *topic)
	}

	if status != nil {
		argCount++
		query += fmt.Sprintf(" AND status = $%d", argCount)
		args = append(args, *status)
	}

	query += " ORDER BY timestamp DESC"
	argCount++
	query += fmt.Sprintf(" LIMIT $%d", argCount)
	args = append(args, limit)

	rows, err := d.Conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to get audit logs: %w", err)
	}
	defer rows.Close()

	var logs []AuditLogEntry
	for rows.Next() {
		var entry AuditLogEntry
		var errorStr *string
		err := rows.Scan(
			&entry.ID,
			&entry.Timestamp,
			&entry.TenantID,
			&entry.Topic,
			&entry.MessageSize,
			&entry.Status,
			&errorStr,
			&entry.ClientIP,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan audit log: %w", err)
		}
		entry.Error = errorStr
		logs = append(logs, entry)
	}

	return logs, rows.Err()
}
