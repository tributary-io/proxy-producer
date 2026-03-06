package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
)

// Schema represents a schema registry entry
type Schema struct {
	ID         uuid.UUID       `json:"id"`
	TenantID   uuid.UUID       `json:"tenant_id"`
	Name       string          `json:"name"`
	Format     string          `json:"format"`
	Definition json.RawMessage `json:"definition"`
	Version    int             `json:"version"`
	IsActive   bool            `json:"is_active"`
	CreatedAt  string          `json:"created_at"`
}

// GetSchemaByID retrieves a schema by its ID
func (d *DB) GetSchemaByID(ctx context.Context, schemaID uuid.UUID) (*Schema, error) {
	query := `
		SELECT id, tenant_id, name, format, definition, version, is_active, created_at
		FROM schemas
		WHERE id = $1 AND is_active = true
	`

	var schema Schema
	err := d.Conn.QueryRowContext(ctx, query, schemaID).Scan(
		&schema.ID,
		&schema.TenantID,
		&schema.Name,
		&schema.Format,
		&schema.Definition,
		&schema.Version,
		&schema.IsActive,
		&schema.CreatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get schema: %w", err)
	}

	return &schema, nil
}

// GetSchemaForTopic retrieves the schema associated with a topic
func (d *DB) GetSchemaForTopic(ctx context.Context, topicID uuid.UUID) (*Schema, error) {
	query := `
		SELECT s.id, s.tenant_id, s.name, s.format, s.definition, s.version, s.is_active, s.created_at
		FROM schemas s
		JOIN topics t ON t.schema_id = s.id
		WHERE t.id = $1 AND s.is_active = true
	`

	var schema Schema
	err := d.Conn.QueryRowContext(ctx, query, topicID).Scan(
		&schema.ID,
		&schema.TenantID,
		&schema.Name,
		&schema.Format,
		&schema.Definition,
		&schema.Version,
		&schema.IsActive,
		&schema.CreatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get schema for topic: %w", err)
	}

	return &schema, nil
}

// ValidateMessageAgainstSchema validates a message against a schema
// This is a basic implementation - full JSON Schema validation would require additional libraries
func (d *DB) ValidateMessageAgainstSchema(ctx context.Context, schemaID uuid.UUID, message []byte) error {
	schema, err := d.GetSchemaByID(ctx, schemaID)
	if err != nil {
		return fmt.Errorf("failed to get schema: %w", err)
	}
	if schema == nil {
		return fmt.Errorf("schema not found")
	}

	// Basic validation: check if message is valid JSON
	var msgObj interface{}
	if err := json.Unmarshal(message, &msgObj); err != nil {
		return fmt.Errorf("message is not valid JSON: %w", err)
	}

	// TODO: Implement full JSON Schema validation
	// This would require a library like github.com/xeipuuv/gojsonschema
	slog.Debug("Schema validation passed (basic JSON check)", "schema_id", schemaID, "format", schema.Format)
	return nil
}

// SchemaExists checks if a schema exists
func (d *DB) SchemaExists(ctx context.Context, schemaID uuid.UUID) (bool, error) {
	query := `SELECT EXISTS(SELECT 1 FROM schemas WHERE id = $1 AND is_active = true)`
	var exists bool
	err := d.Conn.QueryRowContext(ctx, query, schemaID).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("failed to check schema existence: %w", err)
	}
	return exists, nil
}
