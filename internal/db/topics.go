package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
)

// Topic represents a Kafka topic stored in the database
type Topic struct {
	ID             uuid.UUID       `json:"id"`
	TenantID       uuid.UUID       `json:"tenant_id"`
	Name           string          `json:"name"`
	FullName       string          `json:"full_name"`
	Partitions     int             `json:"partitions"`
	RetentionMs    int64           `json:"retention_ms"`
	RetentionBytes int64           `json:"retention_bytes"`
	Config         json.RawMessage `json:"config"`
	SchemaID       *uuid.UUID      `json:"schema_id,omitempty"`
	IsActive       bool            `json:"is_active"`
	CreatedAt      string          `json:"created_at"`
	UpdatedAt      string          `json:"updated_at"`
}

// CreateTopicRequest contains the data needed to create a topic
type CreateTopicRequest struct {
	TenantID       uuid.UUID
	Name           string
	FullName       string
	Partitions     int
	RetentionMs    int64
	RetentionBytes int64
	Config         map[string]interface{}
}

// CreateTopic inserts a new topic into the database
func (d *DB) CreateTopic(ctx context.Context, req CreateTopicRequest) (*Topic, error) {
	configJSON, err := json.Marshal(req.Config)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal config: %w", err)
	}

	query := `
		INSERT INTO topics (tenant_id, name, full_name, partitions, retention_ms, retention_bytes, config)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING id, tenant_id, name, full_name, partitions, retention_ms, retention_bytes, config, schema_id, is_active, created_at, updated_at
	`

	var topic Topic
	err = d.Conn.QueryRowContext(ctx, query,
		req.TenantID,
		req.Name,
		req.FullName,
		req.Partitions,
		req.RetentionMs,
		req.RetentionBytes,
		configJSON,
	).Scan(
		&topic.ID,
		&topic.TenantID,
		&topic.Name,
		&topic.FullName,
		&topic.Partitions,
		&topic.RetentionMs,
		&topic.RetentionBytes,
		&topic.Config,
		&topic.SchemaID,
		&topic.IsActive,
		&topic.CreatedAt,
		&topic.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to insert topic: %w", err)
	}

	slog.Info("Topic created in database", "topic_id", topic.ID, "name", topic.Name)
	return &topic, nil
}

// GetTopicByName retrieves a topic by tenant_id and name
func (d *DB) GetTopicByName(ctx context.Context, tenantID uuid.UUID, name string) (*Topic, error) {
	query := `
		SELECT id, tenant_id, name, full_name, partitions, retention_ms, retention_bytes, config, schema_id, is_active, created_at, updated_at
		FROM topics
		WHERE tenant_id = $1 AND name = $2 AND is_active = true
	`

	var topic Topic
	err := d.Conn.QueryRowContext(ctx, query, tenantID, name).Scan(
		&topic.ID,
		&topic.TenantID,
		&topic.Name,
		&topic.FullName,
		&topic.Partitions,
		&topic.RetentionMs,
		&topic.RetentionBytes,
		&topic.Config,
		&topic.SchemaID,
		&topic.IsActive,
		&topic.CreatedAt,
		&topic.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get topic: %w", err)
	}

	return &topic, nil
}

// GetTopicByFullName retrieves a topic by its full name (tenant_slug.topic_name)
func (d *DB) GetTopicByFullName(ctx context.Context, fullName string) (*Topic, error) {
	query := `
		SELECT id, tenant_id, name, full_name, partitions, retention_ms, retention_bytes, config, schema_id, is_active, created_at, updated_at
		FROM topics
		WHERE full_name = $1 AND is_active = true
	`

	var topic Topic
	err := d.Conn.QueryRowContext(ctx, query, fullName).Scan(
		&topic.ID,
		&topic.TenantID,
		&topic.Name,
		&topic.FullName,
		&topic.Partitions,
		&topic.RetentionMs,
		&topic.RetentionBytes,
		&topic.Config,
		&topic.SchemaID,
		&topic.IsActive,
		&topic.CreatedAt,
		&topic.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get topic: %w", err)
	}

	return &topic, nil
}

// ListTopics retrieves all topics for a tenant
func (d *DB) ListTopics(ctx context.Context, tenantID uuid.UUID) ([]Topic, error) {
	query := `
		SELECT id, tenant_id, name, full_name, partitions, retention_ms, retention_bytes, config, schema_id, is_active, created_at, updated_at
		FROM topics
		WHERE tenant_id = $1 AND is_active = true
		ORDER BY created_at DESC
	`

	rows, err := d.Conn.QueryContext(ctx, query, tenantID)
	if err != nil {
		return nil, fmt.Errorf("failed to list topics: %w", err)
	}
	defer rows.Close()

	var topics []Topic
	for rows.Next() {
		var topic Topic
		err := rows.Scan(
			&topic.ID,
			&topic.TenantID,
			&topic.Name,
			&topic.FullName,
			&topic.Partitions,
			&topic.RetentionMs,
			&topic.RetentionBytes,
			&topic.Config,
			&topic.SchemaID,
			&topic.IsActive,
			&topic.CreatedAt,
			&topic.UpdatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan topic: %w", err)
		}
		topics = append(topics, topic)
	}

	return topics, rows.Err()
}

// ListAllTopics retrieves all topics (for sync utility)
func (d *DB) ListAllTopics(ctx context.Context) ([]Topic, error) {
	query := `
		SELECT id, tenant_id, name, full_name, partitions, retention_ms, retention_bytes, config, schema_id, is_active, created_at, updated_at
		FROM topics
		WHERE is_active = true
		ORDER BY created_at DESC
	`

	rows, err := d.Conn.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to list topics: %w", err)
	}
	defer rows.Close()

	var topics []Topic
	for rows.Next() {
		var topic Topic
		err := rows.Scan(
			&topic.ID,
			&topic.TenantID,
			&topic.Name,
			&topic.FullName,
			&topic.Partitions,
			&topic.RetentionMs,
			&topic.RetentionBytes,
			&topic.Config,
			&topic.SchemaID,
			&topic.IsActive,
			&topic.CreatedAt,
			&topic.UpdatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan topic: %w", err)
		}
		topics = append(topics, topic)
	}

	return topics, rows.Err()
}

// TopicExists checks if a topic exists for a tenant
func (d *DB) TopicExists(ctx context.Context, tenantID uuid.UUID, name string) (bool, error) {
	query := `SELECT EXISTS(SELECT 1 FROM topics WHERE tenant_id = $1 AND name = $2)`
	var exists bool
	err := d.Conn.QueryRowContext(ctx, query, tenantID, name).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("failed to check topic existence: %w", err)
	}
	return exists, nil
}

// UpdateTopicConfig updates the config of a topic
func (d *DB) UpdateTopicConfig(ctx context.Context, topicID uuid.UUID, config map[string]interface{}) error {
	configJSON, err := json.Marshal(config)
	if err != nil {
		return fmt.Errorf("failed to marshal config: %w", err)
	}

	query := `UPDATE topics SET config = $1 WHERE id = $2`
	_, err = d.Conn.ExecContext(ctx, query, configJSON, topicID)
	if err != nil {
		return fmt.Errorf("failed to update topic config: %w", err)
	}

	return nil
}

// SoftDeleteTopic marks a topic as inactive
func (d *DB) SoftDeleteTopic(ctx context.Context, tenantID uuid.UUID, name string) error {
	query := `UPDATE topics SET is_active = false WHERE tenant_id = $1 AND name = $2`
	_, err := d.Conn.ExecContext(ctx, query, tenantID, name)
	if err != nil {
		return fmt.Errorf("failed to delete topic: %w", err)
	}
	return nil
}
