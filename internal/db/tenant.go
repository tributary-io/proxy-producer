package db

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/google/uuid"
)

// Tenant represents a tenant in the system
type Tenant struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Slug      string    `json:"slug"`
	Plan      string    `json:"plan"`
	Config    []byte    `json:"config"`
	CreatedAt string    `json:"created_at"`
	UpdatedAt string    `json:"updated_at"`
}

// GetTenantByID retrieves a tenant by ID
func (d *DB) GetTenantByID(ctx context.Context, tenantID uuid.UUID) (*Tenant, error) {
	query := `
		SELECT id, name, slug, plan, config, created_at, updated_at
		FROM tenants
		WHERE id = $1
	`

	var tenant Tenant
	err := d.Conn.QueryRowContext(ctx, query, tenantID).Scan(
		&tenant.ID,
		&tenant.Name,
		&tenant.Slug,
		&tenant.Plan,
		&tenant.Config,
		&tenant.CreatedAt,
		&tenant.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get tenant: %w", err)
	}

	return &tenant, nil
}

// GetTenantBySlug retrieves a tenant by slug
func (d *DB) GetTenantBySlug(ctx context.Context, slug string) (*Tenant, error) {
	query := `
		SELECT id, name, slug, plan, config, created_at, updated_at
		FROM tenants
		WHERE slug = $1
	`

	var tenant Tenant
	err := d.Conn.QueryRowContext(ctx, query, slug).Scan(
		&tenant.ID,
		&tenant.Name,
		&tenant.Slug,
		&tenant.Plan,
		&tenant.Config,
		&tenant.CreatedAt,
		&tenant.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get tenant: %w", err)
	}

	return &tenant, nil
}

// GetTenantByAPIKey retrieves a tenant by API key hash
func (d *DB) GetTenantByAPIKey(ctx context.Context, keyHash string) (*Tenant, error) {
	query := `
		SELECT t.id, t.name, t.slug, t.plan, t.config, t.created_at, t.updated_at
		FROM tenants t
		JOIN api_keys ak ON ak.tenant_id = t.id
		WHERE ak.key_hash = $1 AND ak.is_active = true
		AND (ak.expires_at IS NULL OR ak.expires_at > NOW())
	`

	var tenant Tenant
	err := d.Conn.QueryRowContext(ctx, query, keyHash).Scan(
		&tenant.ID,
		&tenant.Name,
		&tenant.Slug,
		&tenant.Plan,
		&tenant.Config,
		&tenant.CreatedAt,
		&tenant.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get tenant by API key: %w", err)
	}

	return &tenant, nil
}

// UpdateAPIKeyLastUsed updates the last_used_at timestamp for an API key
func (d *DB) UpdateAPIKeyLastUsed(ctx context.Context, keyHash string) error {
	query := `UPDATE api_keys SET last_used_at = NOW() WHERE key_hash = $1`
	_, err := d.Conn.ExecContext(ctx, query, keyHash)
	if err != nil {
		return fmt.Errorf("failed to update API key last used: %w", err)
	}
	return nil
}
