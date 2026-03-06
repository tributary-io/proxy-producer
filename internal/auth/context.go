package auth

import (
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

const (
	TenantIDContextKey   = "tenant_id"
	TenantSlugContextKey = "tenant_slug"
)

// GetTenantID retrieves the tenant ID from the gin context
// Returns the tenant ID as uuid.UUID and a boolean indicating if it exists
func GetTenantID(c *gin.Context) (uuid.UUID, bool) {
	val, exists := c.Get(TenantIDContextKey)
	if !exists {
		return uuid.UUID{}, false
	}
	
	switch v := val.(type) {
	case uuid.UUID:
		return v, true
	case string:
		tenantID, err := uuid.Parse(v)
		if err != nil {
			return uuid.UUID{}, false
		}
		return tenantID, true
	default:
		return uuid.UUID{}, false
	}
}

// GetTenantSlug retrieves the tenant slug from the gin context
// Returns the tenant slug as string and a boolean indicating if it exists
func GetTenantSlug(c *gin.Context) (string, bool) {
	val, exists := c.Get(TenantSlugContextKey)
	if !exists {
		return "", false
	}
	
	slug, ok := val.(string)
	return slug, ok
}

// SetTenantContext sets both tenant_id and tenant_slug in the gin context
// This is used by middleware after successful authentication
func SetTenantContext(c *gin.Context, tenantID uuid.UUID, tenantSlug string) {
	c.Set(TenantIDContextKey, tenantID.String())
	c.Set(TenantSlugContextKey, tenantSlug)
}

// GetScopes retrieves the scopes from the gin context
// Returns the scopes as []string and a boolean indicating if they exist
func GetScopes(c *gin.Context) ([]string, bool) {
	val, exists := c.Get("scopes")
	if !exists {
		return nil, false
	}
	
	scopes, ok := val.([]string)
	return scopes, ok
}
