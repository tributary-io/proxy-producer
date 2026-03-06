package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/tributary/proxy-producer/internal/db"
)

const (
	TenantIDContextKey   = "tenant_id"
	TenantSlugContextKey = "tenant_slug"
	KeyIDContextKey      = "key_id"
	ScopesContextKey     = "scopes"
)

// APIKeyInfo holds information about a validated API key
type APIKeyInfo struct {
	KeyID      string
	TenantID   string
	TenantSlug string
	Scopes     []string
	Name       string
	IsActive   bool
	ExpiresAt  *time.Time
}

// Validator handles API key validation with database and cache
type Validator struct {
	db    *db.DB
	cache *redis.Client
	ttl   time.Duration
}

// NewValidator creates a new API key validator
func NewValidator(database *db.DB, cache *redis.Client) *Validator {
	return &Validator{
		db:    database,
		cache: cache,
		ttl:   5 * time.Minute, // Cache valid keys for 5 minutes
	}
}

// HashKey creates a SHA-256 hash of the API key
func HashKey(key string) string {
	hash := sha256.Sum256([]byte(key))
	return hex.EncodeToString(hash[:])
}

// Middleware creates a Gin middleware for API key authentication
func (v *Validator) Middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		apiKey := c.GetHeader("X-API-KEY")
		if apiKey == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "Unauthorized - missing API key"})
			return
		}

		// Validate the API key
		ctx := c.Request.Context()
		tenant, err := v.validateKey(ctx, apiKey)
		if err != nil {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "Unauthorized - " + err.Error()})
			return
		}

		// Set tenant info in context
		c.Set(TenantIDContextKey, tenant.ID.String())
		c.Set(TenantSlugContextKey, tenant.Slug)

		// Update last used timestamp asynchronously
		go v.db.UpdateAPIKeyLastUsed(context.Background(), HashKey(apiKey))

		c.Next()
	}
}

// validateKey validates an API key against the database
func (v *Validator) validateKey(ctx context.Context, key string) (*db.Tenant, error) {
	if key == "" {
		return nil, errorString("API key is empty")
	}

	// Create hash for lookup
	keyHash := HashKey(key)

	// Query database using existing method
	tenant, err := v.db.GetTenantByAPIKey(ctx, keyHash)
	if err != nil {
		return nil, errorString("database error")
	}

	if tenant == nil {
		return nil, errorString("invalid API key")
	}

	return tenant, nil
}

// GetTenantID retrieves the tenant ID from the gin context
func GetTenantID(c *gin.Context) (uuid.UUID, bool) {
	val, exists := c.Get(TenantIDContextKey)
	if !exists {
		return uuid.UUID{}, false
	}
	tenantID, ok := val.(string)
	if !ok {
		return uuid.UUID{}, false
	}
	return uuid.Parse(tenantID)
}

// GetTenantSlug retrieves the tenant slug from the gin context
func GetTenantSlug(c *gin.Context) (string, bool) {
	val, exists := c.Get(TenantSlugContextKey)
	if !exists {
		return "", false
	}
	slug, ok := val.(string)
	return slug, ok
}

// SimpleAPIKeyMiddleware is a simple middleware for development/testing
// that validates against a static API key
func SimpleAPIKeyMiddleware(expectedKey string) gin.HandlerFunc {
	return func(c *gin.Context) {
		apiKey := c.GetHeader("X-API-KEY")
		if apiKey == "" || apiKey != expectedKey {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "Unauthorized"})
			return
		}
		c.Next()
	}
}

// APIKeyMiddleware is an alias for backward compatibility
// If a legacy API key is provided, uses simple middleware
func APIKeyMiddleware(expectedKey string) gin.HandlerFunc {
	// If a legacy API key is provided, use simple middleware
	if expectedKey != "" {
		return SimpleAPIKeyMiddleware(expectedKey)
	}
	// Otherwise return a placeholder that will fail
	return func(c *gin.Context) {
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
			"error": "Database-backed auth required - use Validator.Middleware()",
		})
	}
}

type errorString string

func (e errorString) Error() string {
	return string(e)
}
