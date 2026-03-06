package main

import (
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/lib/pq"
	"github.com/tributary/proxy-producer/internal/auth"
	_ "github.com/lib/pq"
)

// generateRandomString generates a cryptographically secure random string
// using base64 URL encoding which is URL-safe
func generateRandomString(length int) (string, error) {
	// Calculate bytes needed for base64 encoding
	// base64 produces 4 chars for every 3 bytes, so we need length * 3 / 4 bytes
	byteLen := (length * 3) / 4
	if (length*3)%4 != 0 {
		byteLen++
	}
	
	bytes := make([]byte, byteLen)
	if _, err := rand.Read(bytes); err != nil {
		return "", fmt.Errorf("failed to generate random bytes: %w", err)
	}
	
	// Encode to base64 URL-safe (no padding)
	encoded := base64.URLEncoding.EncodeToString(bytes)
	
	// Remove padding and trim to desired length
	encoded = strings.TrimRight(encoded, "=")
	if len(encoded) > length {
		encoded = encoded[:length]
	}
	
	return encoded, nil
}

// generateAPIKey generates a new API key with the format trib_live_<32-char-safe>
func generateAPIKey() (string, error) {
	randomPart, err := generateRandomString(32)
	if err != nil {
		return "", err
	}
	
	return fmt.Sprintf("trib_live_%s", randomPart), nil
}

func main() {
	var (
		tenantID  = flag.String("tenant", "", "Tenant ID (UUID)")
		name      = flag.String("name", "", "Name/description for the API key")
		scopes    = flag.String("scopes", "publish:*", "Comma-separated scopes")
		expires   = flag.String("expires", "", "Expiration date (RFC3339 format, e.g., 2025-12-31T23:59:59Z)")
		dbHost    = flag.String("db-host", getEnv("DB_HOST", "localhost"), "Database host")
		dbPort    = flag.String("db-port", getEnv("DB_PORT", "5432"), "Database port")
		dbUser    = flag.String("db-user", getEnv("DB_USER", "tributary"), "Database user")
		dbPass    = flag.String("db-password", getEnv("DB_PASSWORD", "tributary_dev"), "Database password")
		dbName    = flag.String("db-name", getEnv("DB_NAME", "tributary"), "Database name")
	)
	flag.Parse()

	// Validate required flags
	if *tenantID == "" {
		log.Fatal("Error: -tenant is required")
	}
	if *name == "" {
		log.Fatal("Error: -name is required")
	}

	// Parse expiration if provided
	var expiresAt *time.Time
	if *expires != "" {
		t, err := time.Parse(time.RFC3339, *expires)
		if err != nil {
			log.Fatalf("Error: invalid expiration date format: %v", err)
		}
		expiresAt = &t
	}

	// Generate the API key
	apiKey, err := generateAPIKey()
	if err != nil {
		log.Fatalf("Error: failed to generate API key: %v", err)
	}

	// Create key hash and prefix
	keyHash := auth.HashKey(apiKey)
	keyPrefix := ""
	if len(apiKey) >= 16 {
		keyPrefix = apiKey[:16]
	}

	// Parse scopes
	scopeList := strings.Split(*scopes, ",")
	for i := range scopeList {
		scopeList[i] = strings.TrimSpace(scopeList[i])
	}

	// Connect to database
	connStr := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		*dbHost, *dbPort, *dbUser, *dbPass, *dbName)
	
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		log.Fatalf("Error: failed to connect to database: %v", err)
	}
	defer db.Close()

	// Test connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		log.Fatalf("Error: failed to ping database: %v", err)
	}

	// Insert the API key
	var keyID string
	var createdAt time.Time
	
	query := `
		INSERT INTO api_keys (tenant_id, name, key_hash, key_prefix, scopes, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		RETURNING id, created_at
	`
	
	var exp pq.NullTime
	if expiresAt != nil {
		exp.Time = *expiresAt
		exp.Valid = true
	}

	err = db.QueryRowContext(ctx, query, *tenantID, *name, keyHash, keyPrefix, pq.Array(scopeList), exp).Scan(
		&keyID, &createdAt)
	if err != nil {
		log.Fatalf("Error: failed to store API key: %v", err)
	}

	// Output the result
	fmt.Println("\n╔════════════════════════════════════════════════════════════╗")
	fmt.Println("║             TRIBUTARY API KEY GENERATED                    ║")
	fmt.Println("╠════════════════════════════════════════════════════════════╣")
	fmt.Printf("║ Key ID:     %-47s ║\n", keyID)
	fmt.Printf("║ Name:       %-47s ║\n", *name)
	fmt.Printf("║ Tenant ID:  %-47s ║\n", *tenantID)
	fmt.Printf("║ Scopes:     %-47s ║\n", *scopes)
	fmt.Printf("║ Created:    %-47s ║\n", createdAt.Format(time.RFC3339))
	if expiresAt != nil {
		fmt.Printf("║ Expires:    %-47s ║\n", expiresAt.Format(time.RFC3339))
	} else {
		fmt.Println("║ Expires:    Never                                          ║")
	}
	fmt.Println("╠════════════════════════════════════════════════════════════╣")
	fmt.Println("║                                                            ║")
	fmt.Printf("║  API Key:  %-48s║\n", apiKey)
	fmt.Println("║                                                            ║")
	fmt.Println("╠════════════════════════════════════════════════════════════╣")
	fmt.Println("║  ⚠️  WARNING: Store this key securely! It will not be      ║")
	fmt.Println("║     shown again. The key grants access to your tenant.     ║")
	fmt.Println("╚════════════════════════════════════════════════════════════╝\n")
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
