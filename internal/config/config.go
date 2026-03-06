package config

import (
	"fmt"
	"log/slog"
	"os"
)

type Config struct {
	AppPort      string
	KafkaBrokers string
	APIKey       string // Legacy support for hardcoded key

	// Database settings
	DBHost     string
	DBPort     string
	DBUser     string
	DBPassword string
	DBName     string
	DBSSLMode  string

	// Redis settings
	RedisHost     string
	RedisPort     string
	RedisPassword string
	RedisDB       int
}

func New() *Config {
	return &Config{
		AppPort:       getEnv("APP_PORT", "8080"),
		KafkaBrokers:  getEnv("KAFKA_BROKERS", "localhost:9092"),
		APIKey:        getEnv("API_KEY", ""), // Empty means use DB auth

		// Database defaults
		DBHost:     getEnv("DB_HOST", "localhost"),
		DBPort:     getEnv("DB_PORT", "5432"),
		DBUser:     getEnv("DB_USER", "tributary"),
		DBPassword: getEnv("DB_PASSWORD", "tributary_dev"),
		DBName:     getEnv("DB_NAME", "tributary"),
		DBSSLMode:  getEnv("DB_SSLMODE", "disable"),

		// Redis defaults
		RedisHost:     getEnv("REDIS_HOST", ""), // Empty means no caching
		RedisPort:     getEnv("REDIS_PORT", "6379"),
		RedisPassword: getEnv("REDIS_PASSWORD", ""),
		RedisDB:       getEnvAsInt("REDIS_DB", 0),
	}
}

// GetDBConnString returns the PostgreSQL connection string
func (c *Config) GetDBConnString() string {
	return fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
		c.DBHost, c.DBPort, c.DBUser, c.DBPassword, c.DBName, c.DBSSLMode,
	)
}

func getEnv(key, defaultValue string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	slog.Info("Config using default value", "key", key, "value", defaultValue)
	return defaultValue
}

func getEnvAsInt(key string, defaultValue int) int {
	if value, exists := os.LookupEnv(key); exists {
		var result int
		if _, err := fmt.Sscanf(value, "%d", &result); err == nil {
			return result
		}
	}
	return defaultValue
}
