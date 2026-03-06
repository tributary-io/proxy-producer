// Tributary - Kafka Topic-as-a-Service
// Proxy Producer Server
// Built and managed by OpenClaw — Autonomous AI Agent powered by Kimi K2.5
// License: MIT

package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/tributary/proxy-producer/internal/auth"
	"github.com/tributary/proxy-producer/internal/config"
	"github.com/tributary/proxy-producer/internal/db"
	"github.com/tributary/proxy-producer/internal/handlers"
	kafkaproducer "github.com/tributary/proxy-producer/internal/kafka"

	_ "github.com/lib/pq"
)

func main() {
	cfg := config.New()

	// Initialize Logger
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	// Initialize Database
	database, err := initDatabase(cfg)
	if err != nil {
		slog.Error("Failed to initialize database", "error", err)
		os.Exit(1)
	}
	defer database.Close()

	// Initialize Redis (optional, for caching)
	redisClient := initRedis(cfg)
	if redisClient != nil {
		defer redisClient.Close()
	}

	// Initialize Kafka Producer
	producer, err := kafkaproducer.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		slog.Error("Failed to initialize Kafka producer", "error", err)
		os.Exit(1)
	}
	defer producer.Close()

	// Create Kafka Admin Client for topic operations
	adminClient, err := createKafkaAdmin(cfg.KafkaBrokers)
	if err != nil {
		slog.Error("Failed to create Kafka admin client", "error", err)
		os.Exit(1)
	}
	defer adminClient.Close()

	// Initialize Auth Validator with database
	authValidator := auth.NewValidator(database, redisClient)

	// Initialize Handlers
	h := handlers.NewHandler(producer)
	topicsHandler := handlers.NewTopicsHandler(adminClient, database)

	// Initialize Metrics
	metrics := handlers.NewMetrics()

	// Setup Router
	router := gin.Default()

	// Apply Prometheus middleware to all requests
	router.Use(handlers.PrometheusMiddleware(metrics))

	// Health check (no auth required)
	router.GET("/health", h.Health)

	// Prometheus metrics endpoint (no auth required)
	router.GET("/metrics", handlers.MetricsHandler())

	// API v1 routes
	v1 := router.Group("/v1")
	{
		// Public endpoints (no auth)
		v1.GET("/health", h.Health)

		// Protected endpoints (require API key)
		authorized := v1.Group("/")
		authorized.Use(authValidator.Middleware())
		{
			// Topics endpoints
			authorized.GET("/topics", topicsHandler.ListTopics)
			authorized.GET("/topics/:name", topicsHandler.GetTopic)
			authorized.POST("/topics", h.CreateTopic)

			// Message publishing
			authorized.POST("/topics/:topic/messages", h.Publish)
		}
	}

	srv := &http.Server{
		Addr:    ":" + cfg.AppPort,
		Handler: router,
	}

	// Graceful shutdown
	go func() {
		slog.Info("Server starting", "port", cfg.AppPort)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("ListenAndServe failed", "error", err)
			os.Exit(1)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	slog.Info("Shutting down server...")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		slog.Error("Server forced to shutdown", "error", err)
	}

	slog.Info("Server exiting")
}

// initDatabase initializes the PostgreSQL connection
func initDatabase(cfg *config.Config) (*db.DB, error) {
	connStr := cfg.GetDBConnString()
	database, err := db.New(connStr)
	if err != nil {
		return nil, err
	}

	slog.Info("Database connected",
		"host", cfg.DBHost,
		"port", cfg.DBPort,
		"database", cfg.DBName,
	)

	return database, nil
}

// initRedis initializes the Redis client (optional)
func initRedis(cfg *config.Config) *redis.Client {
	if cfg.RedisHost == "" {
		slog.Info("Redis not configured, skipping cache")
		return nil
	}

	if cfg.RedisPort == "" {
		cfg.RedisPort = "6379"
	}

	client := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisHost + ":" + cfg.RedisPort,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})

	// Test connection
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		slog.Warn("Redis connection failed, continuing without cache", "error", err)
		client.Close()
		return nil
	}

	slog.Info("Redis connected", "host", cfg.RedisHost, "port", cfg.RedisPort)
	return client
}

// createKafkaAdmin creates a Kafka Admin client for topic operations
func createKafkaAdmin(brokers string) (*kafka.AdminClient, error) {
	admin, err := kafka.NewAdminClient(&kafka.ConfigMap{
		"bootstrap.servers": brokers,
	})
	if err != nil {
		return nil, err
	}
	return admin, nil
}
