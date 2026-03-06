package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"os"
	"strings"

	"github.com/tributary/proxy-producer/internal/config"
	"github.com/tributary/proxy-producer/internal/db"
	"github.com/tributary/proxy-producer/internal/kafka"
)

func main() {
	var (
		dryRun       = flag.Bool("dry-run", false, "Show what would be synced without making changes")
		tenantSlug   = flag.String("tenant", "", "Sync topics for a specific tenant only")
		forceAll     = flag.Bool("force-all", false, "Sync all topics, including internal Kafka topics")
		skipInternal = flag.Bool("skip-internal", true, "Skip internal Kafka topics (those starting with __)")
	)
	flag.Parse()

	cfg := config.New()

	// Initialize database
	database, err := db.New(cfg.GetDBConnString())
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer database.Close()

	// Initialize Kafka producer
	producer, err := kafka.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		log.Fatalf("Failed to connect to Kafka: %v", err)
	}
	defer producer.Close()

	ctx := context.Background()

	// Get topics from Kafka
	slog.Info("Fetching topics from Kafka...")
	kafkaTopics, err := producer.ListTopics(ctx)
	if err != nil {
		log.Fatalf("Failed to list Kafka topics: %v", err)
	}

	// Get topics from database
	slog.Info("Fetching topics from database...")
	dbTopics, err := database.ListAllTopics(ctx)
	if err != nil {
		log.Fatalf("Failed to list database topics: %v", err)
	}

	// Build a map of existing DB topics by full name
	dbTopicMap := make(map[string]bool)
	for _, t := range dbTopics {
		dbTopicMap[t.FullName] = true
	}

	// Find tenant ID if specific tenant requested
	var targetTenantID interface{}
	if *tenantSlug != "" {
		tenant, err := database.GetTenantBySlug(ctx, *tenantSlug)
		if err != nil {
			log.Fatalf("Failed to get tenant: %v", err)
		}
		if tenant == nil {
			log.Fatalf("Tenant not found: %s", *tenantSlug)
		}
		targetTenantID = tenant.ID
		slog.Info("Syncing topics for specific tenant", "tenant", *tenantSlug, "tenant_id", tenant.ID)
	}

	// Stats
	var synced, skipped, errors int

	fmt.Println("\n=== Topic Sync Report ===\n")

	// Process each Kafka topic
	for topicName, topicMeta := range kafkaTopics {
		// Skip internal topics if requested
		if *skipInternal && strings.HasPrefix(topicName, "__") {
			continue
		}

		// Skip if topic already exists in database
		if dbTopicMap[topicName] {
			skipped++
			fmt.Printf("[SKIP] Topic already in database: %s\n", topicName)
			continue
		}

		// Parse tenant slug from topic name (format: tenant_slug.topic_name)
		parts := strings.SplitN(topicName, ".", 2)
		if len(parts) != 2 {
			if !*forceAll {
				skipped++
				fmt.Printf("[SKIP] Topic name doesn't follow tenant_slug.topic_name format: %s\n", topicName)
				continue
			}
		}

		var tenantID interface{}
		if len(parts) == 2 {
			slug := parts[0]
			
			// Skip if filtering by tenant
			if targetTenantID != nil {
				tenant, err := database.GetTenantBySlug(ctx, slug)
				if err != nil {
					fmt.Printf("[ERROR] Failed to get tenant %s: %v\n", slug, err)
					errors++
					continue
				}
				if tenant == nil || tenant.ID != targetTenantID {
					skipped++
					continue
				}
				tenantID = tenant.ID
			} else {
				// Look up tenant
				tenant, err := database.GetTenantBySlug(ctx, slug)
				if err != nil {
					fmt.Printf("[ERROR] Failed to get tenant %s: %v\n", slug, err)
					errors++
					continue
				}
				if tenant == nil {
					fmt.Printf("[SKIP] No tenant found for slug: %s (topic: %s)\n", slug, topicName)
					skipped++
					continue
				}
				tenantID = tenant.ID
			}
		} else if *forceAll {
			// Use a default tenant for orphaned topics
			tenant, err := database.GetTenantBySlug(ctx, "dev")
			if err != nil || tenant == nil {
				fmt.Printf("[ERROR] Cannot find default tenant for orphaned topic: %s\n", topicName)
				errors++
				continue
			}
			tenantID = tenant.ID
		} else {
			skipped++
			continue
		}

		if *dryRun {
			fmt.Printf("[DRY-RUN] Would sync topic: %s (partitions: %d)\n", topicName, len(topicMeta.Partitions))
			synced++
			continue
		}

		// Insert topic into database
		req := db.CreateTopicRequest{
			TenantID:       tenantID,
			Name:           parts[1],
			FullName:       topicName,
			Partitions:     len(topicMeta.Partitions),
			RetentionMs:    604800000, // 7 days default
			RetentionBytes: -1,
			Config:         map[string]interface{}{},
		}

		_, err = database.CreateTopic(ctx, req)
		if err != nil {
			fmt.Printf("[ERROR] Failed to create topic %s in database: %v\n", topicName, err)
			errors++
			continue
		}

		fmt.Printf("[SYNCED] Topic: %s (partitions: %d)\n", topicName, len(topicMeta.Partitions))
		synced++
	}

	fmt.Println("\n=== Sync Summary ===")
	fmt.Printf("Total Kafka topics: %d\n", len(kafkaTopics))
	fmt.Printf("Topics in database: %d\n", len(dbTopics))
	fmt.Printf("Synced: %d\n", synced)
	fmt.Printf("Skipped: %d\n", skipped)
	fmt.Printf("Errors: %d\n", errors)

	if errors > 0 {
		os.Exit(1)
	}
}
