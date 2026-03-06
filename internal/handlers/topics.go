package handlers

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/tributary/proxy-producer/internal/auth"
	"github.com/tributary/proxy-producer/internal/db"
)

// TopicsHandler handles topic-related requests
type TopicsHandler struct {
	kafkaAdmin *kafka.AdminClient
	db         *db.DB
}

// TopicInfo represents combined Kafka and database topic information
type TopicInfo struct {
	Name           string    `json:"name"`
	Partitions     int       `json:"partitions"`
	RetentionMs    int64     `json:"retention_ms"`
	RetentionBytes int64     `json:"retention_bytes"`
	IsInternal     bool      `json:"is_internal"`
	CreatedAt      string    `json:"created_at,omitempty"`
	Metadata       *db.Topic `json:"metadata,omitempty"`
}

// TopicDetail represents detailed topic information
type TopicDetail struct {
	Name           string            `json:"name"`
	Partitions     []PartitionInfo   `json:"partitions"`
	RetentionMs    int64             `json:"retention_ms"`
	RetentionBytes int64             `json:"retention_bytes"`
	IsInternal     bool              `json:"is_internal"`
	MessageCount   int64             `json:"message_count,omitempty"`
	Metadata       *db.Topic         `json:"metadata,omitempty"`
}

// PartitionInfo represents partition details
type PartitionInfo struct {
	ID       int32   `json:"id"`
	Leader   int32   `json:"leader"`
	Replicas []int32 `json:"replicas"`
	ISR      []int32 `json:"isr"`
}

// NewTopicsHandler creates a new topics handler
func NewTopicsHandler(kafkaAdmin *kafka.AdminClient, database *db.DB) *TopicsHandler {
	return &TopicsHandler{
		kafkaAdmin: kafkaAdmin,
		db:         database,
	}
}

// ListTopics returns all topics with their metadata
func (h *TopicsHandler) ListTopics(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	// Get topics from Kafka
	kafkaTopics, err := h.fetchKafkaTopics(ctx)
	if err != nil {
		c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	// Get tenant_id from context (set by auth middleware)
	tenantIDStr, _ := auth.GetTenantID(c)

	// Enrich with database metadata if tenant_id is available
	var enrichedTopics []TopicInfo
	for _, topic := range kafkaTopics {
		if tenantIDStr != uuid.Nil {
			metadata, _ := h.db.GetTopicByName(c.Request.Context(), tenantIDStr, topic.Name)
			if metadata != nil {
				topic.Metadata = metadata
				topic.RetentionMs = metadata.RetentionMs
				topic.RetentionBytes = metadata.RetentionBytes
				topic.CreatedAt = metadata.CreatedAt
			}
		}
		enrichedTopics = append(enrichedTopics, topic)
	}

	c.JSON(http.StatusOK, gin.H{
		"topics": enrichedTopics,
		"count":  len(enrichedTopics),
	})
}

// GetTopic returns detailed information about a specific topic
func (h *TopicsHandler) GetTopic(c *gin.Context) {
	topicName := c.Param("name")
	if topicName == "" {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "topic name is required"})
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	// Get topic details from Kafka
	detail, err := h.fetchTopicDetail(ctx, topicName)
	if err != nil {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}

	// Get tenant_id from context
	tenantIDStr, _ := auth.GetTenantID(c)
	if tenantIDStr != uuid.Nil {
		metadata, _ := h.db.GetTopicByName(c.Request.Context(), tenantIDStr, topicName)
		if metadata != nil {
			detail.Metadata = metadata
		}
	}

	c.JSON(http.StatusOK, detail)
}

// fetchKafkaTopics retrieves all topics from Kafka
func (h *TopicsHandler) fetchKafkaTopics(ctx context.Context) ([]TopicInfo, error) {
	// Get metadata for all topics
	metadata, err := h.kafkaAdmin.GetMetadata(nil, true, 5000)
	if err != nil {
		return nil, fmt.Errorf("failed to get Kafka metadata: %w", err)
	}

	var topics []TopicInfo
	for name, topicMetadata := range metadata.Topics {
		// Skip internal topics
		if isInternalTopic(name) {
			continue
		}

		info := TopicInfo{
			Name:       name,
			Partitions: len(topicMetadata.Partitions),
			IsInternal: isInternalTopic(name),
		}

		// Get topic configuration
		config, err := h.getTopicConfig(ctx, name)
		if err == nil {
			if retention, ok := config["retention.ms"]; ok {
				if val, err := strconv.ParseInt(retention, 10, 64); err == nil {
					info.RetentionMs = val
				}
			}
			if retentionBytes, ok := config["retention.bytes"]; ok {
				if val, err := strconv.ParseInt(retentionBytes, 10, 64); err == nil {
					info.RetentionBytes = val
				}
			}
		}

		topics = append(topics, info)
	}

	return topics, nil
}

// fetchTopicDetail retrieves detailed information about a specific topic
func (h *TopicsHandler) fetchTopicDetail(ctx context.Context, topicName string) (*TopicDetail, error) {
	// Get metadata for the specific topic
	metadata, err := h.kafkaAdmin.GetMetadata(&topicName, false, 5000)
	if err != nil {
		return nil, fmt.Errorf("failed to get topic metadata: %w", err)
	}

	topicMetadata, exists := metadata.Topics[topicName]
	if !exists {
		return nil, fmt.Errorf("topic not found")
	}

	detail := &TopicDetail{
		Name:       topicName,
		IsInternal: isInternalTopic(topicName),
		Partitions: make([]PartitionInfo, 0, len(topicMetadata.Partitions)),
	}

	// Build partition info
	for _, partition := range topicMetadata.Partitions {
		pInfo := PartitionInfo{
			ID:       partition.ID,
			Leader:   partition.Leader,
			Replicas: partition.Replicas,
			ISR:      partition.Isrs,
		}
		detail.Partitions = append(detail.Partitions, pInfo)
	}

	// Get topic configuration
	config, err := h.getTopicConfig(ctx, topicName)
	if err == nil {
		if retention, ok := config["retention.ms"]; ok {
			if val, err := strconv.ParseInt(retention, 10, 64); err == nil {
				detail.RetentionMs = val
			}
		}
		if retentionBytes, ok := config["retention.bytes"]; ok {
			if val, err := strconv.ParseInt(retentionBytes, 10, 64); err == nil {
				detail.RetentionBytes = val
			}
		}
	}

	return detail, nil
}

// getTopicConfig retrieves configuration for a topic
func (h *TopicsHandler) getTopicConfig(ctx context.Context, topicName string) (map[string]string, error) {
	// Use DescribeConfigs to get topic configuration
	configResource := kafka.ConfigResource{
		Type: kafka.ResourceTopic,
		Name: topicName,
	}

	result, err := h.kafkaAdmin.DescribeConfigs(ctx, []kafka.ConfigResource{configResource})
	if err != nil {
		return nil, err
	}

	config := make(map[string]string)
	for _, resource := range result {
		for _, entry := range resource.Config {
			config[entry.Name] = entry.Value
		}
	}

	return config, nil
}

// isInternalTopic checks if a topic is internal to Kafka
func isInternalTopic(name string) bool {
	return len(name) > 0 && name[0] == '_'
}
