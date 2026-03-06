package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/tributary/proxy-producer/internal/db"
)

// Producer interface for Kafka operations
type Producer interface {
	Produce(topic string, value []byte) error
	CreateTopic(ctx context.Context, topic string, partitions int) error
}

// Handler contains HTTP handlers with database support
type Handler struct {
	producer Producer
	db       *db.DB
}

// NewHandler creates a new handler instance with database
func NewHandler(producer Producer, database *db.DB) *Handler {
	return &Handler{
		producer: producer,
		db:       database,
	}
}

// Health handles health check requests
func (h *Handler) Health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "UP"})
}

// Publish handles message publishing requests with JSON validation and audit logging
func (h *Handler) Publish(c *gin.Context) {
	topic := c.Param("topic")
	if topic == "" {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "topic is required"})
		return
	}

	// Get tenant info from context (set by auth middleware)
	tenantIDVal, exists := c.Get("tenant_id")
	if !exists {
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "tenant not found in context"})
		return
	}

	tenantID, err := uuid.Parse(tenantIDVal.(string))
	if err != nil {
		c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "invalid tenant ID"})
		return
	}

	// Get tenant slug for building full topic name
	tenantSlug := ""
	if slug, ok := c.Get("tenant_slug"); ok {
		tenantSlug = slug.(string)
	} else {
		// Fetch from DB if not in context
		tenant, err := h.db.GetTenantByID(c.Request.Context(), tenantID)
		if err == nil && tenant != nil {
			tenantSlug = tenant.Slug
		}
	}
	fullTopicName := fmt.Sprintf("%s.%s", tenantSlug, topic)

	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		h.logAudit(c, tenantID, topic, len(body), "failed", "failed to read body")
		c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "failed to read body"})
		return
	}

	// Validate JSON
	if err := validateJSON(body); err != nil {
		h.logAudit(c, tenantID, topic, len(body), "rejected", err.Error())
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	// Check if topic has schema validation
	topicInfo, err := h.db.GetTopicByFullName(c.Request.Context(), fullTopicName)
	if err != nil {
		slog.Error("Failed to get topic info", "error", err)
	}
	if topicInfo != nil && topicInfo.SchemaID != nil {
		// Topic has a schema - validate against it
		if err := h.db.ValidateMessageAgainstSchema(c.Request.Context(), *topicInfo.SchemaID, body); err != nil {
			h.logAudit(c, tenantID, topic, len(body), "rejected", fmt.Sprintf("schema validation failed: %v", err))
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("schema validation failed: %v", err)})
			return
		}
	}

	// Produce message
	err = h.producer.Produce(fullTopicName, body)
	if err != nil {
		h.logAudit(c, tenantID, topic, len(body), "failed", err.Error())
		c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	h.logAudit(c, tenantID, topic, len(body), "success", nil)
	c.JSON(http.StatusAccepted, gin.H{"status": "published", "topic": topic})
}

// CreateTopicRequest represents the request body for creating a topic
type CreateTopicRequest struct {
	Topic          string                 `json:"topic" binding:"required"`
	Partitions     int                    `json:"partitions"`
	RetentionMs    int64                  `json:"retention_ms"`
	RetentionBytes int64                  `json:"retention_bytes"`
	Config         map[string]interface{} `json:"config"`
}

// CreateTopic handles topic creation requests with database persistence
func (h *Handler) CreateTopic(c *gin.Context) {
	var req CreateTopicRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	// Set defaults
	if req.Partitions <= 0 {
		req.Partitions = 3
	}
	if req.RetentionMs == 0 {
		req.RetentionMs = 604800000 // 7 days
	}
	if req.RetentionBytes == 0 {
		req.RetentionBytes = -1 // No limit
	}

	// Get tenant info from context
	tenantIDVal, exists := c.Get("tenant_id")
	if !exists {
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "tenant not found in context"})
		return
	}

	tenantID, err := uuid.Parse(tenantIDVal.(string))
	if err != nil {
		c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "invalid tenant ID"})
		return
	}

	// Get tenant slug for building full topic name
	tenantSlug := ""
	if slug, ok := c.Get("tenant_slug"); ok {
		tenantSlug = slug.(string)
	} else {
		// Fetch from DB if not in context
		tenant, err := h.db.GetTenantByID(c.Request.Context(), tenantID)
		if err == nil && tenant != nil {
			tenantSlug = tenant.Slug
		}
	}

	fullTopicName := fmt.Sprintf("%s.%s", tenantSlug, req.Topic)

	// Check if topic already exists in database
	exists, err := h.db.TopicExists(c.Request.Context(), tenantID, req.Topic)
	if err != nil {
		c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "failed to check topic existence"})
		return
	}
	if exists {
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "topic already exists"})
		return
	}

	// Create topic in Kafka
	err = h.producer.CreateTopic(c.Request.Context(), fullTopicName, req.Partitions)
	if err != nil {
		c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("failed to create Kafka topic: %v", err)})
		return
	}

	// Create topic in database
	dbReq := db.CreateTopicRequest{
		TenantID:       tenantID,
		Name:           req.Topic,
		FullName:       fullTopicName,
		Partitions:     req.Partitions,
		RetentionMs:    req.RetentionMs,
		RetentionBytes: req.RetentionBytes,
		Config:         req.Config,
	}

	topic, err := h.db.CreateTopic(c.Request.Context(), dbReq)
	if err != nil {
		// Log error but don't fail - Kafka topic is already created
		slog.Error("Failed to persist topic to database", "error", err, "topic", req.Topic)
		c.JSON(http.StatusCreated, gin.H{
			"status":  "created",
			"topic":   req.Topic,
			"warning": "topic created in Kafka but failed to persist to database",
		})
		return
	}

	c.JSON(http.StatusCreated, gin.H{
		"status": "created",
		"topic":  req.Topic,
		"id":     topic.ID,
	})
}

// GetTopics returns all topics for the current tenant
func (h *Handler) GetTopics(c *gin.Context) {
	tenantIDVal, exists := c.Get("tenant_id")
	if !exists {
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "tenant not found in context"})
		return
	}

	tenantID, err := uuid.Parse(tenantIDVal.(string))
	if err != nil {
		c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "invalid tenant ID"})
		return
	}

	topics, err := h.db.ListTopics(c.Request.Context(), tenantID)
	if err != nil {
		c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "failed to list topics"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"topics": topics})
}

// validateJSON checks if the body is valid JSON
func validateJSON(body []byte) error {
	var js interface{}
	if err := json.Unmarshal(body, &js); err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	return nil
}

// logAudit logs a publish attempt to the audit log
func (h *Handler) logAudit(c *gin.Context, tenantID uuid.UUID, topic string, messageSize int, status string, errorMsg string) {
	clientIP := c.ClientIP()
	var errPtr *string
	if errorMsg != "" {
		errPtr = &errorMsg
	}
	
	// Fire and forget - don't block the request on audit logging
	go func() {
		ctx := context.Background()
		if err := h.db.LogPublishAttempt(ctx, tenantID, topic, messageSize, status, errPtr, clientIP); err != nil {
			slog.Error("Failed to write audit log", "error", err)
		}
	}()
}
