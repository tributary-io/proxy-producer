package handlers

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

// MockProducer is a mock implementation of the Producer interface
type MockProducer struct {
	mock.Mock
}

func (m *MockProducer) Produce(topic string, value []byte) error {
	args := m.Called(topic, value)
	return args.Error(0)
}

func (m *MockProducer) CreateTopic(ctx interface{}, topic string) error {
	args := m.Called(ctx, topic)
	return args.Error(0)
}

func setupTestRouter(handler *Handler) *gin.Engine {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	v1 := router.Group("/v1")
	{
		v1.GET("/health", handler.Health)
		v1.POST("/topics", handler.CreateTopic)
		v1.POST("/topics/:topic/messages", handler.Publish)
	}
	return router
}

func TestHandler_Health(t *testing.T) {
	mockProducer := new(MockProducer)
	handler := NewHandler(mockProducer)
	router := setupTestRouter(handler)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/v1/health", nil)
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	
	var response map[string]string
	err := json.Unmarshal(w.Body.Bytes(), &response)
	assert.NoError(t, err)
	assert.Equal(t, "UP", response["status"])
	
	mockProducer.AssertExpectations(t)
}

func TestHandler_Publish_Success(t *testing.T) {
	mockProducer := new(MockProducer)
	handler := NewHandler(mockProducer)
	router := setupTestRouter(handler)

	topic := "test-topic"
	message := map[string]string{"key": "value"}
	messageJSON, _ := json.Marshal(message)

	mockProducer.On("Produce", topic, mock.AnythingOfType("[]uint8")).Return(nil)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("POST", "/v1/topics/"+topic+"/messages", bytes.NewBuffer(messageJSON))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusAccepted, w.Code)
	
	var response map[string]string
	err := json.Unmarshal(w.Body.Bytes(), &response)
	assert.NoError(t, err)
	assert.Equal(t, "published", response["status"])
	
	mockProducer.AssertExpectations(t)
}

func TestHandler_Publish_EmptyTopic(t *testing.T) {
	mockProducer := new(MockProducer)
	handler := NewHandler(mockProducer)
	router := setupTestRouter(handler)

	message := map[string]string{"key": "value"}
	messageJSON, _ := json.Marshal(message)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("POST", "/v1/topics//messages", bytes.NewBuffer(messageJSON))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	
	var response map[string]string
	err := json.Unmarshal(w.Body.Bytes(), &response)
	assert.NoError(t, err)
	assert.Contains(t, response["error"], "topic is required")
}

func TestHandler_Publish_ProducerError(t *testing.T) {
	mockProducer := new(MockProducer)
	handler := NewHandler(mockProducer)
	router := setupTestRouter(handler)

	topic := "test-topic"
	message := map[string]string{"key": "value"}
	messageJSON, _ := json.Marshal(message)

	mockProducer.On("Produce", topic, mock.AnythingOfType("[]uint8")).Return(errors.New("kafka connection failed"))

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("POST", "/v1/topics/"+topic+"/messages", bytes.NewBuffer(messageJSON))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusInternalServerError, w.Code)
	
	var response map[string]any
	err := json.Unmarshal(w.Body.Bytes(), &response)
	assert.NoError(t, err)
	assert.Contains(t, response["error"], "kafka connection failed")
	
	mockProducer.AssertExpectations(t)
}

func TestHandler_Publish_InvalidJSON(t *testing.T) {
	mockProducer := new(MockProducer)
	handler := NewHandler(mockProducer)
	router := setupTestRouter(handler)

	topic := "test-topic"
	invalidJSON := []byte(`{"invalid json`)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("POST", "/v1/topics/"+topic+"/messages", bytes.NewBuffer(invalidJSON))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(w, req)

	// Handler accepts any body - it doesn't validate JSON structure
	// It just passes bytes to producer
	assert.Equal(t, http.StatusAccepted, w.Code)
}

func TestHandler_CreateTopic_Success(t *testing.T) {
	mockProducer := new(MockProducer)
	handler := NewHandler(mockProducer)
	router := setupTestRouter(handler)

	topicName := "new-topic"
	requestBody := CreateTopicRequest{Topic: topicName}
	requestJSON, _ := json.Marshal(requestBody)

	mockProducer.On("CreateTopic", mock.Anything, topicName).Return(nil)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("POST", "/v1/topics", bytes.NewBuffer(requestJSON))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusCreated, w.Code)
	
	var response map[string]string
	err := json.Unmarshal(w.Body.Bytes(), &response)
	assert.NoError(t, err)
	assert.Equal(t, "created", response["status"])
	assert.Equal(t, topicName, response["topic"])
	
	mockProducer.AssertExpectations(t)
}

func TestHandler_CreateTopic_MissingTopic(t *testing.T) {
	mockProducer := new(MockProducer)
	handler := NewHandler(mockProducer)
	router := setupTestRouter(handler)

	requestBody := map[string]string{}
	requestJSON, _ := json.Marshal(requestBody)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("POST", "/v1/topics", bytes.NewBuffer(requestJSON))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	
	var response map[string]any
	err := json.Unmarshal(w.Body.Bytes(), &response)
	assert.NoError(t, err)
	assert.Contains(t, response["error"], "Topic")
}

func TestHandler_CreateTopic_ProducerError(t *testing.T) {
	mockProducer := new(MockProducer)
	handler := NewHandler(mockProducer)
	router := setupTestRouter(handler)

	topicName := "new-topic"
	requestBody := CreateTopicRequest{Topic: topicName}
	requestJSON, _ := json.Marshal(requestBody)

	mockProducer.On("CreateTopic", mock.Anything, topicName).Return(errors.New("topic already exists"))

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("POST", "/v1/topics", bytes.NewBuffer(requestJSON))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusInternalServerError, w.Code)
	
	var response map[string]any
	err := json.Unmarshal(w.Body.Bytes(), &response)
	assert.NoError(t, err)
	assert.Contains(t, response["error"], "topic already exists")
	
	mockProducer.AssertExpectations(t)
}

func TestHandler_CreateTopic_InvalidJSON(t *testing.T) {
	mockProducer := new(MockProducer)
	handler := NewHandler(mockProducer)
	router := setupTestRouter(handler)

	invalidJSON := []byte(`{"invalid`)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("POST", "/v1/topics", bytes.NewBuffer(invalidJSON))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
}
