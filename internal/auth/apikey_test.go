package auth

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
)

func setupAuthRouter(expectedKey string) *gin.Engine {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	
	authorized := router.Group("/")
	authorized.Use(APIKeyMiddleware(expectedKey))
	{
		authorized.GET("/protected", func(c *gin.Context) {
			c.JSON(http.StatusOK, gin.H{"message": "success"})
		})
	}
	
	return router
}

func TestAPIKeyMiddleware_ValidKey(t *testing.T) {
	expectedKey := "test-api-key-123"
	router := setupAuthRouter(expectedKey)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/protected", nil)
	req.Header.Set("X-API-KEY", expectedKey)
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	
	var response map[string]string
	json.Unmarshal(w.Body.Bytes(), &response)
	assert.Equal(t, "success", response["message"])
}

func TestAPIKeyMiddleware_InvalidKey(t *testing.T) {
	expectedKey := "test-api-key-123"
	router := setupAuthRouter(expectedKey)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/protected", nil)
	req.Header.Set("X-API-KEY", "wrong-key")
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
	
	var response map[string]string
	json.Unmarshal(w.Body.Bytes(), &response)
	assert.Equal(t, "Unauthorized", response["error"])
}

func TestAPIKeyMiddleware_MissingKey(t *testing.T) {
	expectedKey := "test-api-key-123"
	router := setupAuthRouter(expectedKey)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/protected", nil)
	// No API key header
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
	
	var response map[string]string
	json.Unmarshal(w.Body.Bytes(), &response)
	assert.Equal(t, "Unauthorized", response["error"])
}

func TestAPIKeyMiddleware_EmptyKey(t *testing.T) {
	expectedKey := "test-api-key-123"
	router := setupAuthRouter(expectedKey)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/protected", nil)
	req.Header.Set("X-API-KEY", "")
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
}

func TestAPIKeyMiddleware_CaseSensitive(t *testing.T) {
	expectedKey := "Test-API-Key-123"
	router := setupAuthRouter(expectedKey)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/protected", nil)
	req.Header.Set("X-API-KEY", "test-api-key-123") // lowercase
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
}

func TestAPIKeyMiddleware_WhitespaceKey(t *testing.T) {
	expectedKey := "test-api-key-123"
	router := setupAuthRouter(expectedKey)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/protected", nil)
	req.Header.Set("X-API-KEY", "  test-api-key-123  ")
	router.ServeHTTP(w, req)

	// Whitespace is not trimmed, so this should fail
	assert.Equal(t, http.StatusUnauthorized, w.Code)
}
