#!/bin/bash
# Test script for Tributary API Endpoints
# This script tests the database-backed auth and new endpoints

set -e

echo "=================================="
echo "Tributary API Test Script"
echo "=================================="
echo ""

BASE_URL="http://localhost:8080"
API_KEY=""  # Will be set after generation

# Colors for output
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Helper functions
print_success() {
    echo -e "${GREEN}✓ $1${NC}"
}

print_error() {
    echo -e "${RED}✗ $1${NC}"
}

print_info() {
    echo -e "${YELLOW}ℹ $1${NC}"
}

# Check if server is running
check_server() {
    print_info "Checking if server is running..."
    if curl -s "${BASE_URL}/health" > /dev/null; then
        print_success "Server is running"
        return 0
    else
        print_error "Server is not running. Please start it first with: docker-compose up -d"
        return 1
    fi
}

# Test health endpoint
test_health() {
    echo ""
    print_info "Testing GET /health"
    RESPONSE=$(curl -s "${BASE_URL}/health")
    echo "Response: $RESPONSE"
    
    if echo "$RESPONSE" | grep -q "UP"; then
        print_success "Health check passed"
    else
        print_error "Health check failed"
    fi
}

# Test metrics endpoint
test_metrics() {
    echo ""
    print_info "Testing GET /metrics"
    RESPONSE=$(curl -s "${BASE_URL}/metrics")
    
    if echo "$RESPONSE" | grep -q "http_requests_total"; then
        print_success "Metrics endpoint returns Prometheus format"
    else
        print_error "Metrics endpoint not working correctly"
    fi
    
    echo "Sample metrics:"
    echo "$RESPONSE" | grep -E "(http_requests_total|http_request_duration_seconds|kafka_producer_messages_total)" | head -5
}

# Test unauthorized access
test_unauthorized() {
    echo ""
    print_info "Testing unauthorized access to /v1/topics"
    STATUS=$(curl -s -o /dev/null -w "%{http_code}" "${BASE_URL}/v1/topics")
    
    if [ "$STATUS" -eq 401 ]; then
        print_success "Unauthorized access correctly rejected (401)"
    else
        print_error "Expected 401, got $STATUS"
    fi
}

# Test topics list (with auth)
test_list_topics() {
    echo ""
    print_info "Testing GET /v1/topics with valid API key"
    
    if [ -z "$API_KEY" ]; then
        print_error "No API key available. Generate one first."
        return 1
    fi
    
    RESPONSE=$(curl -s -H "X-API-KEY: ${API_KEY}" "${BASE_URL}/v1/topics")
    echo "Response: $RESPONSE"
    
    if echo "$RESPONSE" | grep -q "topics"; then
        print_success "Topics endpoint working"
    else
        print_error "Topics endpoint failed"
    fi
}

# Test get specific topic
test_get_topic() {
    echo ""
    print_info "Testing GET /v1/topics/:name"
    
    if [ -z "$API_KEY" ]; then
        print_error "No API key available."
        return 1
    fi
    
    # First create a test topic
    RESPONSE=$(curl -s -X POST -H "X-API-KEY: ${API_KEY}" -H "Content-Type: application/json" \
        -d '{"topic":"test-topic"}' "${BASE_URL}/v1/topics")
    echo "Create topic response: $RESPONSE"
    
    # Now get the topic
    RESPONSE=$(curl -s -H "X-API-KEY: ${API_KEY}" "${BASE_URL}/v1/topics/test-topic")
    echo "Get topic response: $RESPONSE"
    
    if echo "$RESPONSE" | grep -q "name"; then
        print_success "Get topic endpoint working"
    else
        print_error "Get topic endpoint failed"
    fi
}

# Test publish message
test_publish() {
    echo ""
    print_info "Testing POST /v1/topics/:topic/messages"
    
    if [ -z "$API_KEY" ]; then
        print_error "No API key available."
        return 1
    fi
    
    RESPONSE=$(curl -s -X POST -H "X-API-KEY: ${API_KEY}" -H "Content-Type: application/json" \
        -d '{"message":"Hello, World!"}' "${BASE_URL}/v1/topics/test-topic/messages")
    echo "Response: $RESPONSE"
    
    if echo "$RESPONSE" | grep -q "published"; then
        print_success "Publish endpoint working"
    else
        print_error "Publish endpoint failed"
    fi
}

# Generate API key using the admin tool
generate_api_key() {
    echo ""
    print_info "Generating API key using admin tool..."
    
    # First, we need to get a tenant ID from the database
    # For testing, we'll use the seeded tenant from schema.sql
    TENANT_ID="550e8400-e29b-41d4-a716-446655440000"  # This is a placeholder
    
    # Check if we can generate a key (requires DB access)
    if [ -f "cmd/admin/generate-apikey" ]; then
        OUTPUT=$(./cmd/admin/generate-apikey -tenant "$TENANT_ID" -name "Test Key" -scopes "publish:*" 2>&1 || true)
        echo "$OUTPUT"
        
        # Extract API key from output
        API_KEY=$(echo "$OUTPUT" | grep "trib_live_" | tr -d ' ' | head -1)
        if [ -n "$API_KEY" ]; then
            print_success "API key generated: $API_KEY"
        else
            print_error "Failed to extract API key from output"
        fi
    else
        print_info "Admin tool not built. To generate keys:"
        print_info "  go build -o cmd/admin/generate-apikey cmd/admin/generate-apikey.go"
        print_info "  ./cmd/admin/generate-apikey -tenant <tenant-id> -name \"Test Key\""
    fi
}

# Main test execution
main() {
    echo "Starting Tributary API tests..."
    echo ""
    
    # Check server
    if ! check_server; then
        exit 1
    fi
    
    # Run tests
    test_health
    test_metrics
    test_unauthorized
    generate_api_key
    test_list_topics
    test_get_topic
    test_publish
    
    echo ""
    echo "=================================="
    echo "Test Summary"
    echo "=================================="
    echo ""
    print_success "All tests completed!"
    echo ""
    echo "API Key: $API_KEY"
    echo ""
    echo "To test manually with curl:"
    echo "  curl -H 'X-API-KEY: $API_KEY' $BASE_URL/v1/topics"
    echo "  curl -H 'X-API-KEY: $API_KEY' $BASE_URL/v1/topics/test-topic"
    echo "  curl $BASE_URL/metrics"
}

# Run main if script is executed directly
if [ "${BASH_SOURCE[0]}" = "${0}" ]; then
    main
fi
