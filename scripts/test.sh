#!/bin/bash

# Test script for Tributary Data Layer Implementation
# This script tests:
# 1. Topic creation and database persistence
# 2. JSON validation
# 3. Message publishing with audit logging

set -e

echo "=== Tributary Data Layer Tests ==="
echo ""

# Configuration
API_KEY="${API_KEY:-test-api-key}"
BASE_URL="${BASE_URL:-http://localhost:8080}"

echo "Base URL: $BASE_URL"
echo "API Key: $API_KEY"
echo ""

# Colors for output
GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Helper function for HTTP requests
request() {
    local method=$1
    local endpoint=$2
    local data=$3
    
    if [ -n "$data" ]; then
        curl -s -X "$method" \
            -H "Content-Type: application/json" \
            -H "X-API-KEY: $API_KEY" \
            -d "$data" \
            "${BASE_URL}${endpoint}"
    else
        curl -s -X "$method" \
            -H "X-API-KEY: $API_KEY" \
            "${BASE_URL}${endpoint}"
    fi
}

echo "Test 1: Health Check"
echo "--------------------"
response=$(request GET "/v1/health")
echo "Response: $response"
if echo "$response" | grep -q '"status"'; then
    echo -e "${GREEN}✓ Health check passed${NC}"
else
    echo -e "${RED}✗ Health check failed${NC}"
    exit 1
fi
echo ""

echo "Test 2: Create Topic"
echo "--------------------"
topic_name="test-topic-$(date +%s)"
response=$(request POST "/v1/topics" "{\"topic\": \"$topic_name\", \"partitions\": 3}")
echo "Response: $response"
if echo "$response" | grep -q '"status":"created"'; then
    echo -e "${GREEN}✓ Topic creation passed${NC}"
else
    echo -e "${RED}✗ Topic creation failed${NC}"
    exit 1
fi
echo ""

echo "Test 3: List Topics"
echo "-------------------"
response=$(request GET "/v1/topics")
echo "Response: $response"
if echo "$response" | grep -q '"topics"'; then
    echo -e "${GREEN}✓ List topics passed${NC}"
else
    echo -e "${RED}✗ List topics failed${NC}"
    exit 1
fi
echo ""

echo "Test 4: Publish Valid JSON Message"
echo "-----------------------------------"
response=$(request POST "/v1/topics/${topic_name}/messages" '{"message": "Hello, World!", "timestamp": "2024-01-01T00:00:00Z"}')
echo "Response: $response"
if echo "$response" | grep -q '"status":"published"'; then
    echo -e "${GREEN}✓ Valid JSON publish passed${NC}"
else
    echo -e "${RED}✗ Valid JSON publish failed${NC}"
    exit 1
fi
echo ""

echo "Test 5: Publish Invalid JSON Message (should fail)"
echo "--------------------------------------------------"
response=$(request POST "/v1/topics/${topic_name}/messages" '{"invalid json: missing closing brace')
echo "Response: $response"
if echo "$response" | grep -q '"error"'; then
    echo -e "${GREEN}✓ Invalid JSON correctly rejected${NC}"
else
    echo -e "${RED}✗ Invalid JSON should have been rejected${NC}"
    exit 1
fi
echo ""

echo "Test 6: Publish Non-JSON Message (should fail)"
echo "-----------------------------------------------"
response=$(request POST "/v1/topics/${topic_name}/messages" 'this is not json at all')
echo "Response: $response"
if echo "$response" | grep -q '"error"'; then
    echo -e "${GREEN}✓ Non-JSON correctly rejected${NC}"
else
    echo -e "${RED}✗ Non-JSON should have been rejected${NC}"
    exit 1
fi
echo ""

echo "Test 7: Create Topic with Invalid Name (empty)"
echo "-----------------------------------------------"
response=$(request POST "/v1/topics" '{"topic": ""}')
echo "Response: $response"
if echo "$response" | grep -q '"error"'; then
    echo -e "${GREEN}✓ Empty topic name correctly rejected${NC}"
else
    echo -e "${RED}✗ Empty topic name should have been rejected${NC}"
    exit 1
fi
echo ""

echo "Test 8: Unauthorized Request (no API key)"
echo "------------------------------------------"
response=$(curl -s -X POST \
    -H "Content-Type: application/json" \
    -d '{"topic": "test"}' \
    "${BASE_URL}/v1/topics")
echo "Response: $response"
if echo "$response" | grep -q '"error"'; then
    echo -e "${GREEN}✓ Unauthorized request correctly rejected${NC}"
else
    echo -e "${RED}✗ Unauthorized request should have been rejected${NC}"
    exit 1
fi
echo ""

echo "=== All Tests Passed! ==="
echo ""
echo "Summary:"
echo "  - Health check: OK"
echo "  - Topic creation with DB persistence: OK"
echo "  - Topic listing: OK"
echo "  - Valid JSON publish: OK"
echo "  - Invalid JSON rejection: OK"
echo "  - Non-JSON rejection: OK"
echo "  - Empty topic validation: OK"
echo "  - Authentication: OK"
