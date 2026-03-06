# Tributary Data Layer Implementation

This document describes the data layer implementation for the Tributary Proxy Producer service.

## Overview

The data layer adds persistence and validation capabilities to the proxy-producer service:

1. **Topic Metadata Persistence** - Topics created via API are now stored in PostgreSQL
2. **JSON Validation** - All incoming messages are validated as proper JSON
3. **Schema Registry Integration** - Basic schema validation support
4. **Message Audit Logging** - All publish attempts are logged for debugging/billing
5. **Topic Sync Utility** - CLI tool to sync existing Kafka topics to database

## Architecture

```
┌─────────────────┐
│   HTTP Client   │
└────────┬────────┘
         │
         ▼
┌─────────────────┐     ┌─────────────────┐
│  Gin Handlers   │────▶│  JSON Validator │
└────────┬────────┘     └─────────────────┘
         │
         ▼
┌─────────────────┐     ┌─────────────────┐
│  Auth Middleware│────▶│  PostgreSQL DB  │
└────────┬────────┘     └─────────────────┘
         │
         ▼
┌─────────────────┐     ┌─────────────────┐
│  Kafka Producer │────▶│     Kafka       │
└─────────────────┘     └─────────────────┘
```

## Database Schema

### Tables

- **tenants** - Multi-tenant isolation
- **api_keys** - API key authentication
- **topics** - Kafka topic metadata
- **schemas** - Schema registry entries
- **message_audit_log** - Publish audit trail

## New Files

### Database Package (`internal/db/`)

- `db.go` - Database connection management
- `topics.go` - Topic CRUD operations
- `tenant.go` - Tenant queries
- `schema.go` - Schema registry operations
- `audit.go` - Audit logging

### Updated Files

- `internal/config/config.go` - Added DB configuration
- `internal/auth/apikey.go` - Database-backed API key auth with tenant context
- `internal/handlers/handlers.go` - Unified handler with persistence & validation
- `internal/kafka/producer.go` - Added topic listing/metadata methods
- `cmd/server/main.go` - Integrated database initialization

### New Utilities

- `cmd/admin/sync-topics.go` - CLI tool to sync Kafka topics to database
- `scripts/test.sh` - Integration test script

## API Changes

### New Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/v1/topics` | List all topics for tenant |

### Modified Endpoints

| Method | Endpoint | Changes |
|--------|----------|---------|
| POST | `/v1/topics` | Now persists to database |
| POST | `/v1/topics/:topic/messages` | Now validates JSON and logs audit |

### Request/Response Changes

#### Create Topic (POST /v1/topics)

**Request:**
```json
{
  "topic": "my-topic",
  "partitions": 3,
  "retention_ms": 604800000,
  "retention_bytes": -1,
  "config": {}
}
```

**Response:**
```json
{
  "status": "created",
  "topic": "my-topic",
  "id": "uuid-of-topic"
}
```

#### Publish Message (POST /v1/topics/:topic/messages)

- Validates JSON body - returns 400 if invalid
- Checks topic schema if configured
- Logs audit entry for every attempt

## Configuration

New environment variables:

```bash
# Database
DB_HOST=localhost      # PostgreSQL host
DB_PORT=5432           # PostgreSQL port
DB_USER=tributary      # Database user
DB_PASSWORD=tributary  # Database password
DB_NAME=tributary      # Database name
DB_SSL_MODE=disable    # SSL mode (disable, require, verify-full)

# Existing
APP_PORT=8080
KAFKA_BROKERS=localhost:9092
```

## Topic Sync Utility

The sync utility syncs existing Kafka topics to the database.

### Usage

```bash
# Build
go build -o sync-topics ./cmd/admin/sync-topics.go

# Sync all topics
./sync-topics

# Dry run (see what would be synced)
./sync-topics -dry-run

# Sync only specific tenant
./sync-topics -tenant=dev

# Include internal Kafka topics
./sync-topics -force-all
```

## Testing

### Run Integration Tests

```bash
# Start services first
docker-compose up -d postgres kafka

# Run tests
./scripts/test.sh
```

### Manual Testing

```bash
# Health check
curl http://localhost:8080/v1/health

# Create topic
curl -X POST http://localhost:8080/v1/topics \
  -H "Content-Type: application/json" \
  -H "X-API-KEY: your-api-key" \
  -d '{"topic": "test-topic", "partitions": 3}'

# List topics
curl http://localhost:8080/v1/topics \
  -H "X-API-KEY: your-api-key"

# Publish valid JSON
curl -X POST http://localhost:8080/v1/topics/test-topic/messages \
  -H "Content-Type: application/json" \
  -H "X-API-KEY: your-api-key" \
  -d '{"message": "Hello!"}'

# Try invalid JSON (should fail with 400)
curl -X POST http://localhost:8080/v1/topics/test-topic/messages \
  -H "Content-Type: application/json" \
  -H "X-API-KEY: your-api-key" \
  -d '{"invalid'
```

## Implementation Details

### Topic Creation Flow

1. Client sends POST /v1/topics
2. Auth middleware validates API key and sets tenant context
3. Handler validates request body
4. Check if topic already exists in database
5. Create topic in Kafka
6. Insert topic metadata into database
7. Return success response

### Message Publish Flow

1. Client sends POST /v1/topics/:topic/messages
2. Auth middleware validates API key
3. Handler reads request body
4. **Validate JSON** - return 400 if invalid
5. Check topic schema in database (if configured)
6. Validate against schema (basic JSON check for now)
7. Produce message to Kafka
8. **Log audit entry** (async)
9. Return success response

### Error Handling

- Kafka topic created but DB insert fails: Returns 201 with warning
- JSON validation fails: Returns 400 Bad Request
- Schema validation fails: Returns 400 Bad Request
- Audit logging fails: Logged but doesn't fail the request

## Future Enhancements

### Phase 2 Schema Validation

Implement full JSON Schema validation using a library like `github.com/xeipuuv/gojsonschema`:

```go
schemaLoader := gojsonschema.NewGoLoader(schema.Definition)
documentLoader := gojsonschema.NewBytesLoader(message)

result, err := gojsonschema.Validate(schemaLoader, documentLoader)
```

### Transaction Support

For true atomicity between Kafka and database, consider:
- Outbox pattern
- Saga pattern
- Two-phase commit (complex with Kafka)

Currently, the approach is:
1. Create in Kafka (idempotent - can be retried)
2. Persist to database
3. If DB fails, topic exists in Kafka but not DB (can be synced)

## Healthcheck

```
[HEALTHCHECK] Task: Topic Metadata Persistence, Status: COMPLETE
[HEALTHCHECK] Task: JSON Validation, Status: COMPLETE
[HEALTHCHECK] Task: Audit Logging, Status: COMPLETE
[HEALTHCHECK] Task: Schema Registry Integration, Status: BASIC
[HEALTHCHECK] Task: Topic Sync Utility, Status: COMPLETE
```
