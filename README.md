# Tributary Proxy Producer - Database-Backed Auth

This implementation includes database-backed API key authentication and new REST endpoints.

## New Features

### 1. Database-Backed API Key Validation

API keys are now validated against the PostgreSQL database:

- Keys are hashed using SHA-256 for secure storage
- Keys can have expiration dates
- Keys can be activated/deactivated
- Supports scoped permissions
- Redis caching support (optional)

### 2. New Endpoints

| Method | Endpoint | Description | Auth Required |
|--------|----------|-------------|---------------|
| GET | `/health` | Health check | No |
| GET | `/metrics` | Prometheus metrics | No |
| GET | `/v1/topics` | List all topics | Yes |
| GET | `/v1/topics/:name` | Get topic details | Yes |
| POST | `/v1/topics` | Create a new topic | Yes |
| POST | `/v1/topics/:topic/messages` | Publish message | Yes |

### 3. API Key Generation Utility

A CLI tool to generate new API keys:

```bash
# Build the tool
go build -o generate-apikey cmd/admin/generate-apikey.go

# Generate a new key
./generate-apikey \
  -tenant "your-tenant-uuid" \
  -name "Production Key" \
  -scopes "publish:*,read:*" \
  -expires "2025-12-31T23:59:59Z"
```

## Configuration

Environment variables for the server:

```bash
# Server
APP_PORT=8080
KAFKA_BROKERS=localhost:9092

# Database
DB_HOST=localhost
DB_PORT=5432
DB_USER=tributary
DB_PASSWORD=tributary_dev
DB_NAME=tributary
DB_SSLMODE=disable

# Redis (optional, for caching)
REDIS_HOST=localhost
REDIS_PORT=6379
REDIS_PASSWORD=
REDIS_DB=0
```

## Testing

Run the test script:

```bash
./test.sh
```

Or test manually with curl:

```bash
# Health check (no auth)
curl http://localhost:8080/health

# Metrics (Prometheus format)
curl http://localhost:8080/metrics

# List topics (requires API key)
curl -H "X-API-KEY: trib_live_xxx" http://localhost:8080/v1/topics

# Get specific topic
curl -H "X-API-KEY: trib_live_xxx" http://localhost:8080/v1/topics/my-topic

# Create topic
curl -X POST -H "X-API-KEY: trib_live_xxx" -H "Content-Type: application/json" \
  -d '{"topic":"my-topic"}' http://localhost:8080/v1/topics

# Publish message
curl -X POST -H "X-API-KEY: trib_live_xxx" -H "Content-Type: application/json" \
  -d '{"message":"Hello World"}' http://localhost:8080/v1/topics/my-topic/messages
```

## Database Schema

The implementation uses the following tables from `init-scripts/schema.sql`:

- **tenants** - Multi-tenant isolation boundary
- **api_keys** - API keys for authentication (with SHA-256 hash storage)
- **topics** - Kafka topics with metadata

## API Key Format

API keys follow the format: `trib_live_<32-char-safe-base64>`

Example: `trib_live_aB3xK9mPqRsTuVwXyZ0123456789abcd`

## Prometheus Metrics

Available metrics:

- `http_requests_total` - Total HTTP requests by method, path, status
- `http_request_duration_seconds` - HTTP request latency
- `kafka_producer_messages_total` - Total messages produced
- `kafka_producer_errors_total` - Total producer errors
- `kafka_producer_latency_seconds` - Producer latency
- `tributary_topic_count` - Number of managed topics
- `tributary_active_producers` - Number of active producers

## Docker Deployment

Start all services:

```bash
docker-compose up -d
```

This starts:
- Kafka (KRaft mode)
- PostgreSQL
- Redis
- Proxy Producer (Go)

## Migration from Hardcoded Keys

The system supports both modes:

1. **Legacy mode**: Set `API_KEY` env var for hardcoded key validation
2. **Database mode**: Don't set `API_KEY`, keys are validated against database

To migrate:
1. Generate new API keys using the admin tool
2. Distribute keys to clients
3. Remove `API_KEY` env var to disable legacy mode
