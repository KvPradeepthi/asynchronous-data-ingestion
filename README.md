# Asynchronous Data Ingestion and Processing Service

A production-ready backend that accepts ingestion requests over HTTP, publishes them to RabbitMQ, consumes them asynchronously, and persists processed events to PostgreSQL with idempotency, retries, and dead-letter handling.

## Architecture

```mermaid
flowchart LR
  Client[Client] -->|POST /api/data/ingest| Producer[producer_api]
  Producer -->|JSON envelope| MQ[(RabbitMQ)]
  MQ --> Consumer[consumer_service]
  Consumer --> DB[(PostgreSQL)]
  Consumer --> DLQ[(dead_letter_queue table)]
  Client -->|GET /api/dead-letters| Consumer
```

### Key Behaviors

- The producer validates incoming JSON and only accepts payloads containing `user_id` and `event_type` as strings.
- The producer publishes a standardized message envelope containing `message_id`, `timestamp`, and the original payload.
- The consumer listens continuously on RabbitMQ, writes processed events to PostgreSQL, and ignores duplicate `message_id` values.
- Transient persistence failures are retried exactly 3 times with exponential backoff of 1s, 2s, and 4s.
- Poison messages are stored in the `dead_letter_queue` table with the original message body and error details.
- Both services emit JSON-formatted logs with `event_name`, `timestamp`, and `message_id` when available.

## Repository Layout

- `app/producer/` - FastAPI producer API.
- `app/consumer/` - FastAPI consumer service and background worker.
- `app/common/` - shared configuration, broker, logging, and database helpers.
- `tests/unit/` - unit tests for producer validation and consumer retry/idempotency logic.
- `tests/integration/` - end-to-end integration test that checks HTTP ingestion and database persistence.

## Configuration

Copy `.env.example` to `.env` and adjust values if needed.

Required keys:

- `DATABASE_URL`
- `RABBITMQ_HOST`
- `RABBITMQ_PORT`
- `RABBITMQ_USERNAME`
- `RABBITMQ_PASSWORD`
- `RABBITMQ_VHOST`
- `INGESTION_QUEUE_NAME`
- `DLQ_QUEUE_NAME`
- `PRODUCER_PORT`
- `CONSUMER_PORT`
- `RETRY_COUNT`
- `RETRY_BACKOFF_BASE_SECONDS`
- `LOG_LEVEL`
- `CONSUMER_AUTO_START`

## Run the Full Stack

```bash
docker compose up -d --build
```

Expected services:

- Producer API: `http://localhost:8000`
- Consumer API: `http://localhost:8001`
- RabbitMQ Management UI: `http://localhost:15672`
- PostgreSQL: `localhost:5432`

## API Usage

### Ingest Event

```bash
curl -X POST http://localhost:8000/api/data/ingest \
  -H "Content-Type: application/json" \
  -d '{"user_id":"u-123","event_type":"checkout","amount":42}'
```

Success response:

- Status: `202 Accepted`
- Body includes the generated `message_id`, `timestamp`, and the original payload.

Validation failure:

- Status: `400 Bad Request`
- Returned when the body is malformed or the required fields are missing or invalid.

### Inspect Dead Letters

```bash
curl http://localhost:8001/api/dead-letters
```

Returns a JSON array of quarantined messages stored in PostgreSQL.

## Testing

### Unit Tests

```bash
pytest tests/unit --cov=app --cov-report=term-missing
```

### Integration Tests

The integration test expects the stack to be running and is enabled with an environment flag.

```bash
RUN_INTEGRATION_TESTS=1 pytest tests/integration
```

If you want to run the end-to-end test against custom endpoints, set:

- `PRODUCER_URL`
- `CONSUMER_URL`
- `DATABASE_URL`

## Health Checks

Both FastAPI services expose `GET /health`.
The Docker Compose file includes health checks for RabbitMQ and PostgreSQL and uses `depends_on` with `condition: service_healthy` so the application containers wait for infrastructure readiness. Compose service names are `producer_api`, `consumer_service`, `message_queue`, and `database`.

## Notes

- The consumer creates the database schema on startup.
- Duplicate messages are ignored safely through a unique constraint on `processed_events.message_id`.
- Dead-letter data is stored in the `dead_letter_queue` table, which serves as the inspection endpoint source.
