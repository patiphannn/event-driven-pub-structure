# Event-Driven Pub Structure with Outbox Pattern

A TypeScript microservice implementing the Outbox Pattern for reliable event publishing to Kafka.

## Overview

This service reads unprocessed events from an outbox table in PostgreSQL and publishes them to Kafka topics, ensuring reliable message delivery using the transactional outbox pattern.

## Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   Application   │───▶│   Outbox Table   │    │      Kafka      │
│   (Database)    │    │  (PostgreSQL)    │    │    (Topics)     │
└─────────────────┘    └──────────────────┘    └─────────────────┘
                              │                          ▲
                              │                          │
                              ▼                          │
                        ┌──────────────────┐            │
                        │ Outbox Producer  │────────────┘
                        │   (This Service) │
                        └──────────────────┘
```

## Features

- **Outbox Pattern Implementation**: Ensures reliable message publishing
- **Kafka Integration**: Publishes events to Kafka topics
- **OpenTelemetry**: Distributed tracing and observability
- **Prisma ORM**: Type-safe database operations
- **Structured Logging**: Using Pino for JSON structured logs
- **Health Checks**: Database and Kafka connectivity monitoring
- **Graceful Shutdown**: Clean service termination
- **Comprehensive Testing**: Unit and integration tests

## Technology Stack

- **Node.js** with TypeScript
- **Prisma** for database ORM
- **KafkaJS** for Kafka integration
- **Pino** for structured logging
- **OpenTelemetry** for observability
- **Jest** for testing
- **TestContainers** for integration testing

## Project Structure

```
src/
├── config/             # Configuration files
├── producers/          # Outbox producer logic
├── repositories/       # Data access layer
├── services/          # Business services
├── types/             # TypeScript type definitions
├── utils/             # Utility functions
└── index.ts           # Application entry point

tests/
├── unit/              # Unit tests
├── integration/       # Integration tests
└── helpers/           # Test utilities

prisma/
└── schema.prisma      # Database schema
```

## Quick Start

### Prerequisites

- Node.js 18+
- PostgreSQL database
- Kafka cluster
- Docker (for development)

### Installation

1. Clone the repository:
```bash
git clone <repository-url>
cd event-driven-pub-structure
```

2. Install dependencies:
```bash
npm install
```

3. Setup environment variables:
```bash
cp .env.example .env
# Edit .env with your configuration
```

4. Run database migrations:
```bash
npm run prisma:migrate
```

5. Start the service:
```bash
npm run dev
```

## Configuration

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `DATABASE_URL` | PostgreSQL connection string | Required |
| `KAFKA_BROKERS` | Kafka broker addresses | `localhost:9092` |
| `KAFKA_CLIENT_ID` | Kafka client identifier | `outbox-producer` |
| `OUTBOX_POLL_INTERVAL_MS` | Polling interval in milliseconds | `5000` |
| `OUTBOX_BATCH_SIZE` | Number of events to process per batch | `100` |
| `LOG_LEVEL` | Logging level | `info` |

### Kafka Topics

Topics are automatically determined by the `event_type` field from the outbox events. The service publishes each event to a Kafka topic with the same name as its `event_type`:

- Event with `event_type: "user.created"` → Kafka topic: `user.created`
- Event with `event_type: "order.placed"` → Kafka topic: `order.placed`  
- Event with `event_type: "payment.processed"` → Kafka topic: `payment.processed`

This approach eliminates the need for topic configuration and allows dynamic event type support.

## Usage

### Outbox Event Model

The service processes events from the `outbox_events` table:

```sql
CREATE TABLE outbox_events (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  event_type VARCHAR NOT NULL,
  event_data JSONB NOT NULL,
  metadata JSONB,
  processed BOOLEAN DEFAULT FALSE,
  processed_at TIMESTAMP,
  created_at TIMESTAMP DEFAULT NOW()
);
```

### Supported Event Types

#### user.created

```json
{
  "event_type": "user.created",
  "event_data": {
    "userId": "123e4567-e89b-12d3-a456-426614174000",
    "email": "user@example.com",
    "name": "John Doe",
    "createdAt": "2023-01-01T00:00:00.000Z"
  },
  "metadata": {
    "correlationId": "correlation-123"
  }
}
```

### Adding New Event Types

Adding new event types is now much simpler since topics are automatically derived from the `event_type`:

1. Define the event interface in `src/types/events.ts` (optional, for type safety)
2. Add the new event type to the `SUPPORTED_EVENT_TYPES` environment variable if you want to process it
3. Optionally add custom key extraction logic in `src/producers/outbox.producer.ts` if needed

Events will automatically be published to Kafka topics matching their `event_type` name.

## Development

### Running Tests

```bash
# Unit tests
npm run test:unit

# Integration tests
npm run test:integration

# All tests with coverage
npm run test:coverage
```

### Code Quality

```bash
# Linting
npm run lint

# Fix linting issues
npm run lint:fix
```

### Database Operations

```bash
# Generate Prisma client
npm run prisma:generate

# Run migrations
npm run prisma:migrate

# Open Prisma Studio
npm run prisma:studio
```

## Monitoring

### Health Checks

The service performs periodic health checks on:
- Database connectivity
- Kafka producer connection
- Outbox producer status

### Observability

- **Metrics**: OpenTelemetry metrics for processing rates and errors
- **Tracing**: Distributed tracing for request flow
- **Logging**: Structured JSON logs with correlation IDs

### Key Metrics

- `outbox.events.processed` - Number of events processed
- `outbox.events.failed` - Number of failed events
- `kafka.messages.sent` - Number of messages sent to Kafka
- `kafka.errors` - Kafka publication errors

## Production Deployment

### Docker

```dockerfile
FROM node:18-alpine
WORKDIR /app
COPY package*.json ./
RUN npm ci --only=production
COPY dist ./dist
COPY prisma ./prisma
RUN npx prisma generate
CMD ["npm", "start"]
```

### Environment Considerations

- Use connection pooling for PostgreSQL
- Configure Kafka producer for high throughput
- Set appropriate log levels
- Enable OpenTelemetry exports
- Configure graceful shutdown timeouts

## Troubleshooting

### Common Issues

1. **Database Connection Errors**
   - Verify DATABASE_URL format
   - Check database connectivity
   - Ensure migrations are applied

2. **Kafka Connection Issues**
   - Verify broker addresses
   - Check network connectivity
   - Validate topic existence

3. **High Memory Usage**
   - Reduce batch size
   - Check for memory leaks in event processing
   - Monitor Kafka producer buffers

### Debugging

Enable debug logging:
```bash
LOG_LEVEL=debug npm run dev
```

View processing metrics:
```bash
# Check unprocessed events
SELECT COUNT(*) FROM outbox_events WHERE processed = false;

# Check recent processing
SELECT * FROM outbox_events 
WHERE processed_at > NOW() - INTERVAL '1 hour'
ORDER BY processed_at DESC;
```

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## License

MIT License - see LICENSE file for details
