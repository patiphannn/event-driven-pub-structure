# Test Suite Documentation

## Overview
Complete test suite for the Event-Driven Publisher with Outbox Pattern implementation.

## Test Structure

```
tests/
├── setup.ts                           # Global test configuration
├── unit/                              # Unit tests
│   ├── repositories/
│   │   └── outbox.repository.test.ts  # OutboxRepository unit tests
│   ├── services/
│   │   └── kafka.service.test.ts      # KafkaService unit tests
│   └── producers/
│       └── outbox.producer.test.ts    # OutboxProducer unit tests
└── integration/
    └── outbox.integration.test.ts     # Integration tests (skipped)
```

## Test Coverage

### Unit Tests ✅
- **34 tests passing**
- Coverage across all major components

#### OutboxRepository Tests (11 tests)
- ✅ getUnprocessedEvents with various limits and scenarios
- ✅ markAsProcessed functionality with batch updates
- ✅ getEventById lookup operations
- ✅ Count operations (processed/unprocessed events)
- ✅ Error handling for database failures

#### KafkaService Tests (13 tests)
- ✅ Connection/disconnection lifecycle
- ✅ Single message sending with proper message format
- ✅ Batch message sending grouped by topic
- ✅ Connection state management
- ✅ Error handling for connection failures and send failures

#### OutboxProducer Tests (10 tests)
- ✅ Producer lifecycle (start/stop operations)
- ✅ Event processing with database integration
- ✅ Message conversion from OutboxEvent to KafkaMessage
- ✅ Batch processing of events
- ✅ Status tracking (isProducerRunning)
- ✅ Configuration management

### Integration Tests 📋
- **Skipped** - Requires actual database and Kafka instances
- Ready for execution in CI/CD environments with TestContainers
- Covers end-to-end event processing scenarios

## Key Testing Patterns

### Mocking Strategy
- **Repository Layer**: Mocked PrismaClient with method-level mocks
- **Service Layer**: Mocked KafkaJS producer with connection state simulation
- **Producer Layer**: Dependency injection with mocked services

### Test Configuration
- Environment-specific setup in `tests/setup.ts`
- Proper config mocking for app configuration
- Isolated test environments with cleanup

### Error Simulation
- Database connection failures
- Kafka producer disconnections
- Message sending failures
- Invalid event type handling

## Running Tests

```bash
# Run all unit tests
npm test -- --testPathPattern="tests/unit"

# Run specific test suite
npm test tests/unit/repositories/outbox.repository.test.ts

# Run with coverage
npm test -- --coverage

# Run integration tests (requires setup)
npm test tests/integration/outbox.integration.test.ts
```

## Test Results Summary

```
Test Suites: 3 passed, 4 total (1 skipped)
Tests:       34 passed, 34 total
Snapshots:   0 total
Time:        ~2s
```

## Integration Test Requirements

For running integration tests, you need:

1. **PostgreSQL Database**
   ```bash
   docker run -d \
     --name test-postgres \
     -e POSTGRES_PASSWORD=test \
     -e POSTGRES_DB=test_db \
     -p 5433:5432 \
     postgres:14
   ```

2. **Kafka Cluster**
   ```bash
   docker run -d \
     --name test-kafka \
     -p 9093:9092 \
     -e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181 \
     -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9093 \
     confluentinc/cp-kafka:latest
   ```

3. **Environment Variables**
   ```env
   TEST_DATABASE_URL=postgresql://postgres:test@localhost:5433/test_db
   TEST_KAFKA_BROKERS=localhost:9093
   ```

## Best Practices Demonstrated

1. **Comprehensive Mocking**: Proper isolation of units under test
2. **Error Handling**: Testing both success and failure scenarios
3. **Async Testing**: Proper handling of Promise-based operations
4. **Type Safety**: Maintaining TypeScript type checking in tests
5. **Test Organization**: Clear separation of concerns and test categories
6. **Configuration Management**: Proper test environment setup
