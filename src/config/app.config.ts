import { config } from 'dotenv'

// Load environment variables
config()

export const appConfig = {
  app: {
    name: process.env.APP_NAME || 'outbox-producer',
    version: process.env.APP_VERSION || '1.0.0',
    port: parseInt(process.env.PORT || '3000', 10),
    nodeEnv: process.env.NODE_ENV || 'development'
  },
  database: {
    url: process.env.DATABASE_URL!
  },
  kafka: {
    brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
    clientId: process.env.KAFKA_CLIENT_ID || 'outbox-producer',
    groupId: process.env.KAFKA_GROUP_ID || 'outbox-producer-group',
    topics: {
      userCreated: process.env.KAFKA_TOPIC_USER_CREATED || 'user.created'
    }
  },
  producer: {
    pollIntervalMs: parseInt(process.env.OUTBOX_POLL_INTERVAL_MS || '5000', 10),
    batchSize: parseInt(process.env.OUTBOX_BATCH_SIZE || '100', 10),
    maxRetries: parseInt(process.env.PRODUCER_MAX_RETRIES || '3', 10),
    retryDelayMs: parseInt(process.env.PRODUCER_RETRY_DELAY_MS || '1000', 10),
    supportedEventTypes: (process.env.SUPPORTED_EVENT_TYPES || 'user.created')
      .split(',')
      .map(type => type.trim())
  },
  logging: {
    level: process.env.LOG_LEVEL || 'info'
  },
  telemetry: {
    serviceName: process.env.OTEL_SERVICE_NAME || 'outbox-producer',
    serviceVersion: process.env.OTEL_SERVICE_VERSION || '1.0.0',
    jaegerEndpoint: process.env.OTEL_EXPORTER_JAEGER_ENDPOINT || 'http://localhost:14268/api/traces'
  }
}

// Validate required configuration
const requiredEnvVars = ['DATABASE_URL']

for (const envVar of requiredEnvVars) {
  if (!process.env[envVar]) {
    throw new Error(`Missing required environment variable: ${envVar}`)
  }
}
