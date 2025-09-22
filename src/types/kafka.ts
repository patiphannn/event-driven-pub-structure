export interface KafkaMessage {
  topic: string
  key?: string
  value: string
  headers?: Record<string, string>
}

export interface ProducerConfig {
  brokers: string[]
  clientId: string
  maxRetries: number
  retryDelayMs: number
}

export interface OutboxProducerConfig {
  pollIntervalMs: number
  batchSize: number
}
