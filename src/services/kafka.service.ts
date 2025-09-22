import { trace } from '@opentelemetry/api'
import type { Producer, ProducerRecord } from 'kafkajs'
import { Kafka } from 'kafkajs'

import { appConfig } from '@/config/app.config'
import type { KafkaMessage, ProducerConfig } from '@/types/kafka'
import { logger } from '@/utils/logger'

const tracer = trace.getTracer('kafka-service')

export class KafkaService {
  private kafka: Kafka
  private producer: Producer
  private isConnected: boolean = false

  constructor (private config: ProducerConfig) {
    this.kafka = new Kafka({
      clientId: config.clientId,
      brokers: config.brokers,
      retry: {
        retries: config.maxRetries,
        initialRetryTime: config.retryDelayMs
      }
    })

    this.producer = this.kafka.producer({
      allowAutoTopicCreation: false,
      transactionTimeout: 30000
    })
  }

  async connect (): Promise<void> {
    return tracer.startActiveSpan('kafka.connect', async span => {
      try {
        await this.producer.connect()
        this.isConnected = true
        logger.info('Kafka producer connected successfully')
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        logger.error({ error }, 'Failed to connect to Kafka')
        throw error
      } finally {
        span.end()
      }
    })
  }

  async disconnect (): Promise<void> {
    return tracer.startActiveSpan('kafka.disconnect', async span => {
      try {
        await this.producer.disconnect()
        this.isConnected = false
        logger.info('Kafka producer disconnected successfully')
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        logger.error({ error }, 'Failed to disconnect from Kafka')
        throw error
      } finally {
        span.end()
      }
    })
  }

  async sendMessage (message: KafkaMessage): Promise<void> {
    return tracer.startActiveSpan('kafka.sendMessage', async span => {
      try {
        if (!this.isConnected) {
          throw new Error('Kafka producer is not connected')
        }

        span.setAttributes({
          'kafka.topic': message.topic,
          'kafka.key': message.key || '',
          'kafka.message.size': message.value.length
        })

        const record: ProducerRecord = {
          topic: message.topic,
          messages: [
            {
              key: message.key,
              value: message.value,
              headers: message.headers,
              timestamp: Date.now().toString()
            }
          ]
        }

        const result = await this.producer.send(record)

        logger.debug(
          {
            topic: message.topic,
            key: message.key,
            partition: result[0].partition,
            offset: result[0].baseOffset
          },
          'Message sent to Kafka successfully'
        )

        span.setAttributes({
          'kafka.partition': result[0].partition,
          'kafka.offset': result[0].baseOffset?.toString() || 'unknown'
        })
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        logger.error(
          {
            error,
            topic: message.topic,
            key: message.key
          },
          'Failed to send message to Kafka'
        )
        throw error
      } finally {
        span.end()
      }
    })
  }

  async sendMessages (messages: KafkaMessage[]): Promise<void> {
    return tracer.startActiveSpan('kafka.sendMessages', async span => {
      try {
        if (!this.isConnected) {
          throw new Error('Kafka producer is not connected')
        }

        span.setAttributes({
          'kafka.messages.count': messages.length
        })

        // Group messages by topic
        const messagesByTopic = new Map<string, KafkaMessage[]>()
        for (const message of messages) {
          if (!messagesByTopic.has(message.topic)) {
            messagesByTopic.set(message.topic, [])
          }
          messagesByTopic.get(message.topic)!.push(message)
        }

        // Send messages for each topic
        for (const [topic, topicMessages] of messagesByTopic) {
          const record: ProducerRecord = {
            topic,
            messages: topicMessages.map(msg => ({
              key: msg.key,
              value: msg.value,
              headers: msg.headers,
              timestamp: Date.now().toString()
            }))
          }

          await this.producer.send(record)
        }

        logger.debug(
          {
            messageCount: messages.length,
            topics: Array.from(messagesByTopic.keys())
          },
          'Batch messages sent to Kafka successfully'
        )
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        logger.error(
          {
            error,
            messageCount: messages.length
          },
          'Failed to send batch messages to Kafka'
        )
        throw error
      } finally {
        span.end()
      }
    })
  }

  isProducerConnected (): boolean {
    return this.isConnected
  }
}

// Create and export singleton instance
export const kafkaService = new KafkaService({
  brokers: appConfig.kafka.brokers,
  clientId: appConfig.kafka.clientId,
  maxRetries: appConfig.producer.maxRetries,
  retryDelayMs: appConfig.producer.retryDelayMs
})
