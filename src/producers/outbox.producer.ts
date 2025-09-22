import { trace } from '@opentelemetry/api'
import type { OutboxEvent } from '@prisma/client'

import { appConfig } from '@/config/app.config'
import type { OutboxRepository } from '@/repositories/outbox.repository'
import type { KafkaService } from '@/services/kafka.service'
import type { UserCreatedEvent, EventMetadata } from '@/types/events'
import type { KafkaMessage } from '@/types/kafka'
import { logger } from '@/utils/logger'

const tracer = trace.getTracer('outbox-producer')

export class OutboxProducer {
  private isRunning: boolean = false
  private intervalId?: NodeJS.Timeout

  constructor (
    private outboxRepository: OutboxRepository,
    private kafkaService: KafkaService
  ) {
    // Constructor implementation
  }

  async start (): Promise<void> {
    return tracer.startActiveSpan('outbox.producer.start', async span => {
      try {
        if (this.isRunning) {
          logger.warn('Outbox producer is already running')
          return
        }

        logger.info('Starting outbox producer...')
        this.isRunning = true

        // Start polling for events
        this.intervalId = setInterval(async () => {
          try {
            await this.processOutboxEvents()
          } catch (error) {
            logger.error({ error }, 'Error processing outbox events')
          }
        }, appConfig.producer.pollIntervalMs)

        // Initial processing
        await this.processOutboxEvents()

        logger.info(
          {
            pollIntervalMs: appConfig.producer.pollIntervalMs,
            batchSize: appConfig.producer.batchSize
          },
          'Outbox producer started successfully'
        )
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        logger.error({ error }, 'Failed to start outbox producer')
        throw error
      } finally {
        span.end()
      }
    })
  }

  async stop (): Promise<void> {
    return tracer.startActiveSpan('outbox.producer.stop', async span => {
      try {
        if (!this.isRunning) {
          logger.warn('Outbox producer is not running')
          return
        }

        logger.info('Stopping outbox producer...')
        this.isRunning = false

        if (this.intervalId) {
          clearInterval(this.intervalId)
          this.intervalId = undefined
        }

        logger.info('Outbox producer stopped successfully')
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        logger.error({ error }, 'Failed to stop outbox producer')
        throw error
      } finally {
        span.end()
      }
    })
  }

  private async processOutboxEvents (): Promise<void> {
    return tracer.startActiveSpan('outbox.producer.processEvents', async span => {
      try {
        const events = await this.outboxRepository.getUnprocessedEvents(
          appConfig.producer.batchSize
        )

        if (events.length === 0) {
          logger.debug('No unprocessed events found')
          return
        }

        span.setAttributes({
          'outbox.events.count': events.length
        })

        logger.info({ eventCount: events.length }, 'Processing outbox events')

        const messages: KafkaMessage[] = []
        const processedEventIds: string[] = []

        for (const event of events) {
          try {
            const message = this.convertEventToKafkaMessage(event)
            messages.push(message)
            processedEventIds.push(event.id)
          } catch (error) {
            logger.error(
              {
                error,
                eventId: event.id,
                eventType: event.event_type
              },
              'Failed to convert event to Kafka message'
            )
            // Skip this event but continue with others
          }
        }

        if (messages.length === 0) {
          logger.warn('No valid messages to send')
          return
        }

        // Send messages to Kafka
        await this.kafkaService.sendMessages(messages)

        // Mark events as processed
        await this.outboxRepository.markAsProcessed(processedEventIds)

        logger.info(
          {
            processedCount: processedEventIds.length,
            skippedCount: events.length - processedEventIds.length
          },
          'Outbox events processed successfully'
        )

        span.setAttributes({
          'outbox.processed.count': processedEventIds.length,
          'outbox.skipped.count': events.length - processedEventIds.length
        })
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        logger.error({ error }, 'Failed to process outbox events')
        throw error
      } finally {
        span.end()
      }
    })
  }

  private convertEventToKafkaMessage (event: OutboxEvent): KafkaMessage {
    return tracer.startActiveSpan('outbox.producer.convertEvent', span => {
      try {
        span.setAttributes({
          'outbox.event.id': event.id,
          'outbox.event.type': event.event_type
        })

        let topic: string
        let key: string

        switch (event.event_type) {
        case 'user.created': {
          topic = appConfig.kafka.topics.userCreated
          const userData = event.event_data as unknown as UserCreatedEvent
          key = userData.userId
          break
        }
        default:
          throw new Error(`Unsupported event type: ${event.event_type}`)
        }

        const metadata: EventMetadata = {
          correlationId: (event.metadata as any)?.correlationId,
          source: appConfig.app.name,
          version: appConfig.app.version,
          timestamp: event.created_at
        }

        const messagePayload = {
          id: event.id,
          type: event.event_type,
          data: event.event_data,
          metadata,
          timestamp: event.created_at.toISOString()
        }

        const headers: Record<string, string> = {
          'event-id': event.id,
          'event-type': event.event_type,
          'event-source': appConfig.app.name,
          'content-type': 'application/json'
        }

        if (metadata.correlationId) {
          headers['correlation-id'] = metadata.correlationId
        }

        return {
          topic,
          key,
          value: JSON.stringify(messagePayload),
          headers
        }
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        throw error
      } finally {
        span.end()
      }
    })
  }

  isProducerRunning (): boolean {
    return this.isRunning
  }
}
