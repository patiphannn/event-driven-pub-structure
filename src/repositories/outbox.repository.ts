import { trace } from '@opentelemetry/api'
import type { PrismaClient, OutboxEvent } from '@prisma/client'

import { appConfig } from '@/config/app.config'
import { DEFAULT_BATCH_SIZE } from '@/constants'
import { logger } from '@/utils/logger'

const tracer = trace.getTracer('outbox-repository')

export class OutboxRepository {
  constructor (private prisma: PrismaClient) {
    // Constructor implementation
  }

  /**
   * Get and lock unprocessed events for concurrent processing using FOR UPDATE SKIP LOCKED
   * This prevents multiple workers from processing the same events simultaneously
   */
  async getAndLockUnprocessedEvents (limit: number = DEFAULT_BATCH_SIZE): Promise<OutboxEvent[]> {
    return tracer.startActiveSpan('outbox.getAndLockUnprocessedEvents', async span => {
      try {
        span.setAttributes({
          'outbox.limit': limit
        })

        // Use raw SQL with FOR UPDATE SKIP LOCKED for concurrent processing
        const events = await this.prisma.$queryRawUnsafe<OutboxEvent[]>(
          `
          SELECT * FROM "outbox_events"
          WHERE processed = false 
            AND event_type = ANY($1::text[])
          ORDER BY created_at ASC
          FOR UPDATE SKIP LOCKED
          LIMIT $2
        `,
          appConfig.producer.supportedEventTypes,
          limit
        )

        span.setAttributes({
          'outbox.events.count': events.length
        })

        logger.debug(
          {
            count: events.length,
            limit,
            supportedEventTypes: appConfig.producer.supportedEventTypes
          },
          'Retrieved and locked unprocessed outbox events for concurrent processing'
        )

        return events
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        logger.error({ error, limit }, 'Failed to get and lock unprocessed events')
        throw error
      } finally {
        span.end()
      }
    })
  }

  /**
   * Atomically mark events as processing and return them using FOR UPDATE SKIP LOCKED
   * This combines selection and status update in a single transaction
   */
  async getAndMarkAsProcessing (limit: number = DEFAULT_BATCH_SIZE): Promise<OutboxEvent[]> {
    return tracer.startActiveSpan('outbox.getAndMarkAsProcessing', async span => {
      try {
        span.setAttributes({
          'outbox.limit': limit
        })

        // Use a transaction to atomically select and update events
        const events = await this.prisma.$transaction(
          async tx => {
            const events = await tx.$queryRawUnsafe<OutboxEvent[]>(
              `
            UPDATE "outbox_events"
            SET processed = true, processed_at = NOW()
            WHERE id IN (
              SELECT id FROM "outbox_events"
              WHERE processed = false 
                AND event_type = ANY($1::text[])
              ORDER BY created_at ASC
              FOR UPDATE SKIP LOCKED
              LIMIT $2
            )
            RETURNING *
          `,
              appConfig.producer.supportedEventTypes,
              limit
            )

            return events
          },
          {
            isolationLevel: 'Serializable'
          }
        )

        span.setAttributes({
          'outbox.events.count': events.length
        })

        logger.debug(
          {
            count: events.length,
            limit,
            supportedEventTypes: appConfig.producer.supportedEventTypes
          },
          'Atomically retrieved and marked events as processing'
        )

        return events
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        logger.error({ error, limit }, 'Failed to get and mark events as processing')
        throw error
      } finally {
        span.end()
      }
    })
  }

  async getUnprocessedEvents (limit: number = DEFAULT_BATCH_SIZE): Promise<OutboxEvent[]> {
    return tracer.startActiveSpan('outbox.getUnprocessedEvents', async span => {
      try {
        span.setAttributes({
          'outbox.limit': limit
        })

        const events = await this.prisma.outboxEvent.findMany({
          where: {
            processed: false,
            event_type: {
              in: appConfig.producer.supportedEventTypes
            }
          },
          orderBy: {
            created_at: 'asc'
          },
          take: limit
        })

        span.setAttributes({
          'outbox.events.count': events.length
        })

        logger.debug(
          {
            count: events.length,
            limit,
            supportedEventTypes: appConfig.producer.supportedEventTypes
          },
          'Retrieved unprocessed outbox events for supported event types'
        )

        return events
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        logger.error({ error, limit }, 'Failed to get unprocessed events')
        throw error
      } finally {
        span.end()
      }
    })
  }

  async markAsProcessed (eventIds: string[]): Promise<void> {
    return tracer.startActiveSpan('outbox.markAsProcessed', async span => {
      try {
        span.setAttributes({
          'outbox.events.ids.count': eventIds.length
        })

        await this.prisma.outboxEvent.updateMany({
          where: {
            id: {
              in: eventIds
            }
          },
          data: {
            processed: true,
            processed_at: new Date()
          }
        })

        logger.debug(
          {
            eventIds,
            count: eventIds.length
          },
          'Marked events as processed'
        )
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        logger.error({ error, eventIds }, 'Failed to mark events as processed')
        throw error
      } finally {
        span.end()
      }
    })
  }

  async getEventById (id: string): Promise<OutboxEvent | null> {
    return tracer.startActiveSpan('outbox.getEventById', async span => {
      try {
        span.setAttributes({
          'outbox.event.id': id
        })

        const event = await this.prisma.outboxEvent.findUnique({
          where: { id }
        })

        logger.debug({ id, found: !!event }, 'Retrieved outbox event by ID')

        return event
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        logger.error({ error, id }, 'Failed to get event by ID')
        throw error
      } finally {
        span.end()
      }
    })
  }

  async getProcessedEventsCount (): Promise<number> {
    return tracer.startActiveSpan('outbox.getProcessedEventsCount', async span => {
      try {
        const count = await this.prisma.outboxEvent.count({
          where: {
            processed: true,
            event_type: {
              in: appConfig.producer.supportedEventTypes
            }
          }
        })

        span.setAttributes({
          'outbox.processed.count': count
        })

        return count
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        logger.error({ error }, 'Failed to get processed events count')
        throw error
      } finally {
        span.end()
      }
    })
  }

  async getUnprocessedEventsCount (): Promise<number> {
    return tracer.startActiveSpan('outbox.getUnprocessedEventsCount', async span => {
      try {
        const count = await this.prisma.outboxEvent.count({
          where: {
            processed: false,
            event_type: {
              in: appConfig.producer.supportedEventTypes
            }
          }
        })

        span.setAttributes({
          'outbox.unprocessed.count': count
        })

        return count
      } catch (error) {
        span.recordException(error as Error)
        span.setStatus({ code: 2, message: (error as Error).message })
        logger.error({ error }, 'Failed to get unprocessed events count')
        throw error
      } finally {
        span.end()
      }
    })
  }
}
