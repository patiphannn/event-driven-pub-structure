import { OutboxRepository } from '../../../src/repositories/outbox.repository'
import { PrismaClient, OutboxEvent } from '@prisma/client'

// Mock PrismaClient
jest.mock('@prisma/client', () => ({
  PrismaClient: jest.fn().mockImplementation(() => ({
    outboxEvent: {
      findMany: jest.fn(),
      updateMany: jest.fn(),
      update: jest.fn(),
      findUnique: jest.fn(),
      count: jest.fn()
    }
  }))
}))

describe('OutboxRepository', () => {
  let repository: OutboxRepository
  let mockPrisma: jest.Mocked<PrismaClient>

  beforeEach(() => {
    mockPrisma = new PrismaClient() as jest.Mocked<PrismaClient>
    repository = new OutboxRepository(mockPrisma)
  })

  afterEach(() => {
    jest.clearAllMocks()
  })

  describe('getUnprocessedEvents', () => {
    it('should fetch unprocessed events with default limit', async () => {
      const mockEvents: OutboxEvent[] = [
        {
          id: 'event-1',
          event_type: 'user.created',
          event_data: { userId: 'user-123' },
          metadata: { correlationId: 'corr-123' },
          processed: false,
          processed_at: null,
          created_at: new Date()
        }
      ]

      ;(mockPrisma.outboxEvent.findMany as jest.Mock).mockResolvedValue(mockEvents)

      const result = await repository.getUnprocessedEvents()

      expect(mockPrisma.outboxEvent.findMany).toHaveBeenCalledWith({
        where: {
          processed: false,
          event_type: { in: ['user.created'] }
        },
        orderBy: { created_at: 'asc' },
        take: 100
      })
      expect(result).toEqual(mockEvents)
    })

    it('should fetch unprocessed events with custom limit', async () => {
      const limit = 50
      ;(mockPrisma.outboxEvent.findMany as jest.Mock).mockResolvedValue([])

      await repository.getUnprocessedEvents(limit)

      expect(mockPrisma.outboxEvent.findMany).toHaveBeenCalledWith({
        where: {
          processed: false,
          event_type: { in: ['user.created'] }
        },
        orderBy: { created_at: 'asc' },
        take: limit
      })
    })

    it('should handle database errors', async () => {
      const error = new Error('Database error')
      ;(mockPrisma.outboxEvent.findMany as jest.Mock).mockRejectedValue(error)

      await expect(repository.getUnprocessedEvents()).rejects.toThrow('Database error')
    })
  })

  describe('markAsProcessed', () => {
    it('should mark single event as processed', async () => {
      const eventIds = ['event-1']

      ;(mockPrisma.outboxEvent.updateMany as jest.Mock).mockResolvedValue({
        count: 1
      })

      await repository.markAsProcessed(eventIds)

      expect(mockPrisma.outboxEvent.updateMany).toHaveBeenCalledWith({
        where: { id: { in: eventIds } },
        data: {
          processed: true,
          processed_at: expect.any(Date)
        }
      })
    })

    it('should mark multiple events as processed', async () => {
      const eventIds = ['event-1', 'event-2', 'event-3']

      ;(mockPrisma.outboxEvent.updateMany as jest.Mock).mockResolvedValue({
        count: eventIds.length
      })

      await repository.markAsProcessed(eventIds)

      expect(mockPrisma.outboxEvent.updateMany).toHaveBeenCalledWith({
        where: { id: { in: eventIds } },
        data: {
          processed: true,
          processed_at: expect.any(Date)
        }
      })
    })

    it('should handle empty array', async () => {
      await repository.markAsProcessed([])

      expect(mockPrisma.outboxEvent.updateMany).toHaveBeenCalledWith({
        where: { id: { in: [] } },
        data: {
          processed: true,
          processed_at: expect.any(Date)
        }
      })
    })

    it('should handle database errors when marking as processed', async () => {
      const eventIds = ['event-1']
      const error = new Error('Database error')
      ;(mockPrisma.outboxEvent.updateMany as jest.Mock).mockRejectedValue(error)

      await expect(repository.markAsProcessed(eventIds)).rejects.toThrow('Database error')
    })
  })

  describe('getEventById', () => {
    it('should fetch event by id', async () => {
      const eventId = 'event-1'
      const mockEvent: OutboxEvent = {
        id: eventId,
        event_type: 'user.created',
        event_data: { userId: 'user-123' },
        metadata: { correlationId: 'corr-123' },
        processed: false,
        processed_at: null,
        created_at: new Date()
      }

      ;(mockPrisma.outboxEvent.findUnique as jest.Mock).mockResolvedValue(mockEvent)

      const result = await repository.getEventById(eventId)

      expect(mockPrisma.outboxEvent.findUnique).toHaveBeenCalledWith({
        where: { id: eventId }
      })
      expect(result).toEqual(mockEvent)
    })

    it('should return null for non-existent event', async () => {
      const eventId = 'non-existent'
      ;(mockPrisma.outboxEvent.findUnique as jest.Mock).mockResolvedValue(null)

      const result = await repository.getEventById(eventId)

      expect(result).toBeNull()
    })
  })

  describe('getProcessedEventsCount', () => {
    it('should return count of processed events', async () => {
      const expectedCount = 42
      ;(mockPrisma.outboxEvent.count as jest.Mock).mockResolvedValue(expectedCount)

      const result = await repository.getProcessedEventsCount()

      expect(mockPrisma.outboxEvent.count).toHaveBeenCalledWith({
        where: {
          processed: true,
          event_type: { in: ['user.created'] }
        }
      })
      expect(result).toBe(expectedCount)
    })
  })

  describe('getUnprocessedEventsCount', () => {
    it('should return count of unprocessed events', async () => {
      const expectedCount = 15
      ;(mockPrisma.outboxEvent.count as jest.Mock).mockResolvedValue(expectedCount)

      const result = await repository.getUnprocessedEventsCount()

      expect(mockPrisma.outboxEvent.count).toHaveBeenCalledWith({
        where: {
          processed: false,
          event_type: { in: ['user.created'] }
        }
      })
      expect(result).toBe(expectedCount)
    })
  })
})
