import { OutboxProducer } from '../../../src/producers/outbox.producer'
import { OutboxRepository } from '../../../src/repositories/outbox.repository'
import { KafkaService } from '../../../src/services/kafka.service'
import { OutboxEvent } from '@prisma/client'

// Mock the dependencies
jest.mock('../../../src/repositories/outbox.repository')
jest.mock('../../../src/services/kafka.service')
jest.mock('../../../src/utils/logger')
jest.mock('../../../src/config/app.config', () => ({
  appConfig: {
    producer: {
      pollIntervalMs: 5000,
      batchSize: 10
    },
    kafka: {},
    app: {
      name: 'test-service',
      version: '1.0.0'
    },
    logging: {
      level: 'info'
    }
  }
}))

describe('OutboxProducer', () => {
  let outboxProducer: OutboxProducer
  let mockOutboxRepository: jest.Mocked<OutboxRepository>
  let mockKafkaService: jest.Mocked<KafkaService>

  beforeEach(() => {
    // Create mock instances
    mockOutboxRepository = new OutboxRepository({} as any) as jest.Mocked<OutboxRepository>
    mockKafkaService = new KafkaService({} as any) as jest.Mocked<KafkaService>

    // Mock all methods with default implementations
    mockOutboxRepository.getUnprocessedEvents = jest.fn().mockResolvedValue([])
    mockOutboxRepository.markAsProcessed = jest.fn().mockResolvedValue(undefined)
    mockOutboxRepository.getEventById = jest.fn().mockResolvedValue(null)
    mockOutboxRepository.getProcessedEventsCount = jest.fn().mockResolvedValue(0)
    mockOutboxRepository.getUnprocessedEventsCount = jest.fn().mockResolvedValue(0)

    mockKafkaService.sendMessage = jest.fn().mockResolvedValue(undefined)
    mockKafkaService.sendMessages = jest.fn().mockResolvedValue(undefined)
    mockKafkaService.connect = jest.fn().mockResolvedValue(undefined)
    mockKafkaService.disconnect = jest.fn().mockResolvedValue(undefined)
    mockKafkaService.isProducerConnected = jest.fn().mockReturnValue(true)

    // Create OutboxProducer instance
    outboxProducer = new OutboxProducer(mockOutboxRepository, mockKafkaService)
  })

  afterEach(() => {
    jest.clearAllMocks()
  })

  describe('constructor', () => {
    it('should create an instance', () => {
      expect(outboxProducer).toBeInstanceOf(OutboxProducer)
    })
  })

  describe('start', () => {
    it('should start the producer and begin polling', async () => {
      const processSpy = jest.spyOn(outboxProducer as any, 'processOutboxEvents')
      processSpy.mockImplementation(() => Promise.resolve())

      await outboxProducer.start()

      expect(processSpy).toHaveBeenCalled()
      await outboxProducer.stop()
    })

    it('should warn if already running', async () => {
      const processSpy = jest.spyOn(outboxProducer as any, 'processOutboxEvents')
      processSpy.mockImplementation(() => Promise.resolve())

      await outboxProducer.start()
      await outboxProducer.start() // Second call

      expect(processSpy).toHaveBeenCalledTimes(1)
      await outboxProducer.stop()
    })

    it('should handle errors during startup', async () => {
      const processSpy = jest.spyOn(outboxProducer as any, 'processOutboxEvents')
      processSpy.mockImplementation(() => Promise.resolve())

      await outboxProducer.start()
      await outboxProducer.stop()
    })
  })

  describe('stop', () => {
    it('should stop the producer', async () => {
      const processSpy = jest.spyOn(outboxProducer as any, 'processOutboxEvents')
      processSpy.mockImplementation(() => Promise.resolve())

      await outboxProducer.start()

      expect(outboxProducer.isProducerRunning()).toBe(true)

      await outboxProducer.stop()

      expect(outboxProducer.isProducerRunning()).toBe(false)
    })

    it('should warn if not running', async () => {
      await outboxProducer.stop() // Should not throw
    })
  })

  describe('processOutboxEvents', () => {
    const mockEvents: OutboxEvent[] = [
      {
        id: '1',
        event_type: 'user.created',
        event_data: { userId: 'user-1', email: 'test@example.com' },
        metadata: { correlationId: 'corr-1' },
        processed: false,
        processed_at: null,
        created_at: new Date()
      }
    ]

    it('should process unprocessed events', async () => {
      mockOutboxRepository.getUnprocessedEvents.mockResolvedValue(mockEvents)
      mockOutboxRepository.markAsProcessed.mockResolvedValue()
      mockKafkaService.sendMessages.mockResolvedValue()

      await (outboxProducer as any).processOutboxEvents()

      expect(mockOutboxRepository.getUnprocessedEvents).toHaveBeenCalledWith(10)
      expect(mockKafkaService.sendMessages).toHaveBeenCalled()
      expect(mockOutboxRepository.markAsProcessed).toHaveBeenCalledWith(['1'])
    })

    it('should handle no events', async () => {
      mockOutboxRepository.getUnprocessedEvents.mockResolvedValue([])

      await (outboxProducer as any).processOutboxEvents()

      expect(mockKafkaService.sendMessages).not.toHaveBeenCalled()
      expect(mockOutboxRepository.markAsProcessed).not.toHaveBeenCalled()
    })

    it('should handle processing errors', async () => {
      mockOutboxRepository.getUnprocessedEvents.mockResolvedValue(mockEvents)
      mockKafkaService.sendMessages.mockRejectedValue(new Error('Kafka error'))

      await expect((outboxProducer as any).processOutboxEvents()).rejects.toThrow('Kafka error')
    })
  })

  describe('convertEventToKafkaMessage', () => {
    const mockEvent: OutboxEvent = {
      id: 'event-1',
      event_type: 'user.created',
      event_data: {
        userId: 'user-123',
        email: 'test@example.com',
        name: 'Test User',
        createdAt: new Date().toISOString()
      },
      metadata: { correlationId: 'corr-123' },
      processed: false,
      processed_at: null,
      created_at: new Date()
    }

    it('should convert user.created event to Kafka message', () => {
      const kafkaMessage = (outboxProducer as any).convertEventToKafkaMessage(mockEvent)

      expect(kafkaMessage).toEqual(
        expect.objectContaining({
          topic: 'user.created',
          key: 'user-123',
          value: expect.any(String),
          headers: expect.objectContaining({
            'event-id': 'event-1',
            'event-type': 'user.created',
            'event-source': 'test-service',
            'content-type': 'application/json',
            'correlation-id': 'corr-123'
          })
        })
      )

      const messagePayload = JSON.parse(kafkaMessage.value)
      expect(messagePayload).toEqual(
        expect.objectContaining({
          id: 'event-1',
          type: 'user.created',
          data: mockEvent.event_data,
          metadata: expect.objectContaining({
            correlationId: 'corr-123',
            source: 'test-service',
            version: '1.0.0'
          })
        })
      )
    })

    it('should handle unsupported event type by using event_type as topic and event ID as key', () => {
      const unsupportedEvent = {
        ...mockEvent,
        event_type: 'unsupported.event'
      }

      const kafkaMessage = (outboxProducer as any).convertEventToKafkaMessage(unsupportedEvent)

      expect(kafkaMessage).toEqual(
        expect.objectContaining({
          topic: 'unsupported.event',
          key: 'event-1', // Uses event ID as key for unsupported event types
          headers: expect.objectContaining({
            'event-type': 'unsupported.event'
          })
        })
      )
    })
  })

  describe('isProducerRunning', () => {
    it('should return true when producer is running', async () => {
      // Mock the getUnprocessedEvents to return empty array to avoid processing errors
      mockOutboxRepository.getUnprocessedEvents.mockResolvedValue([])

      await outboxProducer.start()

      expect(outboxProducer.isProducerRunning()).toBe(true)

      await outboxProducer.stop()
    })

    it('should return false when producer is not running', () => {
      expect(outboxProducer.isProducerRunning()).toBe(false)
    })
  })
})
