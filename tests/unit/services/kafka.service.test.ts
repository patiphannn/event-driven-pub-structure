// Mock kafkajs first
const mockProducer = {
  connect: jest.fn(),
  disconnect: jest.fn(),
  send: jest.fn()
}

const mockKafka = jest.fn().mockImplementation(() => ({
  producer: jest.fn().mockReturnValue(mockProducer)
}))

jest.mock('kafkajs', () => ({
  Kafka: mockKafka
}))

// Import after mocking
import { KafkaService } from '../../../src/services/kafka.service'
import { KafkaMessage, ProducerConfig } from '../../../src/types/kafka'

describe('KafkaService', () => {
  let kafkaService: KafkaService
  const config: ProducerConfig = {
    clientId: 'test-client',
    brokers: ['localhost:9092'],
    maxRetries: 3,
    retryDelayMs: 1000
  }

  beforeEach(() => {
    jest.clearAllMocks()
    kafkaService = new KafkaService(config)
  })

  describe('constructor', () => {
    it('should create KafkaService instance', () => {
      expect(kafkaService).toBeInstanceOf(KafkaService)
      expect(mockKafka).toHaveBeenCalledWith({
        clientId: config.clientId,
        brokers: config.brokers,
        retry: {
          retries: config.maxRetries,
          initialRetryTime: config.retryDelayMs
        }
      })
    })
  })

  describe('connect', () => {
    it('should connect successfully', async () => {
      mockProducer.connect.mockResolvedValue(undefined)

      await kafkaService.connect()

      expect(mockProducer.connect).toHaveBeenCalled()
    })

    it('should handle connection errors', async () => {
      const error = new Error('Connection failed')
      mockProducer.connect.mockRejectedValue(error)

      await expect(kafkaService.connect()).rejects.toThrow('Connection failed')
    })
  })

  describe('disconnect', () => {
    it('should disconnect successfully', async () => {
      mockProducer.disconnect.mockResolvedValue(undefined)

      await kafkaService.disconnect()

      expect(mockProducer.disconnect).toHaveBeenCalled()
    })

    it('should handle disconnection errors', async () => {
      const error = new Error('Disconnection failed')
      mockProducer.disconnect.mockRejectedValue(error)

      await expect(kafkaService.disconnect()).rejects.toThrow('Disconnection failed')
    })
  })

  describe('sendMessage', () => {
    beforeEach(async () => {
      mockProducer.connect.mockResolvedValue(undefined)
      await kafkaService.connect()
    })

    it('should send message successfully', async () => {
      const message: KafkaMessage = {
        topic: 'test-topic',
        key: 'test-key',
        value: JSON.stringify({ userId: 'user-123' }),
        headers: {
          eventType: 'user.created'
        }
      }

      const mockResult = [{ partition: 0, baseOffset: '123', logAppendTime: '-1' }]
      mockProducer.send.mockResolvedValue(mockResult)

      await kafkaService.sendMessage(message)

      expect(mockProducer.send).toHaveBeenCalledWith({
        topic: message.topic,
        messages: [
          {
            key: message.key,
            value: message.value,
            headers: message.headers,
            timestamp: expect.any(String)
          }
        ]
      })
    })

    it('should throw error when not connected', async () => {
      const kafkaServiceDisconnected = new KafkaService(config)
      const message: KafkaMessage = {
        topic: 'test-topic',
        key: 'test-key',
        value: JSON.stringify({ userId: 'user-123' })
      }

      await expect(kafkaServiceDisconnected.sendMessage(message)).rejects.toThrow(
        'Kafka producer is not connected'
      )
    })

    it('should handle send errors', async () => {
      const message: KafkaMessage = {
        topic: 'test-topic',
        key: 'test-key',
        value: JSON.stringify({ userId: 'user-123' })
      }

      const error = new Error('Send failed')
      mockProducer.send.mockRejectedValue(error)

      await expect(kafkaService.sendMessage(message)).rejects.toThrow('Send failed')
    })
  })

  describe('sendMessages', () => {
    beforeEach(async () => {
      mockProducer.connect.mockResolvedValue(undefined)
      await kafkaService.connect()
    })

    it('should send multiple messages successfully', async () => {
      const messages: KafkaMessage[] = [
        { topic: 'test-topic', key: 'key1', value: JSON.stringify({ eventId: '1' }) },
        { topic: 'test-topic', key: 'key2', value: JSON.stringify({ eventId: '2' }) },
        { topic: 'test-topic', key: 'key3', value: JSON.stringify({ eventId: '3' }) }
      ]

      const mockResult = [{ partition: 0, baseOffset: '123', logAppendTime: '-1' }]
      mockProducer.send.mockResolvedValue(mockResult)

      await kafkaService.sendMessages(messages)

      // All messages are for the same topic, so should only call send once
      expect(mockProducer.send).toHaveBeenCalledTimes(1)
    })

    it('should throw error when not connected', async () => {
      const kafkaServiceDisconnected = new KafkaService(config)
      const messages: KafkaMessage[] = [
        { topic: 'test-topic', key: 'key1', value: JSON.stringify({ eventId: '1' }) }
      ]

      await expect(kafkaServiceDisconnected.sendMessages(messages)).rejects.toThrow(
        'Kafka producer is not connected'
      )
    })
  })
})
