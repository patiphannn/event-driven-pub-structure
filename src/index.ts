import { appConfig } from '@/config/app.config'
import { GRACEFUL_SHUTDOWN_TIMEOUT } from '@/constants'
import { OutboxProducer } from '@/producers/outbox.producer'
import { OutboxRepository } from '@/repositories/outbox.repository'
import { databaseService } from '@/services/database.service'
import { kafkaService } from '@/services/kafka.service'
import { logger } from '@/utils/logger'
import { telemetryService } from '@/utils/telemetry'

class Application {
  private outboxProducer: OutboxProducer
  private isShuttingDown: boolean = false

  constructor () {
    // Initialize telemetry first
    telemetryService.initialize()

    // Initialize repositories and services
    const outboxRepository = new OutboxRepository(databaseService.getClient())
    this.outboxProducer = new OutboxProducer(outboxRepository, kafkaService)

    // Setup graceful shutdown
    this.setupGracefulShutdown()
  }

  async start (): Promise<void> {
    try {
      logger.info(
        {
          serviceName: appConfig.app.name,
          version: appConfig.app.version,
          nodeEnv: appConfig.app.nodeEnv
        },
        'Starting application...'
      )

      // Connect to database
      await databaseService.connect()

      // Connect to Kafka
      await kafkaService.connect()

      // Start outbox producer
      await this.outboxProducer.start()

      logger.info(
        {
          pollIntervalMs: appConfig.producer.pollIntervalMs,
          batchSize: appConfig.producer.batchSize
        },
        'Application started successfully'
      )

      // Keep the application running
      this.keepAlive()
    } catch (error) {
      logger.error({ error }, 'Failed to start application')
      await this.shutdown(1)
    }
  }

  private async shutdown (exitCode: number = 0): Promise<void> {
    if (this.isShuttingDown) {
      logger.warn('Shutdown already in progress')
      return
    }

    this.isShuttingDown = true

    logger.info('Shutting down application...')

    try {
      // Stop outbox producer
      if (this.outboxProducer) {
        await this.outboxProducer.stop()
      }

      // Disconnect from Kafka
      await kafkaService.disconnect()

      // Disconnect from database
      await databaseService.disconnect()

      // Shutdown telemetry
      await telemetryService.shutdown()

      logger.info('Application shutdown completed')
    } catch (error) {
      logger.error({ error }, 'Error during shutdown')
      exitCode = 1
    }

    process.exit(exitCode)
  }

  private setupGracefulShutdown (): void {
    const signals: NodeJS.Signals[] = ['SIGTERM', 'SIGINT']

    signals.forEach(signal => {
      process.on(signal, async () => {
        logger.info({ signal }, 'Received shutdown signal')
        await this.shutdown()
      })
    })

    process.on('uncaughtException', error => {
      logger.fatal({ error }, 'Uncaught exception')
      this.shutdown(1)
    })

    process.on('unhandledRejection', (reason, promise) => {
      logger.fatal({ reason, promise }, 'Unhandled promise rejection')
      this.shutdown(1)
    })
  }

  private keepAlive (): void {
    // Keep the process alive by checking health status
    setInterval(async () => {
      try {
        const isDbHealthy = await databaseService.healthCheck()
        const isKafkaHealthy = kafkaService.isProducerConnected()
        const isProducerRunning = this.outboxProducer.isProducerRunning()

        if (!isDbHealthy || !isKafkaHealthy || !isProducerRunning) {
          logger.warn(
            {
              database: isDbHealthy,
              kafka: isKafkaHealthy,
              producer: isProducerRunning
            },
            'Health check failed'
          )
        } else {
          logger.debug('Health check passed')
        }
      } catch (error) {
        logger.error({ error }, 'Health check error')
      }
    }, GRACEFUL_SHUTDOWN_TIMEOUT) // Check every 30 seconds
  }
}

// Start the application
const app = new Application()
app.start().catch(error => {
  logger.fatal({ error }, 'Failed to start application')
  process.exit(1)
})
