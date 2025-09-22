import { PrismaClient } from '@prisma/client'

import { logger } from '@/utils/logger'

class DatabaseService {
  private static instance: DatabaseService
  private prisma: PrismaClient

  private constructor () {
    this.prisma = new PrismaClient({
      log: [
        {
          emit: 'event',
          level: 'query'
        },
        {
          emit: 'event',
          level: 'error'
        },
        {
          emit: 'event',
          level: 'info'
        },
        {
          emit: 'event',
          level: 'warn'
        }
      ]
    })

    this.setupPrismaEventHandlers()
  }

  public static getInstance (): DatabaseService {
    if (!DatabaseService.instance) {
      DatabaseService.instance = new DatabaseService()
    }
    return DatabaseService.instance
  }

  public getClient (): PrismaClient {
    return this.prisma
  }

  public async connect (): Promise<void> {
    try {
      await this.prisma.$connect()
      logger.info('Database connected successfully')
    } catch (error) {
      logger.error({ error }, 'Failed to connect to database')
      throw error
    }
  }

  public async disconnect (): Promise<void> {
    try {
      await this.prisma.$disconnect()
      logger.info('Database disconnected successfully')
    } catch (error) {
      logger.error({ error }, 'Failed to disconnect from database')
      throw error
    }
  }

  public async healthCheck (): Promise<boolean> {
    try {
      await this.prisma.$queryRaw`SELECT 1`
      return true
    } catch (error) {
      logger.error({ error }, 'Database health check failed')
      return false
    }
  }

  private setupPrismaEventHandlers (): void {
    // Log all queries in development
    if (process.env.NODE_ENV === 'development') {
      ;(this.prisma as any).$on('query', (e: any) => {
        logger.debug(
          {
            query: e.query,
            params: e.params,
            duration: e.duration
          },
          'Database query executed'
        )
      })
    }

    ;(this.prisma as any).$on('error', (e: any) => {
      logger.error({ error: e }, 'Database error')
    })

    ;(this.prisma as any).$on('info', (e: any) => {
      logger.info({ message: e.message }, 'Database info')
    })

    ;(this.prisma as any).$on('warn', (e: any) => {
      logger.warn({ message: e.message }, 'Database warning')
    })
  }
}

export const databaseService = DatabaseService.getInstance()
