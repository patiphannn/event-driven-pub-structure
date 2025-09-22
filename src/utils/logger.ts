import pino from 'pino'

import { appConfig } from '@/config/app.config'

const logger = pino({
  name: appConfig.app.name,
  level: appConfig.logging.level,
  transport: {
    target: 'pino-pretty',
    options: {
      colorize: true,
      translateTime: 'yyyy-mm-dd HH:MM:ss',
      ignore: 'pid,hostname'
    }
  },
  serializers: {
    error: pino.stdSerializers.err
  }
})

export { logger }
