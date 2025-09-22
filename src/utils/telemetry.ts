import { JaegerExporter } from '@opentelemetry/exporter-jaeger'
import { FsInstrumentation } from '@opentelemetry/instrumentation-fs'
import { HttpInstrumentation } from '@opentelemetry/instrumentation-http'
import { Resource } from '@opentelemetry/resources'
import { NodeSDK } from '@opentelemetry/sdk-node'
import { SemanticResourceAttributes } from '@opentelemetry/semantic-conventions'

import { appConfig } from '@/config/app.config'
import { logger } from '@/utils/logger'

class TelemetryService {
  private sdk?: NodeSDK

  public initialize (): void {
    try {
      const jaegerExporter = new JaegerExporter({
        endpoint: appConfig.telemetry.jaegerEndpoint
      })

      this.sdk = new NodeSDK({
        resource: new Resource({
          [SemanticResourceAttributes.SERVICE_NAME]: appConfig.telemetry.serviceName,
          [SemanticResourceAttributes.SERVICE_VERSION]: appConfig.telemetry.serviceVersion,
          [SemanticResourceAttributes.SERVICE_INSTANCE_ID]: `${appConfig.telemetry.serviceName}-${Date.now()}`
        }),
        traceExporter: jaegerExporter,
        instrumentations: [new HttpInstrumentation(), new FsInstrumentation()]
      })

      this.sdk.start()
      logger.info('OpenTelemetry initialized successfully')
    } catch (error) {
      logger.error({ error }, 'Failed to initialize OpenTelemetry')
    }
  }

  public shutdown (): Promise<void> {
    if (this.sdk) {
      return this.sdk.shutdown()
    }
    return Promise.resolve()
  }
}

export const telemetryService = new TelemetryService()
