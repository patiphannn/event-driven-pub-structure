export interface OutboxEvent {
  id: string
  event_type: string
  event_data: any
  metadata?: any
  processed: boolean
  processed_at?: Date
  created_at: Date
}

export interface UserCreatedEvent {
  userId: string
  email: string
  name: string
  createdAt: Date
}

export interface EventMetadata {
  correlationId?: string
  source: string
  version: string
  timestamp: Date
}
