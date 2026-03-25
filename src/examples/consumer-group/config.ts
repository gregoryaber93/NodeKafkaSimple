/**
 * Configuration for consumer group with coordinated message consumption
 * - groupId: Unique identifier for consumer group
 *   Multiple consumers with same groupId share partition load
 * - sessionTimeout: Max time (ms) before consumer is considered dead
 *   If no heartbeat received, consumer is removed and rebalancing occurs
 * - heartbeatInterval: Frequency (ms) of heartbeat signals to coordinator
 *   Should be lower than sessionTimeout (typically sessionTimeout/3)
 * Enables horizontal scaling of message processing
 */
export const kafkaConfig = {
  clientId: 'my-app',
  brokers: ['localhost:9092'],
  topic: 'events-topic',
  groupId: 'my-consumer-group',
  sessionTimeout: 30000,
  heartbeatInterval: 3000
};
