/**
 * Basic Kafka configuration
 * - clientId: Unique identifier for this application
 * - brokers: Array of Kafka broker addresses (host:port)
 * - topic: Default topic name for producing/consuming messages
 */
export const kafkaConfig = {
  clientId: 'my-app',
  brokers: ['localhost:9092'],
  topic: 'test-topic',
};
