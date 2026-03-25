/**
 * Configuration with multiple brokers for high availability
 * Using multiple brokers provides:
 * - Fault tolerance: If one broker fails, others continue serving
 * - Load balancing: Clients can connect to different brokers
 * - Better performance: Distributes load across multiple nodes
 */
export const kafkaConfig = {
  clientId: 'my-app',
  brokers: ['localhost:9092', 'localhost:9093', 'localhost:9094'],
  topic: 'test-topic',
};
