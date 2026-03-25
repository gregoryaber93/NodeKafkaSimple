/**
 * Configuration for different environments using environment variables
 * - brokers: Read from KAFKA_BROKERS env var (comma-separated), fallback to localhost
 * - topic: Read from KAFKA_TOPIC env var, fallback to 'test-topic'
 * - ssl: Automatically enabled in production environment
 * - logLevel: 2 (ERROR) in production, 4 (DEBUG) in development
 * Best practice for deploying across dev/staging/production environments
 */
export const kafkaConfig = {
  clientId: 'my-app',
  brokers: process.env.KAFKA_BROKERS?.split(',') || ['localhost:9092'],
  topic: process.env.KAFKA_TOPIC || 'test-topic',
  ssl: process.env.NODE_ENV === 'production',
  logLevel: process.env.NODE_ENV === 'production' ? 2 : 4, // ERROR : DEBUG
};
