/**
 * Configuration with retry policy and timeouts for resilient connections
 * - retry.initialRetryTime: Initial wait time (ms) before first retry
 * - retry.retries: Maximum number of retry attempts (exponential backoff)
 * - connectionTimeout: Max time (ms) to wait for initial connection
 * - requestTimeout: Max time (ms) to wait for request completion
 * Useful for unstable networks or handling temporary broker outages
 */
export const kafkaConfig = {
  clientId: 'my-app',
  brokers: ['localhost:9092'],
  topic: 'test-topic',
  retry: {
    initialRetryTime: 100,
    retries: 8
  },
  connectionTimeout: 3000,
  requestTimeout: 30000
};
