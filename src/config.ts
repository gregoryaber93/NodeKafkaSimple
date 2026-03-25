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

/**
 * Configuration with multiple brokers for high availability
 * Using multiple brokers provides:
 * - Fault tolerance: If one broker fails, others continue serving
 * - Load balancing: Clients can connect to different brokers
 * - Better performance: Distributes load across multiple nodes
 */
export const kafkaConfigWithManyBrokers = {
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092', 'kafka3:9092'],
  topic: 'test-topic',
};

/**
 * Configuration with SSL/SASL authentication for secure communication
 * - ssl: Enables SSL/TLS encryption for data in transit
 * - sasl: Simple Authentication and Security Layer
 *   - mechanism: Authentication method ('plain', 'scram-sha-256', 'scram-sha-512')
 *   - username/password: Credentials for authentication
 * Use this for production environments requiring secure connections
 */
export const kafkaConfigWithSSL = {
  clientId: 'my-app',
  brokers: ['localhost:9093'],
  topic: 'secure-topic',
  ssl: true,
  sasl: {
    mechanism: 'plain',
    username: 'admin',
    password: 'admin-secret'
  }
};

/**
 * Configuration with retry policy and timeouts for resilient connections
 * - retry.initialRetryTime: Initial wait time (ms) before first retry
 * - retry.retries: Maximum number of retry attempts (exponential backoff)
 * - connectionTimeout: Max time (ms) to wait for initial connection
 * - requestTimeout: Max time (ms) to wait for request completion
 * Useful for unstable networks or handling temporary broker outages
 */
export const kafkaConfigWithRetry = {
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

/**
 * Configuration for different environments using environment variables
 * - brokers: Read from KAFKA_BROKERS env var (comma-separated), fallback to localhost
 * - topic: Read from KAFKA_TOPIC env var, fallback to 'test-topic'
 * - ssl: Automatically enabled in production environment
 * - logLevel: 2 (ERROR) in production, 4 (DEBUG) in development
 * Best practice for deploying across dev/staging/production environments
 */
export const kafkaConfigForEnvironments = {
  clientId: 'my-app',
  brokers: process.env.KAFKA_BROKERS?.split(',') || ['localhost:9092'],
  topic: process.env.KAFKA_TOPIC || 'test-topic',
  ssl: process.env.NODE_ENV === 'production',
  logLevel: process.env.NODE_ENV === 'production' ? 2 : 4, // ERROR : DEBUG
};

/**
 * Configuration with compression and partitioning for high-throughput scenarios
 * - compression: Reduces network bandwidth and storage
 *   - gzip: Best compression ratio, higher CPU usage
 *   - snappy: Balanced compression and speed
 *   - lz4: Fast compression, lower ratio
 *   - zstd: Good balance of speed and compression
 * - partitions: Number of topic partitions (enables parallel processing)
 * - replicationFactor: Number of copies of data across brokers (fault tolerance)
 */
export const kafkaConfigWithCompression = {
  clientId: 'my-app',
  brokers: ['localhost:9092'],
  topic: 'high-volume-topic',
  compression: 'gzip', // or 'snappy', 'lz4', 'zstd'
  partitions: 3,
  replicationFactor: 2
};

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
export const kafkaConfigForConsumerGroup = {
  clientId: 'my-app',
  brokers: ['localhost:9092'],
  topic: 'events-topic',
  groupId: 'my-consumer-group',
  sessionTimeout: 30000,
  heartbeatInterval: 3000
};
