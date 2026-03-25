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
export const kafkaConfig = {
  clientId: 'my-app',
  brokers: ['localhost:9092'],
  topic: 'high-volume-topic',
  // These are used for topic creation and producer configuration
  numPartitions: 3,
  replicationFactor: 2
};
