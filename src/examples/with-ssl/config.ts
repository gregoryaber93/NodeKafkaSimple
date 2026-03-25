/**
 * Configuration with SSL/SASL authentication for secure communication
 * - ssl: Enables SSL/TLS encryption for data in transit
 * - sasl: Simple Authentication and Security Layer
 *   - mechanism: Authentication method ('plain', 'scram-sha-256', 'scram-sha-512')
 *   - username/password: Credentials for authentication
 * Use this for production environments requiring secure connections
 */
export const kafkaConfig = {
  clientId: 'my-app',
  brokers: ['localhost:9093'],
  topic: 'secure-topic',
  ssl: true,
  sasl: {
    mechanism: 'plain' as const,
    username: 'admin',
    password: 'admin-secret'
  }
};
