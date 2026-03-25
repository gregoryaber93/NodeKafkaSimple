# Kafka Examples

This directory contains various Kafka configuration examples demonstrating different use cases.

## Examples

### 1. Basic (`basic/`)
Basic Kafka configuration with single broker.
- Single broker connection
- Simple producer/consumer setup
- Good for local development

**Run:**
```bash
# Producer
npx ts-node src/examples/basic/producer.ts

# Consumer
npx ts-node src/examples/basic/consumer.ts
```

### 2. Multiple Brokers (`with-many-brokers/`)
Configuration with multiple brokers for high availability.
- Fault tolerance
- Load balancing
- Better performance

**Run:**
```bash
# Producer
npx ts-node src/examples/with-many-brokers/producer.ts

# Consumer
npx ts-node src/examples/with-many-brokers/consumer.ts
```

### 3. SSL/SASL Authentication (`with-ssl/`)
Secure communication with SSL/SASL authentication.
- SSL/TLS encryption
- SASL authentication
- Production-ready security

**Run:**
```bash
# Producer
npx ts-node src/examples/with-ssl/producer.ts

# Consumer
npx ts-node src/examples/with-ssl/consumer.ts
```

### 4. Retry Policy (`with-retry/`)
Resilient connections with retry policy and timeouts.
- Automatic retries
- Connection timeout handling
- Network resilience

**Run:**
```bash
# Producer
npx ts-node src/examples/with-retry/producer.ts

# Consumer
npx ts-node src/examples/with-retry/consumer.ts
```

### 5. Compression (`with-compression/`)
High-throughput configuration with message compression.
- GZIP compression
- Reduced network bandwidth
- Better storage efficiency

**Run:**
```bash
# Producer
npx ts-node src/examples/with-compression/producer.ts

# Consumer
npx ts-node src/examples/with-compression/consumer.ts
```

### 6. Consumer Groups (`consumer-group/`)
Coordinated message consumption with consumer groups.
- Horizontal scaling
- Load distribution
- Partition assignment

**Run:**
```bash
# Producer
npx ts-node src/examples/consumer-group/producer.ts

# Consumer (run multiple instances)
npx ts-node src/examples/consumer-group/consumer.ts
```

### 7. Environment-Based (`environment-based/`)
Environment variable configuration for different deployments.
- Environment variables
- Dev/staging/production configs
- Dynamic configuration

**Run:**
```bash
# Development
npx ts-node src/examples/environment-based/producer.ts

# Production
NODE_ENV=production KAFKA_BROKERS=prod-kafka:9092 npx ts-node src/examples/environment-based/producer.ts
```

## Common Pattern

All examples follow the same code pattern:

```typescript
// 1. Create Kafka instance with config
const kafka = new Kafka(config);

// 2. Create producer/consumer
const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'group' });

// 3. Connect
await producer.connect();
await consumer.connect();

// 4. Use producer/consumer
await producer.send({ topic, messages });
await consumer.subscribe({ topic });
await consumer.run({ eachMessage: async ({ message }) => {} });
```

**The configuration changes, but the usage pattern remains the same!**
