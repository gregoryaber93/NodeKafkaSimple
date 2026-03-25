# Node.js Kafka TypeScript Example

A simple Kafka producer and consumer example using Node.js and TypeScript.

## Prerequisites

- Node.js (v18 or higher)
- Apache Kafka running locally on `localhost:9092`

## Setup Kafka

### Using Docker (easiest way):

```bash
# Start Kafka with Zookeeper
docker-compose up -d
```

Or use this docker-compose.yml:
```yaml
version: '3'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"
  
  kafka:
    image: confluentinc/cp-kafka:latest
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
```

## Installation

```bash
npm install
```

## Running the Application

### Method 1: Using npm scripts

```bash
# Run producer
npm run producer

# Run consumer (in another terminal)
npm run consumer
```

### Method 2: Build and run

```bash
# Build TypeScript
npm run build

# Run compiled files
node dist/producer.js
node dist/consumer.js
```

## Debugging in VS Code

This project includes VS Code debug configurations:

1. Open the Debug panel (Ctrl+Shift+D or Cmd+Shift+D)
2. Select either "Debug Producer" or "Debug Consumer" from the dropdown
3. Press F5 to start debugging
4. Set breakpoints in the TypeScript files

## Project Structure

```
.
├── src/
│   ├── config.ts      # Kafka configuration
│   ├── producer.ts    # Kafka producer example
│   └── consumer.ts    # Kafka consumer example
├── .vscode/
│   └── launch.json    # VS Code debug configuration
├── package.json
├── tsconfig.json
└── README.md
```

## Configuration

Edit `src/config.ts` to change Kafka connection settings:

```typescript
export const kafkaConfig = {
  clientId: 'my-app',
  brokers: ['localhost:9092'],
  topic: 'test-topic',
};
```

## How It Works

- **Producer**: Sends a message to Kafka every 2 seconds with an incrementing counter
- **Consumer**: Subscribes to the topic and logs all received messages

Both applications handle graceful shutdown with Ctrl+C.
