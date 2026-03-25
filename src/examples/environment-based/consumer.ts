import { Kafka, EachMessagePayload, logLevel } from 'kafkajs';
import { kafkaConfig } from './config';

const kafka = new Kafka({
  clientId: kafkaConfig.clientId,
  brokers: kafkaConfig.brokers,
  ssl: kafkaConfig.ssl,
  logLevel: kafkaConfig.logLevel as logLevel,
});

const consumer = kafka.consumer({ groupId: 'env-group' });

async function run() {
  try {
    await consumer.connect();
    console.log(`Consumer connected to Kafka (environment: ${process.env.NODE_ENV || 'development'})`);

    await consumer.subscribe({
      topic: kafkaConfig.topic,
      fromBeginning: true,
    });

    console.log(`Subscribed to topic: ${kafkaConfig.topic}`);

    await consumer.run({
      eachMessage: async ({ topic, partition, message }: EachMessagePayload) => {
        const value = message.value?.toString();
        console.log({
          topic,
          partition,
          offset: message.offset,
          value,
          timestamp: message.timestamp,
        });
      },
    });
  } catch (error) {
    console.error('Error in consumer:', error);
    await consumer.disconnect();
    process.exit(1);
  }
}

process.on('SIGINT', async () => {
  console.log('\nShutting down consumer...');
  await consumer.disconnect();
  process.exit(0);
});

run();
