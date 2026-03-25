import { Kafka } from 'kafkajs';
import { kafkaConfig } from './config';

const kafka = new Kafka({
  clientId: kafkaConfig.clientId,
  brokers: kafkaConfig.brokers,
});

const consumer = kafka.consumer({
  groupId: `${kafkaConfig.consumerGroupId}-output-viewer`,
});

async function run() {
  try {
    await consumer.connect();
    console.log('Output consumer connected to Kafka');

    await consumer.subscribe({
      topic: kafkaConfig.outputTopic,
      fromBeginning: false,
    });

    console.log(`Listening to processed events on topic: ${kafkaConfig.outputTopic}\n`);

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const processedEvent = JSON.parse(message.value!.toString());
        const headers = message.headers || {};
        
        console.log('✅ Processed Event Received:', {
          partition,
          offset: message.offset,
          key: message.key?.toString(),
          data: processedEvent,
          headers: {
            processedAt: headers['processed-at']?.toString(),
            sourceTopic: headers['source-topic']?.toString(),
          },
        });
        console.log('---');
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

process.on('SIGTERM', async () => {
  console.log('\nShutting down consumer...');
  await consumer.disconnect();
  process.exit(0);
});

run();
