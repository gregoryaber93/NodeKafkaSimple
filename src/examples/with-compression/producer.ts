import { Kafka, CompressionTypes } from 'kafkajs';
import { kafkaConfig } from './config';

const kafka = new Kafka({
  clientId: kafkaConfig.clientId,
  brokers: kafkaConfig.brokers,
});

const producer = kafka.producer();

const admin = kafka.admin();

async function run() {
  try {
    // Create admin client to create topic with partitions
    await admin.connect();
    console.log('Admin connected to Kafka');

    // Create topic with specified partitions and replication factor
    try {
      await admin.createTopics({
        topics: [
          {
            topic: kafkaConfig.topic,
            numPartitions: kafkaConfig.numPartitions,
            replicationFactor: kafkaConfig.replicationFactor,
          },
        ],
      });
      console.log(`Topic '${kafkaConfig.topic}' created with ${kafkaConfig.numPartitions} partitions`);
    } catch (error: any) {
      // Topic might already exist
      if (!error.message.includes('already exists')) {
        throw error;
      }
      console.log(`Topic '${kafkaConfig.topic}' already exists`);
    }

    await admin.disconnect();

    await producer.connect();
    console.log('Producer connected to Kafka (with GZIP compression)');

    let counter = 0;
    setInterval(async () => {
      const message = {
        value: JSON.stringify({
          id: counter++,
          message: `High-volume message ${counter}`,
          timestamp: new Date().toISOString(),
          // Large payload to demonstrate compression benefits
          data: Array(100).fill('sample data').join(' '),
        }),
      };

      await producer.send({
        topic: kafkaConfig.topic,
        messages: [message],
        compression: CompressionTypes.GZIP,
      });

      console.log(`Compressed message sent: ID ${counter}`);
    }, 2000);
  } catch (error) {
    console.error('Error in producer:', error);
    await admin.disconnect().catch(() => {});
    await producer.disconnect();
    process.exit(1);
  }
}

process.on('SIGINT', async () => {
  console.log('\nShutting down producer...');
  await admin.disconnect().catch(() => {});
  await producer.disconnect();
  process.exit(0);
});

run();
