import { Kafka } from 'kafkajs';
import { kafkaConfig } from './config';

const kafka = new Kafka({
  clientId: kafkaConfig.clientId,
  brokers: kafkaConfig.brokers,
});

const producer = kafka.producer();

async function run() {
  try {
    await producer.connect();
    console.log('Producer connected to Kafka (consumer group example)');

    let counter = 0;
    setInterval(async () => {
      const message = {
        value: JSON.stringify({
          id: counter++,
          message: `Event ${counter}`,
          timestamp: new Date().toISOString(),
        }),
        // Use key for partition assignment
        key: `key-${counter % 3}`,
      };

      await producer.send({
        topic: kafkaConfig.topic,
        messages: [message],
      });

      console.log(`Event sent: ${message.value}`);
    }, 1000);
  } catch (error) {
    console.error('Error in producer:', error);
    await producer.disconnect();
    process.exit(1);
  }
}

process.on('SIGINT', async () => {
  console.log('\nShutting down producer...');
  await producer.disconnect();
  process.exit(0);
});

run();
