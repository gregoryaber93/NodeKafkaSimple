import { Kafka } from 'kafkajs';
import { kafkaConfig } from './config';

const kafka = new Kafka({
  clientId: kafkaConfig.clientId,
  brokers: kafkaConfig.brokers,
});

const producer = kafka.producer();

const categories = ['electronics', 'clothing', 'food', 'books', 'sports'];

async function run() {
  try {
    await producer.connect();
    console.log('Input producer connected to Kafka');
    console.log(`Publishing to topic: ${kafkaConfig.inputTopic}\n`);

    let counter = 0;
    
    // Generate events every second
    setInterval(async () => {
      const event = {
        id: counter++,
        value: Math.floor(Math.random() * 100),
        category: categories[Math.floor(Math.random() * categories.length)],
        timestamp: new Date().toISOString(),
      };

      await producer.send({
        topic: kafkaConfig.inputTopic,
        messages: [
          {
            key: `event-${event.id}`,
            value: JSON.stringify(event),
          },
        ],
      });

      console.log(`📨 Sent event ${event.id}:`, event);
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

process.on('SIGTERM', async () => {
  console.log('\nShutting down producer...');
  await producer.disconnect();
  process.exit(0);
});

run();
