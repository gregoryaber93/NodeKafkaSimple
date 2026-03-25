import { Kafka, logLevel } from 'kafkajs';
import { kafkaConfig } from './config';

const kafka = new Kafka({
  clientId: kafkaConfig.clientId,
  brokers: kafkaConfig.brokers,
  ssl: kafkaConfig.ssl,
  logLevel: kafkaConfig.logLevel as logLevel,
});

const producer = kafka.producer();

async function run() {
  try {
    await producer.connect();
    console.log(`Producer connected to Kafka (environment: ${process.env.NODE_ENV || 'development'})`);
    console.log(`Brokers: ${kafkaConfig.brokers.join(', ')}`);

    let counter = 0;
    setInterval(async () => {
      const message = {
        value: JSON.stringify({
          id: counter++,
          message: `Test message ${counter}`,
          environment: process.env.NODE_ENV || 'development',
          timestamp: new Date().toISOString(),
        }),
      };

      await producer.send({
        topic: kafkaConfig.topic,
        messages: [message],
      });

      console.log(`Message sent: ${message.value}`);
    }, 2000);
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
