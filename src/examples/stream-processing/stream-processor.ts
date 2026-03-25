import { Kafka } from 'kafkajs';
import { kafkaConfig } from './config';

const kafka = new Kafka({
  clientId: kafkaConfig.clientId,
  brokers: kafkaConfig.brokers,
});

const consumer = kafka.consumer({ groupId: kafkaConfig.consumerGroupId });
const producer = kafka.producer();

interface InputEvent {
  id: number;
  value: number;
  category: string;
  timestamp: string;
}

interface ProcessedEvent {
  id: number;
  originalValue: number;
  processedValue: number;
  category: string;
  status: string;
  processingTime: string;
  timestamp: string;
}

async function processMessage(message: InputEvent): Promise<ProcessedEvent> {
  // Simulate stream processing operations:
  // 1. Transform data
  // 2. Enrich data
  // 3. Filter logic
  
  const processedValue = message.value * 2; // Simple transformation
  const status = message.value > 50 ? 'HIGH' : 'NORMAL';
  
  return {
    id: message.id,
    originalValue: message.value,
    processedValue,
    category: message.category.toUpperCase(),
    status,
    processingTime: new Date().toISOString(),
    timestamp: message.timestamp,
  };
}

async function run() {
  try {
    // Connect consumer and producer
    await consumer.connect();
    await producer.connect();
    console.log('Stream processor connected to Kafka');

    // Subscribe to input topic
    await consumer.subscribe({
      topic: kafkaConfig.inputTopic,
      fromBeginning: false,
    });

    console.log(`Listening to topic: ${kafkaConfig.inputTopic}`);
    console.log(`Publishing to topic: ${kafkaConfig.outputTopic}`);
    console.log('Stream processing started...\n');

    // Process messages in real-time
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          const inputData: InputEvent = JSON.parse(message.value!.toString());
          
          console.log('📥 Received:', {
            partition,
            offset: message.offset,
            data: inputData,
          });

          // Process the message
          const processedData = await processMessage(inputData);

          // Produce to output topic
          await producer.send({
            topic: kafkaConfig.outputTopic,
            messages: [
              {
                key: message.key,
                value: JSON.stringify(processedData),
                headers: {
                  'processed-at': new Date().toISOString(),
                  'source-topic': kafkaConfig.inputTopic,
                },
              },
            ],
          });

          console.log('📤 Processed and forwarded:', processedData);
          console.log('---');
        } catch (error) {
          console.error('Error processing message:', error);
          // In production, you might want to send to a dead-letter queue
        }
      },
    });
  } catch (error) {
    console.error('Error in stream processor:', error);
    await cleanup();
    process.exit(1);
  }
}

async function cleanup() {
  console.log('\nShutting down stream processor...');
  await consumer.disconnect();
  await producer.disconnect();
}

process.on('SIGINT', async () => {
  await cleanup();
  process.exit(0);
});

process.on('SIGTERM', async () => {
  await cleanup();
  process.exit(0);
});

run();
