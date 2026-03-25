export const kafkaConfig = {
  clientId: 'stream-processing-app',
  brokers: ['localhost:9092'],
  inputTopic: 'input-events',
  outputTopic: 'processed-events',
  consumerGroupId: 'stream-processor-group',
};
