# Stream Processing Example

This example demonstrates real-time stream processing with Kafka, where messages are consumed from an input topic, processed/transformed, and published to an output topic.

## Architecture

```
Producer → [input-events] → Stream Processor → [processed-events] → Consumer
```

## What This Example Shows

- **Real-time data transformation**: Messages are processed as they arrive
- **Stream pipeline**: Input topic → Processing logic → Output topic
- **Data enrichment**: Adding computed fields and metadata
- **Filtering and transformation**: Categorizing and modifying data
- **Headers usage**: Passing metadata along with messages

## Components

### 1. Producer (`producer.ts`)
Generates random events and sends them to the `input-events` topic:
```typescript
{
  id: number,
  value: number,
  category: string,
  timestamp: string
}
```

### 2. Stream Processor (`stream-processor.ts`)
Consumes from `input-events`, processes each message, and produces to `processed-events`:
- Transforms values (doubles them)
- Categorizes based on thresholds
- Enriches with processing metadata
- Adds custom headers

### 3. Consumer (`consumer.ts`)
Consumes and displays processed events from the `processed-events` topic.

## Running the Example

### Step 1: Start Kafka (if not already running)
```bash
docker-compose up -d
```

### Step 2: Run the components in separate terminals

**Terminal 1 - Producer:**
```bash
npx ts-node src/examples/stream-processing/producer.ts
```

**Terminal 2 - Stream Processor:**
```bash
npx ts-node src/examples/stream-processing/stream-processor.ts
```

**Terminal 3 - Consumer:**
```bash
npx ts-node src/examples/stream-processing/consumer.ts
```

## How It Works

1. **Producer** generates events every second with random values and categories
2. **Stream Processor** receives each event, applies transformations:
   - Doubles the value
   - Marks as HIGH/NORMAL based on threshold
   - Converts category to uppercase
   - Adds processing timestamp
3. **Consumer** displays the final processed events

## Expected Output

**Producer:**
```
📨 Sent event 1: { id: 1, value: 45, category: 'electronics', timestamp: '...' }
```

**Stream Processor:**
```
📥 Received: { partition: 0, offset: '1', data: { id: 1, value: 45, ... } }
📤 Processed and forwarded: { id: 1, originalValue: 45, processedValue: 90, ... }
```

**Consumer:**
```
✅ Processed Event Received: {
  data: {
    id: 1,
    originalValue: 45,
    processedValue: 90,
    category: 'ELECTRONICS',
    status: 'NORMAL',
    ...
  }
}
```

## Key Concepts

- **Stream Processing**: Real-time data transformation
- **Pipeline Pattern**: Data flows through multiple stages
- **Consumer + Producer**: Combined for stream processing
- **Message Headers**: Metadata propagation
- **Error Handling**: Graceful handling of processing errors

## Use Cases

This pattern is useful for:
- Real-time analytics
- Data enrichment pipelines
- ETL (Extract, Transform, Load) operations
- Event filtering and routing
- Data aggregation and windowing
