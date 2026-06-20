from kafka import KafkaConsumer
import json
import os
import time
from datetime import datetime

print("Starting Kafka Consumer...")
print("="*50)

# Step 1: Create Consumer instance
consumer = KafkaConsumer(
    # Which topic to read from?
    'amazon-reviews',

    # Where is Kafka?
    bootstrap_servers='localhost:9092',

    # How to convert bytes back to Python?
    # Opposite of producer's serializer
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    key_deserializer=lambda k: k.decode('utf-8') if k else None,

    # Where to start reading?
    # 'earliest' = read from very beginning
    # 'latest'   = read only new messages
    auto_offset_reset='earliest',

    # Consumer group ID
    # Allows multiple consumers to share work
    group_id='amazon-sentiment-group',

    # How often to commit offset
    # Offset = which message we've read up to
    enable_auto_commit=True,
    auto_commit_interval_ms=1000
)

# Step 2: Setup output directory
OUTPUT_DIR = r"E:\Amazon Sentiment Analysis\data\kafka_output"
os.makedirs(OUTPUT_DIR, exist_ok=True)

# Step 3: Process messages
batch = []
BATCH_SIZE = 1000
total_received = 0
batch_number = 0

print(f"Listening to topic: amazon-reviews")
print(f"Output directory: {OUTPUT_DIR}")
print(f"Batch size: {BATCH_SIZE}")
print("="*50)
print("Waiting for messages... (Press Ctrl+C to stop)")

try:
    for message in consumer:
        # message.value = the actual review dict
        # message.key   = the asin
        # message.offset = position in topic
        # message.partition = which partition

        record = message.value
        batch.append(record)
        total_received += 1

        # When batch is full → save to file
        if len(batch) >= BATCH_SIZE:
            batch_number += 1

            # Create unique filename with timestamp
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"batch_{batch_number}_{timestamp}.json"
            filepath = os.path.join(OUTPUT_DIR, filename)

            # Save batch to JSON file
            with open(filepath, 'w') as f:
                json.dump(batch, f, indent=2)

            print(f"Saved batch {batch_number}: {len(batch)} records → {filename}")

            # Reset batch
            batch = []

        # Progress update
        if total_received % 5000 == 0:
            print(f"Total received: {total_received:,} records")

except KeyboardInterrupt:
    # User pressed Ctrl+C to stop
    print("\nStopping consumer...")

    # Save remaining records in batch
    if batch:
        batch_number += 1
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"batch_{batch_number}_{timestamp}_final.json"
        filepath = os.path.join(OUTPUT_DIR, filename)

        with open(filepath, 'w') as f:
            json.dump(batch, f, indent=2)
        print(f"Saved final batch: {len(batch)} records")

finally:
    consumer.close()
    print("="*50)
    print(f"Consumer stopped!")
    print(f"Total records received: {total_received:,}")
    print(f"Total batches saved   : {batch_number}")
    print(f"Output location       : {OUTPUT_DIR}")