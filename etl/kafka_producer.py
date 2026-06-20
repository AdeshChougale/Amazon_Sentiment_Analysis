from kafka import KafkaProducer
import pandas as pd
import json
import time


print("Starting Kafka Producer...")
print("="*50)

# Step 1: Create Producer instance
producer = KafkaProducer(
    # Where is Kafka running?
    bootstrap_servers='localhost:9092',

    # How to convert Python dict to bytes?
    # Kafka only understands bytes not Python objects
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),

    # How to convert key to bytes?
    key_serializer=lambda k: k.encode('utf-8') if k else None,

    # Wait for Kafka to confirm message received
    acks='all',

    # Retry if send fails
    retries=3
)

# Step 2: Load sample data
DATA_PATH = r"E:\Amazon Sentiment Analysis\data\sample.csv"

print(f"Loading data from: {DATA_PATH}")
df = pd.read_csv(
    DATA_PATH,
    quoting=1,           # Handle quoted strings
    escapechar='\\',     # Handle escape characters
    on_bad_lines='skip'  # Skip problematic lines
)
print(f"Total records loaded: {len(df):,}")
print(f"Total records to stream: {len(df):,}")
print("="*50)

# Step 3: Stream records to Kafka
TOPIC = 'amazon-reviews'
sent_count = 0
error_count = 0

for index, row in df.iterrows():
    try:
        # Convert row to dictionary
        record = {
            'asin'            : str(row['asin']),
            'user_id'         : str(row['user_id']),
            'rating'          : float(row['rating']),
            'review_text'     : str(row['review_text']),
            'review_title'    : str(row['review_title']),
            'brand_final'     : str(row['brand_final']),
            'sentiment'       : str(row['sentiment']),
            'review_year'     : int(row['review_year']),
            'review_month'    : int(row['review_month']),
            'helpful_vote'    : int(row['helpful_vote']) if pd.notna(row['helpful_vote']) else 0,
            'price'           : str(row['price']) if pd.notna(row['price']) else 'unknown'
        }

        # Send to Kafka topic
        # key = asin (helps Kafka partition data)
        producer.send(
            TOPIC,
            key=record['asin'],
            value=record
        )

        sent_count += 1

        # Progress update every 1000 records
        if sent_count % 1000 == 0:
            print(f"Sent: {sent_count:,} records...")

        # Small delay to simulate real-time streaming
        # 0.001 seconds = 1000 records per second
        time.sleep(0.001)

    except Exception as e:
        error_count += 1
        print(f"Error on row {index}: {e}")

# Step 4: Flush and close
# flush() = make sure all messages are sent
# before closing
producer.flush()
producer.close()

print("="*50)
print(f"Streaming complete!")
print(f"Successfully sent : {sent_count:,}")
print(f"Errors            : {error_count}")
print(f"Topic             : {TOPIC}")