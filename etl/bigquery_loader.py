from google.cloud import bigquery
from google.oauth2 import service_account
import json
import os
import pandas as pd
from datetime import datetime

print("Starting BigQuery Data Loader...")
print("="*50)

# Path to your downloaded credentials JSON
CREDENTIALS_PATH = r"E:\Amazon Sentiment Analysis\credentials.json"

# Your Google Cloud project ID
PROJECT_ID = "tokyo-snow-493904-g1"  

# Dataset and table names
DATASET = "sentiment_analysis"
TABLE   = "reviews"

# Create credentials from service account file
credentials = service_account.Credentials.from_service_account_file(
    CREDENTIALS_PATH,
    scopes=["https://www.googleapis.com/auth/cloud-platform"]
)

# Create BigQuery client
# Client = connection to BigQuery
client = bigquery.Client(
    credentials=credentials,
    project=PROJECT_ID
)

print("Connected to BigQuery! ✅")
print(f"Project  : {PROJECT_ID}")
print(f"Dataset  : {DATASET}")
print(f"Table    : {TABLE}")

# =============================================
# STEP 2: Read all Kafka output JSON files
# =============================================
KAFKA_OUTPUT = r"E:\Amazon Sentiment Analysis\data\kafka_output"

all_records = []
files = sorted(os.listdir(KAFKA_OUTPUT))
print(f"\nReading {len(files)} JSON files...")

for filename in files:
    if filename.endswith('.json'):
        filepath = os.path.join(KAFKA_OUTPUT, filename)
        with open(filepath, 'r', encoding='utf-8') as f:
            records = json.load(f)
            all_records.extend(records)

print(f"Total records loaded: {len(all_records):,}")

# =============================================
# STEP 3: Convert to Pandas DataFrame
# =============================================
print("\nConverting to DataFrame...")

rows = []
for record in all_records:
    try:
        row = {
            'asin'        : str(record.get('asin', ''))[:20],
            'user_id'     : str(record.get('user_id', ''))[:100],
            'rating'      : float(record.get('rating', 0)),
            'review_text' : str(record.get('review_text', ''))[:10000],
            'review_title': str(record.get('review_title', ''))[:500],
            'brand_final' : str(record.get('brand_final', 'Unknown'))[:200],
            'sentiment'   : str(record.get('sentiment', ''))[:10],
            'review_year' : int(record.get('review_year', 0)),
            'review_month': int(record.get('review_month', 0)),
            'helpful_vote': int(record.get('helpful_vote', 0)),
            'price'       : str(record.get('price', 'unknown'))[:50],
            'loaded_at'   : datetime.utcnow()
        }
        rows.append(row)
    except Exception as e:
        continue

df = pd.DataFrame(rows)
print(f"DataFrame shape: {df.shape}")
print(f"Columns: {list(df.columns)}")

# =============================================
# STEP 4: Define BigQuery schema
# =============================================
schema = [
    bigquery.SchemaField("asin",         "STRING"),
    bigquery.SchemaField("user_id",      "STRING"),
    bigquery.SchemaField("rating",       "FLOAT64"),
    bigquery.SchemaField("review_text",  "STRING"),
    bigquery.SchemaField("review_title", "STRING"),
    bigquery.SchemaField("brand_final",  "STRING"),
    bigquery.SchemaField("sentiment",    "STRING"),
    bigquery.SchemaField("review_year",  "INTEGER"),
    bigquery.SchemaField("review_month", "INTEGER"),
    bigquery.SchemaField("helpful_vote", "INTEGER"),
    bigquery.SchemaField("price",        "STRING"),
    bigquery.SchemaField("loaded_at",    "TIMESTAMP"),
]

# =============================================
# STEP 5: Upload to BigQuery
# =============================================
print("\nUploading to BigQuery...")
print("="*50)

# Full table reference
table_id = f"{PROJECT_ID}.{DATASET}.{TABLE}"

# Job configuration
job_config = bigquery.LoadJobConfig(
    schema=schema,

    # WRITE_TRUNCATE = delete existing & rewrite
    # WRITE_APPEND   = add to existing data
    write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
)

# Upload DataFrame to BigQuery
job = client.load_table_from_dataframe(
    df,
    table_id,
    job_config=job_config
)

# Wait for job to complete
print("Waiting for upload to complete...")
job.result()

# =============================================
# STEP 6: Verify upload
# =============================================
table = client.get_table(table_id)
print("="*50)
print(f"Records uploaded    : {table.num_rows:,}")
print(f"Expected            : {len(all_records):,}")
print(f"Match               : {'✅ YES' if table.num_rows == len(all_records) else '⚠️ CHECK'}")
print(f"Table size          : {table.num_bytes / 1024 / 1024:.2f} MB")
print("="*50)
print("BigQuery loading complete! ✅")