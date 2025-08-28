from confluent_kafka import Consumer
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import boto3
import io
import json
import datetime
import uuid

# --- Kafka Config ---
consumer_conf = {
    'bootstrap.servers': 'localhost:9092',   # adjust if your Kafka is remote
    'group.id': 'parquet-input',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(consumer_conf)
consumer.subscribe(['filtered-data'])

# --- MinIO Config ---
s3 = boto3.client(
    's3',
    endpoint_url="http://localhost:9000",  # MinIO endpoint
    aws_access_key_id="minio",
    aws_secret_access_key="minio123",
    region_name="us-east-1"
)

bucket_name = "datalake"

# Ensure bucket exists
try:
    s3.head_bucket(Bucket=bucket_name)
except Exception:
    s3.create_bucket(Bucket=bucket_name)

print("🚀 Listening for Kafka messages...")

batch = []
BATCH_SIZE = 100  # flush every 100 messages

def flush_to_parquet(records):
    if not records:
        return
    df = pd.DataFrame(records)
    table = pa.Table.from_pandas(df)

    # Use timestamped filename
    now = datetime.datetime.now(datetime.UTC).strftime("%Y%m%d_%H%M%S")
    file_name = f"transactions{now}_{uuid.uuid4().hex}.parquet"

    # Write to buffer
    buf = io.BytesIO()
    pq.write_table(table, buf)
    buf.seek(0)

    # Upload to MinIO
    s3.put_object(Bucket=bucket_name, Key=file_name, Body=buf.getvalue())
    print(f"✅ Uploaded {file_name} with {len(records)} records to MinIO")

while True:
    msg = consumer.poll(1.0)

    if msg is None:
        continue
    if msg.error():
        print(f"❌ Kafka error: {msg.error()}")
        continue

    try:
        record = json.loads(msg.value().decode("utf-8"))
        batch.append(record)

        if len(batch) >= BATCH_SIZE:
            flush_to_parquet(batch)
            batch = []
    except Exception as e:
        print(f"⚠️ Failed to process message: {e}")