import boto3
import pandas as pd
from io import BytesIO
from sqlalchemy import create_engine

# --- MinIO Config ---
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="minio",
    aws_secret_access_key="minio123",
    region_name="us-east-1"
)

bucket_name = "datalake"
prefix = ""  # e.g., 'raw/transactions/' if you want a folder

# --- Postgres Config ---
PG_USER = "postgres"
PG_PASSWORD = "vasil"
PG_HOST = "localhost"
PG_PORT = "5432"
PG_DB = "dvh"

engine = create_engine(f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}")

# --- List Parquet Files in MinIO ---
response = s3.list_objects_v2(Bucket=bucket_name, Prefix=prefix)
files = [obj['Key'] for obj in response.get('Contents', []) if obj['Key'].endswith('.parquet')]

print(f"Found {len(files)} parquet files in MinIO.")

# --- Read each Parquet and insert into Postgres ---
for file_key in files:
    obj = s3.get_object(Bucket=bucket_name, Key=file_key)
    data = obj['Body'].read()
    
    # Read into Pandas DataFrame
    df = pd.read_parquet(BytesIO(data))
    
    # Write to Postgres (append)
    df.to_sql("transactions", engine, if_exists="append", index=False)
    
    print(f"✅ Inserted {len(df)} rows from {file_key} into Postgres")