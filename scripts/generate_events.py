import uuid, random, os
from datetime import datetime, timedelta, timezone
import pandas as pd
import boto3, botocore

OUT_DIR = "../data"
CSV_PATH = os.path.join(OUT_DIR, "events.csv")
PARQUET_PATH = os.path.join(OUT_DIR, "events.parquet")
N_EVENTS = 5000
SITES = ["IXD1", "LGB7", "XSD2", "ONT6", "GYR2"]
EVENT_TYPES = ["ENTER", "EXIT", "LOAD", "UNLOAD", "MOVE"]
TRAILER_PREFIX = "TRL-"
BUCKET_NAME = "shrish-logistics-bronze-2025"  
S3_PREFIX = "week1/"  
REGION = "ap-south-1"

def ensure_bucket(bucket: str, region: str = REGION):
    s3 = boto3.client("s3", region_name=region)
    try:
        s3.head_bucket(Bucket=bucket)
        print(f"✅ Bucket exists: s3://{bucket}")
    except botocore.exceptions.ClientError as e:
        code = int(e.response["Error"]["Code"])
        if code == 404:
            print(f"Creating bucket: {bucket} in {region}")
            if region == "us-east-1":
                s3.create_bucket(Bucket=bucket)
            else:
                s3.create_bucket(
                    Bucket=bucket,
                    CreateBucketConfiguration={"LocationConstraint": region},
                )
        else:
            raise

def make_events(n=1000, seed=42):
    random.seed(seed)
    now = datetime.now(timezone.utc)
    start = now - timedelta(days=3)

    rows = []
    for _ in range(n):
        ts = start + timedelta(seconds=random.randint(0, 3*24*3600))
        rows.append({
            "event_id": str(uuid.uuid4()),
            "trailer_id": f"{TRAILER_PREFIX}{random.randint(1000,9999)}",
            "site_id": random.choice(SITES),
            "event_type": random.choice(EVENT_TYPES),
            "ts": ts.isoformat(),
            "lane": random.choice([None, "A", "B", "C"]),
            "ingested_at": datetime.now(timezone.utc).isoformat(),
        })
    return pd.DataFrame(rows)

def save_local(df: pd.DataFrame):
    os.makedirs(OUT_DIR, exist_ok=True)
    df.to_csv(CSV_PATH, index=False)
    df.to_parquet(PARQUET_PATH, index=False)
    print(f"💾 Saved locally:\n  {CSV_PATH}\n  {PARQUET_PATH}")

def upload_to_s3(local_path: str, bucket: str, key: str):
    s3 = boto3.client("s3", region_name=REGION)
    s3.upload_file(local_path, bucket, key)
    print(f"☁️ Uploaded: s3://{bucket}/{key}")

def main():
    print("🚚 Generating fake events...")
    df = make_events(N_EVENTS)
    print(df.head(5))
    save_local(df)

    ensure_bucket(BUCKET_NAME, REGION)
    upload_to_s3(CSV_PATH, BUCKET_NAME, f"{S3_PREFIX}events.csv")
    upload_to_s3(PARQUET_PATH, BUCKET_NAME, f"{S3_PREFIX}events.parquet")

    print("\n📦 Objects in bucket:")
    s3 = boto3.client("s3", region_name=REGION)
    resp = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix=S3_PREFIX)
    for obj in resp.get("Contents", []):
        print(" -", obj["Key"], obj["Size"], "bytes")

if __name__ == "__main__":
    main()
