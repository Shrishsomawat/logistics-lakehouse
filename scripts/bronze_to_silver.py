# scripts/bronze_to_silver.py
# Bronze (raw) -> Silver (typed, deduped, partitioned)

import os
import pandas as pd
import boto3
from datetime import datetime
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

BRONZE_PARQUET = "s3://shrish-logistics-bronze-2025/week1/parquet/"   # <- your bronze path (parquet only!)
SILVER_PREFIX  = "s3://shrish-logistics-bronze-2025/silver/events/"    # <- silver output root
REGION = "ap-south-1"

def read_bronze() -> pd.DataFrame:
    # pyarrow dataset reads all parquet files under the prefix
    dataset = ds.dataset(BRONZE_PARQUET, format="parquet")
    table = dataset.to_table()
    df = table.to_pandas(types_mapper=pd.ArrowDtype)
    return df

def to_silver(df: pd.DataFrame) -> pd.DataFrame:
    # normalize/clean types
    df = df.copy()

    # timestamps
    df["ts"] = pd.to_datetime(df["ts"], errors="coerce", utc=True)
    df["ingested_at"] = pd.to_datetime(df["ingested_at"], errors="coerce", utc=True)

    # strings
    for col in ["event_id","trailer_id","site_id","event_type","lane"]:
        if col in df.columns:
            df[col] = df[col].astype("string")

    # drop rows with missing required fields
    df = df.dropna(subset=["event_id","site_id","event_type","ts"])

    # dedupe (keep latest by ts per event_id)
    df = df.sort_values("ts").drop_duplicates(subset=["event_id"], keep="last")

    # add date partition
    df["dt"] = df["ts"].dt.date.astype("string")

    # re-order columns
    cols = ["event_id","trailer_id","site_id","event_type","ts","lane","ingested_at","dt"]
    df = df[cols]

    return df

def write_partitioned_parquet(df: pd.DataFrame):
    table = pa.Table.from_pandas(df, preserve_index=False)

    # define partition schema + ensure Hive-style "key=value" dirs
    part_schema = pa.schema([
        pa.field("dt", pa.string()),
        pa.field("site_id", pa.string()),
    ])

    ds.write_dataset(
        table,
        base_dir=SILVER_PREFIX,                 # s3://.../silver/events/
        format="parquet",
        partitioning=ds.partitioning(part_schema, flavor="hive"),
        existing_data_behavior="overwrite_or_ignore"
    )
    print(f"✅ Silver written to: {SILVER_PREFIX}")

def main():
    print("🔹 Reading bronze …")
    df = read_bronze()
    print("Rows in bronze:", len(df))

    print("🔹 Transforming to silver …")
    sdf = to_silver(df)
    print("Rows in silver after clean/dedupe:", len(sdf))

    print("🔹 Writing partitioned Parquet to S3 …")
    write_partitioned_parquet(sdf)

if __name__ == "__main__":
    main()
