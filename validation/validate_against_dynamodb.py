"""
Local validation script: recomputes city/category aggregates from the
processed CSVs using Pandas, and compares against what's stored in
DynamoDB, to independently verify the pipeline produced correct results.

Requirements:
    pip install pandas boto3 --break-system-packages

Usage:
    python validate_against_dynamodb.py

This script assumes:
    - You have AWS credentials configured locally (aws configure)
    - Your processed CSVs are downloaded locally in a folder, OR
      it will pull them directly from S3 (see PULL_FROM_S3 flag below)
"""

import pandas as pd
import boto3
from decimal import Decimal
import glob
import os

# ---- Configuration ----
BUCKET_NAME = "thobani-ecommerce-datalake"
TABLE_NAME = "ecommerce_city_category_summary"
PULL_FROM_S3 = True   # set False if you have local copies of processed/ files instead
LOCAL_PROCESSED_DIR = "./processed_files"  # only used if PULL_FROM_S3 is False


def load_processed_data():
    """Load all processed CSVs into a single DataFrame, either from S3 or local disk."""
    frames = []

    if PULL_FROM_S3:
        s3 = boto3.client("s3")
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=BUCKET_NAME, Prefix="processed/"):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if not key.endswith(".csv"):
                    continue
                print(f"Reading s3://{BUCKET_NAME}/{key}")
                response = s3.get_object(Bucket=BUCKET_NAME, Key=key)
                df = pd.read_csv(response["Body"])
                frames.append(df)
    else:
        for filepath in glob.glob(os.path.join(LOCAL_PROCESSED_DIR, "*.csv")):
            print(f"Reading {filepath}")
            frames.append(pd.read_csv(filepath))

    if not frames:
        raise RuntimeError("No processed CSV files found. Check bucket/prefix or local folder.")

    return pd.concat(frames, ignore_index=True)


def compute_local_aggregates(df):
    """Recreate the same aggregation logic as the Lambda function, using Pandas."""
    grouped = df.groupby(["city", "product_category"]).agg(
        order_count=("order_id", "count"),
        total_quantity=("quantity", "sum"),
        total_revenue=("total_amount", "sum"),
        delivered_count=("order_status", lambda s: (s == "Delivered").sum()),
        cancelled_count=("order_status", lambda s: (s == "Cancelled").sum())
    ).reset_index()

    grouped["total_revenue"] = grouped["total_revenue"].round(2)
    return grouped


def fetch_dynamodb_aggregates():
    """Pull all items from the DynamoDB table into a DataFrame."""
    dynamodb = boto3.resource("dynamodb")
    table = dynamodb.Table(TABLE_NAME)

    items = []
    response = table.scan()
    items.extend(response.get("Items", []))

    while "LastEvaluatedKey" in response:
        response = table.scan(ExclusiveStartKey=response["LastEvaluatedKey"])
        items.extend(response.get("Items", []))

    if not items:
        raise RuntimeError("DynamoDB table returned no items. Has the aggregation Lambda run yet?")

    df = pd.DataFrame(items)
    # Convert Decimal types to float for comparison
    for col in ["order_count", "total_quantity", "total_revenue", "delivered_count", "cancelled_count"]:
        if col in df.columns:
            df[col] = df[col].apply(lambda x: float(x) if isinstance(x, Decimal) else x)

    return df


def compare(local_df, dynamo_df):
    """Merge local and DynamoDB aggregates on (city, product_category) and flag mismatches."""
    merged = local_df.merge(
        dynamo_df,
        on=["city", "product_category"],
        how="outer",
        suffixes=("_local", "_dynamo"),
        indicator=True
    )

    print("\n=== Rows present in only one source (should be empty if pipeline is complete) ===")
    only_one_side = merged[merged["_merge"] != "both"]
    if only_one_side.empty:
        print("None - every city/category combo exists in both local and DynamoDB.")
    else:
        print(only_one_side[["city", "product_category", "_merge"]])

    print("\n=== Value mismatches (tolerance: revenue ±0.02, counts exact) ===")
    both = merged[merged["_merge"] == "both"].copy()
    both["revenue_diff"] = (both["total_revenue_local"] - both["total_revenue_dynamo"]).abs()
    both["order_count_match"] = both["order_count_local"] == both["order_count_dynamo"]
    both["quantity_match"] = both["total_quantity_local"] == both["total_quantity_dynamo"]

    mismatches = both[
        (both["revenue_diff"] > 0.02) |
        (~both["order_count_match"]) |
        (~both["quantity_match"])
    ]

    if mismatches.empty:
        print("None - all values match between local Pandas aggregation and DynamoDB.")
    else:
        print(mismatches[["city", "product_category", "order_count_local", "order_count_dynamo",
                           "total_revenue_local", "total_revenue_dynamo", "revenue_diff"]])

    print(f"\n=== Summary ===")
    print(f"Total city/category combinations - local: {len(local_df)}, DynamoDB: {len(dynamo_df)}")
    print(f"Total revenue - local: R{local_df['total_revenue'].sum():,.2f}, "
          f"DynamoDB: R{dynamo_df['total_revenue'].sum():,.2f}")
    print(f"Total orders - local: {local_df['order_count'].sum()}, "
          f"DynamoDB: {dynamo_df['order_count'].sum()}")


if __name__ == "__main__":
    print("Loading processed data...")
    raw_df = load_processed_data()
    print(f"Loaded {len(raw_df)} total rows from processed/\n")

    print("Computing local aggregates with Pandas...")
    local_agg = compute_local_aggregates(raw_df)
    print(f"Computed {len(local_agg)} city/category groups locally\n")

    print("Fetching DynamoDB aggregates...")
    dynamo_agg = fetch_dynamodb_aggregates()
    print(f"Fetched {len(dynamo_agg)} city/category groups from DynamoDB\n")

    compare(local_agg, dynamo_agg)