import boto3
import csv
import io
import re
from datetime import datetime

s3 = boto3.client('s3')

REQUIRED_FIELDS = ["order_id", "customer_id", "order_date", "city", "product_category",
                   "quantity", "unit_price", "total_amount", "payment_method", "order_status"]

DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def is_valid_date(value):
    if not DATE_PATTERN.match(value or ""):
        return False
    try:
        datetime.strptime(value, "%Y-%m-%d")
        return True
    except ValueError:
        return False


def validate_row(row, seen_order_ids):
    """Return (is_valid, reason) for a single row."""
    order_id = (row.get("order_id") or "").strip()
    customer_id = (row.get("customer_id") or "").strip()
    order_status = (row.get("order_status") or "").strip()
    order_date = (row.get("order_date") or "").strip()

    if not order_id:
        return False, "missing_order_id"
    if not customer_id:
        return False, "missing_customer_id"
    if not order_status:
        return False, "missing_order_status"
    if order_id in seen_order_ids:
        return False, "duplicate_order_id"
    if not is_valid_date(order_date):
        return False, "invalid_order_date"

    try:
        quantity = float(row.get("quantity", ""))
        unit_price = float(row.get("unit_price", ""))
        total_amount = float(row.get("total_amount", ""))
    except (ValueError, TypeError):
        return False, "non_numeric_value"

    if quantity <= 0:
        return False, "invalid_quantity"
    if unit_price < 0:
        return False, "negative_unit_price"

    expected_total = round(quantity * unit_price, 2)
    if abs(expected_total - total_amount) > 0.5:  # small rounding tolerance
        return False, "total_amount_mismatch"

    return True, None


def lambda_handler(event, context):
    record = event["Records"][0]
    bucket = record["s3"]["bucket"]["name"]
    key = record["s3"]["object"]["key"]

    print(f"Processing s3://{bucket}/{key}")

    obj = s3.get_object(Bucket=bucket, Key=key)
    content = obj["Body"].read().decode("utf-8")
    reader = csv.DictReader(io.StringIO(content))

    accepted_rows = []
    rejected_rows = []
    seen_order_ids = set()

    for row in reader:
        is_valid, reason = validate_row(row, seen_order_ids)
        if is_valid:
            order_id = row["order_id"].strip()
            seen_order_ids.add(order_id)
            accepted_rows.append(row)
        else:
            row_with_reason = dict(row)
            row_with_reason["rejection_reason"] = reason
            rejected_rows.append(row_with_reason)

    # Derive the filename from the source key
    # e.g. raw/ecommerce_orders_2025-09_with_quality_issues.csv
    filename = key.split("/")[-1]

    def write_csv(rows, prefix, fieldnames):
        if not rows:
            print(f"No rows to write for {prefix}")
            return
        buffer = io.StringIO()
        writer = csv.DictWriter(buffer, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
        out_key = f"{prefix}/{filename}"
        s3.put_object(Bucket=bucket, Key=out_key, Body=buffer.getvalue())
        print(f"Wrote {len(rows)} rows to s3://{bucket}/{out_key}")

    write_csv(accepted_rows, "processed", REQUIRED_FIELDS)
    write_csv(rejected_rows, "rejected", REQUIRED_FIELDS + ["rejection_reason"])

    summary = {
        "source_file": key,
        "total_rows": len(accepted_rows) + len(rejected_rows),
        "accepted": len(accepted_rows),
        "rejected": len(rejected_rows)
    }
    print(f"SUMMARY: {summary}")

    return summary