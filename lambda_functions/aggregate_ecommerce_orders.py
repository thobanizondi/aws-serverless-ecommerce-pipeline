import boto3
import csv
import io
from decimal import Decimal, ROUND_HALF_UP

s3 = boto3.client('s3')
dynamodb = boto3.resource('dynamodb')
table = dynamodb.Table('ecommerce_city_category_summary')


def to_decimal(value, places="0.01"):
    """Convert a float/str to a Decimal rounded to given places (DynamoDB requires Decimal, not float)."""
    return Decimal(str(value)).quantize(Decimal(places), rounding=ROUND_HALF_UP)


def lambda_handler(event, context):
    record = event["Records"][0]
    bucket = record["s3"]["bucket"]["name"]
    key = record["s3"]["object"]["key"]

    print(f"Aggregating s3://{bucket}/{key}")

    obj = s3.get_object(Bucket=bucket, Key=key)
    content = obj["Body"].read().decode("utf-8")
    reader = csv.DictReader(io.StringIO(content))

    # Group rows in memory by (city, product_category)
    groups = {}

    for row in reader:
        city = (row.get("city") or "").strip()
        category = (row.get("product_category") or "").strip()
        status = (row.get("order_status") or "").strip()

        if not city or not category:
            continue  # already validated upstream, but guard anyway

        key_tuple = (city, category)
        if key_tuple not in groups:
            groups[key_tuple] = {
                "order_count": 0,
                "total_quantity": 0,
                "total_revenue": Decimal("0.00"),
                "delivered_count": 0,
                "cancelled_count": 0
            }

        g = groups[key_tuple]
        g["order_count"] += 1
        g["total_quantity"] += int(float(row.get("quantity", 0)))
        g["total_revenue"] += to_decimal(row.get("total_amount", 0))
        if status == "Delivered":
            g["delivered_count"] += 1
        elif status == "Cancelled":
            g["cancelled_count"] += 1

    updated_count = 0

    for (city, category), agg in groups.items():
        table.update_item(
            Key={"city": city, "product_category": category},
            UpdateExpression=(
                "ADD order_count :oc, total_quantity :tq, total_revenue :tr, "
                "delivered_count :dc, cancelled_count :cc"
            ),
            ExpressionAttributeValues={
                ":oc": agg["order_count"],
                ":tq": agg["total_quantity"],
                ":tr": agg["total_revenue"],
                ":dc": agg["delivered_count"],
                ":cc": agg["cancelled_count"]
            }
        )
        updated_count += 1
        print(f"Updated {city} / {category}: +{agg['order_count']} orders, +R{agg['total_revenue']} revenue")

    summary = {
        "source_file": key,
        "groups_updated": updated_count
    }
    print(f"SUMMARY: {summary}")

    return summary