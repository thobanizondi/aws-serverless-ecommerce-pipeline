# AWS Serverless E-Commerce Data Pipeline

A fully event-driven, serverless data pipeline built entirely on AWS free tier, demonstrating end-to-end data engineering: ingestion, validation, transformation, aggregation, and a queryable serving layer - with independent local verification of correctness.

## Architecture

S3 (raw/) - Lambda (validate) - S3 (processed/ or rejected/) - Lambda (aggregate) - DynamoDB

Ingestion: CSV order files are uploaded to an S3 bucket under the raw/ prefix.

Validation (Lambda 1 - validate_ecommerce_orders.py): Automatically triggered by an S3 ObjectCreated event. Reads the uploaded CSV, applies row-level validation rules, and splits the output into processed/ (valid rows) and rejected/ (invalid rows, each tagged with a rejection_reason).

Aggregation (Lambda 2 - aggregate_ecommerce_orders.py): Automatically triggered by writes to processed/. Groups validated rows by city and product_category, computing order counts, quantities, revenue, and delivery/cancellation counts. Writes incremental updates to DynamoDB.

Serving layer (DynamoDB): A queryable table (ecommerce_city_category_summary) holding running aggregates, designed around a specific access pattern rather than storing raw records.

Local validation (validate_against_dynamodb.py): A standalone Pandas script that independently recomputes the same aggregates from the processed/ data and compares them against what's stored in DynamoDB, to verify the pipeline's correctness rather than assuming it.

## Why this design

Two Lambdas instead of one. Separating validation from aggregation mirrors a bronze/silver/gold-style layering: each function has a single responsibility, is independently testable, and a failure in aggregation doesn't affect the integrity of the validated data already sitting in processed/.

DynamoDB table design. The table uses city as the partition key and product_category as the sort key. This was chosen to support a real access pattern - "show me all category performance for a given city" - rather than storing one row per raw order, which would turn DynamoDB into an expensive, unqueryable dump.

Incremental aggregation, not overwrite. The aggregation Lambda uses DynamoDB's ADD update expression, which increments existing values rather than replacing them. This means the pipeline correctly accumulates totals as new monthly batches arrive, rather than each run wiping out prior results - a necessary property for a pipeline meant to run repeatedly over time.

Validation rules go beyond null checks. Alongside standard checks (missing IDs, invalid dates, duplicate order IDs), the validation logic recomputes quantity x unit_price and compares it against the recorded total_amount, rejecting rows where they don't match. This is a business-rule check, not just a data-type check - catching a class of error that simple null/range validation would miss.

## Data quality rules applied

| Rule | Rejection reason |
|---|---|
| Missing order_id | missing_order_id |
| Missing customer_id | missing_customer_id |
| Missing order_status | missing_order_status |
| Duplicate order_id within a file | duplicate_order_id |
| Malformed or invalid order_date | invalid_order_date |
| Non-numeric quantity/unit_price/total_amount | non_numeric_value |
| quantity <= 0 | invalid_quantity |
| Negative unit_price | negative_unit_price |
| quantity x unit_price doesn't match total_amount (+/- R0.50 tolerance) | total_amount_mismatch |

## Sample data

Six monthly batches of synthetic South African e-commerce order data (sample_data/), designed to exercise the pipeline realistically:

- July, August (clean): baseline batches with no injected issues.
- September (with_quality_issues): deliberately contains null IDs, invalid quantities, negative prices, mismatched totals, duplicate order IDs, malformed dates, and missing statuses - used to prove the validation logic actually rejects bad data rather than passing everything through.
- October (status_corrections): a small late-arriving batch simulating real-world order status updates.
- November, December: further test batches used to validate the end-to-end event trigger chain.

## Validation results

Running validate_against_dynamodb.py independently recomputes aggregates using Pandas and compares them against DynamoDB, confirming the pipeline's output is correct rather than simply "not erroring."

## Free-tier design decisions

This project deliberately avoids AWS services with no meaningful free allowance (Glue, Athena, Redshift, EMR), in favor of:

- S3 - free tier storage for the data lake.
- Lambda - 1M requests/month free, indefinitely.
- DynamoDB (on-demand mode) - 25GB storage free, indefinitely; on-demand billing avoids paying for unused provisioned capacity.
- CloudWatch - automatic logging within free tier limits.
- IAM - always free; used throughout for least-privilege scoping (each Lambda's execution role is scoped only to the specific S3 prefixes and DynamoDB table it needs).

## What I'd do differently at production scale

- Replace direct S3-event Lambda chaining with Step Functions for explicit orchestration, retry handling, and visibility into pipeline state.
- Add schema validation (e.g. via AWS Glue Data Catalog or a schema registry) rather than inline field checks.
- Partition S3 data by ingestion date (raw/YYYY-MM-DD/...) for easier lifecycle management and reprocessing.
- Move from a single DynamoDB table to a more formal star-schema-style serving layer if query patterns grew beyond city/category (e.g. via Redshift Serverless or Athena, accepting the cost trade-off at that scale).
- Add automated unit tests (pytest) for the validation logic, run in CI on every change.

## Tech stack

AWS S3, AWS Lambda (Python 3.12), Amazon DynamoDB, AWS IAM, Amazon CloudWatch, Python (boto3, pandas)