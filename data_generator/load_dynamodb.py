"""
Script nap nhanh du lieu tracking_events tu JSON len Amazon DynamoDB.
Yeu cau:
  - Da cai AWS CLI va cau hinh `aws configure`
  - Da cai boto3: `pip install boto3`
  - Da tao bang DynamoDB ten `tracking_events` (Partition Key: shipment_id, Sort Key: event_timestamp)
"""

import json
import os
import boto3

REGION = "ap-southeast-1"  # Singapore (khop voi Region AWS cua ban)
TABLE_NAME = "tracking_events"
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
JSON_PATH = os.path.join(BASE_DIR, "output", "dynamodb_tracking_events.json")
if not os.path.exists(JSON_PATH):
    JSON_PATH = os.path.join(BASE_DIR, "dynamodb_tracking_events.json")


def load_to_dynamodb():
    dynamodb = boto3.resource("dynamodb", region_name=REGION)
    table = dynamodb.Table(TABLE_NAME)

    with open(JSON_PATH, "r", encoding="utf-8") as f:
        items = json.load(f)

    print(f"Dang nap {len(items)} ban ghi vao DynamoDB table '{TABLE_NAME}' ({REGION})...")
    with table.batch_writer() as batch:
        for item in items:
            batch.put_item(Item=item)

    print("Hoan tat nap du lieu len DynamoDB!")


if __name__ == "__main__":
    load_to_dynamodb()
