import json
import os
import time
import uuid
import boto3

s3 = boto3.client(
    "s3",
    region_name="us-east-1",
    endpoint_url=os.environ.get("FLOCI_ENDPOINT", "http://host.docker.internal:4566"),
    aws_access_key_id="test",
    aws_secret_access_key="test",
)

BUCKET = os.environ.get("RAW_BUCKET", "data-platform-raw")


def simplify(ddb_item):
    if not ddb_item:
        return None
    # Flatten DynamoDB typed dicts like {"S": "AIDev"} -> "AIDev"
    return {k: list(v.values())[0] for k, v in ddb_item.items()}


def lambda_handler(event, context):
    cdc_events = []

    for rec in event.get("Records", []):
        ddb_data = rec["dynamodb"]
        old_img = simplify(ddb_data.get("OldImage"))
        new_img = simplify(ddb_data.get("NewImage"))

        cdc_events.append(
            {
                "event_type": rec["eventName"],  # INSERT, MODIFY, or REMOVE
                "dataset_id": simplify(ddb_data["Keys"])["dataset_id"],
                "old_status": old_img.get("status") if old_img else None,
                "new_status": new_img.get("status") if new_img else None,
                "captured_at": time.time(),
            }
        )

    if not cdc_events:
        return {"written": 0}

    body = "\n".join(json.dumps(e) for e in cdc_events) + "\n"
    key = f"cdc/dataset-submissions/cdc_{int(time.time())}_{uuid.uuid4().hex[:8]}.jsonl"
    s3.put_object(Bucket=BUCKET, Key=key, Body=body.encode("utf-8"))
    print(f"Wrote {len(cdc_events)} CDC records to s3://{BUCKET}/{key}")
    return {"written": len(cdc_events), "key": key}