import json
import os
import random
import time
import urllib.error
import urllib.request
import boto3

s3 = boto3.client(
    "s3",
    region_name="us-east-1",
    endpoint_url=os.environ.get("FLOCI_ENDPOINT", "http://host.docker.internal:4566"),
    aws_access_key_id="test",
    aws_secret_access_key="test",
)

BUCKET = os.environ.get("RAW_BUCKET", "data-platform-raw")
API_URL = os.environ.get(
    "API_URL",
    "https://api.github.com/repos/apache/spark/pulls?state=all&per_page=5",
)


def fetch_with_backoff(url, max_retries=4, base_delay=0.5):
    simulate = os.environ.get("SIMULATE_THROTTLE", "false").lower() == "true"

    for attempt in range(max_retries):
        try:
            # Simulate two HTTP 429 responses before succeeding
            if simulate and attempt < 2:
                raise urllib.error.HTTPError(url, 429, "Too Many Requests", {}, None)

            req = urllib.request.Request(
                url, headers={"User-Agent": "aws-dea-research-platform"}
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                return json.loads(resp.read().decode("utf-8"))

        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and attempt < max_retries - 1:
                # Exponential backoff with full jitter
                max_sleep = base_delay * (2 ** attempt)
                sleep_time = random.uniform(0, max_sleep)
                print(
                    f"HTTP {e.code} on attempt {attempt + 1}. "
                    f"Retrying in {sleep_time:.2f}s..."
                )
                time.sleep(sleep_time)
            else:
                raise


def lambda_handler(event, context):
    prs = fetch_with_backoff(API_URL)

    # Extract only the fields needed for your PR schema
    records = [
        {
            "repo": "apache/spark",
            "pr_number": pr["number"],
            "author_type": "agent" if pr["user"]["type"] == "Bot" else "human",
            "title": pr["title"],
            "state": pr["state"],
        }
        for pr in prs
    ]

    body = "\n".join(json.dumps(r) for r in records) + "\n"
    key = f"api/github-prs/snapshot_{int(time.time())}.jsonl"

    s3.put_object(Bucket=BUCKET, Key=key, Body=body.encode("utf-8"))
    print(f"Saved {len(records)} PR records to s3://{BUCKET}/{key}")
    return {"status": "ok", "count": len(records), "key": key}