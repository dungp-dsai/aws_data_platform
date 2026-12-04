import json, os, urllib.parse, boto3
from botocore.exceptions import ClientError

ENDPOINT = os.environ.get("FLOCI_ENDPOINT", "http://host.docker.internal:4566")
TOPIC_ARN = os.environ.get("TOPIC_ARN")

session = boto3.Session(
    region_name='us-east-1',
    aws_access_key_id='test',
    aws_secret_access_key='test'
)

s3 = session.client('s3', endpoint_url=ENDPOINT)
ddb = session.client('dynamodb', endpoint_url=ENDPOINT)
sns = session.client('sns', endpoint_url=ENDPOINT)

def lambda_handler(event, context):
    print(f"Event: {event}")
    print(f"Context: {context}")

    processed = 0
    for rec in event.get("Records", []):
        bucket = rec["s3"]["bucket"]["name"]

        key = urllib.parse.unquote_plus(rec["s3"]["object"]["key"])

        # the pattern put and raise expection if exist is a smart mechanism compared to get_item --> put_item
        # as the 2 steps will have race condition issue
        try:
            ddb.put_item(
                TableName="batch-watermarks",
                Item={"file_key": {"S": key}, "status": {"S": "PROCESSED"}},
                ConditionExpression="attribute_not_exists(file_key)", # this is the secret how it raises the error if already exists
            )
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                print(f"Skipping already-processed file: {key}")
                continue
            raise

        obj = s3.get_object(Bucket=bucket, Key=key)
        lines = obj["Body"].read().decode("utf-8").strip().splitlines()

        # Fan out to SNS
        sns.publish(
            TopicArn=TOPIC_ARN,
            Message=json.dumps({"file_key": key, "record_count": len(lines)}),
        )
    
        processed += 1
    return {'processed_files': processed}
