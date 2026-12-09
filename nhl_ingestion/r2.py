import json
import os
from datetime import datetime

import boto3


def get_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["R2_ENDPOINT_URL"],
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
    )


def put_json(key: str, data, source_url: str, pulled_at: datetime) -> str:
    get_client().put_object(
        Bucket=os.environ["R2_BUCKET"],
        Key=key,
        Body=json.dumps(data).encode("utf-8"),
        ContentType="application/json",
        Metadata={"source_url": source_url, "pulled_at": pulled_at.isoformat()},
    )
    return key
