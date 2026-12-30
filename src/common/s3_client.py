
import os
import boto3

AWS_REGION = os.getenv("AWS_REGION", "ap-southeast-2")

S3_BUCKET_NAME = os.getenv(
    "S3_BUCKET_NAME",
    "retail-data-engineering-lake-2026"
)


def get_s3_client():
    """Create an S3 client using AWS CLI credentials."""
    return boto3.client(
        "s3",
        region_name=AWS_REGION
    )


def get_s3_bucket():
    """Return the configured S3 bucket name."""
    return S3_BUCKET_NAME
