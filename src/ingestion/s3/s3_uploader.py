
import hashlib
from pathlib import Path

from botocore.exceptions import ClientError

from src.common.s3_client import get_s3_client, get_s3_bucket


def calculate_file_checksum(file_path: Path) -> str:
    """Calculate SHA-256 checksum of a local file."""

    sha256 = hashlib.sha256()

    with file_path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


def upload_file_to_s3(local_file_path: str, s3_key: str) -> str:
    """Upload a file only if its content has changed."""

    file_path = Path(local_file_path)

    if not file_path.is_file():
        raise FileNotFoundError(f"Local file not found: {file_path}")

    s3 = get_s3_client()
    bucket = get_s3_bucket()

    checksum = calculate_file_checksum(file_path)

    try:
        response = s3.head_object(
            Bucket=bucket,
            Key=s3_key
        )

        existing_checksum = response.get("Metadata", {}).get(
            "source-sha256"
        )

        if existing_checksum == checksum:
            print("File unchanged. Upload skipped.")
            return f"s3://{bucket}/{s3_key}"

    except ClientError as error:
        status_code = error.response.get(
            "ResponseMetadata", {}
        ).get("HTTPStatusCode")

        if status_code != 404:
            raise

    s3.upload_file(
        str(file_path),
        bucket,
        s3_key,
        ExtraArgs={
            "Metadata": {
                "source-sha256": checksum
            }
        }
    )

    print("File uploaded or updated successfully.")

    return f"s3://{bucket}/{s3_key}"
