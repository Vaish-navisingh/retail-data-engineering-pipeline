
from src.common.s3_client import get_s3_client, get_s3_bucket


def test_s3_connection():
    try:
        s3 = get_s3_client()
        bucket = get_s3_bucket()

        response = s3.list_objects_v2(
            Bucket=bucket,
            Prefix="bronze/test/"
        )

        print("Reusable S3 Client: SUCCESS")
        print(f"Bucket: {bucket}")

        print("\nFiles found:")
        for obj in response.get("Contents", []):
            print(f"- {obj['Key']} ({obj['Size']} bytes)")

    except Exception as error:
        print("S3 Connection: FAILED")
        print(error)


if __name__ == "__main__":
    test_s3_connection()
