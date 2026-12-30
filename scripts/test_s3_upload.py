
from src.ingestion.s3.s3_uploader import upload_file_to_s3


def main():
    local_file = "data/sample/s3_test.txt"
    s3_key = "bronze/ingestion-test/s3_test.txt"

    s3_uri = upload_file_to_s3(
        local_file_path=local_file,
        s3_key=s3_key
    )

    print("S3 File Upload: SUCCESS")
    print(f"Uploaded to: {s3_uri}")


if __name__ == "__main__":
    main()
