
from pathlib import Path

from src.ingestion.s3.s3_uploader import upload_file_to_s3

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SHOPIFY_LANDING = PROJECT_ROOT / "data" / "landing" / "shopify"

def main():
    if not SHOPIFY_LANDING.exists():
        raise FileNotFoundError(
            f"Shopify landing directory not found: {SHOPIFY_LANDING}"
        )

    total_files = 0

    for entity_dir in sorted(SHOPIFY_LANDING.iterdir()):
        if not entity_dir.is_dir():
            continue

        for file_path in sorted(entity_dir.glob("*.json")):
            s3_key = (
                f"landing/shopify/{entity_dir.name}/{file_path.name}"
            )

            print(f"\nUploading: {file_path.name}")

            s3_uri = upload_file_to_s3(
                str(file_path),
                s3_key
            )

            print(f"S3 location: {s3_uri}")
            total_files += 1

    print(f"\nUpload process completed. Files processed: {total_files}")

if __name__ == "__main__":
    main()
