import json
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import requests

from src.ingestion.s3.s3_uploader import upload_file_to_s3

BASE_URL = "https://api.sondahub.com/v1/store"
OUTPUT_DIR = Path("data/sample/file_drops")
LIMIT = 200


def save_json(path, payload):
    temp_path = path.with_suffix(path.suffix + ".tmp")
    temp_path.write_text(
        json.dumps(payload, ensure_ascii=False),
        encoding="utf-8"
    )
    temp_path.replace(path)


def fetch_page(name, page):
    url = f"{BASE_URL}/{name}"

    for attempt in range(12):
        response = requests.get(
            url,
            params={"page": page, "limit": LIMIT},
            timeout=60
        )

        if response.status_code == 429:
            retry_after = response.headers.get("Retry-After")

            if retry_after:
                try:
                    wait = float(retry_after)
                except ValueError:
                    retry_time = parsedate_to_datetime(retry_after)
                    wait = max(
                        1,
                        (retry_time - datetime.now(timezone.utc)).total_seconds()
                    )
            else:
                wait = min(15 * (2 ** attempt), 300)

            print(
                f"Rate limit reached. Waiting {wait:.0f} seconds...",
                flush=True
            )
            time.sleep(wait)
            continue

        response.raise_for_status()
        return response.json()

    raise RuntimeError(f"Page {page} failed after 12 retries.")


def extract_inventory():
    name = "inventory"
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    checkpoint_path = OUTPUT_DIR / "inventory.checkpoint.json"
    final_path = OUTPUT_DIR / "inventory.json"

    if checkpoint_path.exists():
        state = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        records = state["records"]
        page = state["last_page"] + 1
        total_pages = state["total_pages"]
        total_records = state["total_records"]

        print(
            f"Resuming from page {page}. "
            f"Already saved: {len(records)} records.",
            flush=True
        )
    else:
        records = []
        page = 1
        total_pages = None
        total_records = None

        print("Starting inventory extraction from page 1.", flush=True)

    while total_pages is None or page <= total_pages:
        result = fetch_page(name, page)

        metadata = result["meta"]

        if total_pages is None:
            total_pages = metadata["pages"]
            total_records = metadata["total"]

        if (
            metadata["total"] != total_records
            or metadata["pages"] != total_pages
        ):
            raise RuntimeError("API pagination metadata changed during extraction.")

        records.extend(result["data"])

        save_json(checkpoint_path, {
            "last_page": page,
            "total_pages": total_pages,
            "total_records": total_records,
            "records": records
        })

        print(
            f"Page {page}/{total_pages} | "
            f"Records: {len(records)}/{total_records} | "
            "Checkpoint saved.",
            flush=True
        )

        page += 1
        time.sleep(2)

    if len(records) != total_records:
        raise RuntimeError(
            f"Expected {total_records}, received {len(records)}."
        )

    payload = {
        "source_system": "sondahub",
        "entity": name,
        "extracted_at": datetime.now(timezone.utc).isoformat(),
        "total_records": len(records),
        "records": records
    }

    save_json(final_path, payload)

    s3_key = "landing/file_drops/sondahub/inventory/inventory.json"
    s3_uri = upload_file_to_s3(str(final_path), s3_key)

    checkpoint_path.unlink(missing_ok=True)

    print("\nInventory extraction complete.", flush=True)
    print(f"Total records: {len(records)}", flush=True)
    print(f"S3 location: {s3_uri}", flush=True)


def main():
    extract_inventory()


if __name__ == "__main__":
    main()
