
import json
from datetime import datetime, timezone
from pathlib import Path

import requests

from src.ingestion.api.shopify_auth import (
    get_access_token,
    SHOPIFY_STORE_DOMAIN,
    SHOPIFY_API_VERSION
)


def extract_products():
    token = get_access_token()

    shop = SHOPIFY_STORE_DOMAIN.removesuffix(".myshopify.com")

    url = (
        f"https://{shop}.myshopify.com/admin/api/"
        f"{SHOPIFY_API_VERSION}/graphql.json"
    )

    query = """
    query GetProducts($after: String) {
      products(first: 100, after: $after) {
        pageInfo {
          hasNextPage
          endCursor
        }
        edges {
          node {
            id
            title
            handle
            status
            vendor
            productType
            createdAt
            updatedAt
          }
        }
      }
    }
    """

    headers = {
        "X-Shopify-Access-Token": token,
        "Content-Type": "application/json"
    }

    products = []
    cursor = None

    while True:
        response = requests.post(
            url,
            json={
                "query": query,
                "variables": {"after": cursor}
            },
            headers=headers,
            timeout=60
        )

        response.raise_for_status()

        result = response.json()

        if result.get("errors"):
            raise RuntimeError(result["errors"])

        product_data = result["data"]["products"]

        for edge in product_data["edges"]:
            products.append(edge["node"])

        page_info = product_data["pageInfo"]

        print(f"Products extracted so far: {len(products)}")

        if not page_info["hasNextPage"]:
            break

        cursor = page_info["endCursor"]

    output_dir = (
        Path(__file__).resolve().parents[1]
        / "data"
        / "landing"
        / "shopify"
        / "products"
    )

    output_dir.mkdir(parents=True, exist_ok=True)

    extracted_at = datetime.now(timezone.utc)

    output_file = output_dir / (
        f"products_{extracted_at.strftime('%Y%m%d_%H%M%S')}.json"
    )

    output_data = {
        "source": "shopify",
        "entity": "products",
        "extracted_at": extracted_at.isoformat(),
        "record_count": len(products),
        "records": products
    }

    with output_file.open("w", encoding="utf-8") as file:
        json.dump(output_data, file, indent=2, ensure_ascii=False)

    print("\nShopify product extraction: SUCCESS")
    print(f"Total products: {len(products)}")
    print(f"Saved file: {output_file}")


if __name__ == "__main__":
    extract_products()
