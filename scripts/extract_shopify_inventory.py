
import json
from datetime import datetime, timezone
from pathlib import Path

import requests

from src.ingestion.api.shopify_auth import (
    get_access_token,
    SHOPIFY_STORE_DOMAIN,
    SHOPIFY_API_VERSION
)


def extract_inventory():
    token = get_access_token()

    shop = SHOPIFY_STORE_DOMAIN.removesuffix(".myshopify.com")

    url = (
        f"https://{shop}.myshopify.com/admin/api/"
        f"{SHOPIFY_API_VERSION}/graphql.json"
    )

    query = """
    query GetInventory($after: String) {
      products(first: 10, after: $after) {
        pageInfo {
          hasNextPage
          endCursor
        }
        edges {
          node {
            id
            title
            variants(first: 10) {
              edges {
                node {
                  id
                  title
                  sku
                  inventoryItem {
                    id
                    tracked
                    inventoryLevels(first: 5) {
                      edges {
                        node {
                          location {
                            id
                            
                          }
                          quantities(names: ["available", "on_hand"]) {
                            name
                            quantity
                          }
                        }
                      }
                    }
                  }
                }
              }
            }
          }
        }
      }
    }
    """

    headers = {
        "X-Shopify-Access-Token": token,
        "Content-Type": "application/json"
    }

    inventory_records = []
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
            product = edge["node"]

            for variant_edge in product["variants"]["edges"]:
                variant = variant_edge["node"]
                inventory_item = variant.get("inventoryItem")

                if not inventory_item:
                    continue

                for level_edge in inventory_item["inventoryLevels"]["edges"]:
                    level = level_edge["node"]

                    quantities = {
                        item["name"]: item["quantity"]
                        for item in level["quantities"]
                    }

                    inventory_records.append({
                        "product_id": product["id"],
                        "product_title": product["title"],
                        "variant_id": variant["id"],
                        "variant_title": variant["title"],
                        "sku": variant["sku"],
                        "inventory_item_id": inventory_item["id"],
                        "tracked": inventory_item["tracked"],
                        "location_id": level["location"]["id"],
                        
                        "available_quantity": quantities.get("available"),
                        "on_hand_quantity": quantities.get("on_hand")
                    })

        page_info = product_data["pageInfo"]

        print(
            f"Inventory records extracted so far: "
            f"{len(inventory_records)}"
        )

        if not page_info["hasNextPage"]:
            break

        cursor = page_info["endCursor"]

    output_dir = (
        Path(__file__).resolve().parents[1]
        / "data"
        / "landing"
        / "shopify"
        / "inventory"
    )

    output_dir.mkdir(parents=True, exist_ok=True)

    extracted_at = datetime.now(timezone.utc)

    output_file = output_dir / (
        f"inventory_{extracted_at.strftime('%Y%m%d_%H%M%S')}.json"
    )

    output_data = {
        "source": "shopify",
        "entity": "inventory",
        "extracted_at": extracted_at.isoformat(),
        "record_count": len(inventory_records),
        "records": inventory_records
    }

    with output_file.open("w", encoding="utf-8") as file:
        json.dump(output_data, file, indent=2, ensure_ascii=False)

    print("\nShopify inventory extraction: SUCCESS")
    print(f"Total inventory records: {len(inventory_records)}")
    print(f"Saved file: {output_file}")


if __name__ == "__main__":
    extract_inventory()
