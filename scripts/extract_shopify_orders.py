
import json
from datetime import datetime, timezone
from pathlib import Path

import requests

from src.ingestion.api.shopify_auth import (
    get_access_token,
    SHOPIFY_STORE_DOMAIN,
    SHOPIFY_API_VERSION,
)


def extract_orders():
    token = get_access_token()

    shop = SHOPIFY_STORE_DOMAIN.removesuffix(".myshopify.com")

    url = (
        f"https://{shop}.myshopify.com/admin/api/"
        f"{SHOPIFY_API_VERSION}/graphql.json"
    )

    query = """
    query GetOrders($after: String) {
      orders(first: 100, after: $after) {
        pageInfo {
          hasNextPage
          endCursor
        }
        edges {
          node {
            id
            name
            createdAt
            updatedAt
            processedAt
            displayFinancialStatus
            displayFulfillmentStatus

            totalPriceSet {
              shopMoney {
                amount
                currencyCode
              }
            }

            discountCodes

            discountApplications(first: 20) {
              edges {
                node {
                  __typename
                  allocationMethod
                  targetSelection
                  targetType

                  ... on DiscountCodeApplication {
                    code
                  }

                  ... on AutomaticDiscountApplication {
                    title
                  }

                  ... on ManualDiscountApplication {
                    title
                  }

                  ... on ScriptDiscountApplication {
                    title
                  }
                }
              }
            }

            customerJourneySummary {
              ready
              customerOrderIndex
              daysToConversion

              firstVisit {
                occurredAt
                landingPage
                referrerUrl
                referralCode
                source
                sourceDescription
                sourceType
                utmParameters {
                  campaign
                  content
                  medium
                  source
                  term
                }
              }

              lastVisit {
                occurredAt
                landingPage
                referrerUrl
                referralCode
                source
                sourceDescription
                sourceType
                utmParameters {
                  campaign
                  content
                  medium
                  source
                  term
                }
              }
            }

            lineItems(first: 100) {
              edges {
                node {
                  name
                  quantity
                  sku
                  variant {
                    id
                    title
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
        "Content-Type": "application/json",
    }

    orders = []
    cursor = None

    while True:
        response = requests.post(
            url,
            json={
                "query": query,
                "variables": {"after": cursor},
            },
            headers=headers,
            timeout=60,
        )

        response.raise_for_status()

        result = response.json()

        if result.get("errors"):
            raise RuntimeError(
                f"Shopify GraphQL errors: {result['errors']}"
            )

        order_data = result["data"]["orders"]

        for edge in order_data["edges"]:
            orders.append(edge["node"])

        page_info = order_data["pageInfo"]

        print(f"Orders extracted so far: {len(orders)}")

        if not page_info["hasNextPage"]:
            break

        cursor = page_info["endCursor"]

    output_dir = (
        Path(__file__).resolve().parents[1]
        / "data"
        / "landing"
        / "shopify"
        / "orders"
    )

    output_dir.mkdir(parents=True, exist_ok=True)

    extracted_at = datetime.now(timezone.utc)

    output_file = output_dir / (
        f"orders_{extracted_at.strftime('%Y%m%d_%H%M%S')}.json"
    )

    output_data = {
        "source": "shopify",
        "entity": "orders",
        "extracted_at": extracted_at.isoformat(),
        "record_count": len(orders),
        "records": orders,
    }

    with output_file.open("w", encoding="utf-8") as file:
        json.dump(
            output_data,
            file,
            indent=2,
            ensure_ascii=False,
        )

    print("\nShopify order extraction: SUCCESS")
    print(f"Total orders: {len(orders)}")
    print(f"Saved file: {output_file}")


if __name__ == "__main__":
    extract_orders()
