
import requests

from src.ingestion.api.shopify_auth import (
    get_access_token,
    SHOPIFY_STORE_DOMAIN,
    SHOPIFY_API_VERSION
)


def main():
    token = get_access_token()

    shop = SHOPIFY_STORE_DOMAIN.removesuffix(".myshopify.com")

    url = (
        f"https://{shop}.myshopify.com/admin/api/"
        f"{SHOPIFY_API_VERSION}/graphql.json"
    )

    query = """
    {
      shop {
        name
        myshopifyDomain
      }
    }
    """

    response = requests.post(
        url,
        json={"query": query},
        headers={
            "X-Shopify-Access-Token": token,
            "Content-Type": "application/json"
        },
        timeout=30
    )

    response.raise_for_status()

    result = response.json()

    if result.get("errors"):
        raise RuntimeError(result["errors"])

    shop_data = result["data"]["shop"]

    print("Shopify API connection: SUCCESS")
    print(f"Store name: {shop_data['name']}")
    print(f"Store domain: {shop_data['myshopifyDomain']}")


if __name__ == "__main__":
    main()
