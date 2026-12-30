
from src.ingestion.api.shopify_auth import get_access_token


def main():
    token = get_access_token()

    if token:
        print("Shopify token test: SUCCESS")
        print("Access token received (value hidden).")


if __name__ == "__main__":
    main()
