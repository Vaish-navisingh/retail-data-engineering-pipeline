
import os
import time
from pathlib import Path

import requests
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(PROJECT_ROOT / ".env")

SHOPIFY_STORE_DOMAIN = os.getenv("SHOPIFY_STORE_DOMAIN", "").strip()
SHOPIFY_CLIENT_ID = os.getenv("SHOPIFY_CLIENT_ID", "").strip()
SHOPIFY_CLIENT_SECRET = os.getenv("SHOPIFY_CLIENT_SECRET", "").strip()
SHOPIFY_API_VERSION = os.getenv("SHOPIFY_API_VERSION", "2026-10").strip()
_token = None
_token_expiry = 0


def get_access_token() -> str:
    """Get a valid Shopify access token and cache it until near expiry."""

    global _token, _token_expiry

    if _token and time.monotonic() < _token_expiry:
        return _token

    if not all([
        SHOPIFY_STORE_DOMAIN,
        SHOPIFY_CLIENT_ID,
        SHOPIFY_CLIENT_SECRET
    ]):
        raise ValueError(
            "Shopify credentials are missing. Check your .env file."
        )

    # Accept either the full myshopify.com domain or just the store name.
    shop = SHOPIFY_STORE_DOMAIN.removesuffix(".myshopify.com")
    token_url = (
        f"https://{shop}.myshopify.com/admin/oauth/access_token"
    )

    response = requests.post(
        token_url,
        data={
            "client_id": SHOPIFY_CLIENT_ID,
            "client_secret": SHOPIFY_CLIENT_SECRET,
            "grant_type": "client_credentials"
        },
        timeout=30
    )

    if not response.ok:
        raise RuntimeError(
            f"Shopify authentication failed: "
            f"{response.status_code} - {response.text}"
        )

    token_data = response.json()

    _token = token_data["access_token"]
    expires_in = int(token_data["expires_in"])

    # Refresh five minutes before actual expiry.
    _token_expiry = time.monotonic() + max(0, expires_in - 300)

    granted_scopes = token_data.get("scope", "")

    print("Shopify authentication successful.")
    print(f"Token validity: {expires_in} seconds")
    print(f"Granted scopes: {granted_scopes}")

    return _token
