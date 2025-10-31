import os

import requests
from typing import List
from dagster import resource, InitResourceContext, Field


class FakeStoreClient:
    """Client for interacting with the Fake Store API."""

    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")

    def products_url(self) -> str:
        return f"{self.base_url}/products"

    def carts_url(self) -> str:
        return f"{self.base_url}/carts"

    def fetch_products(self) -> List[dict]:
        resp = requests.get(self.products_url())
        resp.raise_for_status()
        return resp.json()

    def fetch_carts(self) -> List[dict]:
        resp = requests.get(self.carts_url())
        resp.raise_for_status()
        return resp.json()


@resource(
    config_schema={
        "base_url": Field(
            str,
            description="Fake Store API base URL",
            is_required=False,
            default_value=os.getenv("FAKE_STORE_API_URL", "https://fakestoreapi.com"),
        )
    }
)
def fake_store_resource(context: InitResourceContext) -> FakeStoreClient:
    """
    Dagster resource that provides a FakeStoreClient.
    """
    base_url = context.resource_config["base_url"]
    context.log.info(f"[fake_store_resource] using base_url={base_url}")
    return FakeStoreClient(base_url)
