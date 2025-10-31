from __future__ import annotations

import os
from typing import Any, Dict, List, cast

import pandas as pd
from dagster import (
    asset,
    MetadataValue,
)
from google.cloud import bigquery
from google.api_core.exceptions import NotFound

from insightweaver.resources.fakestore_resource import FakeStoreClient
from src.insightweaver.resources.bigquery_resource import BigQueryClient


class FakeStoreIngestor:
    """Pull data from FakeStore and write to BigQuery."""

    def __init__(self, client: FakeStoreClient, bq: bigquery.Client) -> None:
        self._client = client
        self._bq = bq
        self._raw_dataset = os.getenv("BQ_DATASET", "raw")
        self._project_id = self._bq.project

    def _table_id(self, table: str) -> str:
        """Return fully‑qualified BigQuery table ID."""
        return f"{self._project_id}.{self._raw_dataset}.{table}"

    def _ensure_dataset(self) -> None:
        """Create the raw dataset if it does not exist (idempotent)."""
        dataset_ref = bigquery.DatasetReference(
            self._project_id, self._raw_dataset
        )
        try:
            # will raise NotFound if it doesn’t exist
            self._bq.get_dataset(dataset_ref)
        except NotFound:
            # pass the DatasetReference directly—no need to wrap in Dataset()
            self._bq.create_dataset(dataset_ref)

    def _write_df(self, df: pd.DataFrame, table: str, context) -> None:
        """Load a DataFrame into BigQuery, truncating the target table."""
        self._ensure_dataset()
        table_id = self._table_id(table)
        job = self._bq.load_table_from_dataframe(
            df,
            table_id,
            job_config=bigquery.LoadJobConfig(
                write_disposition="WRITE_TRUNCATE"
            ),
        )
        job.result()
        context.add_output_metadata(
            {
                "preview": MetadataValue.md(
                    df.head().to_markdown(index=False)
                ),
                "rows": len(df),
                "table": table_id,
            }
        )
        context.log.info("[ingest] loaded %s rows → %s", len(df), table_id)

    def ingest_products(self, context) -> None:
        """Fetch /products and load into raw.products."""
        data: List[Dict[str, Any]] = self._client.fetch_products()
        df = pd.json_normalize(data)
        self._write_df(df, table="products", context=context)

    def ingest_sales(self, context) -> None:
        """
        Fetch /carts, explode each cart line item, and load into raw.sales.
        """
        carts: List[Dict[str, Any]] = self._client.fetch_carts()
        records: list[dict[str, Any]] = []
        for cart in carts:
            cart_id = cart.get("id")
            user_id = cart.get("userId")
            cart_dt = cart.get("date")
            for item in cart.get("products", []):
                records.append(
                    {
                        "sale_id": f"{cart_id}_{item['productId']}",
                        "product_id": item["productId"],
                        "user_id": user_id,
                        "quantity": item["quantity"],
                        "price": None,  # FakeStore carts omit price
                        "sale_date": cart_dt,
                    }
                )
        df = pd.DataFrame(records)
        self._write_df(df, table="sales", context=context)


@asset(
    required_resource_keys={"fake_store", "bigquery"},
    description="Ingest raw products from Fake Store API into BigQuery",
)
def ingest_raw_products(context) -> None:
    fake_client = cast(FakeStoreClient, context.resources.fake_store)
    bq = cast(BigQueryClient, context.resources.bigquery)

    # Fetch from the API
    data = fake_client.fetch_products()
    df = pd.DataFrame(data)

    # Load into BigQuery
    job = bq.load_dataframe(df, table_name="products")
    context.log.info(
        f"Ingested {len(df)} products into {bq.table_id('products')} (job_id={job.job_id})"
    )


@asset(
    required_resource_keys={"fake_store", "bigquery"},
    description="Ingest raw sales from Fake Store API into BigQuery",
)
def ingest_raw_sales(context) -> None:
    fake_client = cast(FakeStoreClient, context.resources.fake_store)
    bq = cast(BigQueryClient, context.resources.bigquery)

    data = fake_client.fetch_carts()  # or your sales endpoint
    df = pd.DataFrame(data)

    job = bq.load_dataframe(df, table_name="sales")
    context.log.info(
        f"Ingested {len(df)} sales into {bq.table_id('sales')} (job_id={job.job_id})"
    )
