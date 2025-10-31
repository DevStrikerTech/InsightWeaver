import os
from typing import Optional

import pandas as pd
from dagster import Field, InitResourceContext, resource
from google.cloud import bigquery
from google.api_core.exceptions import NotFound


class BigQueryClient:
    """
    Wraps google.cloud.bigquery.Client and provides:
      - your default project & dataset
      - helpers to ensure the dataset exists
      - helpers to load DataFrames and run queries
    """

    def __init__(
            self,
            project: str,
            default_dataset: str,
            location: Optional[str] = None,
    ):
        self.project = project
        self.default_dataset = default_dataset
        self._client = bigquery.Client(project=project, location=location)

    def table_id(self, table_name: str) -> str:
        """Project.Dataset.Table"""
        return f"{self.project}.{self.default_dataset}.{table_name}"

    def ensure_dataset(self) -> None:
        """Create the dataset if it doesn’t already exist."""
        dataset_ref = bigquery.DatasetReference(self.project, self.default_dataset)
        try:
            self._client.get_dataset(dataset_ref)
        except NotFound:
            dataset = bigquery.Dataset(dataset_ref)
            self._client.create_dataset(dataset)

    def load_dataframe(
            self,
            df: pd.DataFrame,
            table_name: str,
            write_disposition: str = "WRITE_TRUNCATE",
    ) -> bigquery.job.LoadJob:
        """
        Load a DataFrame into BigQuery, truncating by default.
        Returns the LoadJob so you can `.result()` on it if you want.
        """
        self.ensure_dataset()
        table = self.table_id(table_name)
        job_config = bigquery.LoadJobConfig(write_disposition=write_disposition)
        job = self._client.load_table_from_dataframe(df, table, job_config=job_config)
        job.result()
        return job

    def query_df(self, sql: str) -> pd.DataFrame:
        """Run a query and return a pandas DataFrame."""
        job = self._client.query(sql)
        return job.to_dataframe()


@resource(
    config_schema={
        "project": Field(
            str,
            is_required=False,
            default_value=os.getenv("GCP_PROJECT"),
            description="GCP project for BigQuery",
        ),
        "dataset": Field(
            str,
            is_required=False,
            default_value=os.getenv("BQ_DATASET"),
            description="Default BigQuery dataset",
        ),
        "location": Field(
            str,
            is_required=False,
            default_value=os.getenv("BQ_LOCATION"),
            description="BigQuery location (e.g. US)",
        ),
    }
)
def bigquery_resource(context: InitResourceContext) -> BigQueryClient:
    cfg = context.resource_config
    project = cfg["project"]
    dataset = cfg["dataset"]
    location = cfg.get("location")

    if not project:
        raise ValueError(
            "You must set GCP_PROJECT (or pass `project` in bigquery_resource config)."
        )
    context.log.info(
        f"[bigquery_resource] project={project} dataset={dataset} location={location}"
    )
    return BigQueryClient(project=project, default_dataset=dataset, location=location)
