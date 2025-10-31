from dagster import AssetKey, AssetIn, Field, file_relative_path
from dagstermill import define_dagstermill_asset

revenue_report = define_dagstermill_asset(
    name="revenue_report",
    notebook_path=file_relative_path(__file__, "notebooks/rev_report.ipynb"),
    ins={
        "story": AssetIn(key=AssetKey("story_agent")),
    },
    required_resource_keys={"bigquery", "gemini", "pinecone"},
)
