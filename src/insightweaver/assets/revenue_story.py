import pandas as pd
from dagster import asset

from src.insightweaver.resources.bigquery_resource import BigQueryClient
from insightweaver.resources.gemini_resource import GeminiClient
from typing import Any, Dict, List


class StoryGenerator:
    """Builds prompts and cleans responses from Gemini."""

    def __init__(self, monthly_rev: pd.DataFrame, anomalies: pd.DataFrame) -> None:
        self.monthly_rev = monthly_rev.copy()
        self.anomalies = anomalies.copy()

    def build_prompt(self) -> str:
        first = self.monthly_rev.iloc[0]
        last = self.monthly_rev.iloc[-1]
        trend = "increased" if last["revenue"] >= first["revenue"] else "decreased"

        raw_records = self.monthly_rev.to_dict(orient="records")
        # ensure all keys are strings
        records: List[Dict[str, Any]] = [
            {str(k): v for k, v in row.items()} for row in raw_records
        ]

        if not self.anomalies.empty:
            lines: List[str] = []
            # support both z‐score and pct‐change anomalies
            if "deviation_z" in self.anomalies.columns:
                for _, row in self.anomalies.iterrows():
                    z = row["deviation_z"]
                    direction = "spike" if z > 0 else "dip"
                    lines.append(f"- {row['month']}: {direction} ({z:.1f}σ)")
            else:
                for _, row in self.anomalies.iterrows():
                    pct = row.get("pct_change", 0.0)
                    direction = "increase" if pct > 0 else "decrease"
                    lines.append(f"- {row['month']}: {direction} ({pct:.1f}%)")
            anomaly_text = "Notable anomalies:\n" + "\n".join(lines)
        else:
            anomaly_text = "No significant revenue anomalies detected."

        return (
            "You are a business analyst. Given monthly revenue data:\n"
            f"{records}\n\n"
            f"From {first['month']} (${first['revenue']:.2f}) to "
            f"{last['month']} (${last['revenue']:.2f}), revenue has "
            f"{trend}.\n\n"
            f"{anomaly_text}\n\n"
            "Write a concise business narrative explaining these trends."
        )

    def parse_response(self, response: str) -> str:
        return response.strip()


@asset(
    required_resource_keys={"bigquery", "gemini"},
    description="Generate a business narrative of monthly revenue using Gemini",
)
def revenue_story(context) -> str:
    # Grab our wrapped BigQuery client
    bq: BigQueryClient = context.resources.bigquery

    # Build fully‐qualified table names
    monthly_table = bq.table_id("monthly_revenue")
    anomalies_table = bq.table_id("sales_anomalies")

    # Pull the dataframes
    df = bq.query_df(
        f"""
        SELECT month, revenue
        FROM `{monthly_table}`
        ORDER BY month
        """
    )
    anomalies_df = bq.query_df(
        f"""
        SELECT *
        FROM `{anomalies_table}`
        WHERE is_anomaly = TRUE
        """
    )

    # Build prompt & call Gemini
    generator = StoryGenerator(df, anomalies_df)
    prompt = generator.build_prompt()
    context.log.info("Sending prompt to Gemini…")

    gemini: GeminiClient = context.resources.gemini
    raw = gemini.generate(prompt=prompt)
    narrative = generator.parse_response(raw)

    context.log.info("Received narrative from Gemini.")
    return narrative
