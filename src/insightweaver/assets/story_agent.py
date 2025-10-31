import os
import datetime
from typing import Any, Dict, List, TypedDict

from dagster import asset
from langgraph.graph import StateGraph, START, END

from insightweaver.resources.pinecone_resource import PineconeClient
from insightweaver.resources.gemini_resource import GeminiClient
from insightweaver.schemas.data_schemas import RevenueRecord, PineconeMatch, AgentAnswer


class StoryState(TypedDict, total=False):
    records: List[RevenueRecord]
    embeddings: List[List[float]]
    matches: List[PineconeMatch]
    answer: AgentAnswer


class StoryAgent:
    """RAG agent that uses LangGraph StateGraph over revenue data."""

    def __init__(
            self,
            embed_client: GeminiClient,
            pine_client: PineconeClient,
            records: List[RevenueRecord],
    ) -> None:
        self._embed = embed_client
        self._index = pine_client
        self._records = records

    def _embed_records(self, state: StoryState) -> Dict[str, Any]:
        embeddings: List[List[float]] = [
            self._embed.generate_embedding(rec.model_dump_json())
            for rec in state["records"]
        ]
        return {"embeddings": embeddings}

    def _upsert_vectors(self, state: StoryState) -> Dict[str, Any]:
        embeddings = state["embeddings"]
        ids: List[str] = [str(i) for i in range(len(embeddings))]
        metadatas: List[Dict[str, Any]] = [
            rec.model_dump() for rec in state["records"]
        ]

        # sanitize any datetime/date values for Pinecone metadata
        for meta in metadatas:
            m = meta.get("month")
            if isinstance(m, (datetime.date, datetime.datetime)):
                meta["month"] = m.isoformat()

        self._index.upsert(ids=ids, vectors=embeddings, metadatas=metadatas)
        return {}

    def _query_index(self, state: StoryState) -> Dict[str, Any]:
        vector = state["embeddings"][0]
        raw = self._index.query(vector=vector, top_k=3)
        matches = [PineconeMatch(**m) for m in raw]
        return {"matches": matches}

    def _answer_question(self, state: StoryState) -> Dict[str, Any]:
        payload = {
            "excerpts": [m.model_dump() for m in state["matches"]],
            "question": "Which month had the highest revenue?",
        }
        raw_text: str = self._embed.generate(prompt=str(payload))
        return {"answer": AgentAnswer(answer=raw_text)}

    def build_graph(self):
        builder = StateGraph(state_schema=StoryState)
        builder.add_node("embed_records", self._embed_records)
        builder.add_node("upsert_vectors", self._upsert_vectors)
        builder.add_node("query_index", self._query_index)
        builder.add_node("answer_question", self._answer_question)

        builder.add_edge(START, "embed_records")
        builder.add_edge("embed_records", "upsert_vectors")
        builder.add_edge("upsert_vectors", "query_index")
        builder.add_edge("query_index", "answer_question")
        builder.add_edge("answer_question", END)

        return builder.compile()


@asset(
    description="Agentic RAG over revenue data using Google Gemini + Pinecone",
    required_resource_keys={"bigquery", "gemini", "pinecone"},
)
def story_agent(context) -> str:
    # Build fully-qualified table names
    project = os.getenv("GCP_PROJECT")
    if not project:
        raise ValueError("GCP_PROJECT must be set for BigQuery access")
    dataset = os.getenv("BQ_DATASET", "insightweaver_analytics")

    monthly_table = f"`{project}.{dataset}.monthly_revenue`"
    anomalies_table = f"`{project}.{dataset}.sales_anomalies`"

    # Fetch the data via your BigQueryClient wrapper
    bq: Any = context.resources.bigquery
    context.log.info(f"Loading monthly_revenue → {monthly_table}")
    df = bq.query_df(
        f"SELECT month, revenue FROM {monthly_table} ORDER BY month"
    )

    context.log.info(f"Loading sales_anomalies → {anomalies_table}")
    anomalies_df = bq.query_df(
        f"SELECT * FROM {anomalies_table} WHERE is_anomaly = TRUE"
    )

    # Turn into simple records + texts
    records = df.to_dict(orient="records")
    texts = [str(rec) for rec in records]

    # Embed with Gemini
    embed: GeminiClient = context.resources.gemini
    embeddings: List[List[float]] = [
        embed.generate_embedding(text) for text in texts
    ]

    # Upsert into Pinecone (sanitize dates first)
    for rec in records:
        m = rec.get("month")
        if isinstance(m, (datetime.date, datetime.datetime)):
            rec["month"] = m.isoformat()

    pine: PineconeClient = context.resources.pinecone
    ids = [str(i) for i in range(len(embeddings))]
    pine.upsert(ids=ids, vectors=embeddings, metadatas=records)

    # Retrieve the top-3 matches
    matches = pine.query(vector=embeddings[0], top_k=3)

    # Ask Gemini for the final answer
    prompt = (
        "Here are the top-3 similar records:\n"
        f"{matches}\n\n"
        "Question: Which month had the highest revenue?"
    )
    raw_answer = embed.generate(prompt=prompt)

    return raw_answer.strip()
