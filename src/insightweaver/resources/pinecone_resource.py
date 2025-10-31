import os
import re
from typing import Any, Dict, List

from pinecone import Pinecone
from dagster import resource, InitResourceContext, Field


class PineconeClient:
    """
    Wrapper around the Pinecone vector database.
    Expects the index to already exist.
    """

    def __init__(
            self,
            api_key: str,
            index_name: str,
    ):
        # Initialize Pinecone client
        client = Pinecone(api_key=api_key)

        # Connect to the existing (sanitized) index
        self._index = client.Index(name=index_name)

    def upsert(
            self,
            ids: List[str],
            vectors: List[List[float]],
            metadatas: List[Dict[str, Any]],
    ) -> None:
        items = [(i, v, m) for i, v, m in zip(ids, vectors, metadatas)]
        self._index.upsert(vectors=items)

    def query(
            self,
            vector: List[float],
            top_k: int = 3,
    ) -> List[Dict[str, Any]]:
        result = self._index.query(
            vector=vector,
            top_k=top_k,
            include_metadata=True,
        )
        return [
            {"id": match.id, "score": match.score, "metadata": match.metadata}
            for match in result.matches
        ]


@resource(
    config_schema={
        "api_key": Field(
            str,
            description="Pinecone API key",
            is_required=False,
            default_value=os.getenv("PINECONE_API_KEY", ""),
        ),
        "index_name": Field(
            str,
            description="Name of an existing Pinecone index",
            is_required=False,
            default_value=os.getenv("PINECONE_INDEX", ""),
        ),
    }
)
def pinecone_resource(context: InitResourceContext) -> PineconeClient:
    """
    Dagster resource that provides a PineconeClient connected to
    a user-created index. Falls back to PINECONE_* env vars if no config provided.
    """
    cfg = context.resource_config
    api_key = cfg["api_key"]
    raw_index = cfg["index_name"]

    if not api_key or not raw_index:
        raise ValueError(
            "Pinecone configuration missing! "
            "Ensure PINECONE_API_KEY, PINECONE_INDEX "
            "are set in your env or passed in config."
        )

    # Sanitize index_name: lowercase, replace invalid chars with dashes, collapse multiple dashes
    sanitized = re.sub(r"[^a-z0-9\-]", "-", raw_index.lower())
    sanitized = re.sub(r"-+", "-", sanitized).strip("-") or "default-index"

    context.log.info(f"[pinecone_resource] connecting to index={sanitized}")

    return PineconeClient(
        api_key=api_key,
        index_name=sanitized,
    )
