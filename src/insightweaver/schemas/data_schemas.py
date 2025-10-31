from typing import Dict, Any

from pydantic import BaseModel, Field


class RevenueRecord(BaseModel):
    """A single month’s revenue record."""
    month: str = Field(..., description="Month in YYYY-MM format, e.g. '2025-04'")
    revenue: float = Field(..., description="Total revenue for that month")


class PineconeMatch(BaseModel):
    """A single match from Pinecone vector search."""
    id: str = Field(..., description="ID of the matched record in Pinecone")
    score: float = Field(..., description="Similarity score returned by Pinecone")
    metadata: Dict[str, Any] = Field(
        ...,
        description="Original RevenueRecord data associated with this match"
    )


class AgentAnswer(BaseModel):
    """Structured response from your agent."""
    answer: str = Field(..., description="The agent’s textual answer to the query")
