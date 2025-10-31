import os
from typing import Any, List

from dagster import resource, InitResourceContext, Field
from google import genai


class GeminiClient:
    """Wrapper around Google’s GenAI SDK for both text and embedding calls."""

    def __init__(self, api_key: str, model: str, embed_model: str):
        self._client = genai.Client(api_key=api_key)
        self._llm_model = model
        self._embed_model = embed_model

    def generate(self, prompt: str, **kwargs: Any) -> str:
        resp = self._client.models.generate_content(
            model=self._llm_model, contents=[prompt], **kwargs
        )
        if hasattr(resp, "text"):
            return resp.text  # type: ignore
        return resp["candidates"][0]["output"]  # type: ignore

    def generate_embedding(self, text: str, **kwargs: Any) -> List[float]:
        resp = self._client.models.embed_content(
            model=self._embed_model, contents=[text], **kwargs
        )

        # Try the SDK’s typed attribute first
        embeddings = getattr(resp, "embeddings", None)
        if embeddings is None and isinstance(resp, dict):
            embeddings = resp.get("embeddings")

        if not embeddings:
            raise RuntimeError("No embeddings returned from embed_content")

        first = embeddings[0]

        # If it’s already a list of floats:
        if isinstance(first, (float, int)):
            return list(embeddings)  # type: ignore

        # If it’s a ContentEmbedding-like with .values:
        if hasattr(first, "values"):
            return first.values  # type: ignore

        # If it’s a ContentEmbedding-like with .embedding:
        if hasattr(first, "embedding"):
            return first.embedding  # type: ignore

        # Fallback error
        raise TypeError(f"Unrecognized embedding element type: {type(first)}")


@resource(
    config_schema={
        "api_key": Field(
            str,
            description="Gemini API key",
            is_required=False,
            default_value=os.getenv("GEMINI_API_KEY", ""),
        ),
        "model": Field(
            str,
            description="Gemini text generation model",
            is_required=False,
            default_value=os.getenv("GEMINI_MODEL", "gemini-2.0-flash"),
        ),
        "embed_model": Field(
            str,
            description="Gemini embedding model",
            is_required=False,
            default_value=os.getenv("GEMINI_EMBED_MODEL", "models/embedding-001"),
        ),
    }
)
def gemini_resource(context: InitResourceContext) -> GeminiClient:
    cfg = context.resource_config
    api_key = cfg["api_key"]
    model = cfg["model"]
    embed_model = cfg["embed_model"]

    if not api_key:
        raise ValueError("Set GEMINI_API_KEY or pass api_key in config")

    context.log.info(f"[gemini_resource] text model={model}, embed model={embed_model}")
    return GeminiClient(api_key=api_key, model=model, embed_model=embed_model)
