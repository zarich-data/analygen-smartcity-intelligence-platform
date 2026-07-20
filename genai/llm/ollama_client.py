"""Ollama Client — fully local, no paid APIs."""
from __future__ import annotations
import logging, os
from typing import List, Optional
import httpx

log = logging.getLogger(__name__)
OLLAMA_BASE   = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434")
DEFAULT_MODEL = os.getenv("OLLAMA_MODEL", "mistral")
EMBED_MODEL   = os.getenv("OLLAMA_EMBED_MODEL", "nomic-embed-text")


class OllamaClient:
    def __init__(self, base_url: str = OLLAMA_BASE, timeout: float = 120.0):
        self._base = base_url.rstrip("/")
        self._client = httpx.AsyncClient(timeout=timeout)

    async def close(self): await self._client.aclose()
    async def __aenter__(self): return self
    async def __aexit__(self, *a): await self.close()

    async def generate(self, prompt: str, model: str = DEFAULT_MODEL,
                       system: Optional[str] = None, temperature: float = 0.1,
                       max_tokens: int = 1024) -> str:
        payload = {"model": model, "prompt": prompt, "stream": False,
                   "options": {"temperature": temperature, "num_predict": max_tokens}}
        if system:
            payload["system"] = system
        r = await self._client.post(f"{self._base}/api/generate", json=payload)
        r.raise_for_status()
        return r.json()["response"]

    async def embed(self, texts: List[str], model: str = EMBED_MODEL) -> List[List[float]]:
        embeddings = []
        for text in texts:
            r = await self._client.post(f"{self._base}/api/embeddings",
                                        json={"model": model, "prompt": text})
            r.raise_for_status()
            embeddings.append(r.json()["embedding"])
        return embeddings

    async def health(self) -> bool:
        try:
            r = await self._client.get(f"{self._base}/")
            return r.status_code == 200
        except Exception:
            return False


_client: Optional[OllamaClient] = None

def get_ollama_client() -> OllamaClient:
    global _client
    if _client is None:
        _client = OllamaClient()
    return _client
