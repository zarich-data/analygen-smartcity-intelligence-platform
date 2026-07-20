"""RAG Pipeline — ChromaDB + Ollama, no paid APIs."""
from __future__ import annotations
import asyncio, logging, os
from dataclasses import dataclass
from typing import List
import chromadb
from chromadb.config import Settings
from genai.llm.ollama_client import get_ollama_client

log = logging.getLogger(__name__)
CHROMA_HOST = os.getenv("CHROMA_HOST", "localhost")
CHROMA_PORT = int(os.getenv("CHROMA_PORT", "8001"))
COLLECTION  = "analygen_docs"
TOP_K       = 5
SYSTEM      = """You are the Analygen SmartCity Analytics Assistant. Answer using
retrieved context. Currency: GHS. Timezone: WAT. Cite sources."""


@dataclass
class RAGResult:
    question: str
    answer: str
    sources: List[str]
    model_used: str


async def answer(question: str, model: str = "mistral", top_k: int = TOP_K) -> RAGResult:
    client = get_ollama_client()
    q_vec  = (await client.embed([question]))[0]
    col    = chromadb.HttpClient(host=CHROMA_HOST, port=CHROMA_PORT,
                                 settings=Settings(anonymized_telemetry=False)
                                 ).get_or_create_collection(COLLECTION)
    res    = col.query(query_embeddings=[q_vec],
                       n_results=min(top_k, max(col.count(), 1)),
                       include=["documents", "metadatas"])
    chunks  = res["documents"][0] if res["documents"] else []
    metas   = res["metadatas"][0]  if res["metadatas"] else []
    sources = list({m.get("source", "?") for m in metas})
    ctx     = "\n\n---\n\n".join(f"[{m.get(\'filename\',\'?\')}]\n{c}" for c, m in zip(chunks, metas))
    prompt  = f"Context:\n{ctx}\n\n---\nQuestion: {question}\nAnswer:"
    ans     = await client.generate(prompt, model=model, system=SYSTEM)
    return RAGResult(question=question, answer=ans.strip(), sources=sources, model_used=model)


if __name__ == "__main__":
    import sys
    r = asyncio.run(answer(" ".join(sys.argv[1:]) or "What does mart_customer_churn compute?"))
    print(f"Q: {r.question}\nA: {r.answer}\nSources: {r.sources}")
