"""Embed docs into ChromaDB for RAG."""
from __future__ import annotations
import argparse, asyncio, hashlib, logging, os
from pathlib import Path
from typing import List
import chromadb
from chromadb.config import Settings
from genai.llm.ollama_client import get_ollama_client

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

CHROMA_HOST = os.getenv("CHROMA_HOST", "localhost")
CHROMA_PORT = int(os.getenv("CHROMA_PORT", "8001"))
COLLECTION  = "analygen_docs"
CHUNK_SIZE  = 800
OVERLAP     = 100


def _chunk(text: str) -> List[str]:
    chunks, start = [], 0
    while start < len(text):
        chunks.append(text[start:start + CHUNK_SIZE])
        start += CHUNK_SIZE - OVERLAP
    return chunks


async def embed_directory(source_dir: str, exts=(".md", ".sql", ".txt", ".py")):
    files  = [f for f in Path(source_dir).rglob("*") if f.suffix in exts and f.is_file()]
    client = get_ollama_client()
    col    = chromadb.HttpClient(host=CHROMA_HOST, port=CHROMA_PORT,
                                 settings=Settings(anonymized_telemetry=False)
                                 ).get_or_create_collection(COLLECTION, metadata={"hnsw:space": "cosine"})
    for fp in files:
        chunks = _chunk(fp.read_text(encoding="utf-8", errors="replace"))
        embeds = await client.embed(chunks)
        ids    = [hashlib.md5(f"{fp}:{i}".encode()).hexdigest() for i in range(len(chunks))]
        metas  = [{"source": str(fp), "filename": fp.name, "chunk_idx": i} for i in range(len(chunks))]
        col.upsert(ids=ids, embeddings=embeds, documents=chunks, metadatas=metas)
        log.info(f"  {fp.name}: {len(chunks)} chunks")
    log.info(f"Collection total: {col.count()} chunks")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--source", default="docs/")
    asyncio.run(embed_directory(p.parse_args().source))
