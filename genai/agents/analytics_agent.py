"""Analytics Agent — agentic loop with tools (SQL, RAG). Fully local."""
from __future__ import annotations
import asyncio, json, logging, os, re
from typing import List
import duckdb
from genai.llm.ollama_client import get_ollama_client
from genai.rag.rag_pipeline import answer as rag_answer

log = logging.getLogger(__name__)
SYSTEM = """You are an autonomous analytics agent. Use tools via JSON:
  {"tool":"sql_query","query":"<SELECT ...>"}
  {"tool":"rag_lookup","question":"<...>"}
  {"tool":"final_answer","answer":"<...>"}
Only SELECT SQL. Currency=GHS. Timezone=WAT."""


async def _sql(q: str) -> str:
    if not q.strip().upper().startswith("SELECT"):
        return "ERROR: only SELECT allowed"
    try:
        return duckdb.connect().execute(q).df().head(20).to_markdown(index=False)
    except Exception as e:
        return f"SQL ERROR: {e}"


async def run_agent(question: str, max_steps: int = 8, model: str = "mistral") -> str:
    client  = get_ollama_client()
    history = [f"Question: {question}\nBegin:"]
    for _ in range(max_steps):
        resp = await client.generate("\n".join(history), model=model, system=SYSTEM, temperature=0.05)
        m    = re.search(r'\{[^{}]+\}', resp, re.DOTALL)
        if not m:
            history.append(f"Agent: {resp}")
            continue
        try:
            call = json.loads(m.group())
        except Exception:
            history.append(f"Agent: {resp}")
            continue
        tool = call.get("tool")
        if tool == "final_answer":
            return call.get("answer", resp)
        if tool == "sql_query":
            result = await _sql(call["query"])
        elif tool == "rag_lookup":
            r = await rag_answer(call["question"])
            result = f"{r.answer}\nSources: {r.sources}"
        else:
            result = "unknown tool"
        history.append(f"Tool result: {result}")
    return "Max steps reached."


if __name__ == "__main__":
    import sys
    q = " ".join(sys.argv[1:]) or "What is total GMV for Accra last week?"
    print(asyncio.run(run_agent(q)))
