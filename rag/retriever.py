"""Lightweight keyword RAG over DataDoctorAI docs and historical evidence.

This retriever is intentionally lexical (not an embedding/vector database). It is
used as supporting reference context; live state must always come from MCP tools.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

from database import history

ROOT_DIR = Path(__file__).resolve().parent.parent
DOCS_DIR = ROOT_DIR / "docs"
STOP_WORDS = {
    "about", "after", "again", "also", "and", "are", "because", "been",
    "before", "between", "could", "does", "from", "have", "into", "just",
    "more", "most", "only", "should", "that", "their", "them", "there",
    "these", "this", "those", "through", "what", "when", "where", "which",
    "with", "would", "your", "data", "please", "help", "show", "tell",
}


def _tokenize(text: str) -> set[str]:
    return {
        token for token in re.findall(r"[a-z0-9_]+", str(text).lower())
        if len(token) > 2 and token not in STOP_WORDS
    }


def _load_doc_chunks() -> list[dict]:
    chunks = []
    if DOCS_DIR.exists():
        for file_path in sorted(DOCS_DIR.glob("*.md")):
            text = file_path.read_text(encoding="utf-8", errors="ignore")
            for paragraph in text.split("\n\n"):
                paragraph = paragraph.strip()
                if len(paragraph) > 40:
                    chunks.append({"source": file_path.name, "text": paragraph[:3000], "kind": "documentation"})
    return chunks


def _load_run_chunks(limit: int = 50) -> list[dict]:
    chunks = []
    for run in history.get_runs(limit=max(1, min(int(limit), 100))):
        run_id = run.get("run_id")
        summary = run.get("summary") or {}
        if isinstance(summary, str):
            try:
                summary = json.loads(summary or "{}")
            except json.JSONDecodeError:
                summary = {}
        summary = summary if isinstance(summary, dict) else {}
        chunks.append({
            "source": f"run:{run_id}",
            "kind": "historical_run",
            "text": (
                f"Dataset {run.get('dataset')} run {run_id} status {run.get('status')}. "
                f"Engine {summary.get('engine')} backend {summary.get('backend')}. "
                f"Error {summary.get('error') or summary.get('submission_error') or ''}"
            )[:3000],
        })
        try:
            for event in (history.get_events(run_id) or [])[-8:]:
                chunks.append({
                    "source": f"run:{run_id}:event:{event.get('stage')}",
                    "kind": "historical_event",
                    "text": f"Run {run_id} {event.get('stage')} {event.get('level')}: {event.get('message', '')}"[:1800],
                })
            for check in (history.get_quality_checks(run_id) or [])[:10]:
                chunks.append({
                    "source": f"run:{run_id}:quality:{check.get('check_name')}",
                    "kind": "historical_quality",
                    "text": f"Run {run_id} quality check {check.get('check_name')} layer {check.get('layer')} passed={check.get('passed')} details={check.get('details')}"[:1800],
                })
            for repair in (history.get_repairs(run_id) or [])[:10]:
                chunks.append({
                    "source": f"run:{run_id}:repair:{repair.get('column_name')}",
                    "kind": "historical_repair",
                    "text": f"Dataset {run.get('dataset')} run {run_id}: {repair.get('column_name')} had {repair.get('issue')}, action {repair.get('action')}."[:1800],
                })
        except Exception:
            # A historical side table may be absent in an older installation.
            continue
    return chunks


def retrieve(query: str, top_k: int = 5) -> list[dict]:
    query_tokens = _tokenize(query)
    if not query_tokens:
        return []
    corpus = _load_doc_chunks() + _load_run_chunks()
    scored = []
    for chunk in corpus:
        tokens = _tokenize(chunk["text"])
        overlap = query_tokens & tokens
        if not overlap:
            continue
        # Mild length normalization keeps long run summaries from dominating.
        score = len(overlap) / max(1.0, len(tokens) ** 0.35)
        scored.append((score, chunk))
    scored.sort(key=lambda item: item[0], reverse=True)
    output = []
    for score, chunk in scored[:max(1, min(int(top_k), 20))]:
        output.append({**chunk, "score": round(score, 4)})
    return output
