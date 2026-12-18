"""Bounded streaming client for a local Ollama server."""
from __future__ import annotations

import json
import time
from typing import Any

import requests


def is_reachable(url: str, timeout: float = 1.5) -> bool:
    try:
        response = requests.get(f"{url.rstrip('/')}/api/tags", timeout=timeout)
        return response.status_code == 200
    except Exception:
        return False


def complete(
    url: str,
    model: str,
    prompt: str,
    system: str = "",
    timeout: float = 240.0,
    options: dict | None = None,
    keep_alive: str | int | None = None,
) -> str:
    """Generate a response from Ollama using streamed NDJSON output.

    Streaming prevents a long but healthy generation from appearing silent until
    the complete response arrives. The socket has a bounded idle timeout and the
    full generation has a separate wall-clock deadline.
    """
    total_timeout = max(10.0, min(float(timeout), 300.0))
    idle_timeout = max(30.0, min(total_timeout, 120.0))
    payload: dict[str, Any] = {
        "model": model,
        "prompt": prompt,
        "system": system,
        "stream": True,
    }
    if options:
        payload["options"] = dict(options)
    if keep_alive is not None:
        payload["keep_alive"] = keep_alive

    response = requests.post(
        f"{url.rstrip('/')}/api/generate",
        json=payload,
        timeout=(5.0, idle_timeout),
        stream=True,
    )
    chunks: list[str] = []
    deadline = time.monotonic() + total_timeout
    try:
        response.raise_for_status()
        for raw_line in response.iter_lines(decode_unicode=True):
            if time.monotonic() > deadline:
                raise TimeoutError(
                    f"Ollama generation exceeded {total_timeout:.0f}s total limit."
                )
            if not raw_line:
                continue
            if isinstance(raw_line, bytes):
                raw_line = raw_line.decode("utf-8", errors="replace")
            try:
                event = json.loads(raw_line)
            except json.JSONDecodeError:
                continue
            if event.get("error"):
                raise RuntimeError(f"Ollama generation error: {event['error']}")
            piece = event.get("response")
            if isinstance(piece, str) and piece:
                chunks.append(piece)
            if event.get("done"):
                break
    finally:
        close = getattr(response, "close", None)
        if callable(close):
            close()

    result = "".join(chunks).strip()
    if not result:
        raise RuntimeError("Ollama returned an empty streamed response.")
    return result
