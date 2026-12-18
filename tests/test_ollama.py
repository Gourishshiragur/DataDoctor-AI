import json

from ai import ollama


def test_complete_streams_generation_options_and_keep_alive(monkeypatch):
    captured = {}

    class FakeResponse:
        def raise_for_status(self):
            return None

        def iter_lines(self, decode_unicode=True):
            assert decode_unicode is True
            yield json.dumps({"response": "RE", "done": False})
            yield json.dumps({"response": "ADY", "done": True})

        def close(self):
            captured["closed"] = True

    def fake_post(url, json, timeout, stream):
        captured["url"] = url
        captured["payload"] = json
        captured["timeout"] = timeout
        captured["stream"] = stream
        return FakeResponse()

    monkeypatch.setattr(ollama.requests, "post", fake_post)

    answer = ollama.complete(
        "http://localhost:11434",
        "qwen2.5:3b",
        "Return READY",
        system="test",
        timeout=240,
        options={"num_predict": 160, "num_ctx": 2048},
        keep_alive="10m",
    )

    assert answer == "READY"
    assert captured["stream"] is True
    assert captured["timeout"] == (5.0, 120.0)
    assert captured["payload"]["options"]["num_predict"] == 160
    assert captured["payload"]["keep_alive"] == "10m"
    assert captured["closed"] is True


def test_complete_raises_on_streamed_ollama_error(monkeypatch):
    class FakeResponse:
        def raise_for_status(self):
            return None

        def iter_lines(self, decode_unicode=True):
            yield json.dumps({"error": "model not found"})

        def close(self):
            pass

    monkeypatch.setattr(
        ollama.requests,
        "post",
        lambda *args, **kwargs: FakeResponse(),
    )

    try:
        ollama.complete("http://localhost:11434", "missing", "hello")
    except RuntimeError as exc:
        assert "model not found" in str(exc)
    else:
        raise AssertionError("Expected a streamed Ollama error.")
