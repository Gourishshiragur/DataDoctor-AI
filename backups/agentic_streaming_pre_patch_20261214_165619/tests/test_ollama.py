from ai import ollama


def test_complete_sends_generation_options_and_keep_alive(monkeypatch):
    captured = {}

    class FakeResponse:
        def raise_for_status(self):
            return None

        def json(self):
            return {"response": "READY"}

    def fake_post(url, json, timeout):
        captured["url"] = url
        captured["payload"] = json
        captured["timeout"] = timeout
        return FakeResponse()

    monkeypatch.setattr(ollama.requests, "post", fake_post)

    answer = ollama.complete(
        "http://localhost:11434",
        "qwen2.5:3b",
        "Return READY",
        system="test",
        timeout=150,
        options={"num_predict": 420, "num_ctx": 4096},
        keep_alive="10m",
    )

    assert answer == "READY"
    assert captured["timeout"] == 150
    assert captured["payload"]["options"]["num_predict"] == 420
    assert captured["payload"]["keep_alive"] == "10m"
