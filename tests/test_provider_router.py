import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ai.provider_router import offline_infer


def test_offline_sql_fallback_produces_select():
    text = offline_infer("give me top customers", system="You generate SQL")
    assert "SELECT" in text.upper()


def test_offline_repair_fallback_mentions_repair():
    text = offline_infer("how should I fix this column", system="repair advisor")
    assert "repair" in text.lower() or "imputed" in text.lower()


def test_offline_default_fallback_mentions_offline():
    text = offline_infer("hello", system="")
    assert "offline" in text.lower()


if __name__ == "__main__":
    test_offline_sql_fallback_produces_select()
    test_offline_repair_fallback_mentions_repair()
    test_offline_default_fallback_mentions_offline()
    print("provider router tests passed")


def test_infer_can_disable_offline_fallback(monkeypatch):
    from ai import provider_router

    monkeypatch.setattr(provider_router, "load_settings", lambda: {"ai": {}})
    monkeypatch.setattr(provider_router, "current_mode", lambda _settings: "demo")
    monkeypatch.setattr(provider_router, "configured_providers", lambda *_args, **_kwargs: [])

    response = provider_router.infer(
        "investigate current incidents",
        system="Agentic investigation",
        allow_offline=False,
    )

    assert response.ok is False
    assert response.provider == "unavailable"
    assert response.text == ""


def test_paid_providers_require_explicit_opt_in():
    from config.settings import configured_providers

    settings = {
        "ai": {
            "ollama": {"url": "http://localhost:11434"},
            "gemini": {"api_key": "free-key"},
            "openrouter": {"api_key": "free-key"},
            "openai": {"api_key": "paid-key"},
            "azure_openai": {
                "endpoint": "https://example.invalid",
                "api_key": "paid-key",
                "deployment": "deployment",
            },
            "claude": {"api_key": "paid-key"},
            "routing": {"mode": "auto", "allow_paid_fallback": False},
        }
    }
    assert configured_providers(settings, mode="enterprise") == [
        "ollama", "gemini", "openrouter"
    ]

    settings["ai"]["routing"]["allow_paid_fallback"] = True
    assert configured_providers(settings, mode="enterprise") == [
        "ollama", "gemini", "openrouter", "openai", "azure_openai", "claude"
    ]


def test_infer_forwards_ollama_generation_controls(monkeypatch):
    from ai import provider_router

    captured = {}
    monkeypatch.setattr(
        provider_router, "load_settings",
        lambda: {"ai": {"ollama": {"url": "http://localhost:11434", "model": "qwen2.5:3b"}}},
    )
    monkeypatch.setattr(provider_router, "current_mode", lambda _settings: "demo")
    monkeypatch.setattr(
        provider_router, "configured_providers",
        lambda *_args, **_kwargs: ["ollama"],
    )
    monkeypatch.setattr(provider_router.ollama, "is_reachable", lambda _url: True)

    def fake_complete(url, model, prompt, system, **kwargs):
        captured.update(kwargs)
        return "ready"

    monkeypatch.setattr(provider_router.ollama, "complete", fake_complete)

    response = provider_router.infer(
        "test",
        prefer="ollama",
        allow_offline=False,
        timeout=145,
        ollama_options={"num_predict": 320, "num_ctx": 4096},
        ollama_keep_alive="10m",
    )

    assert response.ok is True
    assert response.provider == "ollama"
    assert captured["timeout"] == 145
    assert captured["options"]["num_predict"] == 320
    assert captured["keep_alive"] == "10m"
