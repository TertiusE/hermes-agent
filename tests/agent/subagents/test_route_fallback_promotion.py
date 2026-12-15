"""A route whose primary cannot resolve credentials (exhausted quota, missing login) starts on its fallback chain
instead of refusing the task before the runtime fallback ever runs."""

import pytest

from agent.subagents import routes


def _resolver(unavailable):
    calls = []

    def resolve(cfg, parent_agent):
        calls.append(dict(cfg))
        key = (cfg.get("provider"), cfg.get("model"))
        if key in unavailable:
            raise ValueError(f"{key[0]} quota exhausted (429)")
        return {"provider": cfg.get("provider"), "model": cfg.get("model")}

    return resolve, calls


CHAIN = [
    {"provider": "claude", "model": "opus"},
    {"provider": "claude", "model": "sonnet"},
    {"provider": "anthropic", "model": "claude-sonnet-5-5"},
]


def test_a_working_primary_is_untouched(monkeypatch):
    resolve, calls = _resolver(set())
    monkeypatch.setattr(routes, "_resolve_delegation_credentials", resolve)
    route = {"provider": "openai-codex", "model": "terra", "fallback_providers": CHAIN}
    tr = routes._resolve_route(route, None, "model_map")
    assert tr.creds == {"provider": "openai-codex", "model": "terra"}
    assert tr.routing_cfg["fallback_providers"] == CHAIN
    assert len(calls) == 1


def test_an_exhausted_primary_starts_on_the_first_resolvable_fallback(monkeypatch):
    resolve, _ = _resolver({("openai-codex", "terra"), ("claude", "opus")})
    monkeypatch.setattr(routes, "_resolve_delegation_credentials", resolve)
    route = {"provider": "openai-codex", "model": "terra", "service_tier": "fast", "reasoning_effort": "high",
             "request_overrides": {"extra_body": {"x": 1}}, "fallback_providers": CHAIN}
    tr = routes._resolve_route(route, None, "model_map")
    assert tr.creds == {"provider": "claude", "model": "sonnet"}
    # The rest of the chain stays as the promoted route's own runtime fallback.
    assert tr.routing_cfg["fallback_providers"] == CHAIN[2:]
    # Primary-only knobs never leak onto another provider; reasoning effort is kept.
    for key in ("service_tier", "request_overrides", "api_key", "base_url"):
        assert key not in tr.routing_cfg
    assert tr.reasoning_effort == "high"


def test_no_resolvable_entry_refuses_with_every_attempt_named(monkeypatch):
    resolve, _ = _resolver({("openai-codex", "terra"), *[(e["provider"], e["model"]) for e in CHAIN]})
    monkeypatch.setattr(routes, "_resolve_delegation_credentials", resolve)
    route = {"provider": "openai-codex", "model": "terra", "fallback_providers": CHAIN}
    with pytest.raises(ValueError) as info:
        routes._resolve_route(route, None, "model_map")
    text = str(info.value)
    assert "openai-codex/terra" in text and "claude/opus" in text and "anthropic/claude-sonnet-5-5" in text


def test_no_chain_keeps_the_original_refusal(monkeypatch):
    resolve, _ = _resolver({("openai-codex", "terra")})
    monkeypatch.setattr(routes, "_resolve_delegation_credentials", resolve)
    with pytest.raises(ValueError, match="openai-codex quota exhausted"):
        routes._resolve_route({"provider": "openai-codex", "model": "terra"}, None, "model_map")
    with pytest.raises(ValueError, match="openai-codex quota exhausted"):
        routes._resolve_route({"provider": "openai-codex", "model": "terra", "fallback_providers": []},
                              None, "model_map")
