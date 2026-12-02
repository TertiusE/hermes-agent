"""Owner model deny policy: rejected routes never reach a provider."""

import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from agent.model_policy import DisallowedModelError, _policy_path as real_policy_path, assert_model_allowed


@pytest.fixture(autouse=True)
def owner_policy(tmp_path, monkeypatch):
    policy = tmp_path / "model-policy.json"
    policy.write_text(json.dumps({"blocked_models": ["gpt-5.4-mini", "gpt-5.4", "gpt-5.5"]}))
    monkeypatch.setattr("agent.model_policy._policy_path", lambda: policy)
    return policy


@pytest.mark.parametrize("model", [
    "gpt-5.4-mini", "gpt-5.4", "gpt-5.5",
    "openai-codex/gpt-5.4-mini", " GPT-5.5 ",
])
def test_owner_blocklist_rejects_exact_models(model):
    with pytest.raises(DisallowedModelError, match="disabled by the owner's model policy"):
        assert_model_allowed(model)


@pytest.mark.parametrize("model", ["gpt-6-sol", "gpt-6-luna", "gpt-6.1-terra", "sonnet", "gpt-5.4-mini-high"])
def test_owner_blocklist_allows_unrelated_routes(model):
    assert_model_allowed(model)


def test_policy_is_opt_in_and_invalid_policy_fails_closed(owner_policy):
    owner_policy.unlink()
    assert_model_allowed("gpt-5.5")  # upstream installs/test homes have no owner policy
    owner_policy.write_text("not-json")
    with pytest.raises(ValueError):
        assert_model_allowed("gpt-6-sol")


def test_named_profiles_share_root_policy(tmp_path):
    with patch("agent.model_policy.get_hermes_home", return_value=tmp_path / "profiles" / "atlas"):
        assert real_policy_path() == tmp_path / "model-policy.json"


def test_main_payload_blocks_explicit_override_before_network():
    from agent.turn_api_request import build_request_payload

    network = MagicMock()
    agent = SimpleNamespace(model="gpt-5.5", client=network)
    with pytest.raises(DisallowedModelError):
        build_request_payload(
            agent, api_messages=[{"role": "user", "content": "test"}],
            _moa_prepared_request=None, tools_for_api=[], system_message="",
            api_call_count=1, api_request_id="policy-test", effective_task_id="t", turn_id="u",
        )
    network.chat.completions.create.assert_not_called()


def test_codex_auxiliary_adapter_blocks_before_network():
    from agent.auxiliary_client import _CodexCompletionsAdapter
    real = MagicMock()
    real.base_url = "https://chatgpt.com/backend-api/codex"
    adapter = _CodexCompletionsAdapter(real, "gpt-5.5")
    with patch.object(adapter, "_build_responses_kwargs", return_value=({"model": "gpt-5.5"}, "gpt-5.5", 10)):
        with pytest.raises(DisallowedModelError):
            adapter.create(messages=[{"role": "user", "content": "test"}])
    real.responses.create.assert_not_called()
