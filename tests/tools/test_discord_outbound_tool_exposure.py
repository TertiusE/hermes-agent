"""Discord-only model exposure for outbound messaging."""

import pytest

from tools.registry import invalidate_check_fn_cache, registry
from gateway.outbound.send import _discord_send_message_tool
from tools.toolsets import resolve_toolset


def _tool_names(toolset):
    return {d["function"]["name"] for d in registry.get_definitions(set(resolve_toolset(toolset)), quiet=True)}


@pytest.mark.parametrize("configured, expected", [(False, False), (True, True)])
def test_send_message_is_config_gated_in_discord_toolset(monkeypatch, configured, expected):
    if configured:
        monkeypatch.setenv("DISCORD_BOT_TOKEN", "test-token")
    else:
        monkeypatch.delenv("DISCORD_BOT_TOKEN", raising=False)
    invalidate_check_fn_cache()
    try:
        assert ("send_message" in _tool_names("hermes-discord")) is expected
    finally:
        invalidate_check_fn_cache()


def test_send_message_is_not_exposed_to_other_platforms(monkeypatch):
    monkeypatch.setenv("DISCORD_BOT_TOKEN", "test-token")
    invalidate_check_fn_cache()
    try:
        for platform in ("hermes-telegram", "hermes-slack", "hermes-whatsapp", "hermes-cli"):
            assert "send_message" not in _tool_names(platform)
    finally:
        invalidate_check_fn_cache()


@pytest.mark.parametrize("args", [
    {},
    {"action": "send", "message": "x"},
    {"action": "send", "target": "discord", "message": "x"},
    {"action": "send", "target": "slack:123", "message": "x"},
    {"action": "send", "target": "discord:abc", "message": "x"},
    {"action": "send", "target": "discord:123:abc", "message": "x"},
    {"action": "send", "target": "discord:123:456:789", "message": "x"},
    {"action": "send", "target": 123, "message": "x"},
    {"action": "send", "target": "discord:123", "message": 42},
    {"action": "unknown", "target": "discord:123", "message": "x"},
    {"action": "list"},
    {"action": ["send"], "target": "discord:123", "message": "x"},
])
def test_model_wrapper_fails_closed_without_transport(monkeypatch, args):
    import gateway.outbound.send as send_module

    def unexpected(*a, **kw):
        raise AssertionError("generic transport must not be invoked for invalid wrapper args")

    monkeypatch.setattr(send_module, "send_message_tool", unexpected)
    result = _discord_send_message_tool(args)
    assert result


def test_model_wrapper_accepts_only_explicit_numeric_discord_target(monkeypatch):
    import gateway.outbound.send as send_module

    monkeypatch.setattr(send_module, "send_message_tool", lambda args, **kw: "transport")
    assert _discord_send_message_tool({"action": "send", "target": "discord:123", "message": "x"}) == "transport"
    # v1.0.2 transport is send-only: react/unreact are rejected at the wrapper.
    import json
    for action in ("react", "unreact"):
        r = json.loads(_discord_send_message_tool({"action": action, "target": "discord:123:456", "emoji": "x", "message_id": "7"}))
        assert "Unsupported" in r["error"] or "Invalid" in r["error"]


def test_model_facing_list_rejects_without_exposing_directory(monkeypatch):
    import json
    import gateway.outbound.send as send_module

    def unexpected_list():
        raise AssertionError("model-facing list must not read the all-platform directory")

    monkeypatch.setattr(send_module, "_handle_list", unexpected_list, raising=False)
    result = json.loads(_discord_send_message_tool({"action": "list"}))
    assert "Unsupported" in result["error"]
    assert "targets" not in result


def test_model_facing_exception_rejects_non_discord_destination():
    import json

    result = json.loads(_discord_send_message_tool({"action": "send", "target": "slack:U123", "message": "x"}))
    assert "explicit Discord" in result["error"]


def test_cron_default_and_explicit_opt_out():
    from tools.toolsets import _get_platform_tools
    assert "discord_outbound" in _get_platform_tools({}, "cron")
    assert "discord_outbound" not in _get_platform_tools({"platform_toolsets": {"cron": []}}, "cron")
    assert "discord_outbound" not in _get_platform_tools({}, "cli")
    assert "discord_outbound" not in _get_platform_tools({"agent": {"disabled_toolsets": ["discord_outbound"]}}, "cron")


@pytest.mark.parametrize("disabled", ["discord", "discord_outbound", "send_message", "hermes-cron"])
def test_cron_global_disable_is_respected(disabled):
    from tools.toolsets import _get_platform_tools
    from tools.toolsets import resolve_toolset
    names = _get_platform_tools({"agent": {"disabled_toolsets": [disabled]}}, "cron")
    assert "send_message" not in set().union(*(set(resolve_toolset(n)) for n in names))


def test_scheduler_inherits_cron_messaging():
    from cron.scheduler import _resolve_cron_enabled_toolsets
    from tools.toolsets import resolve_toolset
    names = _resolve_cron_enabled_toolsets({}, {})
    assert "send_message" in set().union(*(set(resolve_toolset(n)) for n in names))
