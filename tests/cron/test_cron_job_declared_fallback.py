"""A cron job may declare its own ``fallback_providers`` chain (pinned or not).

Rule (``cron.scheduler._job_fallback_chain`` -> ``scoped_fallback_chain``):

- pinned job, no declared chain  -> no fallback (unchanged: predictability beats liveness);
- pinned job, declared chain      -> exactly that chain, never the global one;
- unpinned job, no declared chain -> inherits the global chain (unchanged);
- ``[]`` disables fallback for any job; an unusable declared list falls back to the default.

Plus the credential-resolution walk (``_resolve_job_runtime``) honours the declared chain.
"""

from unittest.mock import patch

import pytest

from cron.scheduler import (
    _CronJobConfig, _fallback_chain_phrase, _job_fallback_chain, _resolve_job_runtime)
from hermes_cli.auth import AuthError

GLOBAL = [{"provider": "openai-codex", "model": "gpt-6-sol"}]
ACCT2 = {"provider": "claude-subscription-directsdk-account2", "model": "opus"}
PIN = {"provider": "claude-subscription-directsdk-experimental", "model": "opus"}


def _cfg():
    return {"fallback_providers": [dict(e) for e in GLOBAL]}


def _job(**kw):
    return {"id": "j", "name": "j", "prompt": "hi", "model": None, "provider": None,
            "base_url": None, **kw}


def test_pinned_job_with_declared_chain_uses_it_and_not_the_global_chain():
    chain = _job_fallback_chain(_job(**PIN, fallback_providers=[dict(ACCT2)]), _cfg())
    assert chain == [ACCT2]


def test_pinned_job_without_declared_chain_still_has_no_fallback():
    assert _job_fallback_chain(_job(**PIN), _cfg()) is None
    assert _job_fallback_chain(_job(**PIN, fallback_providers=None), _cfg()) is None


def test_unpinned_job_without_declared_chain_inherits_global_chain():
    assert _job_fallback_chain(_job(), _cfg()) == GLOBAL


def test_unpinned_job_with_declared_chain_uses_its_own():
    assert _job_fallback_chain(_job(fallback_providers=[dict(ACCT2)]), _cfg()) == [ACCT2]


def test_empty_declared_chain_disables_fallback_even_when_unpinned():
    assert _job_fallback_chain(_job(fallback_providers=[]), _cfg()) is None


def test_unusable_declared_chain_falls_back_to_the_default_for_its_pin_state():
    junk = [{"provider": "", "model": "x"}, "nope"]
    assert _job_fallback_chain(_job(**PIN, fallback_providers=junk), _cfg()) is None
    assert _job_fallback_chain(_job(fallback_providers=junk), _cfg()) == GLOBAL


def test_declared_chain_keeps_entry_order_and_extra_keys():
    declared = [dict(ACCT2), {"provider": "openai-codex", "model": "gpt-6-luna", "reasoning_echo": True}]
    chain = _job_fallback_chain(_job(**PIN, fallback_providers=declared), _cfg())
    assert [e["provider"] for e in chain] == [ACCT2["provider"], "openai-codex"]
    assert chain[1]["reasoning_echo"] is True


def test_chain_phrase_for_pinned_job_with_declared_chain_is_not_the_unpin_hint():
    assert "unpin" in _fallback_chain_phrase(_job(id="x", **PIN))
    phrase = _fallback_chain_phrase(_job(id="x", **PIN, fallback_providers=[dict(ACCT2)]))
    assert "unpin" not in phrase and "backup provider" in phrase


def test_resolve_walks_the_declared_chain_for_a_pinned_job():
    jc = _CronJobConfig(cfg=_cfg(), model="opus", model_cfg={}, cron_default_provider="")
    requested = []

    def resolve(**kwargs):
        requested.append(kwargs.get("requested"))
        if kwargs.get("requested") == ACCT2["provider"]:
            return {"provider": ACCT2["provider"], "api_key": "k", "base_url": "process://x",
                    "api_mode": "chat_completions"}
        raise AuthError("No credentials stored")

    with patch("hermes_cli.runtime_provider.resolve_runtime_provider", side_effect=resolve):
        runtime, model = _resolve_job_runtime(
            _job(**PIN, fallback_providers=[dict(ACCT2)]), "j", jc)
    assert (runtime["provider"], model) == (ACCT2["provider"], "opus")
    assert "openai-codex" not in requested  # the global chain was never consulted


def test_resolve_pinned_without_declared_chain_does_not_walk_global_chain():
    jc = _CronJobConfig(cfg=_cfg(), model="opus", model_cfg={}, cron_default_provider="")
    requested = []

    def resolve(**kwargs):
        requested.append(kwargs.get("requested"))
        raise AuthError("No credentials stored")

    with patch("hermes_cli.runtime_provider.resolve_runtime_provider", side_effect=resolve):
        with pytest.raises(RuntimeError):
            _resolve_job_runtime(_job(**PIN), "j", jc)
    assert requested == [PIN["provider"]]
