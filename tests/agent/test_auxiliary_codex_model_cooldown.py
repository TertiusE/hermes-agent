"""Model-scoped cooldowns must not block unrelated Codex auxiliary requests."""
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

import agent.auxiliary_client as aux
from agent.credential_pool import CredentialPool, PooledCredential


def fake_client(monkeypatch):
    monkeypatch.setattr(aux, '_create_openai_client', MagicMock())
    monkeypatch.setattr(aux, '_codex_cloudflare_headers', lambda *args, **kwargs: {})


def test_codex_aux_model_is_passed_to_credential_pool(monkeypatch):
    fake_client(monkeypatch)
    pool = MagicMock()
    pool.select.side_effect = lambda model=None: (
        SimpleNamespace(runtime_api_key='test-token', runtime_base_url='https://chatgpt.com/backend-api/codex')
        if model == 'gpt-6.1-terra' else None
    )
    monkeypatch.setattr(aux, '_load_pool_with_credentials', lambda *args: pool)
    monkeypatch.setattr(aux, '_read_codex_singleton_token', lambda: None)
    client, model = aux._build_codex_client('gpt-6.1-terra')
    assert client is not None
    assert model == 'gpt-6.1-terra'
    pool.select.assert_called_once_with(model='gpt-6.1-terra')


def test_model_scoped_pool_denial_is_not_bypassed_by_singleton(monkeypatch):
    fake_client(monkeypatch)
    pool = MagicMock()
    pool.select.return_value = None
    monkeypatch.setattr(aux, '_load_pool_with_credentials', lambda *args: pool)
    singleton = MagicMock(return_value='singleton-token')
    monkeypatch.setattr(aux, '_read_codex_singleton_token', singleton)
    client, model = aux._build_codex_client('gpt-6.1-terra')
    assert (client, model) == (None, None)
    singleton.assert_not_called()


def test_real_pool_ignores_unrelated_model_cooldown_but_enforces_matching_one(monkeypatch):
    fake_client(monkeypatch)
    entry = PooledCredential(provider='openai-codex', id='fake', label='fake', auth_type='oauth',
                             priority=0, source='device_code', access_token='fake-token',
                             model_cooldowns={'blocked-model': time.time() + 3600})
    pool = CredentialPool('openai-codex', [entry])
    monkeypatch.setattr(pool, '_resync_stale_entry', lambda e: e)
    monkeypatch.setattr(pool, '_entry_needs_refresh', lambda e: False)
    monkeypatch.setattr(pool, '_persist', lambda **kwargs: None)
    monkeypatch.setattr(aux, '_load_pool_with_credentials', lambda *args: pool)
    monkeypatch.setattr(aux, '_read_codex_singleton_token', lambda: 'must-not-bypass')
    assert aux._build_codex_client('gpt-6.1-terra')[0] is not None
    assert aux._build_codex_client('blocked-model') == (None, None)
