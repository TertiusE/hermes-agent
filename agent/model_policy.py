"""Optional owner-enforced outbound model restrictions.

The active profile's Hermes home selects a local policy file; named profiles
share the default home's policy. A fresh test home has no policy, preserving
upstream test fixtures and installations that did not opt in.
"""

from __future__ import annotations

import json
from pathlib import Path

from hermes_constants import get_hermes_home


class DisallowedModelError(ValueError):
    """The requested model is forbidden by the owner's outbound policy."""


def _policy_path() -> Path:
    home = get_hermes_home()
    if home.parent.name == "profiles":
        home = home.parent.parent
    return home / "model-policy.json"


def assert_model_allowed(model: object) -> None:
    """Reject exact owner-blocked slugs (including provider-qualified aliases).

    Read at each outbound boundary so policy changes take effect for new requests,
    including CLI, cron, restored-session and delegated-worker routes. A malformed
    policy fails closed rather than silently disabling the restriction.
    """
    path = _policy_path()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return
    if not isinstance(data, dict) or not isinstance(data.get("blocked_models"), list) or not all(
        isinstance(item, str) for item in data["blocked_models"]
    ):
        raise DisallowedModelError("Invalid owner model policy; refusing outbound request")
    slug = str(model or "").strip().lower().rsplit("/", 1)[-1]
    blocked = {item.strip().lower() for item in data["blocked_models"]}
    if slug in blocked:
        raise DisallowedModelError(
            f"Outbound model {slug!r} is disabled by the owner's model policy; "
            "select an approved model instead."
        )
