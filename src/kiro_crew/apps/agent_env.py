"""``agentEnv`` in ``app.json``: environment variables for the app's own agents.

An app names the variables its own agents start with::

    "agentEnv": {"AWS_PROFILE": "app-reader", "AWS_REGION": "us-west-2"}

At most 32 names, each one ``agent.env`` accepts (``config.sections_agent_env``): the
name grammar, and none of the names Kiro Crew, the sandbox or a runtime owns, no
credential-shaped name and no name the agent environment scrub removes. A manifest that
names another refuses to install.

The values join the ``extra_env`` of a session bound to one of the app's own agents
(``agent_launch.bound_app``) when it starts (:func:`session_env`). That map is part of
the session's process key, every driver's read-back of the child's environment lays it
over ``agent.env``, and the launch tail's scrub still runs after it. A name the caller or
the operator's ``agent.env`` also sets keeps their value. A session that is not an app's
own agent is not touched.
"""

from __future__ import annotations

import os

MANIFEST_KEY = "agentEnv"
MAX_ENTRIES = 32


def declaration_errors(value: object) -> list[str]:
    """Validation errors for a manifest's ``agentEnv`` value (``None`` is fine)."""
    if value is None:
        return []
    if not isinstance(value, dict):
        return [f"{MANIFEST_KEY} must be an object of NAME: value strings"]
    if len(value) > MAX_ENTRIES:
        return [f"{MANIFEST_KEY} must name at most {MAX_ENTRIES} variables"]
    from kiro_crew.config.sections_agent_env import agent_env_write_refusals

    return [f"{MANIFEST_KEY} {refusal}" for refusal in agent_env_write_refusals(value)]


def valid_declaration(value: object) -> dict[str, str]:
    """The entries of *value* ``agent.env`` would apply, ``{}`` for none or a malformed one."""
    if not isinstance(value, dict) or len(value) > MAX_ENTRIES:
        return {}
    from kiro_crew.config.sections_agent_env import agent_env_write_refusals

    return {k: v for k, v in value.items() if not agent_env_write_refusals({k: v})}


def session_env(session_key: str, extra_env: dict[str, str] | None) -> dict[str, str] | None:
    """*extra_env* for a session about to start, over its app's ``agentEnv``.

    Only for a session bound to an app's own agent whose registered manifest declares the
    key; any other gets *extra_env* back as it is. Blocking (reads the manifest and config).
    """
    from kiro_crew.apps import agent_home_masks
    from kiro_crew.apps.agent_launch import bound_app

    app = bound_app(session_key)
    if not app:
        return extra_env
    manifest = agent_home_masks._registration_manifest(app)
    declared = valid_declaration(getattr(manifest, "agentEnv", None))
    if not declared:
        return extra_env
    from kiro_crew.acp.agent_env import agent_env_overlay

    if os.name == "nt":
        # Fold to the spelling ``agent.env`` uses there: Windows names ignore case.
        declared = {name.upper(): value for name, value in declared.items()}
    operator = agent_env_overlay()
    env = {name: value for name, value in declared.items() if name not in operator}
    env.update(extra_env or {})
    return env or extra_env
