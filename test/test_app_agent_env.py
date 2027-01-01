"""An app's own agents start with the variables its ``agentEnv`` names.

An app lists ``NAME: value`` strings in ``app.json``. A session bound to one of the
app's own agents (``apps.agent_launch.bind_session_app_agent``) starts with them in its
``extra_env`` (``apps.agent_env.session_env``), under the caller's values and every name
the operator's ``agent.env`` sets, so it skips the warm pool and every driver's
read-back of the child's environment sees them. Names follow ``agent.env``'s rules. A
session not bound to an app is unchanged. The real-kernel proof that a hidden sign-in
folder and tools folder leave an agent's tool with no sign-in, and that the variables
reach only the app's agent, is ``test_app_agent_env_real_sandbox.py``.
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock

import pytest
from test_aws_project_profiles import _cfg, _recording_factory

from kiro_crew.apps import agent_env, agent_home_masks, agent_launch
from kiro_crew.apps.manifest import AppManifest

_DECL = {"AWS_PROFILE": "app-reader", "AWS_REGION": "us-west-2"}


def _manifest(decl: object) -> dict:
    return {"name": "demo", "version": "1.0.0", "agentEnv": decl}


@pytest.fixture
def operator_env(monkeypatch) -> dict[str, str]:
    """The operator's ``agent.env``, empty unless a test fills it."""
    configured: dict[str, str] = {}
    monkeypatch.setattr("kiro_crew.acp.agent_env.agent_env_overlay", lambda: dict(configured))
    return configured


@pytest.fixture
def bound(monkeypatch, operator_env):
    """Bind session ``app-sess`` to app ``demo``'s agent, serving ``served["manifest"]``."""
    served: dict[str, object] = {"manifest": AppManifest.from_dict(_manifest(_DECL))}
    monkeypatch.setattr(agent_home_masks, "_registration_manifest", lambda app: served["manifest"])
    agent_launch.bind_session_app_agent("app-sess", "demo", "builder")
    yield served
    agent_launch.unbind_session_app_agent("app-sess")


class TestTheManifestField:
    def test_it_round_trips_validates_and_is_signed(self):
        manifest = AppManifest.from_dict(_manifest(_DECL))
        assert not [error for error in manifest.validate() if "agentEnv" in error]
        assert manifest.agentEnv == _DECL
        assert manifest.to_dict()["agentEnv"] == _DECL
        assert "agentEnv" not in manifest.extra
        assert json.loads(manifest.signing_payload())["agentEnv"] == _DECL
        changed = AppManifest.from_dict(_manifest({**_DECL, "AWS_REGION": "eu-west-1"}))
        assert changed.signing_payload() != manifest.signing_payload()
        plain = AppManifest.from_dict({"name": "demo", "version": "1.0.0"})
        assert b"agentEnv" not in plain.signing_payload()

    @pytest.mark.parametrize(
        "name",
        [
            "PATH",
            "LD_PRELOAD",
            "HOME",
            "AWS_CONFIG_FILE",
            "AWS_ACCESS_KEY_ID",
            "GITLAB_TOKEN",
            "KIROCREW_HOME",
            "SSH_AUTH_SOCK",
            "PYTHONPATH",
            "1BAD",
            "A-B",
        ],
    )
    def test_a_name_agent_env_refuses_refuses_the_manifest(self, name):
        manifest = AppManifest.from_dict(_manifest({name: "x", "AWS_REGION": "us-west-2"}))
        assert manifest.agentEnv == {"AWS_REGION": "us-west-2"}
        assert any(error.startswith(f"agentEnv {name!r}:") for error in manifest.validate())

    @pytest.mark.parametrize(
        "decl, message",
        [
            (["AWS_REGION"], "agentEnv must be an object of NAME: value strings"),
            ({f"N{i}": "x" for i in range(33)}, "agentEnv must name at most 32 variables"),
        ],
    )
    def test_a_malformed_declaration_refuses_the_manifest(self, decl, message):
        manifest = AppManifest.from_dict(_manifest(decl))
        assert message in manifest.validate()
        assert manifest.agentEnv == {}

    def test_a_value_that_is_not_a_string_refuses_the_manifest(self):
        manifest = AppManifest.from_dict(_manifest({"AWS_REGION": 1, "AWS_PROFILE": "p"}))
        assert manifest.agentEnv == {"AWS_PROFILE": "p"}
        assert any(error.startswith("agentEnv 'AWS_REGION':") for error in manifest.validate())


class TestTheSessionEnv:
    def test_a_bound_session_gets_the_apps_variables(self, bound):
        assert agent_env.session_env("app-sess", None) == _DECL

    def test_the_callers_value_wins_and_its_map_is_not_changed(self, bound):
        caller = {"AWS_REGION": "eu-west-1", "FOO": "bar"}
        env = agent_env.session_env("app-sess", caller)
        assert env == {"AWS_PROFILE": "app-reader", "AWS_REGION": "eu-west-1", "FOO": "bar"}
        assert caller == {"AWS_REGION": "eu-west-1", "FOO": "bar"}

    def test_a_name_the_operators_agent_env_sets_keeps_the_operators_value(
        self, bound, operator_env
    ):
        operator_env["AWS_PROFILE"] = "operator-chosen"
        # Left out here, so the launch tail's ``agent.env`` value is the one that applies.
        assert agent_env.session_env("app-sess", None) == {"AWS_REGION": "us-west-2"}
        operator_env["AWS_REGION"] = "ap-south-1"
        assert agent_env.session_env("app-sess", None) is None

    def test_a_session_not_bound_to_an_app_is_unchanged(self, bound):
        caller = {"FOO": "bar"}
        assert agent_env.session_env("other-sess", caller) is caller
        assert agent_env.session_env("", None) is None

    @pytest.mark.parametrize("manifest", [None, AppManifest.from_dict(_manifest(None))])
    def test_an_app_without_the_key_or_an_unreadable_manifest_adds_nothing(self, bound, manifest):
        bound["manifest"] = manifest
        caller = {"FOO": "bar"}
        assert agent_env.session_env("app-sess", caller) is caller


class TestTheAllocation:
    @pytest.mark.asyncio
    async def test_a_bound_session_starts_with_the_variables_and_skips_the_warm_pool(
        self, bound, tmp_path
    ):
        """A pooled process was spawned without the app's variables."""
        from kiro_crew.session import SessionManager

        calls: list[dict] = []
        mgr = SessionManager(_cfg({}, pool_size=2), provider_factory=_recording_factory(calls))
        mgr._pool_cwd = str(tmp_path)
        mgr._drain_and_claim = AsyncMock(side_effect=AssertionError("pool must be bypassed"))
        mgr._schedule_replenish = MagicMock()
        decisions: list[str] = []
        mgr._record_pool_decision = lambda decision, _key: decisions.append(decision)
        try:
            await mgr.get_or_create("app-sess", cwd=str(tmp_path), extra_env={"FOO": "bar"})
        finally:
            await mgr.close_all()
        mgr._drain_and_claim.assert_not_awaited()
        assert decisions == ["bypass_env"]
        assert calls[0]["extra_env"] == {**_DECL, "FOO": "bar"}

    @pytest.mark.asyncio
    async def test_a_session_not_bound_to_an_app_starts_with_the_callers_map(self, bound):
        from kiro_crew.session import SessionManager

        calls: list[dict] = []
        caller = {"FOO": "bar"}
        mgr = SessionManager(_cfg({}), provider_factory=_recording_factory(calls))
        try:
            await mgr.get_or_create("chat-6332", extra_env=caller)
        finally:
            await mgr.close_all()
        assert calls[0]["extra_env"] is caller
