"""A tool an app's agent runs finds no sign-in once its sign-in and tools folders are hidden.

The temporary home has the layout a single sign-on tool and its command-line wrappers
use: a sign-in folder, ``~/.sso``, holding a stand-in cookie, and a tools folder,
``~/.tools/bin``, holding a stand-in sign-in tool that prints the cookie when it can read
it. A copy of the same tool sits outside ``.tools``. A session bound to an app whose
``agentHomeMasks`` hides ``.sso`` and ``.tools`` is resolved through the launch tail's
resolver with ``agent.sandbox`` ``off`` and wrapped with the real backend (``wrap_argv``
picks it). Its child cannot run the tool from ``.tools``, cannot find it on ``PATH``, and
the copy it can run prints no cookie. A session not bound to an app runs unwrapped, and
both tools print the cookie. The child also starts with the ``extra_env`` the allocation
built for its session (``apps.agent_env.session_env``), so the app's ``agentEnv`` reaches
the app's agent and no other.

Linux only: the namespace backend needs unprivileged user and mount namespaces, which
the namespace-sandbox CI job provides. Elsewhere these tests skip with that reason.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from kiro_crew import sandbox
from kiro_crew.apps import agent_env, agent_home_masks, agent_launch
from kiro_crew.apps.manifest import AppManifest
from kiro_crew.platform.interfaces import SpawnIdentity
from kiro_crew.testing.wait import default_timeout

pytestmark = [
    pytest.mark.skipif(not sys.platform.startswith("linux"), reason="namespace sandbox only"),
    pytest.mark.xdist_group("app_home_masks_real_sandbox"),
]

_COOKIE = "sso-cookie-stand-in"
_TOOL = '#!/bin/sh\ncat "$HOME/.sso/cookie" 2>/dev/null || echo no-sign-in\n'

# Runs the tool every way it can be reached and prints what each way printed.
_CHILD = r"""
import json, os, shutil, subprocess, sys
home, copy = os.environ["HOME"], sys.argv[1]
out = {}
def run(name, argv):
    try:
        out[name] = subprocess.run(argv, capture_output=True, text=True).stdout.strip()
    except Exception as exc:
        out[name] = "error:" + type(exc).__name__
run("tools", [os.path.join(home, ".tools", "bin", "signin-tool")])
run("copy", [copy])
out["on_path"] = shutil.which("signin-tool", path=os.path.join(home, ".tools", "bin")) or ""
def listing(rel):
    try:
        return sorted(os.listdir(os.path.join(home, rel)))
    except OSError as exc:
        return "error:" + type(exc).__name__
out["sso"] = listing(".sso")
out["tools_bin"] = listing(".tools/bin")
out["app_var"] = os.environ.get("APP_STAND_IN", "")
print(json.dumps(out), flush=True)
"""


@pytest.fixture
def home(tmp_path, monkeypatch) -> Path:
    if not sandbox.userns_available():
        pytest.skip("this host cannot build the namespace sandbox")
    home = (tmp_path / "home").resolve()
    (home / ".kiro" / "crew").mkdir(parents=True)
    (home / ".sso").mkdir()
    (home / ".sso" / "cookie").write_text(_COOKIE, encoding="utf-8")
    for tool in (home / ".tools" / "bin" / "signin-tool", home / "work" / "signin-tool"):
        tool.parent.mkdir(parents=True, exist_ok=True)
        tool.write_text(_TOOL, encoding="utf-8")
        tool.chmod(0o755)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("KIROCREW_HOME", str(home / ".kiro" / "crew"))
    monkeypatch.setenv("KIROCREW_ASSUME_GATEWAY_RUNNING", "0")
    monkeypatch.delenv("SSH_AUTH_SOCK", raising=False)
    monkeypatch.setattr("kiro_crew.acp.agent_env.agent_env_overlay", dict)
    sandbox.reset_backend()
    yield home
    sandbox.reset_backend()


@pytest.fixture
def app_session(monkeypatch):
    manifest = AppManifest.from_dict(
        {
            "name": "demo",
            "version": "1.0.0",
            "agentHomeMasks": {"hide": [".sso", ".tools"]},
            "agentEnv": {"APP_STAND_IN": "app-value"},
        }
    )
    monkeypatch.setattr(agent_home_masks, "_registration_manifest", lambda app: manifest)
    agent_launch.bind_session_app_agent("app-sess", "demo", "builder")
    yield "app-sess"
    agent_launch.unbind_session_app_agent("app-sess")


def _run(home: Path, session: str) -> tuple[str, dict]:
    from kiro_crew.acp.launch_app_masks import resolve_app_home_masks

    masks = resolve_app_home_masks(SpawnIdentity(session_key=session), "off")
    argv, cleanup = sandbox.wrap_argv(
        [sys.executable, "-c", _CHILD, str(home / "work" / "signin-tool")],
        masks.mode,
        extra_hidden_dirs=masks.hidden_dirs,
        extra_hidden_files=masks.hidden_files,
    )
    env = {k: v for k, v in os.environ.items() if k != "KIROCREW_SANDBOX_ACTIVE"}
    env.update(agent_env.session_env(session, None) or {})
    try:
        proc = subprocess.run(
            argv,
            cwd=home,
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=default_timeout(),
            check=False,
        )
    finally:
        if cleanup:
            Path(cleanup).unlink(missing_ok=True)
    assert proc.returncode == 0, proc.stderr
    return masks.mode, json.loads(proc.stdout.strip().splitlines()[-1])


def test_a_tool_an_app_agent_runs_finds_no_sign_in(home, app_session) -> None:
    mode, seen = _run(home, app_session)
    assert mode == "standard"
    assert not any(_COOKIE in json.dumps(value) for value in seen.values()), seen
    assert seen["tools"].startswith("error:") or seen["tools"] == "", seen
    assert seen["on_path"] == ""
    assert seen["copy"] == "no-sign-in"
    assert seen["sso"] in ([], "error:FileNotFoundError", "error:PermissionError")
    assert seen["tools_bin"] in ([], "error:FileNotFoundError", "error:PermissionError")
    assert seen["app_var"] == "app-value"
    # The stand-ins are untouched on the host.
    assert (home / ".sso" / "cookie").read_text(encoding="utf-8") == _COOKIE


def test_a_session_not_bound_to_an_app_is_unchanged(home, app_session) -> None:
    mode, seen = _run(home, "other-sess")
    assert mode == "off"
    assert seen["tools"] == _COOKIE
    assert seen["copy"] == _COOKIE
    assert seen["on_path"] == str(home / ".tools" / "bin" / "signin-tool")
    assert seen["sso"] == ["cookie"]
    assert seen["app_var"] == ""
