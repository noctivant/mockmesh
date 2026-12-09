"""Shared test setup.

When MockMesh is installed (``pip install -e .``) the ``mockmesh`` fixture is
registered through the ``pytest11`` entry point; from a plain checkout we load
the plugin module ourselves.
"""
from importlib.metadata import entry_points

import pytest


def _installed_as_plugin() -> bool:
    eps = entry_points()
    group = eps.select(group="pytest11") if hasattr(eps, "select") else eps.get("pytest11", [])
    return any(ep.value == "mockmesh.pytest_plugin" for ep in group)


if not _installed_as_plugin():
    pytest_plugins = ["mockmesh.pytest_plugin"]


@pytest.fixture(autouse=True)
def _isolated_env(monkeypatch, tmp_path):
    """Keep tests away from real credentials and the developer's ./.mockmesh folder."""
    monkeypatch.chdir(tmp_path)
    for var in ("AWS_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    yield
    import mockmesh

    mockmesh.shutdown()
