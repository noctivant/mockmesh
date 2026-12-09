"""pytest integration (registered automatically through the ``pytest11`` entry point).

Use the ``mockmesh`` fixture to run a test against a fresh, isolated engine
whose state lives in a temporary directory::

    def test_upload(mockmesh):
        s3 = boto3.client("s3")
        s3.put_object(Bucket="b", Key="k", Body=b"data")
        assert mockmesh.storage.s3_get("b", "k")["Body"] == b"data"

Configure it per test (or per module with ``pytestmark``)::

    @pytest.mark.mockmesh(providers=["aws"], config_path="tests/mocks.json", fallback_mode="error")
    def test_strict(mockmesh): ...

If MockMesh was already started (e.g. ``mockmesh.initialize()`` in
``conftest.py``), the fixture yields that engine and only resets its state
after the test.
"""
from __future__ import annotations

from typing import Any, Iterator

import pytest


def pytest_configure(config: Any) -> None:
    config.addinivalue_line(
        "markers",
        "mockmesh(**kwargs): keyword arguments for the mockmesh fixture "
        "(providers, config_path, responses_path, fallback_mode, persist, ...)",
    )


@pytest.fixture
def mockmesh(request: Any) -> Iterator[Any]:
    import mockmesh as mm

    existing = mm.get_engine()
    if existing is not None:
        yield existing
        existing.reset()
        return

    kwargs: dict = {"persist": False}
    for marker in reversed(list(request.node.iter_markers("mockmesh"))):
        kwargs.update(marker.kwargs)
    engine = mm.initialize(**kwargs)
    try:
        yield engine
    finally:
        mm.shutdown()
