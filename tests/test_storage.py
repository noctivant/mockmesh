"""The JSON workspace store: safe across processes, readable by humans."""
import json
import os
import subprocess
import sys
import textwrap
from pathlib import Path

from mockmesh.storage.manager import StorageManager

ROOT = str(Path(__file__).resolve().parents[1])

WRITER = textwrap.dedent("""
    import sys
    from mockmesh.storage.manager import StorageManager

    workspace, worker = sys.argv[1], sys.argv[2]
    sm = StorageManager(workspace)
    sm.initialize()
    for i in range(50):
        sm.nosql.put("shared", f"{worker}-{i}", {"worker": worker, "i": i})
    sm.dynamo_put("orders", {"id": {"S": f"{worker}"}, "n": {"N": "1"}})
""")


def test_parallel_processes_never_lose_writes(tmp_path):
    env = {**os.environ, "PYTHONPATH": ROOT + os.pathsep + os.environ.get("PYTHONPATH", "")}
    workers = [subprocess.Popen([sys.executable, "-c", WRITER, str(tmp_path), str(n)], env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE) for n in range(4)]
    for proc in workers:
        _, err = proc.communicate(timeout=120)
        assert proc.returncode == 0, err.decode()

    sm = StorageManager(str(tmp_path))
    sm.initialize()
    assert len(sm.nosql.list("shared")) == 200
    assert len(sm.dynamo_scan("orders")) == 4


def test_reads_see_writes_from_another_store(tmp_path):
    first, second = StorageManager(str(tmp_path)), StorageManager(str(tmp_path))
    first.initialize()
    second.initialize()

    first.nosql.put("users", "u1", {"name": "ada"})
    assert second.nosql.get("users", "u1") == {"name": "ada"}      # cached copy is refreshed
    second.nosql.put("users", "u1", {"name": "grace"})
    assert first.nosql.get("users", "u1") == {"name": "grace"}
    assert second.nosql.delete("users", "u1")
    assert first.nosql.get("users", "u1") is None


def test_returned_values_are_copies(tmp_path):
    sm = StorageManager(str(tmp_path))
    sm.initialize()
    sm.nosql.put("c", "k", {"tags": ["a"]})
    sm.nosql.get("c", "k")["tags"].append("mutated")
    sm.nosql.list("c")[0]["value"]["tags"].append("mutated")
    assert sm.nosql.get("c", "k") == {"tags": ["a"]}


def test_collections_stay_human_readable_json(tmp_path):
    sm = StorageManager(str(tmp_path))
    sm.initialize()
    sm.nosql.put("orders", "o-1", {"total": 5})
    (path,) = [p for p in Path(tmp_path).rglob("orders.json")]
    assert json.loads(path.read_text()) == {"o-1": {"total": 5}}
    assert not list(Path(tmp_path).rglob("*.tmp"))  # atomic replace leaves no temp files
