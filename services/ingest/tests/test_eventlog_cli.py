"""Operator CLI: inspect / verify / replay / compact."""
import io
import json
import os

from app.eventlog import EventLog
from app.eventlog.cli import main
from test_eventlog_log import event


def seed(path, count=5):
    with EventLog(path) as log:
        for i in range(count):
            tenant = "acme" if i % 2 == 0 else "globex"
            log.append(event(tenant, key=f"k{i}", name=f"n{i}"))


def run(*argv):
    out = io.StringIO()
    code = main(list(argv), out=out)
    return code, out.getvalue()


def test_inspect_reports_shape(tmp_path):
    path = tmp_path / "events.log"
    seed(path)
    code, output = run("inspect", "--path", str(path))
    assert code == 0
    info = json.loads(output)
    assert info["records"] == 5
    assert info["first_offset"] == 0
    assert info["next_offset"] == 5
    assert info["torn_bytes"] == 0
    assert info["problem"] is None
    assert info["size_bytes"] == os.path.getsize(path)


def test_verify_ok_and_problem_exit_codes(tmp_path):
    path = tmp_path / "events.log"
    seed(path, 3)
    code, output = run("verify", "--path", str(path))
    assert code == 0 and output.startswith("ok:")

    with open(path, "ab") as fh:
        fh.write(b"torn-tail")
    size_with_tail = os.path.getsize(path)
    code, output = run("verify", "--path", str(path))
    assert code == 1
    assert "PROBLEM" in output
    # Verify is read-only: the tail is still there afterwards.
    assert os.path.getsize(path) == size_with_tail


def test_replay_ndjson_with_filters(tmp_path):
    path = tmp_path / "events.log"
    seed(path, 6)
    code, output = run(
        "replay", "--path", str(path),
        "--from-offset", "2", "--limit", "2",
    )
    assert code == 0
    rows = [json.loads(line) for line in output.splitlines()]
    assert [r["offset"] for r in rows] == [2, 3]
    assert rows[0]["event"]["name"] == "n2"

    code, output = run(
        "replay", "--path", str(path), "--tenant", "globex"
    )
    rows = [json.loads(line) for line in output.splitlines()]
    assert [r["offset"] for r in rows] == [1, 3, 5]
    assert all(r["tenant_id"] == "globex" for r in rows)


def test_compact_dry_run_then_real(tmp_path):
    path = tmp_path / "events.log"
    seed(path, 10)
    size_before = os.path.getsize(path)

    code, output = run(
        "compact", "--path", str(path),
        "--max-records", "3", "--dry-run",
    )
    assert code == 0
    assert "would drop 7" in output
    assert os.path.getsize(path) == size_before  # untouched

    code, output = run(
        "compact", "--path", str(path), "--max-records", "3"
    )
    assert code == 0
    result = json.loads(output)
    assert result["dropped_records"] == 7
    assert result["kept_records"] == 3
    assert result["next_offset"] == 10  # offsets never reused
    assert result["size_after"] < result["size_before"]

    code, output = run("inspect", "--path", str(path))
    info = json.loads(output)
    assert info["records"] == 3
    assert info["first_offset"] == 7


def test_compact_nothing_to_drop(tmp_path):
    path = tmp_path / "events.log"
    seed(path, 2)
    code, output = run(
        "compact", "--path", str(path), "--max-records", "100"
    )
    assert code == 0
    assert "nothing to drop" in output


def test_missing_file_is_usage_error(tmp_path):
    code, _ = run("inspect", "--path", str(tmp_path / "nope.log"))
    assert code == 2
