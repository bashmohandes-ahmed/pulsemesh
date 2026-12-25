import json

from tools.loadtest.cli import main


def test_cli_memory_run_writes_json_and_markdown(tmp_path, capsys):
    json_out = tmp_path / "r.json"
    md_out = tmp_path / "r.md"
    code = main([
        "--name", "cli-smoke", "--requests", "20",
        "--concurrency", "4", "--warmup-requests", "2",
        "--log-mode", "memory",
        "--json-out", str(json_out), "--md-out", str(md_out),
    ])
    assert code == 0
    data = json.loads(json_out.read_text())
    assert data["requests"] == 20
    assert data["events_accepted"] == 20
    assert data["log_mode"] == "memory (not durable)"
    assert "cli-smoke" in md_out.read_text()
    assert "cli-smoke" in capsys.readouterr().out


def test_cli_budget_failure_exits_2(tmp_path):
    code = main([
        "--requests", "5", "--warmup-requests", "0",
        "--log-mode", "memory", "--max-p99-ms", "0.0001",
    ])
    assert code == 2


def test_cli_bad_scenario_exits_1(tmp_path):
    bad = tmp_path / "bad.json"
    bad.write_text('{"name": "x", "requests": 0}')
    assert main(["--scenario", str(bad)]) == 1
