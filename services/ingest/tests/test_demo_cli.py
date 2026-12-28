import json

from tools.demo.cli import main


def test_cli_in_process_demo_passes_and_writes_json(tmp_path, capsys):
    json_out = tmp_path / "demo.json"
    code = main(["--seed", "3", "--batch-events", "4",
                 "--json-out", str(json_out)])
    assert code == 0
    out = capsys.readouterr().out
    assert "9 passed, 0 failed, 0 skipped" in out
    assert "demo OK" in out
    data = json.loads(json_out.read_text())
    assert data["ok"] is True and data["seed"] == 3
    assert data["synthetic"]["events"] == 5  # 1 single + 4 batch


def test_cli_base_url_without_key_is_usage_error(capsys, monkeypatch):
    monkeypatch.delenv("PULSEMESH_DEMO_API_KEY", raising=False)
    code = main(["--base-url", "http://localhost:9"])
    assert code == 1
    assert "--api-key" in capsys.readouterr().err


def test_cli_noisy_tenant_without_key_is_usage_error(capsys):
    code = main(["--base-url", "http://localhost:9",
                 "--api-key", "pm_live_whatever_000000",
                 "--noisy-tenant", "noisy"])
    assert code == 1
    assert "go together" in capsys.readouterr().err


def test_cli_invalid_batch_size_is_usage_error(capsys):
    code = main(["--batch-events", "0"])
    assert code == 1
    assert "batch_events" in capsys.readouterr().err
