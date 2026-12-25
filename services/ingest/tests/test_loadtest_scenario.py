import json

import pytest

from tools.loadtest.scenario import Scenario


def test_defaults_and_offered_events():
    s = Scenario(name="x", requests=10, batch_size=5)
    assert s.events_offered == 50


@pytest.mark.parametrize("over", [
    {"requests": 0}, {"concurrency": 0}, {"batch_size": 501},
    {"warmup_requests": -1}, {"devices": 0},
    {"timeout_seconds": 0}, {"name": " "}, {"tenant_id": ""},
])
def test_invalid_scenarios_fail_loudly(over):
    with pytest.raises(ValueError):
        Scenario(name="x", **over) if "name" not in over else Scenario(**over)


def test_unknown_json_key_is_an_error_not_ignored(tmp_path):
    path = tmp_path / "s.json"
    path.write_text(json.dumps({"name": "x", "concurency": 4}))
    with pytest.raises(ValueError, match="unknown scenario keys"):
        Scenario.from_json_file(path)


def test_payloads_single_and_batch():
    single = Scenario(name="s", batch_size=1)
    path, body = single.payload("run1", 3)
    assert path == "/v1/events"
    assert body["idempotency_key"] == "loadtest-run1-3"

    batch = Scenario(name="b", batch_size=3)
    path, body = batch.payload("run1", 2)
    assert path == "/v1/events/batch"
    keys = [e["idempotency_key"] for e in body["events"]]
    # Sequence continues across requests: no key repeats in a run,
    # so the service never dedupes load-test traffic.
    assert keys == ["loadtest-run1-6", "loadtest-run1-7",
                    "loadtest-run1-8"]
