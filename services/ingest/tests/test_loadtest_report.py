import json

from tools.loadtest.report import check_budgets, to_json, to_markdown
from tools.loadtest.runner import RunResult, Sample
from tools.loadtest.scenario import Scenario


def _result(latencies=(1.0, 2.0, 3.0, 100.0), errors=0):
    samples = [
        Sample(latency_ms=v, status=202, events_accepted=1)
        for v in latencies
    ]
    samples += [
        Sample(latency_ms=5.0, status=503, events_accepted=0,
               error="HTTP 503")
        for _ in range(errors)
    ]
    return RunResult(
        scenario=Scenario(name="unit", requests=len(samples),
                          warmup_requests=0),
        target="in-process (ASGI, no socket)",
        log_mode="memory (not durable)",
        started_at="2026-12-25T00:00:00+00:00",
        duration_seconds=2.0,
        warmup_sent=0,
        samples=samples,
    )


def test_markdown_and_json_agree():
    result = _result()
    md = to_markdown(result)
    data = json.loads(to_json(result))
    assert "unit" in md and "memory (not durable)" in md
    assert data["requests"] == 4
    assert f"{data['requests_per_second']:,.1f} req/s" in md


def test_budgets_pass_and_fail():
    result = _result(errors=1)  # 1/5 = 20% errors, p99 near 100 ms
    assert check_budgets(result, max_error_rate=0.5,
                         max_p99_ms=1000) == []
    violations = check_budgets(result, max_error_rate=0.01,
                               max_p99_ms=10)
    assert len(violations) == 2
