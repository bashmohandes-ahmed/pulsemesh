import json

from tools.demo.report import DemoReport, StepResult, render_json, render_text


def report(steps):
    return DemoReport(
        seed=7,
        tenant_id="demo-fleet",
        target="test",
        synthetic={"events": 13, "devices": 6,
                   "kinds": {"heartbeat": 2, "metric": 11}},
        steps=steps,
    )


def test_counts_and_ok():
    r = report([
        StepResult("a", "pass", "fine"),
        StepResult("b", "skip", "not configured"),
    ])
    assert (r.passed, r.failed, r.skipped) == (1, 0, 1)
    assert r.ok


def test_any_failure_or_empty_report_is_not_ok():
    assert not report([StepResult("a", "fail", "nope")]).ok
    assert not report([]).ok  # proved nothing


def test_render_text_shows_steps_and_verdict():
    text = render_text(report([
        StepResult("health", "pass", "200"),
        StepResult("rate limiting", "skip", "no noisy tenant"),
    ]))
    assert "[PASS] health — 200" in text
    assert "[SKIP] rate limiting" in text
    assert "1 passed, 0 failed, 1 skipped" in text
    assert "demo OK" in text
    assert "13 events from 6 devices" in text


def test_render_text_failure_verdict():
    text = render_text(report([StepResult("health", "fail", "500")]))
    assert "[FAIL] health — 500" in text
    assert "demo FAILED" in text


def test_render_json_round_trips():
    r = report([StepResult("health", "pass", "200")])
    data = json.loads(render_json(r))
    assert data["ok"] is True
    assert data["seed"] == 7
    assert data["steps"] == [
        {"name": "health", "status": "pass", "detail": "200"}
    ]
