import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from tools.demo.runner import (
    DEMO_API_KEY,
    DemoConfig,
    build_demo_settings,
    run_demo,
)


def demo_client():
    app = create_app(build_demo_settings())
    return app, TestClient(app)


def test_full_demo_passes_against_real_app():
    app, client = demo_client()
    try:
        report = run_demo(client, DemoConfig(), target="test")
    finally:
        app.state.event_log.close()
    assert report.ok, [(s.name, s.detail) for s in report.steps
                       if s.status == "fail"]
    assert report.passed == 9
    assert report.failed == 0 and report.skipped == 0
    assert report.synthetic["events"] == 13


def test_demo_is_repeatable_on_fresh_apps():
    # Same seed, two fresh apps: same verdicts and same stored
    # totals (request ids differ; nothing asserted depends on them).
    outcomes = []
    for _ in range(2):
        app, client = demo_client()
        try:
            report = run_demo(client, DemoConfig(seed=42, batch_events=5),
                              target="test")
            health = client.get("/healthz").json()
        finally:
            app.state.event_log.close()
        outcomes.append((
            [(s.name, s.status) for s in report.steps],
            health["event_log"]["records"],
        ))
    assert outcomes[0] == outcomes[1]
    assert outcomes[0][1] == 1 + 5 + 3  # single + batch + noisy burst


def test_demo_without_noisy_tenant_skips_rate_limit_step():
    app, client = demo_client()
    try:
        config = DemoConfig(noisy_tenant_id=None, noisy_api_key=None)
        report = run_demo(client, config, target="test")
    finally:
        app.state.event_log.close()
    assert report.ok
    assert report.skipped == 1
    skipped = [s for s in report.steps if s.status == "skip"]
    assert skipped[0].name == "rate limiting"


def test_demo_fails_honestly_against_dev_mode_app():
    # Developer mode (auth off) must not produce a green demo: the
    # auth steps fail and are reported, not raised or hidden.
    app = create_app(Settings.disabled())
    try:
        report = run_demo(TestClient(app), DemoConfig(), target="test")
    finally:
        app.state.event_log.close()
    assert not report.ok
    failed = {s.name for s in report.steps if s.status == "fail"}
    assert "health" in failed          # auth_enabled is False
    assert "authentication" in failed  # no key still accepted


def test_demo_wrong_key_fails_instead_of_crashing():
    app, client = demo_client()
    try:
        config = DemoConfig(api_key="pm_live_wrong_key_000000000")
        report = run_demo(client, config, target="test")
    finally:
        app.state.event_log.close()
    assert not report.ok
    assert report.failed >= 1
    # Every step still ran and reported.
    assert len(report.steps) == 9


def test_config_validation():
    with pytest.raises(ValueError):
        DemoConfig(batch_events=0)
    with pytest.raises(ValueError):
        DemoConfig(batch_events=401)
    with pytest.raises(ValueError):
        DemoConfig(noisy_api_key=None)  # tenant without key
    assert DemoConfig().api_key == DEMO_API_KEY
