"""Smoke tests: the harness drives the real app, warmup is excluded
from the measurement, and accepted counts come from the service."""
import asyncio

import httpx

from app.config import Settings
from app.main import create_app
from tools.loadtest.runner import run_load_test
from tools.loadtest.scenario import Scenario


def _run(scenario):
    app = create_app(Settings.disabled())

    async def go():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://loadtest"
        ) as client:
            return await run_load_test(
                client, scenario,
                target="in-process (ASGI, no socket)",
                log_mode="memory (not durable)",
                run_id="testrun",
            )

    try:
        return asyncio.run(go())
    finally:
        app.state.event_log.close()


def test_single_event_smoke_run():
    result = _run(Scenario(
        name="smoke", requests=40, concurrency=4, warmup_requests=5,
    ))
    assert result.requests == 40
    assert result.warmup_sent == 5
    assert result.errors == 0
    assert result.events_accepted == 40
    assert result.status_counts == {"202": 40}
    assert result.latency.count == 40
    assert result.events_per_second > 0


def test_batch_smoke_run_counts_accepted_items():
    result = _run(Scenario(
        name="smoke-batch", requests=6, concurrency=3,
        batch_size=10, warmup_requests=2,
    ))
    assert result.requests == 6
    assert result.events_accepted == 60
    assert result.errors == 0


def test_result_dict_is_publishable_json_shape():
    result = _run(Scenario(
        name="smoke", requests=5, concurrency=2, warmup_requests=0,
    ))
    d = result.to_dict()
    assert d["scenario"]["name"] == "smoke"
    assert d["latency_ms"]["count"] == 5
    assert d["environment"]["python"]
