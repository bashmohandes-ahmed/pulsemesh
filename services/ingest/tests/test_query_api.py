"""Day 12: query API + dashboard over HTTP.

The contract a dashboard client codes against: the API key picks
the tenant (a tenant_id parameter can never widen access), dev
mode requires tenant_id explicitly, bad queries are 422, and the
dashboard page is self-contained HTML with no external assets
and no blue/white background palette.
"""
from fastapi.testclient import TestClient

from app.aggregation.types import AggregationKey, WindowAggregate
from app.aggregation.windows import Window
from app.config import Settings, TenantKeyEntry
from app.main import create_app
from app.tenants import Tenant
from app.timeseries import TimeSeriesStore

ACME_KEY = "pm_live_acme-query-key-0123456789"
GLOBEX_KEY = "pm_live_globex-query-key-01234567"


def seeded_store() -> TimeSeriesStore:
    store = TimeSeriesStore()
    for tenant, base in (("acme", 10.0), ("globex", 90.0)):
        key = AggregationKey(tenant, "sensor-1", "cpu.load")
        for i in range(3):
            store.append(WindowAggregate(
                key,
                Window(i * 60_000, (i + 1) * 60_000),
                count=2,
                total=2 * (base + i),
                minimum=base + i - 1,
                maximum=base + i + 1,
            ))
    return store


def auth_client() -> TestClient:
    settings = Settings(
        entries=(
            TenantKeyEntry(Tenant("acme", 1000.0, 1000), ACME_KEY),
            TenantKeyEntry(Tenant("globex", 1000.0, 1000), GLOBEX_KEY),
        ),
        auth_enabled=True,
    )
    return TestClient(
        create_app(settings, timeseries_store=seeded_store())
    )


def dev_client() -> TestClient:
    return TestClient(create_app(
        Settings.disabled(), timeseries_store=seeded_store()
    ))


def auth(key):
    return {"X-API-Key": key}


QUERY = {
    "metric": "cpu.load", "start_ms": 0, "end_ms": 180_000,
}


def test_series_requires_key_when_auth_on():
    client = auth_client()
    assert client.get("/v1/metrics/series").status_code == 401
    assert client.get(
        "/v1/metrics/query", params=QUERY
    ).status_code == 401


def test_series_discovery_is_tenant_scoped():
    client = auth_client()
    r = client.get("/v1/metrics/series", headers=auth(ACME_KEY))
    assert r.status_code == 200
    body = r.json()
    assert body["tenant_id"] == "acme"
    assert body["series"] == [{
        "source": "sensor-1", "metric": "cpu.load", "points": 3,
        "first_start_ms": 0, "last_end_ms": 180_000,
    }]
    assert r.headers["X-RateLimit-Limit"] == "1000"


def test_query_returns_own_tenant_points_only():
    client = auth_client()
    r = client.get(
        "/v1/metrics/query", params=QUERY, headers=auth(ACME_KEY)
    )
    assert r.status_code == 200
    body = r.json()
    assert [p["mean"] for p in body["points"]] == [10.0, 11.0, 12.0]
    assert body["total_points"] == 3 and body["truncated"] is False
    assert body["max_points"] == 5_000 and body["step_ms"] is None
    # Globex's cpu.load (means ~90) never leaks into acme's chart.
    assert all(p["maximum"] < 20 for p in body["points"])


def test_tenant_id_parameter_cannot_widen_access():
    client = auth_client()
    r = client.get(
        "/v1/metrics/query",
        params={**QUERY, "tenant_id": "globex"},
        headers=auth(ACME_KEY),
    )
    assert r.status_code == 403
    r = client.get(
        "/v1/metrics/series",
        params={"tenant_id": "globex"},
        headers=auth(ACME_KEY),
    )
    assert r.status_code == 403
    # Naming your own tenant explicitly is fine.
    r = client.get(
        "/v1/metrics/query",
        params={**QUERY, "tenant_id": "acme"},
        headers=auth(ACME_KEY),
    )
    assert r.status_code == 200


def test_downsample_over_http_is_count_weighted():
    client = dev_client()
    r = client.get("/v1/metrics/query", params={
        **QUERY, "tenant_id": "acme", "step_ms": 180_000,
    })
    assert r.status_code == 200
    points = r.json()["points"]
    assert len(points) == 1
    assert points[0]["windows"] == 3 and points[0]["count"] == 6
    assert points[0]["mean"] == 11.0


def test_dev_mode_requires_tenant_id():
    client = dev_client()
    assert client.get("/v1/metrics/series").status_code == 422
    assert client.get(
        "/v1/metrics/query", params=QUERY
    ).status_code == 422
    r = client.get(
        "/v1/metrics/series", params={"tenant_id": "acme"}
    )
    assert r.status_code == 200
    assert r.json()["series"][0]["metric"] == "cpu.load"


def test_unknown_tenant_and_metric_are_empty_not_404():
    client = dev_client()
    r = client.get(
        "/v1/metrics/series", params={"tenant_id": "nobody"}
    )
    assert r.status_code == 200 and r.json()["series"] == []
    r = client.get("/v1/metrics/query", params={
        **QUERY, "tenant_id": "acme", "metric": "nope",
    })
    assert r.status_code == 200 and r.json()["points"] == []


def test_bad_queries_are_422():
    client = dev_client()
    base = {**QUERY, "tenant_id": "acme"}
    for params in (
        {**base, "start_ms": 180_000, "end_ms": 180_000},
        {**base, "start_ms": -5},
        {**base, "step_ms": 0},
        {**base, "metric": "  "},
    ):
        r = client.get("/v1/metrics/query", params=params)
        assert r.status_code == 422, params
    # Missing required parameter: FastAPI validation, still 422,
    # and the body must not echo submitted values back.
    r = client.get("/v1/metrics/query", params={"tenant_id": "acme"})
    assert r.status_code == 422


def test_healthz_reports_timeseries_posture():
    client = dev_client()
    body = client.get("/healthz").json()
    assert body["timeseries"] == {
        "mode": "memory", "durable": False,
        "series": 2, "points": 6, "conflicts_total": 0,
    }
    # Series names are tenant data; public healthz carries counts.
    assert "cpu.load" not in str(body["timeseries"])


def test_dashboard_is_self_contained_dark_page():
    client = dev_client()
    r = client.get("/dashboard")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/html")
    assert "default-src 'none'" in r.headers[
        "content-security-policy"
    ]
    html = r.text
    assert "PulseMesh" in html and "/v1/metrics/query" in html
    assert "/v1/metrics/series" in html
    # No external assets: works offline, leaks nothing to a CDN.
    assert "http://" not in html and "https://" not in html
    assert "localStorage" not in html
    # Ahmed's interface rule: no blue or white backgrounds.
    lowered = html.lower()
    for banned in ("background:#fff", "background: #fff",
                   "background:white", "background: white",
                   "background:#00f", "background:blue",
                   "background: blue"):
        assert banned not in lowered
    assert "--bg:#171310" in html


def test_dashboard_page_holds_no_tenant_data():
    # The page is public HTML; data flows only through the
    # authenticated query endpoints it calls.
    client = auth_client()
    r = client.get("/dashboard")  # no key
    assert r.status_code == 200
    assert "cpu.load" not in r.text and "sensor-1" not in r.text
