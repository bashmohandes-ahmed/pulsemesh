"""Render a RunResult as JSON-ready dicts and Markdown.

The Markdown is generated from the same dict that is written to
JSON, so the human-readable table can never drift from the
machine-readable record it claims to summarise.
"""
from __future__ import annotations

import json

from tools.loadtest.runner import RunResult


def to_json(result: RunResult) -> str:
    return json.dumps(result.to_dict(), indent=2) + "\n"


def check_budgets(
    result: RunResult,
    *,
    max_error_rate: float | None = None,
    max_p99_ms: float | None = None,
) -> list[str]:
    """Budget violations, empty when within budget. Used as a CI gate
    so a latency regression fails a build instead of a reader."""
    violations = []
    if max_error_rate is not None and result.error_rate > max_error_rate:
        violations.append(
            f"error rate {result.error_rate:.4%} exceeds "
            f"budget {max_error_rate:.4%}"
        )
    if max_p99_ms is not None and result.latency.p99_ms > max_p99_ms:
        violations.append(
            f"p99 {result.latency.p99_ms:.2f} ms exceeds "
            f"budget {max_p99_ms:.2f} ms"
        )
    return violations


def to_markdown(result: RunResult) -> str:
    d = result.to_dict()
    s, lat = d["scenario"], d["latency_ms"]
    lines = [
        f"### {s['name']} — {d['log_mode']}",
        "",
        f"- Target: {d['target']} · started {d['started_at']}",
        f"- Workload: {s['requests']} requests × batch "
        f"{s['batch_size']} at concurrency {s['concurrency']} "
        f"({d['warmup_sent']} warmup requests, unmeasured)",
        f"- Duration: {d['duration_seconds']:.2f} s · "
        f"statuses: {d['status_counts']}",
        "",
        "| metric | value |",
        "|---|---|",
        f"| throughput | {d['requests_per_second']:,.1f} req/s · "
        f"{d['events_per_second']:,.1f} events/s |",
        f"| events accepted | {d['events_accepted']:,} / "
        f"{d['events_offered']:,} offered |",
        f"| errors | {d['errors']} ({d['error_rate']:.2%}) |",
        f"| latency mean | {lat['mean_ms']:.2f} ms |",
        f"| latency p50 / p90 / p95 | {lat['p50_ms']:.2f} / "
        f"{lat['p90_ms']:.2f} / {lat['p95_ms']:.2f} ms |",
        f"| latency p99 / p99.9 / max | {lat['p99_ms']:.2f} / "
        f"{lat['p999_ms']:.2f} / {lat['max_ms']:.2f} ms |",
        "",
    ]
    return "\n".join(lines)
