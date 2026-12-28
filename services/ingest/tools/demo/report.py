"""Demo result types and rendering (Day 7).

The runner records one :class:`StepResult` per checked behaviour
instead of asserting, so a demo against a misconfigured server
prints every mismatch it found rather than dying on the first.
Rendering is separate from running: the same report becomes the
human summary on stdout or JSON for a script to consume.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field


@dataclass(frozen=True)
class StepResult:
    name: str
    # "pass", "fail" or "skip" (a step the target was not
    # configured for, e.g. rate limiting without a noisy tenant).
    status: str
    detail: str

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "status": self.status,
            "detail": self.detail,
        }


@dataclass
class DemoReport:
    seed: int
    tenant_id: str
    target: str
    synthetic: dict
    steps: list[StepResult] = field(default_factory=list)

    @property
    def passed(self) -> int:
        return sum(1 for s in self.steps if s.status == "pass")

    @property
    def failed(self) -> int:
        return sum(1 for s in self.steps if s.status == "fail")

    @property
    def skipped(self) -> int:
        return sum(1 for s in self.steps if s.status == "skip")

    @property
    def ok(self) -> bool:
        # A demo with no steps proved nothing; treat it as failure
        # rather than a vacuous pass.
        return bool(self.steps) and self.failed == 0

    def to_dict(self) -> dict:
        return {
            "seed": self.seed,
            "tenant_id": self.tenant_id,
            "target": self.target,
            "synthetic": self.synthetic,
            "ok": self.ok,
            "passed": self.passed,
            "failed": self.failed,
            "skipped": self.skipped,
            "steps": [s.to_dict() for s in self.steps],
        }


def render_text(report: DemoReport) -> str:
    """The stdout summary: what ran, what each step proved."""
    kinds = ", ".join(
        f"{kind}×{n}" for kind, n in report.synthetic["kinds"].items()
    )
    lines = [
        "PulseMesh demo — Week 1 ingest, end to end",
        f"target: {report.target} · tenant: {report.tenant_id} "
        f"· seed: {report.seed}",
        f"synthetic traffic: {report.synthetic['events']} events "
        f"from {report.synthetic['devices']} devices ({kinds})",
        "",
    ]
    marks = {"pass": "PASS", "fail": "FAIL", "skip": "SKIP"}
    for step in report.steps:
        lines.append(f"[{marks[step.status]}] {step.name} — {step.detail}")
    lines += [
        "",
        f"{report.passed} passed, {report.failed} failed, "
        f"{report.skipped} skipped",
        "demo OK: auth, ingest, idempotency, batching, rate "
        "limiting and readback all behaved as documented"
        if report.ok
        else "demo FAILED: see the FAIL lines above",
    ]
    return "\n".join(lines)


def render_json(report: DemoReport) -> str:
    return json.dumps(report.to_dict(), indent=2, sort_keys=True)
