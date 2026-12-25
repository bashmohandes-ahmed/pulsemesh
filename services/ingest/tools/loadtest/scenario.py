"""A load-test scenario: what to send, how hard, for how long.

Scenarios are data (JSON files under scenarios/) so a published
result names exactly the workload that produced it, and re-running
last week's numbers is one command, not archaeology.
"""
from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass, fields
from pathlib import Path

_KINDS = ("metric", "log", "trace", "heartbeat")
_NAMES = {
    "metric": "cpu.load",
    "log": "app.log",
    "trace": "http.request",
    "heartbeat": "device.heartbeat",
}


@dataclass(frozen=True)
class Scenario:
    name: str
    requests: int = 1000          # measured requests (excl. warmup)
    concurrency: int = 16         # closed-loop workers
    batch_size: int = 1           # 1 = POST /v1/events, else /batch
    warmup_requests: int = 50     # sent first, never measured
    tenant_id: str = "loadtest"
    devices: int = 64             # distinct device_ids cycled through
    timeout_seconds: float = 10.0

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("scenario name must not be empty")
        for field_name, low, high in (
            ("requests", 1, 10_000_000),
            ("concurrency", 1, 1024),
            ("batch_size", 1, 500),
            ("warmup_requests", 0, 1_000_000),
            ("devices", 1, 1_000_000),
        ):
            value = getattr(self, field_name)
            if not low <= value <= high:
                raise ValueError(
                    f"{field_name} must be {low}..{high}, got {value}"
                )
        if not 0 < self.timeout_seconds <= 300:
            raise ValueError(
                f"timeout_seconds must be (0, 300], "
                f"got {self.timeout_seconds}"
            )
        if not self.tenant_id.strip():
            raise ValueError("tenant_id must not be empty")

    @property
    def events_offered(self) -> int:
        return self.requests * self.batch_size

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "Scenario":
        known = {f.name for f in fields(cls)}
        unknown = set(data) - known
        if unknown:
            # A typo'd key silently ignored would publish numbers for
            # a different workload than the file claims.
            raise ValueError(
                f"unknown scenario keys: {sorted(unknown)}"
            )
        return cls(**data)

    @classmethod
    def from_json_file(cls, path: str | Path) -> "Scenario":
        return cls.from_dict(
            json.loads(Path(path).read_text(encoding="utf-8"))
        )

    def event(self, run_id: str, seq: int, now_ms: int | None = None) -> dict:
        """One deterministic event. The idempotency key embeds the run
        id and sequence so a load run can never dedupe against itself
        or a previous run — duplicates would flatter the numbers by
        skipping the append."""
        kind = _KINDS[seq % len(_KINDS)]
        return {
            "tenant_id": self.tenant_id,
            "device_id": f"sensor-{seq % self.devices}",
            "kind": kind,
            "name": _NAMES[kind],
            "value": (seq % 100) / 100.0,
            "ts_ms": now_ms if now_ms is not None
                     else int(time.time() * 1000),
            "tags": {"source": "loadtest", "run": run_id},
            "idempotency_key": f"loadtest-{run_id}-{seq}",
        }

    def payload(self, run_id: str, request_seq: int) -> tuple[str, dict]:
        """(path, JSON body) for one request of this scenario."""
        base = request_seq * self.batch_size
        now_ms = int(time.time() * 1000)
        if self.batch_size == 1:
            return "/v1/events", self.event(run_id, base, now_ms)
        return "/v1/events/batch", {
            "events": [
                self.event(run_id, base + i, now_ms)
                for i in range(self.batch_size)
            ]
        }
