"""Reference client for the ingest API, batch-first (Day 4).

This is the sender behaviour docs/batching.md asks for, as code a
device/service team can copy or depend on:

- buffer events, flush in chunks of at most ``batch_size``;
- give every event a stable idempotency key *before* the first
  attempt, so any retry — whole chunk or single item — is safe;
- on 429/503, wait the server's ``Retry-After`` (capped, with the
  attempt count bounded) instead of hammering a saturated ingest;
- on a partial batch result, drop accepted/duplicate/rejected
  items, and retry only ``error``/``not_attempted`` ones. Rejected
  items are surfaced to the caller, never silently retried: they
  will be rejected forever unchanged.

The transport is injectable so tests (and embedders with their own
HTTP stack) do not need a live server; the default transport is
stdlib ``urllib`` so the client adds no dependency.
"""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable

# (method, url, headers, json_body) -> (status, headers, json_body)
Transport = Callable[
    [str, str, dict[str, str], dict[str, Any]],
    tuple[int, dict[str, str], dict[str, Any]],
]


class IngestError(Exception):
    """A batch could not be delivered after all retries, or the
    server rejected the request itself (auth, envelope, ...).

    ``pending`` holds the events that were never acknowledged, with
    their idempotency keys, so the caller can persist and resend
    them later without risking duplicates.
    """

    def __init__(
        self, message: str, pending: list[dict[str, Any]] | None = None
    ) -> None:
        super().__init__(message)
        self.pending = pending or []


@dataclass
class SendReport:
    accepted: int = 0
    duplicates: int = 0
    # Items the server rejected permanently (validation, tenant,
    # size), as (event, error_code, error) for the caller to log or
    # dead-letter. Never retried automatically.
    rejected: list[tuple[dict[str, Any], str, str]] = field(
        default_factory=list
    )
    requests: int = 0  # HTTP requests made, retries included


def _urllib_transport(
    method: str,
    url: str,
    headers: dict[str, str],
    body: dict[str, Any],
) -> tuple[int, dict[str, str], dict[str, Any]]:
    request = urllib.request.Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        headers={**headers, "Content-Type": "application/json"},
        method=method,
    )
    try:
        with urllib.request.urlopen(request) as response:
            return (
                response.status,
                dict(response.headers.items()),
                json.loads(response.read() or b"{}"),
            )
    except urllib.error.HTTPError as exc:
        # 429/503/422 are answers, not transport failures: hand them
        # to the retry logic with their headers (Retry-After) intact.
        payload = exc.read()
        try:
            parsed = json.loads(payload or b"{}")
        except json.JSONDecodeError:
            parsed = {"detail": payload.decode("utf-8", "replace")}
        return exc.code, dict(exc.headers.items()), parsed


def parse_retry_after(headers: dict[str, str], default: float) -> float:
    """Seconds from a Retry-After header (delta-seconds form).

    Header names are case-insensitive and arrive that way from
    different stacks, so match loosely. Anything unparsable falls
    back to ``default`` rather than guessing zero — retrying
    instantly against a saturated server is how a blip becomes an
    outage.
    """
    for name, value in headers.items():
        if name.lower() == "retry-after":
            try:
                return max(0.0, float(value))
            except ValueError:
                return default
    return default


@dataclass
class PulseMeshClient:
    base_url: str
    api_key: str | None = None
    batch_size: int = 500
    max_attempts: int = 5
    # Cap on a single Retry-After wait: a server asking for an hour
    # is telling us to go away, and the caller would rather get an
    # IngestError with pending events than block for that hour.
    max_retry_wait_seconds: float = 30.0
    transport: Transport = _urllib_transport
    sleep: Callable[[float], None] = time.sleep

    def __post_init__(self) -> None:
        if self.batch_size < 1:
            raise ValueError(f"batch_size must be >= 1, got {self.batch_size}")
        if self.max_attempts < 1:
            raise ValueError(
                f"max_attempts must be >= 1, got {self.max_attempts}"
            )
        self.base_url = self.base_url.rstrip("/")

    def send_events(self, events: list[dict[str, Any]]) -> SendReport:
        """Send events in chunks; see module docstring for semantics."""
        prepared = [self._with_idempotency_key(e) for e in events]
        report = SendReport()
        for start in range(0, len(prepared), self.batch_size):
            chunk = prepared[start : start + self.batch_size]
            self._send_chunk(chunk, report)
        return report

    @staticmethod
    def _with_idempotency_key(event: dict[str, Any]) -> dict[str, Any]:
        if event.get("idempotency_key"):
            return dict(event)
        return {**event, "idempotency_key": uuid.uuid4().hex}

    def _send_chunk(
        self, chunk: list[dict[str, Any]], report: SendReport
    ) -> None:
        pending = list(chunk)
        for attempt in range(1, self.max_attempts + 1):
            headers = {}
            if self.api_key:
                headers["X-API-Key"] = self.api_key
            status, resp_headers, body = self.transport(
                "POST",
                f"{self.base_url}/v1/events/batch",
                headers,
                {"events": pending},
            )
            report.requests += 1
            if status in (202, 422) and "results" in body:
                pending = self._absorb_results(pending, body, report)
                if not pending:
                    return
                # Only error/not_attempted items remain: fall
                # through to the retry wait below.
            elif status in (429, 503):
                pass  # whole chunk retryable; wait, then resend
            else:
                raise IngestError(
                    f"ingest rejected the batch request: HTTP {status} "
                    f"{body.get('detail', body)!r}",
                    pending=pending,
                )
            if attempt == self.max_attempts:
                break
            wait = min(
                parse_retry_after(resp_headers, default=1.0),
                self.max_retry_wait_seconds,
            )
            self.sleep(wait)
        raise IngestError(
            f"batch not acknowledged after {self.max_attempts} attempts",
            pending=pending,
        )

    @staticmethod
    def _absorb_results(
        pending: list[dict[str, Any]],
        body: dict[str, Any],
        report: SendReport,
    ) -> list[dict[str, Any]]:
        """Fold per-item results into the report; return retryables."""
        retry: list[dict[str, Any]] = []
        for result in body["results"]:
            event = pending[result["index"]]
            status = result["status"]
            if status == "accepted":
                report.accepted += 1
            elif status == "duplicate":
                report.duplicates += 1
            elif status == "rejected":
                report.rejected.append(
                    (
                        event,
                        result.get("error_code", "rejected"),
                        result.get("error", ""),
                    )
                )
            else:  # error / not_attempted
                retry.append(event)
        return retry
