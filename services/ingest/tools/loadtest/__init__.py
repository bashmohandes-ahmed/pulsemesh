"""Load-test harness for the ingest service (Day 5, ADR-0005).

Closed-loop driver: a fixed number of workers each send the next
request as soon as their previous one returns. That measures what
this process sustains under a stated concurrency; it does not model
an open arrival process, and docs/load-testing.md says so plainly.
"""

from tools.loadtest.runner import RunResult, run_load_test
from tools.loadtest.scenario import Scenario
from tools.loadtest.stats import LatencySummary, summarize

__all__ = [
    "LatencySummary",
    "RunResult",
    "Scenario",
    "run_load_test",
    "summarize",
]
