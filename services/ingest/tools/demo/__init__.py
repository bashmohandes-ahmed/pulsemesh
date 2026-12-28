"""Runnable end-to-end demo of Week 1 ingest (Day 7).

Drives the real app — in-process by default, or a running server
via ``--base-url`` — through authentication, single and batch
ingest, idempotent retries, rate limiting and readback, checking
every response against the documented contract. See docs/demo.md.
"""
from tools.demo.report import DemoReport, StepResult
from tools.demo.runner import DemoConfig, build_demo_settings, run_demo
from tools.demo.synthetic import generate_events, summarise

__all__ = [
    "DemoConfig",
    "DemoReport",
    "StepResult",
    "build_demo_settings",
    "generate_events",
    "run_demo",
    "summarise",
]
