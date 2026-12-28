"""Command line: run the Week 1 demo and print its summary.

Examples (from services/ingest):

    python -m tools.demo                  # in-process, fresh app
    python -m tools.demo --seed 42 --batch-events 50
    python -m tools.demo --verbose        # show Day 6 JSON logs
    python -m tools.demo --base-url http://localhost:8000 \
        --tenant acme --api-key "$KEY" --run-id "$(date +%s)"

Exit codes: 0 every check passed, 2 a check failed (the service
did not behave as documented), 1 usage/run error.
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from tools.demo.report import render_json, render_text
from tools.demo.runner import DemoConfig, build_demo_settings, run_demo


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python -m tools.demo",
        description="End-to-end demo of the PulseMesh ingest API "
                    "(Week 1: auth, ingest, batching, rate "
                    "limiting, readback).",
    )
    p.add_argument("--seed", type=int, default=7,
                   help="synthetic traffic seed (default: 7)")
    p.add_argument("--batch-events", type=int, default=12,
                   help="valid events in the batch step (1..400)")
    p.add_argument("--base-url",
                   help="drive a running server instead of the "
                        "in-process demo app")
    p.add_argument("--tenant",
                   help="tenant id for --base-url (default: demo-fleet)")
    p.add_argument("--api-key",
                   default=os.environ.get("PULSEMESH_DEMO_API_KEY"),
                   help="API key for --base-url "
                        "(or PULSEMESH_DEMO_API_KEY)")
    p.add_argument("--noisy-tenant",
                   help="low-burst tenant for the rate-limit step "
                        "(--base-url only; burst must be 3)")
    p.add_argument("--noisy-api-key",
                   default=os.environ.get("PULSEMESH_DEMO_NOISY_API_KEY"),
                   help="key for --noisy-tenant")
    p.add_argument("--run-id",
                   help="suffix for idempotency keys, so a repeat "
                        "run against a persistent server stores "
                        "fresh events instead of deduping")
    p.add_argument("--verbose", action="store_true",
                   help="show the service's JSON access logs "
                        "(in-process mode)")
    p.add_argument("--json-out", help="also write the report JSON here")
    return p


def _config_from_args(args: argparse.Namespace) -> DemoConfig:
    if args.base_url:
        if not args.api_key:
            raise ValueError(
                "--base-url needs --api-key (or PULSEMESH_DEMO_API_KEY)"
            )
        if bool(args.noisy_tenant) != bool(args.noisy_api_key):
            raise ValueError(
                "--noisy-tenant and --noisy-api-key go together"
            )
        return DemoConfig(
            seed=args.seed,
            batch_events=args.batch_events,
            tenant_id=args.tenant or "demo-fleet",
            api_key=args.api_key,
            noisy_tenant_id=args.noisy_tenant,
            noisy_api_key=args.noisy_api_key,
            run_id=args.run_id,
        )
    return DemoConfig(
        seed=args.seed,
        batch_events=args.batch_events,
        run_id=args.run_id,
    )


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        config = _config_from_args(args)
    except ValueError as exc:
        print(f"demo: {exc}", file=sys.stderr)
        return 1

    app = None
    if args.base_url:
        import httpx

        client = httpx.Client(base_url=args.base_url, timeout=10.0)
        target = args.base_url
    else:
        # Imported here so --help stays usable without the
        # service's dependencies installed, like tools.loadtest.
        from fastapi.testclient import TestClient

        from app.main import create_app

        app = create_app(build_demo_settings(verbose=args.verbose))
        client = TestClient(app)
        target = "in-process (fresh app, in-memory log)"

    try:
        report = run_demo(client, config, target=target)
    finally:
        close = getattr(client, "close", None)
        if close is not None:
            close()
        if app is not None:
            app.state.event_log.close()

    print(render_text(report))
    if args.json_out:
        Path(args.json_out).write_text(
            render_json(report) + "\n", encoding="utf-8"
        )
    return 0 if report.ok else 2


if __name__ == "__main__":
    raise SystemExit(main())
