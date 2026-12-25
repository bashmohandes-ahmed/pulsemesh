"""Command line: run one scenario, print and optionally save it.

Examples (from services/ingest):

    python -m tools.loadtest --scenario tools/loadtest/scenarios/single-events.json
    python -m tools.loadtest --scenario .../batch-100.json --log-mode memory
    python -m tools.loadtest --requests 5000 --concurrency 32 \
        --base-url http://localhost:8000 --api-key "$KEY"

Exit codes: 0 within budget, 2 budget exceeded, 1 usage/run error.
"""
from __future__ import annotations

import argparse
import asyncio
import os
import sys
import tempfile
from pathlib import Path

import httpx

from tools.loadtest.report import check_budgets, to_json, to_markdown
from tools.loadtest.runner import run_load_test
from tools.loadtest.scenario import Scenario


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python -m tools.loadtest",
        description="Closed-loop load test for the PulseMesh ingest API.",
    )
    p.add_argument("--scenario", help="scenario JSON file")
    p.add_argument("--name", default="adhoc")
    p.add_argument("--requests", type=int)
    p.add_argument("--concurrency", type=int)
    p.add_argument("--batch-size", type=int)
    p.add_argument("--warmup-requests", type=int)
    p.add_argument(
        "--log-mode", choices=("durable", "memory"), default="durable",
        help="in-process event log mode (default: durable, fsync on)",
    )
    p.add_argument(
        "--log-path",
        help="durable log file (default: a temp file, deleted after)",
    )
    p.add_argument("--no-fsync", action="store_true",
                   help="durable file without fsync (labelled as such)")
    p.add_argument("--base-url",
                   help="drive a running server instead of in-process")
    p.add_argument("--api-key", default=os.environ.get("PULSEMESH_LOADTEST_API_KEY"))
    p.add_argument("--json-out", help="write the result JSON here")
    p.add_argument("--md-out", help="write the Markdown report here")
    p.add_argument("--max-error-rate", type=float)
    p.add_argument("--max-p99-ms", type=float)
    return p


def scenario_from_args(args: argparse.Namespace) -> Scenario:
    if args.scenario:
        base = Scenario.from_json_file(args.scenario)
        overrides = {
            k: getattr(args, k)
            for k in ("requests", "concurrency", "batch_size",
                      "warmup_requests")
            if getattr(args, k) is not None
        }
        return Scenario(**{**base.to_dict(), **overrides})
    return Scenario(
        name=args.name,
        requests=args.requests or 1000,
        concurrency=args.concurrency or 16,
        batch_size=args.batch_size or 1,
        warmup_requests=(
            args.warmup_requests if args.warmup_requests is not None else 50
        ),
    )


async def _run(args: argparse.Namespace) -> int:
    scenario = scenario_from_args(args)
    tmp_path: Path | None = None
    if args.base_url:
        client = httpx.AsyncClient(base_url=args.base_url)
        target, log_mode = args.base_url, "remote (server-configured)"
        app = None
    else:
        # Imported here so --help and scenario parsing stay usable
        # without the service's dependencies installed.
        from app.config import Settings
        from app.main import create_app

        if args.log_mode == "memory":
            settings = Settings(entries=(), auth_enabled=False)
            log_mode = "memory (not durable)"
        else:
            if args.log_path:
                log_path = args.log_path
            else:
                fd, name = tempfile.mkstemp(
                    prefix="pulsemesh-loadtest-", suffix=".log"
                )
                os.close(fd)
                os.unlink(name)  # the log creates it; start absent
                tmp_path = Path(name)
                log_path = name
            settings = Settings(
                entries=(), auth_enabled=False,
                event_log_path=log_path,
                event_log_fsync=not args.no_fsync,
            )
            log_mode = (
                "durable file, fsync before ack"
                if not args.no_fsync
                else "durable file, fsync OFF"
            )
        app = create_app(settings)
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://loadtest",
        )
        target = "in-process (ASGI, no socket)"

    try:
        result = await run_load_test(
            client, scenario, target=target, log_mode=log_mode,
            api_key=args.api_key,
        )
    finally:
        await client.aclose()
        if app is not None:
            app.state.event_log.close()
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)

    print(to_markdown(result))
    if args.json_out:
        Path(args.json_out).write_text(to_json(result), encoding="utf-8")
    if args.md_out:
        Path(args.md_out).write_text(
            to_markdown(result), encoding="utf-8"
        )
    violations = check_budgets(
        result,
        max_error_rate=args.max_error_rate,
        max_p99_ms=args.max_p99_ms,
    )
    for violation in violations:
        print(f"BUDGET EXCEEDED: {violation}", file=sys.stderr)
    return 2 if violations else 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return asyncio.run(_run(args))
    except (ValueError, OSError) as exc:
        print(f"loadtest: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
