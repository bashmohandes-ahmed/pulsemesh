"""Operator CLI for the event log: inspect, verify, replay, compact.

    python -m app.eventlog inspect  --path data/pulsemesh-events.log
    python -m app.eventlog verify   --path data/pulsemesh-events.log
    python -m app.eventlog replay   --path ... --from-offset 100 \
        --limit 50 --tenant acme
    python -m app.eventlog compact  --path ... --max-records 100000
    python -m app.eventlog compact  --path ... --keep-from-offset 5000 \
        --dry-run

inspect/verify/replay open the file read-only and never truncate —
safe to run against a live service's log (appends only extend it;
a frame being written concurrently may show as a torn tail, which
verify reports rather than hides). compact takes the write path and
must run while the service is stopped: the log is single-writer.

Exit codes: 0 ok, 1 verification found a problem, 2 usage/IO error.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import TextIO

from app.eventlog.errors import EventLogError
from app.eventlog.log import EventLog
from app.eventlog.record import decode_frame
from app.eventlog.recovery import scan_fd
from app.eventlog.retention import RetentionPolicy


def main(argv: list[str] | None = None, out: TextIO = sys.stdout) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    path = Path(args.path)
    if not path.exists():
        print(f"event log not found: {path}", file=sys.stderr)
        return 2
    try:
        if args.command == "inspect":
            return _inspect(path, out)
        if args.command == "verify":
            return _verify(path, out)
        if args.command == "replay":
            return _replay(path, args, out)
        if args.command == "compact":
            return _compact(path, args, out)
    except (OSError, EventLogError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return 2  # unreachable: argparse enforces the subcommand


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.eventlog",
        description="Inspect and maintain the PulseMesh event log.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    for name, help_text in [
        ("inspect", "print record count, offsets, size, health"),
        ("verify", "scan every frame; exit 1 if a torn/corrupt "
                   "tail is found (read-only)"),
    ]:
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--path", required=True)

    p = sub.add_parser(
        "replay", help="print stored records as NDJSON, ascending"
    )
    p.add_argument("--path", required=True)
    p.add_argument("--from-offset", type=int, default=0)
    p.add_argument("--limit", type=int, default=100)
    p.add_argument("--tenant", default=None)

    p = sub.add_parser(
        "compact",
        help="drop old records (service must be stopped)",
    )
    p.add_argument("--path", required=True)
    group = p.add_mutually_exclusive_group(required=True)
    group.add_argument("--keep-from-offset", type=int)
    group.add_argument("--max-records", type=int)
    group.add_argument("--max-bytes", type=int)
    p.add_argument(
        "--dry-run",
        action="store_true",
        help="print what would be dropped, change nothing",
    )
    return parser


def _scan(path: Path):
    fd = os.open(path, os.O_RDONLY)
    try:
        return scan_fd(fd)
    finally:
        os.close(fd)


def _inspect(path: Path, out: TextIO) -> int:
    scan = _scan(path)
    offsets = scan.index.offsets()
    print(json.dumps({
        "path": str(path),
        "records": scan.records,
        "first_offset": offsets[0] if offsets else None,
        "next_offset": scan.index.next_offset,
        "size_bytes": scan.total_bytes,
        "valid_bytes": scan.valid_bytes,
        "torn_bytes": scan.torn_bytes,
        "problem": scan.problem,
    }, indent=2), file=out)
    return 0


def _verify(path: Path, out: TextIO) -> int:
    scan = _scan(path)
    if scan.problem is None:
        print(
            f"ok: {scan.records} records, {scan.valid_bytes} bytes, "
            f"next_offset={scan.index.next_offset}",
            file=out,
        )
        return 0
    print(
        f"PROBLEM at byte {scan.valid_bytes}: {scan.problem} "
        f"({scan.torn_bytes} torn bytes after "
        f"{scan.records} valid records; starting the service or "
        "running compact will truncate the tail)",
        file=out,
    )
    return 1


def _replay(path: Path, args, out: TextIO) -> int:
    if args.from_offset < 0 or args.limit < 1:
        print("error: --from-offset >= 0 and --limit >= 1 required",
              file=sys.stderr)
        return 2
    scan = _scan(path)
    entries = scan.index.entries_from(
        args.from_offset, args.limit, args.tenant
    )
    # Read frames directly instead of opening EventLog: replay must
    # not truncate a torn tail as a side effect of looking at it.
    fd = os.open(path, os.O_RDONLY)
    try:
        for entry in entries:
            frame = os.pread(fd, entry.frame_length, entry.file_position)
            record = decode_frame(frame, entry.file_position)
            print(json.dumps({
                "offset": record.offset,
                "tenant_id": record.tenant_id,
                "idempotency_key": record.idempotency_key,
                "received_at_ms": record.received_at_ms,
                "event": record.event,
            }, sort_keys=True), file=out)
    finally:
        os.close(fd)
    return 0


def _compact(path: Path, args, out: TextIO) -> int:
    scan = _scan(path)
    entries = scan.index.entries_from(0, scan.index.total or 1)
    if args.keep_from_offset is not None:
        keep_from = args.keep_from_offset
    else:
        policy = RetentionPolicy(
            max_records=args.max_records, max_bytes=args.max_bytes
        )
        keep_from = policy.plan(entries)
    if keep_from is None:
        print("nothing to drop under this policy", file=out)
        return 0
    dropped = sum(1 for e in entries if e.offset < keep_from)
    if args.dry_run:
        print(
            f"dry run: would drop {dropped} records, "
            f"keep from offset {keep_from} "
            f"({len(entries) - dropped} records remain)",
            file=out,
        )
        return 0
    with EventLog(path) as log:
        result = log.compact(keep_from)
    print(json.dumps({
        "dropped_records": result.dropped_records,
        "kept_records": result.kept_records,
        "size_before": result.size_before,
        "size_after": result.size_after,
        "next_offset": result.next_offset,
    }, indent=2), file=out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
