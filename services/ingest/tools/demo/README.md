# Demo

One command exercises everything Week 1 shipped — auth, tenant
scoping, single + batch ingest, idempotent retries, rate limiting,
readback and the `/healthz` counters — against the real app with
deterministic synthetic telemetry:

```bash
cd services/ingest
python -m tools.demo
```

Full guide (options, running against a live server, what each
step proves): [docs/demo.md](../../../docs/demo.md).
