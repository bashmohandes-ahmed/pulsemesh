# Contributing to PulseMesh

Thanks for your interest in PulseMesh. This project is built in public in
daily increments; small, well-tested changes are the easiest to review and
merge.

## Before you start

- Check the [roadmap](docs/ROADMAP.md) and [build log](BUILD_LOG.md) so
  your change does not duplicate work that already shipped or is planned.
- For anything larger than a small fix, open an issue first describing the
  problem, the proposed change, and how you will test it.
- Architectural changes need an ADR in `docs/adr/` explaining the context,
  the decision, and the trade-offs considered.

## Development setup

```bash
cd services/ingest
python -m pip install -r requirements.txt
python -m pytest -q
uvicorn app.main:app --reload
```

The service runs in developer mode (auth off) unless `PULSEMESH_API_KEYS`
is set; see [docs/authentication.md](docs/authentication.md). The durable
event log defaults to `data/pulsemesh-events.log`; set
`PULSEMESH_EVENT_LOG=memory` for throwaway runs.

## Making a change

1. Keep each pull request scoped to one logical change.
2. Add or update tests beside the code you touch, and make sure
   `python -m pytest -q` passes before opening the pull request.
3. Update the relevant guide in `docs/` when behaviour changes, and note
   user-visible changes in the pull request description.
4. Write commit messages that say what changed and why, not just which
   files were touched.
5. Never commit API keys, tenant data, or event-log files.

## Reporting bugs and security issues

Open an issue with reproduction steps, the expected behaviour, and what
actually happened. For anything security-sensitive, do not open a public
issue; contact the maintainer privately instead.
