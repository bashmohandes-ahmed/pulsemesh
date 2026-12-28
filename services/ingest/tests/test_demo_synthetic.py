import pytest

from tools.demo.synthetic import generate_events, summarise

BASE = 1_767_000_000_000


def gen(**over):
    args = dict(seed=7, tenant_id="demo-fleet", count=13, base_ts_ms=BASE)
    args.update(over)
    return generate_events(**args)


def test_same_seed_same_events():
    assert gen() == gen()


def test_different_seed_different_values():
    assert gen() != gen(seed=8)


def test_slicing_is_consistent():
    # Events 5..12 generated directly equal the tail of 0..12:
    # the single-event and batch steps rely on this.
    whole = gen()
    tail = gen(count=8, start_index=5)
    assert tail == whole[5:]


def test_event_shape_and_labelling():
    for i, event in enumerate(gen()):
        assert event["tenant_id"] == "demo-fleet"
        assert event["ts_ms"] == BASE + i * 1000
        assert event["tags"]["synthetic"] == "true"
        assert event["idempotency_key"] == f"demo-seed7-{i:05d}"
        assert event["kind"] in ("metric", "heartbeat")
        assert event["value"] is not None


def test_idempotency_keys_unique_and_run_id_suffix():
    keys = [e["idempotency_key"] for e in gen(count=50)]
    assert len(set(keys)) == 50
    rerun = gen(count=3, run_id="abc")
    assert all(k.endswith("-abc") for k in
               (e["idempotency_key"] for e in rerun))


def test_summarise_counts_kinds_and_devices():
    summary = summarise(gen())
    assert summary["events"] == 13
    assert summary["devices"] == 6
    assert summary["kinds"] == {"heartbeat": 2, "metric": 11}
    assert summarise([]) == {"events": 0, "devices": 0, "kinds": {}}


@pytest.mark.parametrize("over", [
    {"count": -1},
    {"start_index": -1},
    {"base_ts_ms": 0},
])
def test_invalid_arguments_rejected(over):
    with pytest.raises(ValueError):
        gen(**over)
