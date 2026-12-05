"""Unit tests for lenient COMMIT batching (no network, no Docker).

Run:  python -m pytest tests -q      (or  python tests/test_batching.py)
"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))

import main  # noqa: E402

BS = 16


def make(tmp_path, window_ms=5):
    srv = main.NFSServer(tmp_path / "export.bin", BS)
    srv.flush_delay_ms = 200
    main.MERGE_WINDOW_MS = window_ms
    return srv


def run(tmp_path, **kw):
    main.MERGE_WINDOW_MS = 5
    return make(tmp_path, kw.get("window_ms", 5))


async def wait_flushing(srv, after_round):
    for _ in range(300):
        with srv.lock:
            if srv.flushing and srv._round_seq > after_round:
                return
        await asyncio.sleep(0.005)
    raise AssertionError("round never entered its sync window")


def blocks(n, seed=7):
    return {i: bytes((seed + i + k) % 256 for k in range(BS)) for i in range(n)}


async def test_overlapping_commit_payloads_keep_original_fields(tmp_path):
    srv = run(tmp_path)
    for b, d in blocks(4).items():
        srv.write(b, d, "UNSTABLE")
    (_, a), (_, b) = await asyncio.gather(srv.commit(1, 3), srv.commit(0, 2))
    for body in (a, b):
        # 原有字段一个不少，另加合并/延迟信息
        for key in ("from_block", "to_block", "persisted", "verifier"):
            assert key in body
        assert body["verifier"] == srv.verifier
    srv.read(0, 4)  # disk content unchanged by reads
    assert srv.read(1, 3) == b"".join(blocks(4)[i] for i in (1, 2))


async def test_burst_is_one_round_one_sync(tmp_path):
    srv = run(tmp_path)
    data = blocks(10)
    for b, d in data.items():
        srv.write(b, d, "UNSTABLE")
    rounds0, syncs0 = srv.rounds, srv.syncs
    got = await asyncio.gather(
        srv.commit(0, 3), srv.commit(2, 5), srv.commit(4, 7),
        srv.commit(6, 9), srv.commit(8, 10), srv.commit(1, 8),
    )
    assert srv.rounds - rounds0 == 1
    assert srv.syncs - syncs0 == 1
    assert srv.blocks_flushed == 10, "每个重叠块只写一遍"
    ids = {body["round_id"] for _, body in got}
    assert len(ids) == 1
    union = sorted({b for _, body in got for b in body["persisted"]})
    assert union == list(range(10))
    for (_, body), (a, b) in zip(got, [(0, 3), (2, 5), (4, 7), (6, 9), (8, 10), (1, 8)]):
        assert body["persisted"] == list(range(a, b)), "各自只报自己区间"
        assert set(body) >= {"from_block", "to_block", "persisted", "verifier", "status"}
    assert all(body["verifier"] == got[0][1]["verifier"] for _, body in got)


async def test_queued_during_sync_share_next_round(tmp_path):
    srv = run(tmp_path)
    for b, d in blocks(3).items():
        srv.write(b, d, "UNSTABLE")
    r0 = srv._round_seq
    first = asyncio.create_task(srv.commit(0, 1))
    await wait_flushing(srv, r0)
    queued = asyncio.gather(srv.commit(1, 3), srv.commit(2, 3))
    first_resp = await first
    q = await queued
    assert first_resp[1]["persisted"] == [0]
    assert {b["round_id"] for _, b in q} == {first_resp[1]["round_id"] + 1}
    assert srv.rounds == 2 and srv.syncs == 2


async def test_write_during_sync_is_deferred_then_persisted(tmp_path):
    srv = run(tmp_path)
    old, new = blocks(2, seed=1).values()
    srv.write(0, old, "UNSTABLE")
    r0 = srv._round_seq
    job = asyncio.create_task(srv.commit(0, 1))
    await wait_flushing(srv, r0)
    srv.write(0, new, "UNSTABLE")  # accepted while the old bytes are syncing
    status, first = await job
    assert status == 200
    assert first["persisted"] == [] and first["deferred"] == [0]
    srv.flush_delay_ms = 0
    status2, second = await srv.commit(0, 1)
    assert status2 == 200 and second["persisted"] == [0]
    assert srv.read(0, 1) == new


async def test_failed_round_fails_all_and_keeps_dirty(tmp_path):
    srv = run(tmp_path)
    old, new, other = list(blocks(3, seed=11).values())
    srv.write(0, old, "UNSTABLE")
    srv.write(1, other, "UNSTABLE")
    srv._fail_flushes = 1
    r0 = srv._round_seq
    jobs = [asyncio.create_task(srv.commit(0, 2)), asyncio.create_task(srv.commit(1, 2))]
    await wait_flushing(srv, r0)
    srv.write(0, new, "UNSTABLE")  # newest bytes survive the failed round
    results = await asyncio.gather(*jobs)
    assert all(status == 503 for status, _ in results)
    assert all(body["retryable"] and body["persisted"] == [] for _, body in results)
    assert srv.stats()["dirty_blocks"] == [0, 1]
    assert srv.syncs == 0 and srv.failed_rounds == 1
    srv.flush_delay_ms = 0
    retried = await asyncio.gather(srv.commit(0, 2), srv.commit(1, 2))
    assert all(status == 200 for status, _ in retried)
    assert srv.stats()["dirty_blocks"] == []
    assert srv.read(0, 2) == new + other


async def test_idle_lone_commit_still_syncs(tmp_path):
    srv = run(tmp_path, window_ms=0)
    srv.flush_delay_ms = 0
    srv.write(0, b"A" * BS, "UNSTABLE")
    status, body = await srv.commit(0, 1)
    assert status == 200 and body["persisted"] == [0]
    assert srv.rounds == 1 and srv.syncs == 1


async def test_empty_commit_does_not_sync(tmp_path):
    srv = run(tmp_path, window_ms=0)
    srv.flush_delay_ms = 0
    status, body = await srv.commit(500, 501)
    assert status == 200 and body["persisted"] == []
    assert srv.syncs == 0 and srv.empty_rounds == 1
    assert srv.rounds == 1


async def test_reset_mid_sync_never_reports_persisted(tmp_path):
    srv = run(tmp_path)
    srv.write(0, b"Z" * BS, "UNSTABLE")
    r0 = srv._round_seq
    job = asyncio.create_task(srv.commit(0, 1))
    await wait_flushing(srv, r0)
    trunc = asyncio.create_task(asyncio.to_thread(srv.reset))
    status, body = await job  # queued behind the in-flight write pass
    await trunc
    assert status == 503 and body["persisted"] == []
    assert srv.read(0, 1) == b"\x00" * BS, (srv.read(0, 1), srv.stats())


def _run_all(tmp_path_factory):
    async def go():
        for name, fn in sorted(globals().items()):
            if name.startswith("test_") and callable(fn):
                import inspect
                if inspect.iscoroutinefunction(fn):
                    d = tmp_path_factory(name)
                    await fn(d)
                    print("ok", name)
    return go()


if __name__ == "__main__":
    import tempfile

    def factory(name):
        d = Path(tempfile.mkdtemp(prefix="nfstest-"))
        return d

    asyncio.run(_run_all(factory))
    print("all batching tests passed")
