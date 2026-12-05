"""NFSv3 write-back drill on a single-file export.

Simulates an NFSv3 server whose "disk" is one local file:
  - WRITE(UNSTABLE) lands in an in-memory dirty-block cache only.
  - COMMIT(block range) is batched.  Every COMMIT that is queued when a flush
    round starts joins that round; all of them share one merged write pass and
    one fsync (the sync-to-disk point).  Requests that arrive while a round is
    already syncing queue for the next round and share its fsync as well.  A
    lone COMMIT with no other traffic still flushes and fsyncs normally.
  - A COMMIT reports only the dirty blocks in its own [from_block, to_block)
    that the round persisted, plus that round's write verifier (writeverf3).
  - An UNSTABLE WRITE issued while a round is syncing is accepted normally.
    If it targets a block already snapshotted by that round, the round's older
    bytes are on disk but the new bytes stay dirty for a later COMMIT and the
    block is reported as deferred, not persisted.
  - If the disk write/fsync fails, every COMMIT in that round fails with a
    retryable error and no dirty block is dropped, so an un-overwritten block
    can simply be COMMITted again (a newer write keeps the newer bytes).
  - /admin/restart simulates a server reboot: uncommitted (UNSTABLE) writes
    are lost and the 8-byte write verifier is regenerated.

The client side of /exercise/run keeps every written block in a pending map
together with the verifier returned by its last WRITE.  On flush it COMMITs
the range, compares verifiers, rewrites the latest content of every
still-unconfirmed block whose write verifier is stale, COMMITs again, and
only then releases the blocks the server confirmed as persisted.  Blocks
outside the flushed range keep their pre-restart verifier, so a later flush
of another range still recognizes the earlier restart.
"""
from __future__ import annotations

import asyncio
import os
import secrets
import threading
import time
from dataclasses import dataclass
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

BLOCK_SIZE = int(os.environ.get("BLOCK_SIZE", "128"))
DATA_FILE = Path(os.environ.get("DATA_FILE", "data/export.bin"))
# Wait this long at the start of a round so a burst of COMMITs coalesces.
MERGE_WINDOW_MS = int(os.environ.get("MERGE_WINDOW_MS", "5"))
MAX_BLOCKS = 1 << 16
STABLE_HOWS = {"UNSTABLE", "DATA_SYNC", "FILE_SYNC"}


def new_verifier() -> str:
    """NFSv3 writeverf3 is 8 bytes; regenerated on every (re)boot."""
    return secrets.token_hex(8)


class ExportReset(RuntimeError):
    """A reset/reboot superseded the in-flight disk pass."""


@dataclass(frozen=True)
class CommitJob:
    seq: int
    from_block: int
    to_block: int
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future


class NFSServer:
    """In-memory write-back cache in front of one local file (the disk)."""

    def __init__(self, path: Path, block_size: int) -> None:
        self.path = path
        self.block_size = block_size
        self.dirty: dict[int, bytes] = {}  # uncommitted UNSTABLE writes
        self._dirty_ver: dict[int, int] = {}  # block -> last write sequence
        self._write_seq = 0
        self.verifier = new_verifier()
        self.boot = 1
        # simulator metrics (kept across simulated reboots on purpose)
        self.requests = 0
        self.writes = 0
        self.commits = 0
        self.commits_ok = 0
        self.commits_failed = 0
        self.reads = 0
        self.syncs = 0  # successful fsyncs only
        self.blocks_flushed = 0  # blocks written by successful rounds
        self.rounds = 0  # COMMIT rounds that started
        self.failed_rounds = 0
        self.empty_rounds = 0  # rounds where no COMMIT had dirty blocks
        self.deferred_writes = 0  # writes that landed during their round
        # COMMIT batching
        self._job_seq = 0
        self._pending_jobs: dict[int, CommitJob] = {}
        self._task: asyncio.Task | None = None
        self._round_seq = 0
        self._round_deadline: float | None = None
        self.flushing = False
        self.generation = 0  # bump on reset/restart; invalidates in-flight rounds
        # test/fault-injection knobs
        self.flush_delay_ms = 0
        self._fail_flushes = 0
        self.lock = threading.Lock()
        self.io_lock = threading.Lock()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.touch(exist_ok=True)

    def _disk_write(
        self, blocks: dict[int, bytes], delay_ms: int = 0, gen: int | None = None
    ) -> bool:
        """One write pass plus one fsync; called from a worker thread.

        Returns False (and writes nothing) when a reset/reboot bumped the
        generation before this pass got the I/O lock.  The caller must not
        hold self.lock: this path takes io_lock -> lock, reset takes the same
        order, so there is no lock-order inversion.
        """
        if delay_ms:
            time.sleep(delay_ms / 1000)
        with self.io_lock:
            if gen is not None:
                with self.lock:
                    if gen != self.generation:
                        return False
            with open(self.path, "r+b") as f:
                for blk, data in blocks.items():
                    f.seek(blk * self.block_size)
                    f.write(data)
                f.flush()
                os.fsync(f.fileno())
        return True

    def _flush_blocks(self, blocks: dict[int, bytes]) -> None:
        """Synchronous stable write (DATA_SYNC/FILE_SYNC)."""
        if not self._disk_write(blocks, gen=self.generation):
            raise ExportReset("export reset during WRITE")
        with self.lock:
            self.syncs += 1
            self.blocks_flushed += len(blocks)

    def write(self, block_no: int, data: bytes, stable_how: str) -> dict:
        if stable_how == "UNSTABLE":
            with self.lock:
                self.requests += 1
                self.writes += 1
                self._write_seq += 1
                self.dirty[block_no] = data
                self._dirty_ver[block_no] = self._write_seq
                return {
                    "block_no": block_no,
                    "committed": "UNSTABLE",
                    "verifier": self.verifier,
                }
        # DATA_SYNC / FILE_SYNC: straight to disk, outside the state lock
        with self.lock:
            self.requests += 1
            self.writes += 1
            gen = self.generation
        if not self._disk_write({block_no: data}, gen=gen):
            # reset/reboot stole the generation before our write pass
            raise ExportReset("export reset during WRITE")
        with self.lock:
            self.syncs += 1
            self.blocks_flushed += 1
            verifier = self.verifier
        return {
            "block_no": block_no,
            "committed": "FILE_SYNC",
            "verifier": verifier,
        }

    async def commit(self, from_block: int, to_block: int) -> tuple[int, dict]:
        """Queue this COMMIT into the next shared flush round and await it."""
        loop = asyncio.get_running_loop()
        future: asyncio.Future = loop.create_future()
        with self.lock:
            self.requests += 1
            self.commits += 1
            self._job_seq += 1
            job = CommitJob(self._job_seq, from_block, to_block, loop, future)
            self._pending_jobs[job.seq] = job
            if self._task is None:
                self._task = loop.create_task(self._flush_loop())
        result = await future
        status = 200 if result["status"] == "ok" else 503
        with self.lock:
            if status == 200:
                self.commits_ok += 1
            else:
                self.commits_failed += 1
        return status, result

    async def _flush_loop(self) -> None:
        """Serve COMMIT waves until the queue drains.

        Each iteration snapshots the dirty blocks covered by the queued
        COMMITs, writes their union once, and fsyncs once.  Jobs arriving
        while a round is syncing are picked up by the next iteration.
        """
        try:
            while True:
                with self.lock:
                    if not self._pending_jobs:
                        self._task = None
                        self._round_deadline = None
                        return
                    self._task = asyncio.current_task()
                # Coalesce a burst that was issued back-to-back.  The wait is
                # measured from when the queue first went non-empty, so jobs
                # arriving mid-wait still join the same round.
                if MERGE_WINDOW_MS > 0:
                    with self.lock:
                        deadline = self._round_deadline
                    if deadline is None:
                        deadline = time.monotonic()
                        with self.lock:
                            self._round_deadline = deadline
                    delay = deadline + MERGE_WINDOW_MS / 1000 - time.monotonic()
                    if delay > 0:
                        await asyncio.sleep(delay)

                with self.lock:
                    jobs = sorted(
                        self._pending_jobs.values(), key=lambda j: j.seq
                    )
                    self._pending_jobs.clear()
                    self._round_deadline = None
                    self._round_seq += 1
                    round_id = self._round_seq
                    verifier = self.verifier
                    gen = self.generation
                    snap: dict[int, bytes] = {}
                    snap_ver: dict[int, int] = {}
                    for blk in self.dirty:
                        if any(
                            j.from_block <= blk < j.to_block for j in jobs
                        ):
                            snap[blk] = self.dirty[blk]
                            snap_ver[blk] = self._dirty_ver[blk]
                    fail = bool(snap) and self._fail_flushes > 0
                    if fail:
                        self._fail_flushes -= 1
                    delay_ms = self.flush_delay_ms
                    self.rounds += 1
                    self.flushing = bool(snap)

                if snap:
                    error: Exception | None = None
                    ok_pass = True
                    if fail:  # simulated EIO before the write pass
                        try:
                            if delay_ms:
                                await asyncio.sleep(delay_ms / 1000)
                        except Exception as exc:  # pragma: no cover
                            error = exc
                        else:
                            error = OSError("injected disk I/O error")
                    else:
                        try:
                            # one state, one write pass, one fsync for the wave
                            ok_pass = await asyncio.to_thread(
                                self._disk_write, snap, delay_ms, gen
                            )
                        except Exception as exc:  # noqa: BLE001 - retryable
                            error = exc
                    with self.lock:
                        self.flushing = False
                        if error is not None:
                            self.failed_rounds += 1
                            results = {
                                j.seq: self._job_result(
                                    j, round_id, verifier, "error", [], error
                                )
                                for j in jobs
                            }
                        elif not ok_pass:
                            # a reset/reboot landed mid-sync: those bytes must
                            # not be reported as persisted
                            self.failed_rounds += 1
                            results = {
                                j.seq: self._job_result(
                                    j,
                                    round_id,
                                    verifier,
                                    "error",
                                    [],
                                    OSError("export reset during COMMIT"),
                                )
                                for j in jobs
                            }
                        else:
                            self.syncs += 1
                            self.blocks_flushed += len(snap)
                            persisted: list[int] = []
                            for blk in snap:
                                if self._dirty_ver.get(blk) != snap_ver[blk]:
                                    # newer UNSTABLE write arrived mid-sync:
                                    # bytes on disk are stale, keep it dirty
                                    self.deferred_writes += 1
                                    continue
                                self.dirty.pop(blk, None)
                                self._dirty_ver.pop(blk, None)
                                persisted.append(blk)
                            persisted.sort()
                            results = {
                                j.seq: self._job_result(
                                    j,
                                    round_id,
                                    verifier,
                                    "ok",
                                    persisted,
                                    None,
                                )
                                for j in jobs
                            }
                else:
                    # Nothing dirty in the COMMITed ranges: no sync needed.
                    with self.lock:
                        self.flushing = False
                        self.empty_rounds += 1
                        results = {
                            j.seq: self._job_result(
                                j, round_id, verifier, "ok", [], None
                            )
                            for j in jobs
                        }

                for job in jobs:
                    if job.future.done():
                        continue
                    result = results[job.seq]
                    if job.loop is asyncio.get_running_loop():
                        job.future.set_result(result)
                    else:  # pragma: no cover - defensive
                        job.loop.call_soon_threadsafe(
                            job.future.set_result, result
                        )
        finally:
            with self.lock:
                self.flushing = False
                self._task = None

    # caller must hold self.lock; snapdirty is self.dirty at report time
    def _job_result(
        self,
        job: CommitJob,
        round_id: int,
        verifier: str,
        status: str,
        persisted_blocks: list[int],
        exc: Exception | None,
    ) -> dict:
        persisted = [
            b
            for b in persisted_blocks
            if job.from_block <= b < job.to_block
        ]
        deferred = [
            b
            for b in sorted(self.dirty)
            if job.from_block <= b < job.to_block
        ]
        result = {
            "from_block": job.from_block,
            "to_block": job.to_block,
            "status": status,
            "persisted": persisted,
            "deferred": deferred if status == "ok" else [],
            "round_id": round_id,
            "verifier": verifier,
            "retryable": status == "error",
        }
        if exc is not None:
            result["error"] = "EIO"
            result["detail"] = str(exc)
        return result

    def read(self, from_block: int, to_block: int) -> bytes:
        with self.lock:
            self.requests += 1
            self.reads += 1
        start = from_block * self.block_size
        length = (to_block - from_block) * self.block_size
        with self.io_lock:
            with open(self.path, "rb") as f:
                f.seek(start)
                data = f.read(length)
        return data.ljust(length, b"\x00")  # never-written tail reads as zeros

    def restart(self) -> dict:
        with self.lock:
            dropped = sorted(self.dirty)
            self.dirty.clear()  # uncommitted writes are lost
            self._dirty_ver.clear()
            self.verifier = new_verifier()  # new boot -> new write verifier
            self.generation += 1
            self.boot += 1
            return {
                "boot": self.boot,
                "verifier": self.verifier,
                "dropped_unstable_blocks": dropped,
            }

    def reset(self) -> dict:
        """Format the disk (truncate export, drop dirty). Not a reboot.

        Takes io_lock -> lock, the same order as a disk write pass, so it
        serialises against in-flight rounds instead of interleaving with them.
        """
        with self.io_lock, self.lock:
            self.dirty.clear()
            self._dirty_ver.clear()
            self.generation += 1
            with open(self.path, "wb"):
                pass
            return {"truncated": True, "verifier": self.verifier}

    def faults(self, fail_next_rounds: int, flush_delay_ms: int) -> dict:
        with self.lock:
            self._fail_flushes = fail_next_rounds
            self.flush_delay_ms = flush_delay_ms
            return {
                "fail_next_rounds": self._fail_flushes,
                "flush_delay_ms": self.flush_delay_ms,
            }

    def stats(self) -> dict:
        with self.lock:
            return {
                "boot": self.boot,
                "verifier": self.verifier,
                "block_size": self.block_size,
                "data_file": str(self.path),
                "generation": self.generation,
                "requests": self.requests,
                "writes": self.writes,
                "commits": self.commits,
                "commits_ok": self.commits_ok,
                "commits_failed": self.commits_failed,
                "reads": self.reads,
                "syncs": self.syncs,  # successful fsyncs
                "blocks_flushed": self.blocks_flushed,
                "rounds": self.rounds,
                "round_id": self._round_seq,
                "failed_rounds": self.failed_rounds,
                "empty_rounds": self.empty_rounds,
                "deferred_writes": self.deferred_writes,
                "pending_commits": len(self._pending_jobs),
                "flushing": self.flushing,
                "dirty_blocks": sorted(self.dirty),
            }


server = NFSServer(DATA_FILE, BLOCK_SIZE)
app = FastAPI(title="NFSv3 write-back drill (single-file export)")


class WriteReq(BaseModel):
    block_no: int = Field(ge=0, lt=MAX_BLOCKS)
    data_hex: str
    stable_how: str = "UNSTABLE"


class CommitReq(BaseModel):
    from_block: int = Field(ge=0)
    to_block: int = Field(gt=0, le=MAX_BLOCKS)


class FaultReq(BaseModel):
    fail_next_rounds: int = Field(default=0, ge=0, le=100)
    flush_delay_ms: int = Field(default=0, ge=0, le=60_000)


@app.get("/")
def index() -> dict:
    return {
        "service": "NFSv3 write-back drill",
        "export": str(server.path),
        "block_size": server.block_size,
        "endpoints": [
            "POST /nfs/write",
            "POST /nfs/commit",
            "GET  /nfs/read",
            "POST /admin/restart",
            "POST /admin/reset",
            "POST /admin/faults",
            "GET  /stats",
            "POST /exercise/run",
        ],
    }


@app.post("/nfs/write")
def nfs_write(req: WriteReq) -> dict:
    if req.stable_how not in STABLE_HOWS:
        raise HTTPException(
            422, f"stable_how must be one of {sorted(STABLE_HOWS)}"
        )
    try:
        data = bytes.fromhex(req.data_hex)
    except ValueError:
        raise HTTPException(422, "data_hex is not valid hex")
    if len(data) != server.block_size:
        raise HTTPException(
            422,
            f"fixed-size blocks only: need {server.block_size} bytes, "
            f"got {len(data)}",
        )
    try:
        return server.write(req.block_no, data, req.stable_how)
    except ExportReset as exc:
        return JSONResponse(
            status_code=503,
            content={
                "block_no": req.block_no,
                "committed": "UNSTABLE",
                "retryable": True,
                "error": str(exc),
            },
        )


@app.post("/nfs/commit")
async def nfs_commit(req: CommitReq):
    if req.from_block >= req.to_block:
        raise HTTPException(422, "from_block must be < to_block")
    status, body = await server.commit(req.from_block, req.to_block)
    return JSONResponse(status_code=status, content=body)


@app.get("/nfs/read")
def nfs_read(
    from_block: int = Query(ge=0),
    to_block: int = Query(gt=0, le=MAX_BLOCKS),
) -> dict:
    if from_block >= to_block:
        raise HTTPException(422, "from_block must be < to_block")
    data = server.read(from_block, to_block)
    return {
        "from_block": from_block,
        "to_block": to_block,
        "data_hex": data.hex(),
    }


@app.post("/admin/restart")
def admin_restart() -> dict:
    return server.restart()


@app.post("/admin/reset")
def admin_reset() -> dict:
    return server.reset()


@app.get("/admin/faults")
def get_faults() -> dict:
    return {
        "fail_next_rounds": server._fail_flushes,
        "flush_delay_ms": server.flush_delay_ms,
    }


@app.post("/admin/faults")
def set_faults(req: FaultReq) -> dict:
    """Test hook: make the next N COMMIT rounds fail (retryable EIO) and/or
    slow every disk write pass down, to observe coalescing and mid-sync writes."""
    return server.faults(req.fail_next_rounds, req.flush_delay_ms)


@app.get("/stats")
def get_stats() -> dict:
    return server.stats()


# --------------------------------------------------------------------------
# /exercise/run: end-to-end client drill over the public HTTP endpoints
# (through an in-process ASGI transport, same paths the Swagger UI uses).
# --------------------------------------------------------------------------


def _bytes(seed: int, count: int) -> list[bytes]:
    """Deterministic block contents for the non-/docs phases."""
    return [
        bytes((seed + i * 7 + k * 31) % 256 for k in range(BLOCK_SIZE))
        for i in range(count)
    ]


def _stats_delta(a: dict, b: dict) -> dict:
    keys = (
        "requests",
        "writes",
        "commits",
        "reads",
        "syncs",
        "blocks_flushed",
        "rounds",
        "failed_rounds",
        "deferred_writes",
    )
    return {k: b[k] - a[k] for k in keys}


async def _write(c, block: int, data: bytes) -> dict:
    return (
        await c.post(
            "/nfs/write",
            json={
                "block_no": block,
                "data_hex": data.hex(),
                "stable_how": "UNSTABLE",
            },
        )
    ).json()


async def _commit(c, a: int, b: int) -> tuple[int, dict]:
    r = await c.post(
        "/nfs/commit", json={"from_block": a, "to_block": b}
    )
    return r.status_code, r.json()


async def _read_blocks(c, a: int, b: int) -> list[bytes]:
    r = (
        await c.get(
            "/nfs/read", params={"from_block": a, "to_block": b}
        )
    ).json()
    raw = bytes.fromhex(r["data_hex"])
    return [
        raw[i * BLOCK_SIZE : (i + 1) * BLOCK_SIZE] for i in range(b - a)
    ]


async def _wait_flushing(c, before_round: int) -> dict:
    """Wait until a new COMMIT round is in its disk-sync window."""
    for _ in range(200):
        s = (await c.get("/stats")).json()
        if s["flushing"] and s["round_id"] > before_round:
            return s
        await asyncio.sleep(0.01)
    raise RuntimeError("flush round never entered its sync window")


@app.post("/exercise/run")
async def exercise_run() -> dict:
    """Full drill against the public endpoints:

    1. restart drill: write /docs as UNSTABLE blocks, simulate a reboot, flush
       in two ranges, rewrite stale blocks, release only persisted ones.
    2. burst merge: 4 overlapping COMMITs fired together -> 1 round, 1 fsync,
       each overlapping block written once.
    3. idle lone COMMIT: still completes, with exactly one sync.
    4. queued during sync: COMMITs arriving while a round syncs join the next
       round and share its single fsync.
    5. write during sync: a new UNSTABLE write to an in-flight block is
       accepted, reported as deferred, and persisted by the next COMMIT.
    6. failed flush: concurrent COMMITs all fail retryably, dirty blocks stay
       put (a newer write wins), retry succeeds with one fsync.
    7. read the whole disk back and compare with the sources.
    """
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://nfsdrill"
    ) as c:
        stats0 = (await c.get("/stats")).json()
        await c.post("/admin/reset")  # clean disk so verification is honest

        # ---- 1. restart drill -------------------------------------------
        src = (await c.get("/docs")).content
        n = max(2, -(-len(src) // BLOCK_SIZE))  # ceil, at least 2 blocks
        src_padded = src.ljust(n * BLOCK_SIZE, b"\x00")
        pending: dict[int, dict] = {}  # block_no -> {data, verifier}
        for i in range(n):
            blk = src_padded[i * BLOCK_SIZE : (i + 1) * BLOCK_SIZE]
            w = await _write(c, i, blk)
            pending[i] = {"data": blk, "verifier": w["verifier"]}
        verifier_before = pending[0]["verifier"]

        rst = (await c.post("/admin/restart")).json()
        verifier_after = rst["verifier"]

        mid = n // 2
        segments = [(0, mid), (mid, n)]
        known_verifier = verifier_before
        seg_reports = []
        rewritten_all: list[int] = []
        released_all: list[int] = []
        for a, b in segments:
            _, c1 = await _commit(c, a, b)
            commit_verifier = c1["verifier"]
            verifier_changed = commit_verifier != known_verifier
            known_verifier = commit_verifier
            stale = [
                i
                for i in range(a, b)
                if i in pending and pending[i]["verifier"] != commit_verifier
            ]
            for i in stale:
                w = await _write(c, i, pending[i]["data"])
                pending[i]["verifier"] = w["verifier"]
            _, c2 = await _commit(c, a, b)
            persisted = sorted(c2["persisted"])
            released = sorted(i for i in persisted if i in pending)
            for i in released:
                del pending[i]
            rewritten_all.extend(stale)
            released_all.extend(released)
            if verifier_changed:
                note = (
                    "commit verifier changed -> restart detected at flush "
                    "time; rewrote every unconfirmed block in range"
                )
            elif stale:
                note = (
                    "commit verifier unchanged, but pending blocks still "
                    "carried the pre-restart write verifier -> rewrote them"
                )
            else:
                note = "no rewrite needed"
            seg_reports.append(
                {
                    "range": [a, b],
                    "commit_verifier_changed": verifier_changed,
                    "rewritten": stale,
                    "released": released,
                    "pending_after": sorted(pending),
                    "commit_rounds": [c1["round_id"], c2["round_id"]],
                    "note": note,
                }
            )

        # ---- 2. burst merge: overlapping COMMITs share one fsync --------
        batch_base = n
        batch_count = 8
        batch_blocks = _bytes(11, batch_count)
        for i, blk in enumerate(batch_blocks):
            await _write(c, batch_base + i, blk)
        burst_ranges = [
            (batch_base, batch_base + 3),
            (batch_base + 2, batch_base + 5),
            (batch_base + 4, batch_base + 7),
            (batch_base + 6, batch_base + 8),
        ]
        stats_before_burst = (await c.get("/stats")).json()
        burst_resp = await asyncio.gather(
            *[_commit(c, a, b) for a, b in burst_ranges]
        )
        stats_after_burst = (await c.get("/stats")).json()
        burst_bodies = [body for _, body in burst_resp]
        burst_status = [status for status, _ in burst_resp]
        burst_rounds = sorted({b["round_id"] for b in burst_bodies})
        burst_persisted = sorted(
            {blk for b in burst_bodies for blk in b["persisted"]}
        )
        burst_readback = await _read_blocks(
            c, batch_base, batch_base + batch_count
        )
        burst_ok = (
            all(s == 200 for s in burst_status)
            and len(burst_rounds) == 1
            and stats_after_burst["syncs"] - stats_before_burst["syncs"] == 1
            and stats_after_burst["blocks_flushed"]
            - stats_before_burst["blocks_flushed"]
            == batch_count
            and burst_persisted
            == list(range(batch_base, batch_base + batch_count))
            and burst_readback == batch_blocks
        )

        # ---- 3. idle lone COMMIT still completes with one sync ----------
        lone_base = batch_base + batch_count
        lone_block = _bytes(101, 1)[0]
        await _write(c, lone_base, lone_block)
        stats_before_lone = (await c.get("/stats")).json()
        lone_status, lone_body = await _commit(c, lone_base, lone_base + 1)
        stats_after_lone = (await c.get("/stats")).json()
        lone_read = (await _read_blocks(c, lone_base, lone_base + 1))[0]
        lone_ok = (
            lone_status == 200
            and lone_body["persisted"] == [lone_base]
            and stats_after_lone["rounds"] - stats_before_lone["rounds"] == 1
            and stats_after_lone["syncs"] - stats_before_lone["syncs"] == 1
            and stats_after_lone["pending_commits"] == 0
            and lone_read == lone_block
        )

        # ---- 4. COMMITs queued during a running sync share next fsync ---
        queue_base = lone_base + 1
        queue_blocks = _bytes(111, 3)
        for i, blk in enumerate(queue_blocks):
            await _write(c, queue_base + i, blk)
        await c.post("/admin/faults", json={"flush_delay_ms": 300})
        stats_before_queue = (await c.get("/stats")).json()
        first_task = asyncio.create_task(
            _commit(c, queue_base, queue_base + 1)
        )
        await _wait_flushing(c, stats_before_queue["round_id"])
        # Both arrive while the first COMMIT is flushing its block.
        queued_tasks = [
            asyncio.create_task(_commit(c, queue_base + 1, queue_base + 3)),
            asyncio.create_task(_commit(c, queue_base + 2, queue_base + 3)),
        ]
        first_resp = await first_task
        queued_resp = await asyncio.gather(*queued_tasks)
        await c.post("/admin/faults", json={"flush_delay_ms": 0})
        stats_after_queue = (await c.get("/stats")).json()
        queue_read = await _read_blocks(c, queue_base, queue_base + 3)
        queue_rounds = sorted({b["round_id"] for _, b in queued_resp})
        queued_ok = (
            first_resp[0] == 200
            and first_resp[1]["persisted"] == [queue_base]
            and all(s == 200 for s, _ in queued_resp)
            and len(queue_rounds) == 1
            and queue_rounds[0] > first_resp[1]["round_id"]
            and all(
                b["persisted"]
                == list(
                    range(
                        max(b["from_block"], queue_base + 1),
                        b["to_block"],
                    )
                )
                for _, b in queued_resp
            )
            and stats_after_queue["syncs"] - stats_before_queue["syncs"] == 2
            and stats_after_queue["blocks_flushed"]
            - stats_before_queue["blocks_flushed"] == 3
            and stats_after_queue["rounds"]
            - stats_before_queue["rounds"] == 2
            and queue_read == queue_blocks
        )
        queued_during_sync = {
            "first_commit": {
                "range": [queue_base, queue_base + 1],
                "http_status": first_resp[0],
                "round_id": first_resp[1]["round_id"],
                "persisted": first_resp[1]["persisted"],
            },
            "queued_commits": [
                {
                    "range": [b["from_block"], b["to_block"]],
                    "http_status": s,
                    "round_id": b["round_id"],
                    "persisted": b["persisted"],
                }
                for s, b in queued_resp
            ],
            "queued_round_ids": queue_rounds,
            "syncs": stats_after_queue["syncs"]
            - stats_before_queue["syncs"],
            "rounds": stats_after_queue["rounds"]
            - stats_before_queue["rounds"],
            "blocks_flushed": stats_after_queue["blocks_flushed"]
            - stats_before_queue["blocks_flushed"],
            "disk_matches": queue_read == queue_blocks,
            "ok": queued_ok,
        }

        # ---- 5. write during a sync: deferred, then persisted -----------
        eff_base = queue_base + 3
        old = _bytes(201, 1)[0]
        new = _bytes(202, 1)[0]
        await c.post("/admin/faults", json={"flush_delay_ms": 300})
        await _write(c, eff_base, old)
        before_sync_round = (await c.get("/stats")).json()["round_id"]
        commit_task = asyncio.create_task(_commit(c, eff_base, eff_base + 1))
        await _wait_flushing(c, before_sync_round)
        await _write(c, eff_base, new)  # arrives while old bytes are syncing
        status1, first = await commit_task
        await c.post("/admin/faults", json={"flush_delay_ms": 0})
        status2, second = await _commit(c, eff_base, eff_base + 1)
        eff_read = (await _read_blocks(c, eff_base, eff_base + 1))[0]
        sync_window = {
            "block": eff_base,
            "commit_status": status1,
            "persisted": first["persisted"],
            "deferred": first["deferred"],
            "round_id": first["round_id"],
            "new_write_accepted": True,
            "second_commit_status": status2,
            "second_commit_persisted": second["persisted"],
            "second_commit_round_id": second["round_id"],
            "disk_has_new_data": eff_read == new,
        }
        sync_window_ok = (
            status1 == 200
            and first["persisted"] == []
            and first["deferred"] == [eff_base]
            and status2 == 200
            and second["persisted"] == [eff_base]
            and eff_read == new
        )

        # ---- 4. failed flush: all COMMITs fail, dirty survives, retry ---
        fail_base = eff_base + 1
        old_keep = _bytes(211, 1)[0]
        old_retry = _bytes(212, 1)[0]
        new_retry = _bytes(213, 1)[0]
        await _write(c, fail_base, old_keep)
        await _write(c, fail_base + 1, old_retry)
        await c.post(
            "/admin/faults",
            json={"fail_next_rounds": 1, "flush_delay_ms": 250},
        )
        fail_ranges = [
            (fail_base, fail_base + 2),
            (fail_base + 1, fail_base + 2),
        ]
        before_fail_round = (await c.get("/stats")).json()["round_id"]
        fail_tasks = [
            asyncio.create_task(_commit(c, a, b)) for a, b in fail_ranges
        ]
        await _wait_flushing(c, before_fail_round)
        await _write(c, fail_base, new_retry)  # newer bytes, un-overwritten peer
        fail_resp = await asyncio.gather(*fail_tasks)
        await c.post(
            "/admin/faults",
            json={"fail_next_rounds": 0, "flush_delay_ms": 0},
        )
        dirty_after_failure = (await c.get("/stats")).json()["dirty_blocks"]
        retry_resp = await asyncio.gather(
            *[_commit(c, a, b) for a, b in fail_ranges]
        )
        retry_bodies = [body for _, body in retry_resp]
        retry_persisted = sorted(
            {blk for b in retry_bodies for blk in b["persisted"]}
        )
        fail_read = await _read_blocks(c, fail_base, fail_base + 2)
        failure_retry = {
            "ranges": [list(r) for r in fail_ranges],
            "failed_commits": [
                {
                    "range": [a, b],
                    "http_status": status,
                    "status": body["status"],
                    "retryable": body["retryable"],
                    "persisted": body["persisted"],
                    "round_id": body["round_id"],
                    "error": body.get("error"),
                }
                for (a, b), (status, body) in zip(fail_ranges, fail_resp)
            ],
            "dirty_after_failure": dirty_after_failure,
            "retry_statuses": [status for status, _ in retry_resp],
            "retry_persisted": retry_persisted,
            "retry_round_ids": sorted(
                {b["round_id"] for b in retry_bodies}
            ),
            "disk_has_newer_bytes": fail_read[0] == new_retry,
            "disk_has_unoverwritten_bytes": fail_read[1] == old_retry,
        }
        failure_retry_ok = (
            all(status == 503 for status, _ in fail_resp)
            and all(body["retryable"] for _, body in fail_resp)
            and all(body["persisted"] == [] for _, body in fail_resp)
            and dirty_after_failure == [fail_base, fail_base + 1]
            and all(status == 200 for status, _ in retry_resp)
            and retry_persisted == [fail_base, fail_base + 1]
            and fail_read[0] == new_retry
            and fail_read[1] == old_retry
            and len({b["round_id"] for b in retry_bodies}) == 1
        )

        # ---- 5. final read-back -----------------------------------------
        total_blocks = fail_base + 2
        whole = await _read_blocks(c, 0, total_blocks)
        expected = list(
            [src_padded[i * BLOCK_SIZE : (i + 1) * BLOCK_SIZE] for i in range(n)]
        )
        expected += batch_blocks + [lone_block] + queue_blocks
        expected += [new, new_retry, old_retry]
        mismatch_at = next(
            (i for i in range(total_blocks) if whole[i] != expected[i]), None
        )
        stats1 = (await c.get("/stats")).json()

    return {
        "source": "/docs",
        "source_bytes": len(src),
        "block_size": BLOCK_SIZE,
        "blocks_total": total_blocks,
        "write_verifier": {
            "before_restart": verifier_before,
            "after_restart": verifier_after,
        },
        "restart": {
            "boot": rst["boot"],
            "dropped_unstable_blocks": rst["dropped_unstable_blocks"],
        },
        "phase_restart": {
            "segments": seg_reports,
            "rewritten_blocks": rewritten_all,
            "released_blocks": released_all,
        },
        "phase_burst_merge": {
            "ranges": [list(r) for r in burst_ranges],
            "commits": [
                {
                    "range": [body["from_block"], body["to_block"]],
                    "http_status": status,
                    "round_id": body["round_id"],
                    "persisted": body["persisted"],
                    "deferred": body["deferred"],
                }
                for (status, body) in burst_resp
            ],
            "commits_merged": len(burst_ranges),
            "round_ids": burst_rounds,
            "syncs": stats_after_burst["syncs"]
            - stats_before_burst["syncs"],
            "blocks_in_ranges": sum(b - a for a, b in burst_ranges),
            "blocks_flushed": stats_after_burst["blocks_flushed"]
            - stats_before_burst["blocks_flushed"],
            "persisted_blocks": burst_persisted,
            "disk_matches": burst_readback == batch_blocks,
            "ok": burst_ok,
        },
        "phase_idle_lone_commit": {
            "block": lone_base,
            "http_status": lone_status,
            "round_id": lone_body["round_id"],
            "persisted": lone_body["persisted"],
            "syncs": stats_after_lone["syncs"]
            - stats_before_lone["syncs"],
            "pending_commits_after": stats_after_lone["pending_commits"],
            "disk_matches": lone_read == lone_block,
            "ok": lone_ok,
        },
        "phase_queued_during_sync": {**queued_during_sync, "ok": queued_ok},
        "phase_write_during_sync": {**sync_window, "ok": sync_window_ok},
        "phase_failed_flush": {**failure_retry, "ok": failure_retry_ok},
        "stats_delta": _stats_delta(stats0, stats1),
        "disk_matches_source": mismatch_at is None,
        "first_mismatch_block": mismatch_at,
        "client_pending_after": sorted(pending),
        "server_dirty_after": stats1["dirty_blocks"],
        "all_phases_ok": bool(
            lone_ok
            and burst_ok
            and queued_ok
            and sync_window_ok
            and failure_retry_ok
            and mismatch_at is None
            and not pending
            and not stats1["dirty_blocks"]
        ),
    }
