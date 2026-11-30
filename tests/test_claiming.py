import threading
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import update

from durable_flow.client import get_run, list_events, start_workflow
from durable_flow.schema import tasks
from durable_flow.worker import Worker

pytestmark = pytest.mark.anyio


def noop_workflow(reg):
    @reg.workflow()
    async def noop(ctx, arg):
        return arg


def expire_leases(engine):
    with engine.begin() as conn:
        conn.execute(update(tasks).values(locked_until=datetime.now(timezone.utc) - timedelta(seconds=1)))


async def test_concurrent_workers_never_claim_the_same_run(engine, reg):
    noop_workflow(reg)
    ids = {start_workflow(engine, "noop", i, registry=reg) for i in range(40)}
    claimed: list = []
    lock = threading.Lock()

    def worker_loop(n):
        w = Worker(engine, reg, worker_id=f"w{n}")
        while (run_id := w.claim()) is not None:
            with lock:
                claimed.append(run_id)

    threads = [threading.Thread(target=worker_loop, args=(n,)) for n in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(claimed) == len(set(claimed)) == 40
    assert set(claimed) == ids


async def test_locked_task_is_not_claimable_until_lease_expires(engine, reg):
    noop_workflow(reg)
    run_id = start_workflow(engine, "noop", 1, registry=reg)
    a = Worker(engine, reg, worker_id="a", lease_seconds=60)
    b = Worker(engine, reg, worker_id="b", lease_seconds=60)

    assert a.claim() == run_id
    assert b.claim() is None
    expire_leases(engine)
    assert b.claim() == run_id


async def test_worker_that_lost_its_lease_cannot_finish_the_run(engine, reg):
    noop_workflow(reg)
    run_id = start_workflow(engine, "noop", "x", registry=reg)
    a = Worker(engine, reg, worker_id="a", lease_seconds=60)
    b = Worker(engine, reg, worker_id="b", lease_seconds=60)

    assert a.claim() == run_id
    expire_leases(engine)
    assert b.claim() == run_id

    a._finish(run_id, ok=True, result="from a")  # stale worker
    assert get_run(engine, run_id)["status"] == "running"
    b._finish(run_id, ok=True, result="from b")
    assert get_run(engine, run_id)["result"] == "from b"
    assert [e["type"] for e in list_events(engine, run_id)].count("WorkflowCompleted") == 1


class Crash(BaseException):
    """Simulates the worker process dying (not a normal exception the engine would record)."""


@pytest.mark.xfail(strict=True, reason="Planned work: deterministic replay. Without it, a re-claimed run repeats completed activities.")
async def test_completed_activity_does_not_run_again_after_crash(engine, reg):
    charges = []
    crash = {"on": True}

    @reg.activity()
    async def charge_card(order):
        charges.append(order["id"])
        return "charged"

    @reg.activity()
    async def ship(order):
        if crash["on"]:
            raise Crash()
        return "shipped"

    @reg.workflow()
    async def checkout(ctx, order):
        await ctx.execute_activity("charge_card", order)
        return await ctx.execute_activity("ship", order)

    run_id = start_workflow(engine, "checkout", {"id": 1}, registry=reg)
    with pytest.raises(Crash):
        await Worker(engine, reg, worker_id="a").run_once()

    crash["on"] = False
    expire_leases(engine)
    await Worker(engine, reg, worker_id="b").run_once()

    assert get_run(engine, run_id)["status"] == "completed"
    assert charges == [1]  # the customer must be charged exactly once
