import pytest
from sqlalchemy import func, select

from durable_flow.client import get_run, list_events, start_workflow
from durable_flow.context import ActivityError
from durable_flow.registry import RegistryError
from durable_flow.schema import tasks
from durable_flow.serialization import NotSerializable
from durable_flow.worker import Worker

pytestmark = pytest.mark.anyio


def order_workflow(reg, calls):
    @reg.activity()
    async def reserve_stock(order):
        calls.append("reserve_stock")
        return {"reservation": f"R-{order['id']}"}

    @reg.activity()
    async def charge_card(order):
        calls.append("charge_card")
        if order.get("declined"):
            raise ValueError("card declined")
        return {"charge": f"CH-{order['id']}"}

    @reg.workflow()
    async def place_order(ctx, order):
        r = await ctx.execute_activity("reserve_stock", order)
        c = await ctx.execute_activity(charge_card, order)
        return {**r, **c}


def types(engine, run_id):
    return [e["type"] for e in list_events(engine, run_id)]


async def test_start_records_run_event_and_task(engine, reg):
    order_workflow(reg, [])
    run_id = start_workflow(engine, "place_order", {"id": 1}, registry=reg)
    assert get_run(engine, run_id)["status"] == "pending"
    assert types(engine, run_id) == ["WorkflowStarted"]
    with engine.connect() as conn:
        assert conn.scalar(select(func.count()).select_from(tasks)) == 1


async def test_start_rejects_unknown_workflow_and_non_json_input(engine, reg):
    order_workflow(reg, [])
    with pytest.raises(RegistryError):
        start_workflow(engine, "nope", {}, registry=reg)
    with pytest.raises(NotSerializable):
        start_workflow(engine, "place_order", {"when": object()}, registry=reg)


async def test_happy_path_records_full_history(engine, reg):
    calls = []
    order_workflow(reg, calls)
    run_id = start_workflow(engine, "place_order", {"id": 7}, registry=reg)

    assert await Worker(engine, reg).run_once() == run_id
    run = get_run(engine, run_id)
    assert run["status"] == "completed"
    assert run["result"] == {"reservation": "R-7", "charge": "CH-7"}
    assert calls == ["reserve_stock", "charge_card"]

    history = list_events(engine, run_id)
    assert [e["seq"] for e in history] == list(range(1, len(history) + 1))  # gap-free
    assert [e["type"] for e in history] == [
        "WorkflowStarted",
        "ActivityScheduled", "ActivityCompleted",
        "ActivityScheduled", "ActivityCompleted",
        "WorkflowCompleted",
    ]
    with engine.connect() as conn:
        assert conn.scalar(select(func.count()).select_from(tasks)) == 0


async def test_activity_failure_fails_the_run(engine, reg):
    order_workflow(reg, [])
    run_id = start_workflow(engine, "place_order", {"id": 1, "declined": True}, registry=reg)
    await Worker(engine, reg).run_once()

    run = get_run(engine, run_id)
    assert run["status"] == "failed" and "card declined" in run["error"]
    history = list_events(engine, run_id)
    assert [e["type"] for e in history][-2:] == ["ActivityFailed", "WorkflowFailed"]
    assert history[-2]["payload"]["error_type"] == "ValueError"


async def test_workflow_can_catch_activity_error(engine, reg):
    @reg.activity()
    async def flaky(_):
        raise RuntimeError("boom")

    @reg.activity()
    async def fallback(_):
        return "fallback used"

    @reg.workflow()
    async def resilient(ctx, _):
        try:
            return await ctx.execute_activity("flaky")
        except ActivityError as e:
            assert e.error_type == "RuntimeError"
            return await ctx.execute_activity("fallback")

    run_id = start_workflow(engine, "resilient", registry=reg)
    await Worker(engine, reg).run_once()
    assert get_run(engine, run_id)["result"] == "fallback used"


async def test_non_json_result_fails_the_run(engine, reg):
    @reg.workflow()
    async def bad(ctx, _):
        return {1, 2, 3}

    run_id = start_workflow(engine, "bad", registry=reg)
    await Worker(engine, reg).run_once()
    run = get_run(engine, run_id)
    assert run["status"] == "failed" and run["error"].startswith("NotSerializable")


async def test_run_until_idle_drains_the_queue(engine, reg):
    order_workflow(reg, [])
    ids = [start_workflow(engine, "place_order", {"id": i}, registry=reg) for i in range(5)]
    assert await Worker(engine, reg).run_until_idle() == 5
    assert {get_run(engine, i)["status"] for i in ids} == {"completed"}
    assert await Worker(engine, reg).run_once() is None
