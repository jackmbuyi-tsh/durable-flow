"""CLI.

  python -m durable_flow init-db                 create tables
  python -m durable_flow demo                    run the order example once
  python -m durable_flow events <run-id>         print a run's event history
"""

from __future__ import annotations

import argparse
import asyncio
import uuid

from durable_flow.client import get_run, list_events, start_workflow
from durable_flow.db import create_schema, get_engine
from durable_flow.registry import Registry
from durable_flow.worker import Worker


def demo_registry() -> Registry:
    reg = Registry()

    @reg.activity()
    async def reserve_stock(order: dict) -> dict:
        return {"reservation": f"R-{order['order_id']}"}

    @reg.activity()
    async def charge_card(order: dict) -> dict:
        return {"charge": f"CH-{order['order_id']}", "amount": order["amount"]}

    @reg.activity()
    async def send_confirmation(order: dict) -> str:
        return f"email sent for {order['order_id']}"

    @reg.workflow()
    async def place_order(ctx, order: dict) -> dict:
        reservation = await ctx.execute_activity("reserve_stock", order)
        charge = await ctx.execute_activity("charge_card", order)
        await ctx.execute_activity("send_confirmation", order)
        return {**reservation, **charge}

    return reg


async def _demo() -> None:
    engine = get_engine()
    create_schema(engine)
    reg = demo_registry()
    run_id = start_workflow(engine, "place_order", {"order_id": "1001", "amount": 4999}, registry=reg)
    await Worker(engine, reg).run_until_idle()
    run = get_run(engine, run_id)
    print(f"run {run_id}: {run['status']} -> {run['result']}")
    for e in list_events(engine, run_id):
        print(f"  {e['seq']:>3}  {e['type']:<20} {e['payload']}")


def main() -> None:
    parser = argparse.ArgumentParser(prog="durable-flow")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init-db")
    sub.add_parser("demo")
    ev = sub.add_parser("events")
    ev.add_argument("run_id")
    args = parser.parse_args()

    if args.command == "init-db":
        create_schema(get_engine())
        print("tables created")
    elif args.command == "demo":
        asyncio.run(_demo())
    elif args.command == "events":
        for e in list_events(get_engine(), uuid.UUID(args.run_id)):
            print(f"{e['seq']:>3}  {e['type']:<20} {e['payload']}")


if __name__ == "__main__":
    main()
