"""Worker: claims queued runs and executes them.

Claiming uses SELECT ... FOR UPDATE SKIP LOCKED, so many workers can poll the
same table without taking the same run. A claimed task carries a lease
(locked_until). If the worker crashes, the lease expires and another worker
can claim the run.

What is NOT done yet (see README):
  - replay: a re-claimed run starts from scratch, so activities that already
    completed run again
  - lease renewal for long runs, timers, retries, compensation, versioning
"""

from __future__ import annotations

import asyncio
import socket
import traceback
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import Engine, delete, or_, select, update

from durable_flow.config import get_settings
from durable_flow.context import WorkflowContext
from durable_flow.events import EventType, append_event
from durable_flow.registry import Registry, default_registry
from durable_flow.schema import runs, tasks
from durable_flow.serialization import NotSerializable, ensure_json


def _now() -> datetime:
    return datetime.now(timezone.utc)


class Worker:
    def __init__(
        self,
        engine: Engine,
        registry: Registry = default_registry,
        *,
        worker_id: str | None = None,
        lease_seconds: float | None = None,
    ) -> None:
        self.engine = engine
        self.registry = registry
        self.worker_id = worker_id or f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"
        self.lease = timedelta(seconds=lease_seconds if lease_seconds is not None else get_settings().lease_seconds)

    def claim(self) -> uuid.UUID | None:
        """Claim one runnable task: available now, and either unlocked or with an expired lease."""
        now = _now()
        with self.engine.begin() as conn:
            row = conn.execute(
                select(tasks.c.id, tasks.c.run_id)
                .where(
                    tasks.c.available_at <= now,
                    or_(tasks.c.locked_until.is_(None), tasks.c.locked_until < now),
                )
                .order_by(tasks.c.available_at, tasks.c.id)
                .limit(1)
                .with_for_update(skip_locked=True)
            ).first()
            if row is None:
                return None
            conn.execute(
                update(tasks)
                .where(tasks.c.id == row.id)
                .values(locked_by=self.worker_id, locked_until=now + self.lease, attempts=tasks.c.attempts + 1)
            )
            conn.execute(update(runs).where(runs.c.id == row.run_id).values(status="running", updated_at=now))
            return row.run_id

    async def run_once(self) -> uuid.UUID | None:
        """Claim and execute at most one run. Returns its id, or None if nothing was runnable."""
        run_id = self.claim()
        if run_id is None:
            return None
        await self._execute(run_id)
        return run_id

    async def run_until_idle(self, max_runs: int = 1000) -> int:
        done = 0
        while done < max_runs and await self.run_once() is not None:
            done += 1
        return done

    async def run_forever(self, poll_interval: float | None = None) -> None:
        interval = poll_interval if poll_interval is not None else get_settings().poll_interval_seconds
        while True:
            if await self.run_once() is None:
                await asyncio.sleep(interval)

    async def _execute(self, run_id: uuid.UUID) -> None:
        with self.engine.connect() as conn:
            run = conn.execute(select(runs.c.workflow_name, runs.c.input).where(runs.c.id == run_id)).one()

        ctx = WorkflowContext(self.engine, self.registry, run_id, run.workflow_name)
        try:
            fn = self.registry.get_workflow(run.workflow_name)
            result = ensure_json(await fn(ctx, run.input), "workflow result")
        except NotSerializable as exc:
            self._finish(run_id, ok=False, error=str(exc), error_type="NotSerializable", tb="")
        except Exception as exc:  # noqa: BLE001 - every failure is recorded
            self._finish(run_id, ok=False, error=str(exc), error_type=type(exc).__name__,
                         tb=traceback.format_exc(limit=5))
        else:
            self._finish(run_id, ok=True, result=result)

    def _finish(self, run_id: uuid.UUID, *, ok: bool, result=None, error: str = "", error_type: str = "",
                tb: str = "") -> None:
        now = _now()
        with self.engine.begin() as conn:
            # Only the current lease holder may finish the run.
            owned = conn.execute(
                delete(tasks)
                .where(tasks.c.run_id == run_id, tasks.c.locked_by == self.worker_id)
                .returning(tasks.c.id)
            ).first()
            if owned is None:
                return  # lease lost to another worker; it now owns the run
            if ok:
                append_event(conn, run_id, EventType.WORKFLOW_COMPLETED, {"result": result})
                conn.execute(update(runs).where(runs.c.id == run_id)
                             .values(status="completed", result=result, updated_at=now))
            else:
                append_event(conn, run_id, EventType.WORKFLOW_FAILED,
                             {"error_type": error_type, "message": error, "traceback": tb})
                conn.execute(update(runs).where(runs.c.id == run_id)
                             .values(status="failed", error=f"{error_type}: {error}", updated_at=now))
