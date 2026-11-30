"""Starting workflows and inspecting runs."""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import Engine, insert, select

from durable_flow.events import EventType, append_event, load_events
from durable_flow.registry import Registry, default_registry
from durable_flow.schema import runs, tasks
from durable_flow.serialization import ensure_json


def start_workflow(
    engine: Engine, workflow_name: str, input: Any = None, *, registry: Registry = default_registry
) -> uuid.UUID:
    """Create a run, record WorkflowStarted and queue it, all in one transaction."""
    registry.get_workflow(workflow_name)  # fail fast on unknown names
    input = ensure_json(input, "workflow input")
    run_id = uuid.uuid4()
    with engine.begin() as conn:
        conn.execute(insert(runs).values(id=run_id, workflow_name=workflow_name, status="pending", input=input))
        append_event(conn, run_id, EventType.WORKFLOW_STARTED, {"workflow": workflow_name, "input": input})
        conn.execute(insert(tasks).values(run_id=run_id))
    return run_id


def get_run(engine: Engine, run_id: uuid.UUID) -> dict[str, Any] | None:
    with engine.connect() as conn:
        row = conn.execute(select(runs).where(runs.c.id == run_id)).first()
    return dict(row._mapping) if row else None


def list_events(engine: Engine, run_id: uuid.UUID) -> list[dict[str, Any]]:
    with engine.connect() as conn:
        return load_events(conn, run_id)
