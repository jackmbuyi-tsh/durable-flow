"""Event types and the append-only event log."""

from __future__ import annotations

import uuid
from enum import StrEnum
from typing import Any

from sqlalchemy import Connection, func, insert, select

from durable_flow.schema import events


class EventType(StrEnum):
    WORKFLOW_STARTED = "WorkflowStarted"
    ACTIVITY_SCHEDULED = "ActivityScheduled"
    ACTIVITY_COMPLETED = "ActivityCompleted"
    ACTIVITY_FAILED = "ActivityFailed"
    WORKFLOW_COMPLETED = "WorkflowCompleted"
    WORKFLOW_FAILED = "WorkflowFailed"


def append_event(conn: Connection, run_id: uuid.UUID, type: EventType, payload: dict[str, Any]) -> int:
    """Append one event and return its sequence number (1-based, gap-free per run).

    Callers must hold the run's task lease (or be creating the run) so only one
    writer appends to a run at a time; the unique (run_id, seq) constraint is
    the safety net if that assumption is ever broken.
    """
    seq = (conn.scalar(select(func.max(events.c.seq)).where(events.c.run_id == run_id)) or 0) + 1
    conn.execute(insert(events).values(run_id=run_id, seq=seq, type=type.value, payload=payload))
    return seq


def load_events(conn: Connection, run_id: uuid.UUID) -> list[dict[str, Any]]:
    rows = conn.execute(
        select(events.c.seq, events.c.type, events.c.payload, events.c.created_at)
        .where(events.c.run_id == run_id)
        .order_by(events.c.seq)
    ).all()
    return [{"seq": r.seq, "type": r.type, "payload": r.payload, "created_at": r.created_at} for r in rows]
