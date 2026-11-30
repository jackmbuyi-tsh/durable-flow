"""The object a workflow uses to call activities.

Today every activity call is executed and recorded (ActivityScheduled, then
ActivityCompleted or ActivityFailed). There is no replay yet: if a run is
picked up again after a crash, it starts over and activities that already ran
will run a second time. Deterministic replay is the next piece of work.
"""

from __future__ import annotations

import traceback
import uuid
from typing import Any

from sqlalchemy import Engine

from durable_flow.events import EventType, append_event
from durable_flow.registry import ActivityFn, Registry
from durable_flow.serialization import ensure_json


class ActivityError(Exception):
    """Raised inside the workflow when an activity fails."""

    def __init__(self, activity: str, error_type: str, message: str) -> None:
        super().__init__(f"activity '{activity}' failed: {error_type}: {message}")
        self.activity = activity
        self.error_type = error_type
        self.message = message


class WorkflowContext:
    def __init__(self, engine: Engine, registry: Registry, run_id: uuid.UUID, workflow_name: str) -> None:
        self._engine = engine
        self._registry = registry
        self.run_id = run_id
        self.workflow_name = workflow_name
        self._activity_counter = 0

    async def execute_activity(self, activity: ActivityFn | str, arg: Any = None) -> Any:
        name = self._registry.activity_name(activity)
        fn = self._registry.activities[name]
        self._activity_counter += 1
        activity_id = self._activity_counter
        arg = ensure_json(arg, f"input of activity '{name}'")

        with self._engine.begin() as conn:
            append_event(conn, self.run_id, EventType.ACTIVITY_SCHEDULED,
                         {"activity_id": activity_id, "name": name, "input": arg})
        try:
            result = await fn(arg)
            result = ensure_json(result, f"result of activity '{name}'")
        except Exception as exc:  # noqa: BLE001 - every failure is recorded
            with self._engine.begin() as conn:
                append_event(conn, self.run_id, EventType.ACTIVITY_FAILED, {
                    "activity_id": activity_id,
                    "name": name,
                    "error_type": type(exc).__name__,
                    "message": str(exc),
                    "traceback": traceback.format_exc(limit=5),
                })
            raise ActivityError(name, type(exc).__name__, str(exc)) from exc

        with self._engine.begin() as conn:
            append_event(conn, self.run_id, EventType.ACTIVITY_COMPLETED,
                         {"activity_id": activity_id, "name": name, "result": result})
        return result
