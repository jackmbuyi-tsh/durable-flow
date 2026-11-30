"""Registering workflows and activities by name.

A workflow is an async function `(ctx, input) -> result` that only does
orchestration: it calls activities through `ctx` and makes decisions.
An activity is an async function `(input) -> result` that does the real side
effect (charge a card, send an email). Inputs and results must be JSON values.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

WorkflowFn = Callable[..., Awaitable[Any]]
ActivityFn = Callable[[Any], Awaitable[Any]]


class RegistryError(Exception):
    pass


@dataclass
class Registry:
    workflows: dict[str, WorkflowFn] = field(default_factory=dict)
    activities: dict[str, ActivityFn] = field(default_factory=dict)

    def workflow(self, name: str | None = None) -> Callable[[WorkflowFn], WorkflowFn]:
        def decorator(fn: WorkflowFn) -> WorkflowFn:
            key = name or fn.__name__
            if key in self.workflows:
                raise RegistryError(f"workflow '{key}' is already registered")
            self.workflows[key] = fn
            fn.__df_name__ = key  # type: ignore[attr-defined]
            return fn

        return decorator

    def activity(self, name: str | None = None) -> Callable[[ActivityFn], ActivityFn]:
        def decorator(fn: ActivityFn) -> ActivityFn:
            key = name or fn.__name__
            if key in self.activities:
                raise RegistryError(f"activity '{key}' is already registered")
            self.activities[key] = fn
            fn.__df_name__ = key  # type: ignore[attr-defined]
            return fn

        return decorator

    def get_workflow(self, name: str) -> WorkflowFn:
        try:
            return self.workflows[name]
        except KeyError:
            raise RegistryError(f"unknown workflow '{name}'") from None

    def activity_name(self, fn_or_name: ActivityFn | str) -> str:
        name = fn_or_name if isinstance(fn_or_name, str) else getattr(fn_or_name, "__df_name__", None)
        if not name or name not in self.activities:
            raise RegistryError(f"unknown activity '{fn_or_name}'")
        return name


default_registry = Registry()
workflow = default_registry.workflow
activity = default_registry.activity
