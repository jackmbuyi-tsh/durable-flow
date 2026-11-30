import json
from typing import Any


class NotSerializable(TypeError):
    pass


def ensure_json(value: Any, what: str) -> Any:
    """Inputs and results are stored in the event log, so they must round-trip through JSON."""
    try:
        return json.loads(json.dumps(value))
    except (TypeError, ValueError) as exc:
        raise NotSerializable(f"{what} must be JSON-serializable: {exc}") from None
