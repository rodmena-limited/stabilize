"""The values that the input mapping of a HighwayTask reads."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution


def merged_context(stage: StageExecution) -> dict[str, Any]:
    """The outputs of the ancestors, the closest one last, under the context of the stage itself."""
    merged: dict[str, Any] = {}
    try:
        for ancestor in reversed(stage.ancestors()):
            merged.update(ancestor.outputs or {})
    except (AttributeError, ValueError):
        pass
    merged.update(stage.context or {})
    return merged


def value_at(context: dict[str, Any], path: str) -> Any:
    """The value at a dotted path such as "body_json.artifact_id", or None where the path leads nowhere."""
    value: Any = context
    for part in path.split("."):
        if not isinstance(value, dict) or part not in value:
            return None
        value = value[part]
    return value
