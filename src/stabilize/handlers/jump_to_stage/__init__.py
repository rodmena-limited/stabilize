"""JumpToStage handler package."""

from __future__ import annotations

from stabilize.handlers.jump_to_stage.handler import JumpToStageHandler
from stabilize.handlers.jump_to_stage.refused import DEFAULT_MAX_JUMPS

__all__ = [
    "DEFAULT_MAX_JUMPS",
    "JumpToStageHandler",
]
