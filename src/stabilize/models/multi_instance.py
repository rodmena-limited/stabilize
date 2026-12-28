"""Multi-instance configuration for WCP-12 through WCP-15.

Defines how a stage spawns and synchronizes multiple parallel instances.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class MultiInstanceConfig:
    """Configuration for multi-instance stage execution.

    Supports several patterns:
    - WCP-12: count > 0, sync_on_complete=False (fire and forget)
    - WCP-13: count > 0, sync_on_complete=True (design-time known count)
    - WCP-14: count_from_context set, sync_on_complete=True (runtime known count)
    - WCP-15: allow_dynamic=True (count not known until last instance)

    Attributes:
        count: Fixed number of instances (0 means use count_from_context).
        count_from_context: Context key holding the instance count at runtime.
        sync_on_complete: Whether to wait for all instances before continuing.
        allow_dynamic: Whether new instances can be added during execution.
        collection_from_context: Context key holding items to iterate over.
        join_threshold: If set, continue after this many complete (N-of-M).
        cancel_remaining: Deprecated and refused by the builder; True raises NotImplementedError. Removed in 2.0.
        instance_type: The stage type dynamic instances are created with; a
            StageDefinitionBuilder registered for it supplies their tasks.
        max_concurrency: How many instances hold a slot at once (0 means no limit).
        instance_name_prefix: What the name of an instance created at run time starts with (WCP-14).
        item_context_key: The key under which such an instance receives its item.
    """

    count: int = 0
    count_from_context: str = ""
    sync_on_complete: bool = True
    allow_dynamic: bool = False
    collection_from_context: str = ""
    join_threshold: int = 0
    cancel_remaining: bool = False
    instance_type: str = ""
    max_concurrency: int = 0
    instance_name_prefix: str = ""
    item_context_key: str = "item"

    def to_dict(self) -> dict[str, Any]:
        """Serialize to dictionary."""
        return {
            "count": self.count,
            "count_from_context": self.count_from_context,
            "sync_on_complete": self.sync_on_complete,
            "allow_dynamic": self.allow_dynamic,
            "collection_from_context": self.collection_from_context,
            "join_threshold": self.join_threshold,
            "cancel_remaining": self.cancel_remaining,
            "instance_type": self.instance_type,
            "max_concurrency": self.max_concurrency,
            "instance_name_prefix": self.instance_name_prefix,
            "item_context_key": self.item_context_key,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> MultiInstanceConfig:
        """Deserialize from dictionary."""
        return cls(
            count=data.get("count", 0),
            count_from_context=data.get("count_from_context", ""),
            sync_on_complete=data.get("sync_on_complete", True),
            allow_dynamic=data.get("allow_dynamic", False),
            collection_from_context=data.get("collection_from_context", ""),
            join_threshold=data.get("join_threshold", 0),
            cancel_remaining=data.get("cancel_remaining", False),
            instance_type=str(data.get("instance_type", "") or ""),
            max_concurrency=int(data.get("max_concurrency", 0) or 0),
            instance_name_prefix=str(data.get("instance_name_prefix", "") or ""),
            item_context_key=str(data.get("item_context_key", "") or "item"),
        )
