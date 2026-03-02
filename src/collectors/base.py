"""Base collector interface and shared data model."""
from __future__ import annotations

import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


def _utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class ResourceHealthEvent:
    """Normalised health record emitted by every collector."""

    account_id: str
    account_alias: str
    region: str
    service: str          # EC2 | RDS | ECS | EKS | CloudWatch | AWSHealth
    resource_type: str    # instance | db-instance | cluster | service | alarm | health-event
    resource_id: str
    resource_name: str
    status: str           # OK | WARNING | CRITICAL | UNKNOWN
    raw_state: str        # verbatim state string from AWS API
    detail: dict[str, str]

    # Set automatically
    collected_at: str = field(default_factory=_utcnow_iso)
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "account_id": self.account_id,
            "account_alias": self.account_alias,
            "region": self.region,
            "service": self.service,
            "resource_type": self.resource_type,
            "resource_id": self.resource_id,
            "resource_name": self.resource_name,
            "status": self.status,
            "raw_state": self.raw_state,
            "detail": self.detail,
            "collected_at": self.collected_at,
            "ingested_at": _utcnow_iso(),
        }


class BaseCollector(ABC):
    """All service collectors implement this interface."""

    SERVICE_NAME: str = ""

    @abstractmethod
    def collect(self, account_config: dict, session) -> list[ResourceHealthEvent]:
        """Return health events for this service / account."""
        ...

    @staticmethod
    def normalize_status(raw_state: str, state_map: dict[str, str]) -> str:
        return state_map.get(raw_state.lower(), "UNKNOWN")
