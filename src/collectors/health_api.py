"""AWS Health API collector.

Collects open and upcoming AWS service health events for the account.
Requires AWS Business or Enterprise support plan.
Records are routed to the aws_health_events Delta table.

Note: The AWS Health API is only available in us-east-1.
"""
from __future__ import annotations

import logging

from .base import BaseCollector, ResourceHealthEvent

logger = logging.getLogger(__name__)

# AWS Health API endpoint is global, always in us-east-1
_HEALTH_REGION = "us-east-1"

_STATUS_MAP = {
    "open": "CRITICAL",
    "upcoming": "WARNING",
    "closed": "OK",
}


class HealthAPICollector(BaseCollector):
    SERVICE_NAME = "AWSHealth"

    def collect(self, account_config: dict, session) -> list[ResourceHealthEvent]:
        events: list[ResourceHealthEvent] = []
        try:
            health = session.client("health", region_name=_HEALTH_REGION)
            paginator = health.get_paginator("describe_events")
            for page in paginator.paginate(
                filter={"eventStatusCodes": ["open", "upcoming"]}
            ):
                for event in page["events"]:
                    events.append(
                        self._to_event(event, health, account_config)
                    )
        except health.exceptions.SubscriptionRequiredException:
            logger.warning(
                "Account %s does not have a Business/Enterprise support plan. "
                "AWS Health API is unavailable.",
                account_config["alias"],
            )
        except Exception:
            logger.exception(
                "AWS Health API collection failed for %s", account_config["alias"]
            )
        return events

    def _to_event(
        self, event: dict, health_client, account_config: dict
    ) -> ResourceHealthEvent:
        raw_status = event.get("statusCode", "unknown")
        description = self._get_description(health_client, event["arn"])

        return ResourceHealthEvent(
            account_id=account_config["id"],
            account_alias=account_config["alias"],
            region=event.get("region", "global"),
            service=self.SERVICE_NAME,
            resource_type="health-event",
            resource_id=event["arn"].split("/")[-1],
            resource_name=event.get("eventTypeCode", "unknown"),
            status=self.normalize_status(raw_status, _STATUS_MAP),
            raw_state=raw_status,
            detail={
                "event_arn": event.get("arn", ""),
                "aws_service": event.get("service", ""),
                "event_type_code": event.get("eventTypeCode", ""),
                "event_type_category": event.get("eventTypeCategory", ""),
                "start_time": str(event.get("startTime", "")),
                "end_time": str(event.get("endTime", "")),
                "last_updated_time": str(event.get("lastUpdatedTime", "")),
                "description": description,
            },
        )

    @staticmethod
    def _get_description(health_client, event_arn: str) -> str:
        try:
            resp = health_client.describe_event_details(eventArns=[event_arn])
            if resp.get("successfulSet"):
                desc = (
                    resp["successfulSet"][0]
                    .get("eventDescription", {})
                    .get("latestDescription", "")
                )
                return (desc or "")[:500]
        except Exception:
            pass
        return ""
