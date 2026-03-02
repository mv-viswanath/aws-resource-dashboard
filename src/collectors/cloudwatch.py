"""CloudWatch alarm health collector.

Collects all metric alarms across every configured region and maps their
StateValue (OK / ALARM / INSUFFICIENT_DATA) to the normalised status field.
Records are routed to the aws_cloudwatch_alarms Delta table.
"""
from __future__ import annotations

import logging

from .base import BaseCollector, ResourceHealthEvent

logger = logging.getLogger(__name__)

_ALARM_STATE_MAP = {
    "ok": "OK",
    "alarm": "CRITICAL",
    "insufficient_data": "WARNING",
}


class CloudWatchCollector(BaseCollector):
    SERVICE_NAME = "CloudWatch"

    def collect(self, account_config: dict, session) -> list[ResourceHealthEvent]:
        events: list[ResourceHealthEvent] = []
        for region in account_config["regions"]:
            try:
                cw = session.client("cloudwatch", region_name=region)
                paginator = cw.get_paginator("describe_alarms")
                # Collect both metric alarms and composite alarms
                for page in paginator.paginate(
                    AlarmTypes=["MetricAlarm", "CompositeAlarm"]
                ):
                    for alarm in page.get("MetricAlarms", []):
                        events.append(
                            self._metric_alarm_to_event(alarm, account_config, region)
                        )
                    for alarm in page.get("CompositeAlarms", []):
                        events.append(
                            self._composite_alarm_to_event(alarm, account_config, region)
                        )
            except Exception:
                logger.exception(
                    "CloudWatch collection failed for %s/%s",
                    account_config["alias"], region,
                )
        return events

    def _metric_alarm_to_event(
        self, alarm: dict, account_config: dict, region: str
    ) -> ResourceHealthEvent:
        raw_state = alarm["StateValue"]
        dimensions = {d["Name"]: d["Value"] for d in alarm.get("Dimensions", [])}
        # Try to extract a meaningful resource_id from alarm dimensions
        resource_id = (
            dimensions.get("InstanceId")
            or dimensions.get("DBInstanceIdentifier")
            or dimensions.get("ClusterName")
            or dimensions.get("ServiceName")
            or alarm["AlarmArn"].split(":")[-1]
        )
        return ResourceHealthEvent(
            account_id=account_config["id"],
            account_alias=account_config["alias"],
            region=region,
            service=self.SERVICE_NAME,
            resource_type="metric-alarm",
            resource_id=alarm["AlarmArn"],
            resource_name=alarm["AlarmName"],
            status=self.normalize_status(raw_state.lower(), _ALARM_STATE_MAP),
            raw_state=raw_state,
            detail={
                "alarm_description": (alarm.get("AlarmDescription") or "")[:300],
                "metric_name": alarm.get("MetricName", ""),
                "namespace": alarm.get("Namespace", ""),
                "state_reason": (alarm.get("StateReason") or "")[:500],
                "dimensions": str(dimensions),
                "comparison_operator": alarm.get("ComparisonOperator", ""),
                "threshold": str(alarm.get("Threshold", "")),
                "linked_resource_id": resource_id,
                "alarm_type": "metric",
            },
        )

    def _composite_alarm_to_event(
        self, alarm: dict, account_config: dict, region: str
    ) -> ResourceHealthEvent:
        raw_state = alarm["StateValue"]
        return ResourceHealthEvent(
            account_id=account_config["id"],
            account_alias=account_config["alias"],
            region=region,
            service=self.SERVICE_NAME,
            resource_type="composite-alarm",
            resource_id=alarm["AlarmArn"],
            resource_name=alarm["AlarmName"],
            status=self.normalize_status(raw_state.lower(), _ALARM_STATE_MAP),
            raw_state=raw_state,
            detail={
                "alarm_description": (alarm.get("AlarmDescription") or "")[:300],
                "alarm_rule": (alarm.get("AlarmRule") or "")[:500],
                "state_reason": (alarm.get("StateReason") or "")[:500],
                "alarm_type": "composite",
                "linked_resource_id": "",
            },
        )
