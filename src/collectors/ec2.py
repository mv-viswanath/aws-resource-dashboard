"""EC2 instance health collector."""
from __future__ import annotations

import logging

from .base import BaseCollector, ResourceHealthEvent

logger = logging.getLogger(__name__)

_STATE_MAP = {
    "running": "OK",
    "stopped": "WARNING",
    "stopping": "WARNING",
    "shutting-down": "WARNING",
    "terminated": "UNKNOWN",
    "pending": "WARNING",
    "rebooting": "WARNING",
}


class EC2Collector(BaseCollector):
    SERVICE_NAME = "EC2"

    def collect(self, account_config: dict, session) -> list[ResourceHealthEvent]:
        events: list[ResourceHealthEvent] = []
        for region in account_config["regions"]:
            try:
                ec2 = session.client("ec2", region_name=region)
                paginator = ec2.get_paginator("describe_instances")
                for page in paginator.paginate():
                    for reservation in page["Reservations"]:
                        for instance in reservation["Instances"]:
                            events.append(
                                self._to_event(instance, account_config, region)
                            )
                logger.debug(
                    "EC2 %s/%s: %d instances",
                    account_config["alias"], region, len(events),
                )
            except Exception:
                logger.exception(
                    "EC2 collection failed for %s/%s", account_config["alias"], region
                )
        return events

    def _to_event(
        self, instance: dict, account_config: dict, region: str
    ) -> ResourceHealthEvent:
        raw_state = instance["State"]["Name"]
        tags = {t["Key"]: t["Value"] for t in instance.get("Tags", [])}
        name = tags.get("Name", instance["InstanceId"])
        return ResourceHealthEvent(
            account_id=account_config["id"],
            account_alias=account_config["alias"],
            region=region,
            service=self.SERVICE_NAME,
            resource_type="instance",
            resource_id=instance["InstanceId"],
            resource_name=name,
            status=self.normalize_status(raw_state, _STATE_MAP),
            raw_state=raw_state,
            detail={
                "instance_type": instance.get("InstanceType", ""),
                "availability_zone": instance.get("Placement", {}).get(
                    "AvailabilityZone", ""
                ),
                "launch_time": str(instance.get("LaunchTime", "")),
                "public_ip": instance.get("PublicIpAddress", ""),
                "private_ip": instance.get("PrivateIpAddress", ""),
                "vpc_id": instance.get("VpcId", ""),
                "image_id": instance.get("ImageId", ""),
                "env": tags.get("Environment", tags.get("Env", "")),
            },
        )
