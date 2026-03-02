"""ECS cluster and service health collector."""
from __future__ import annotations

import logging

from .base import BaseCollector, ResourceHealthEvent

logger = logging.getLogger(__name__)

_CLUSTER_STATE_MAP = {
    "active": "OK",
    "inactive": "CRITICAL",
    "provisioning": "WARNING",
    "deprovisioning": "WARNING",
    "failed": "CRITICAL",
}


class ECSCollector(BaseCollector):
    SERVICE_NAME = "ECS"

    def collect(self, account_config: dict, session) -> list[ResourceHealthEvent]:
        events: list[ResourceHealthEvent] = []
        for region in account_config["regions"]:
            try:
                ecs = session.client("ecs", region_name=region)
                cluster_arns = self._list_clusters(ecs)
                if not cluster_arns:
                    continue
                # Describe in batches of 100 (API limit)
                for i in range(0, len(cluster_arns), 100):
                    batch = cluster_arns[i : i + 100]
                    response = ecs.describe_clusters(
                        clusters=batch, include=["STATISTICS", "TAGS"]
                    )
                    for cluster in response["clusters"]:
                        events.append(
                            self._cluster_to_event(cluster, account_config, region)
                        )
                        events.extend(
                            self._collect_services(
                                ecs, cluster, account_config, region
                            )
                        )
            except Exception:
                logger.exception(
                    "ECS collection failed for %s/%s", account_config["alias"], region
                )
        return events

    def _list_clusters(self, ecs) -> list[str]:
        arns: list[str] = []
        paginator = ecs.get_paginator("list_clusters")
        for page in paginator.paginate():
            arns.extend(page["clusterArns"])
        return arns

    def _cluster_to_event(
        self, cluster: dict, account_config: dict, region: str
    ) -> ResourceHealthEvent:
        raw_state = cluster["status"].lower()
        running = cluster.get("runningTasksCount", 0)
        pending = cluster.get("pendingTasksCount", 0)

        status = self.normalize_status(raw_state, _CLUSTER_STATE_MAP)
        if status == "OK" and pending > 0:
            status = "WARNING"

        return ResourceHealthEvent(
            account_id=account_config["id"],
            account_alias=account_config["alias"],
            region=region,
            service=self.SERVICE_NAME,
            resource_type="cluster",
            resource_id=cluster["clusterArn"].split("/")[-1],
            resource_name=cluster["clusterName"],
            status=status,
            raw_state=cluster["status"],
            detail={
                "running_tasks": str(running),
                "pending_tasks": str(pending),
                "active_services": str(cluster.get("activeServicesCount", 0)),
                "registered_instances": str(
                    cluster.get("registeredContainerInstancesCount", 0)
                ),
            },
        )

    def _collect_services(
        self, ecs, cluster: dict, account_config: dict, region: str
    ) -> list[ResourceHealthEvent]:
        events: list[ResourceHealthEvent] = []
        cluster_name = cluster["clusterName"]
        service_arns: list[str] = []
        paginator = ecs.get_paginator("list_services")
        for page in paginator.paginate(cluster=cluster_name):
            service_arns.extend(page["serviceArns"])

        # Describe in batches of 10 (API limit)
        for i in range(0, len(service_arns), 10):
            batch = service_arns[i : i + 10]
            response = ecs.describe_services(cluster=cluster_name, services=batch)
            for svc in response["services"]:
                running = svc.get("runningCount", 0)
                desired = svc.get("desiredCount", 0)
                pending = svc.get("pendingCount", 0)

                if svc["status"] != "ACTIVE":
                    status = "CRITICAL"
                elif running < desired:
                    status = "WARNING"
                elif pending > 0:
                    status = "WARNING"
                else:
                    status = "OK"

                events.append(ResourceHealthEvent(
                    account_id=account_config["id"],
                    account_alias=account_config["alias"],
                    region=region,
                    service=self.SERVICE_NAME,
                    resource_type="service",
                    resource_id=svc["serviceArn"].split("/")[-1],
                    resource_name=svc["serviceName"],
                    status=status,
                    raw_state=svc["status"],
                    detail={
                        "cluster": cluster_name,
                        "running_count": str(running),
                        "desired_count": str(desired),
                        "pending_count": str(pending),
                        "launch_type": svc.get("launchType", "FARGATE"),
                        "task_definition": svc.get("taskDefinition", "").split("/")[-1],
                    },
                ))
        return events
