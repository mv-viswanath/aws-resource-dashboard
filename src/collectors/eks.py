"""EKS cluster and node-group health collector."""
from __future__ import annotations

import logging

from .base import BaseCollector, ResourceHealthEvent

logger = logging.getLogger(__name__)

_CLUSTER_STATE_MAP = {
    "active": "OK",
    "creating": "WARNING",
    "updating": "WARNING",
    "deleting": "WARNING",
    "pending": "WARNING",
    "failed": "CRITICAL",
}

_NODEGROUP_STATE_MAP = {
    "active": "OK",
    "creating": "WARNING",
    "updating": "WARNING",
    "deleting": "WARNING",
    "create_failed": "CRITICAL",
    "delete_failed": "CRITICAL",
    "degraded": "CRITICAL",
}


class EKSCollector(BaseCollector):
    SERVICE_NAME = "EKS"

    def collect(self, account_config: dict, session) -> list[ResourceHealthEvent]:
        events: list[ResourceHealthEvent] = []
        for region in account_config["regions"]:
            try:
                eks = session.client("eks", region_name=region)
                cluster_names: list[str] = []
                paginator = eks.get_paginator("list_clusters")
                for page in paginator.paginate():
                    cluster_names.extend(page["clusters"])

                for name in cluster_names:
                    cluster = eks.describe_cluster(name=name)["cluster"]
                    events.append(
                        self._cluster_to_event(cluster, account_config, region)
                    )
                    events.extend(
                        self._collect_nodegroups(eks, name, account_config, region)
                    )
            except Exception:
                logger.exception(
                    "EKS collection failed for %s/%s", account_config["alias"], region
                )
        return events

    def _cluster_to_event(
        self, cluster: dict, account_config: dict, region: str
    ) -> ResourceHealthEvent:
        raw_state = cluster["status"]
        health_issues = cluster.get("health", {}).get("issues", [])
        status = self.normalize_status(raw_state.lower(), _CLUSTER_STATE_MAP)
        if health_issues and status == "OK":
            status = "WARNING"

        return ResourceHealthEvent(
            account_id=account_config["id"],
            account_alias=account_config["alias"],
            region=region,
            service=self.SERVICE_NAME,
            resource_type="cluster",
            resource_id=cluster["name"],
            resource_name=cluster["name"],
            status=status,
            raw_state=raw_state,
            detail={
                "kubernetes_version": cluster.get("version", ""),
                "platform_version": cluster.get("platformVersion", ""),
                "endpoint": cluster.get("endpoint", ""),
                "role_arn": cluster.get("roleArn", ""),
                "health_issues": str(len(health_issues)),
            },
        )

    def _collect_nodegroups(
        self, eks, cluster_name: str, account_config: dict, region: str
    ) -> list[ResourceHealthEvent]:
        events: list[ResourceHealthEvent] = []
        paginator = eks.get_paginator("list_nodegroups")
        for page in paginator.paginate(clusterName=cluster_name):
            for ng_name in page["nodegroups"]:
                try:
                    ng = eks.describe_nodegroup(
                        clusterName=cluster_name, nodegroupName=ng_name
                    )["nodegroup"]
                    raw_state = ng["status"]
                    health_issues = ng.get("health", {}).get("issues", [])
                    status = self.normalize_status(raw_state.lower(), _NODEGROUP_STATE_MAP)
                    if health_issues and status == "OK":
                        status = "CRITICAL"

                    scaling = ng.get("scalingConfig", {})
                    events.append(ResourceHealthEvent(
                        account_id=account_config["id"],
                        account_alias=account_config["alias"],
                        region=region,
                        service=self.SERVICE_NAME,
                        resource_type="nodegroup",
                        resource_id=ng_name,
                        resource_name=ng_name,
                        status=status,
                        raw_state=raw_state,
                        detail={
                            "cluster": cluster_name,
                            "desired_size": str(scaling.get("desiredSize", 0)),
                            "min_size": str(scaling.get("minSize", 0)),
                            "max_size": str(scaling.get("maxSize", 0)),
                            "instance_types": ",".join(ng.get("instanceTypes", [])),
                            "ami_type": ng.get("amiType", ""),
                            "health_issues": str(len(health_issues)),
                            "health_detail": "; ".join(
                                i.get("message", "") for i in health_issues
                            )[:400],
                        },
                    ))
                except Exception:
                    logger.exception(
                        "EKS nodegroup %s/%s failed", cluster_name, ng_name
                    )
        return events
