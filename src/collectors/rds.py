"""RDS / Aurora instance and cluster health collector."""
from __future__ import annotations

import logging

from .base import BaseCollector, ResourceHealthEvent

logger = logging.getLogger(__name__)

_INSTANCE_STATE_MAP = {
    "available": "OK",
    "backing-up": "OK",
    "stopped": "WARNING",
    "stopping": "WARNING",
    "starting": "WARNING",
    "modifying": "WARNING",
    "creating": "WARNING",
    "rebooting": "WARNING",
    "renaming": "WARNING",
    "restoring": "WARNING",
    "upgrading": "WARNING",
    "maintenance": "WARNING",
    "deleting": "CRITICAL",
    "failed": "CRITICAL",
    "inaccessible-encryption-credentials": "CRITICAL",
    "inaccessible-encryption-credentials-recoverable": "CRITICAL",
    "storage-full": "CRITICAL",
    "incompatible-parameters": "CRITICAL",
    "incompatible-network": "CRITICAL",
    "restore-error": "CRITICAL",
}

_CLUSTER_STATE_MAP = {
    "available": "OK",
    "backing-up": "OK",
    "stopped": "WARNING",
    "stopping": "WARNING",
    "starting": "WARNING",
    "modifying": "WARNING",
    "creating": "WARNING",
    "renaming": "WARNING",
    "resetting-master-credentials": "WARNING",
    "upgrading": "WARNING",
    "migrating": "WARNING",
    "deleting": "CRITICAL",
    "failing-over": "CRITICAL",
    "inaccessible-encryption-credentials": "CRITICAL",
    "storage-full": "CRITICAL",
}


class RDSCollector(BaseCollector):
    SERVICE_NAME = "RDS"

    def collect(self, account_config: dict, session) -> list[ResourceHealthEvent]:
        events: list[ResourceHealthEvent] = []
        for region in account_config["regions"]:
            try:
                rds = session.client("rds", region_name=region)
                events.extend(self._collect_instances(rds, account_config, region))
                events.extend(self._collect_clusters(rds, account_config, region))
            except Exception:
                logger.exception(
                    "RDS collection failed for %s/%s", account_config["alias"], region
                )
        return events

    def _collect_instances(self, rds, account_config: dict, region: str) -> list[ResourceHealthEvent]:
        events = []
        paginator = rds.get_paginator("describe_db_instances")
        for page in paginator.paginate():
            for db in page["DBInstances"]:
                raw_state = db["DBInstanceStatus"]
                events.append(ResourceHealthEvent(
                    account_id=account_config["id"],
                    account_alias=account_config["alias"],
                    region=region,
                    service=self.SERVICE_NAME,
                    resource_type="db-instance",
                    resource_id=db["DBInstanceIdentifier"],
                    resource_name=db["DBInstanceIdentifier"],
                    status=self.normalize_status(raw_state, _INSTANCE_STATE_MAP),
                    raw_state=raw_state,
                    detail={
                        "engine": db.get("Engine", ""),
                        "engine_version": db.get("EngineVersion", ""),
                        "instance_class": db.get("DBInstanceClass", ""),
                        "multi_az": str(db.get("MultiAZ", False)),
                        "storage_type": db.get("StorageType", ""),
                        "allocated_storage_gb": str(db.get("AllocatedStorage", 0)),
                        "endpoint": db.get("Endpoint", {}).get("Address", ""),
                        "cluster_id": db.get("DBClusterIdentifier", ""),
                    },
                ))
        return events

    def _collect_clusters(self, rds, account_config: dict, region: str) -> list[ResourceHealthEvent]:
        events = []
        paginator = rds.get_paginator("describe_db_clusters")
        for page in paginator.paginate():
            for cluster in page["DBClusters"]:
                raw_state = cluster["Status"]
                events.append(ResourceHealthEvent(
                    account_id=account_config["id"],
                    account_alias=account_config["alias"],
                    region=region,
                    service=self.SERVICE_NAME,
                    resource_type="db-cluster",
                    resource_id=cluster["DBClusterIdentifier"],
                    resource_name=cluster["DBClusterIdentifier"],
                    status=self.normalize_status(raw_state, _CLUSTER_STATE_MAP),
                    raw_state=raw_state,
                    detail={
                        "engine": cluster.get("Engine", ""),
                        "engine_version": cluster.get("EngineVersion", ""),
                        "multi_az": str(cluster.get("MultiAZ", False)),
                        "reader_endpoint": cluster.get("ReaderEndpoint", ""),
                        "endpoint": cluster.get("Endpoint", ""),
                        "member_count": str(len(cluster.get("DBClusterMembers", []))),
                    },
                ))
        return events
