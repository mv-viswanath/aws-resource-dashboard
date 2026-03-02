"""Main polling loop.

Loads account config, builds boto3 sessions, runs every enabled collector
for each account, groups the resulting records by target Delta table, and
ships them to Databricks via Zerobus.
"""
from __future__ import annotations

import logging
import os
import time

import boto3
import yaml
from dotenv import load_dotenv

from collectors.cloudwatch import CloudWatchCollector
from collectors.ec2 import EC2Collector
from collectors.ecs import ECSCollector
from collectors.eks import EKSCollector
from collectors.health_api import HealthAPICollector
from collectors.rds import RDSCollector
from ingest.schema import get_target_table
from ingest.zerobus_client import ZerobusIngester

load_dotenv()

logger = logging.getLogger(__name__)

# Registry of all supported collector keys
_COLLECTORS = {
    "ec2": EC2Collector(),
    "rds": RDSCollector(),
    "ecs": ECSCollector(),
    "eks": EKSCollector(),
    "cloudwatch": CloudWatchCollector(),
    "health": HealthAPICollector(),
}


# ── account loading ─────────────────────────────────────────────────────────

def _load_accounts(config_path: str) -> list[dict]:
    """Parse accounts.yaml and resolve env-var credential references."""
    with open(config_path) as fh:
        raw = yaml.safe_load(fh)

    accounts = []
    for acc in raw.get("accounts", []):
        access_key = acc.get("access_key") or os.environ.get(
            acc.get("access_key_env", ""), ""
        )
        secret_key = acc.get("secret_key") or os.environ.get(
            acc.get("secret_key_env", ""), ""
        )
        if not access_key or not secret_key:
            logger.warning(
                "Account %s (%s) has no credentials — skipping",
                acc.get("id"), acc.get("alias"),
            )
            continue

        accounts.append({
            "id": acc["id"],
            "alias": acc.get("alias", acc["id"]),
            "access_key": access_key,
            "secret_key": secret_key,
            "regions": acc.get("regions", ["us-east-1"]),
            # Default: run all collectors if services list is omitted
            "services": acc.get("services", list(_COLLECTORS.keys())),
        })

    return accounts


def _make_session(account: dict) -> boto3.Session:
    return boto3.Session(
        aws_access_key_id=account["access_key"],
        aws_secret_access_key=account["secret_key"],
    )


# ── collection cycle ────────────────────────────────────────────────────────

def _collect_and_ingest(accounts: list[dict], ingester: ZerobusIngester) -> None:
    """Run one full collection pass across all accounts and services."""
    cycle_total = 0

    for account in accounts:
        logger.info(
            "Collecting from account %s (%s)", account["id"], account["alias"]
        )
        session = _make_session(account)

        # Accumulate records grouped by target Delta table
        table_batches: dict[str, list[dict]] = {}

        for service_key in account["services"]:
            collector = _COLLECTORS.get(service_key)
            if not collector:
                logger.warning("Unknown service key '%s' — skipping", service_key)
                continue
            try:
                events = collector.collect(account, session)
                for event in events:
                    record = event.to_dict()
                    table = get_target_table(record["service"])
                    table_batches.setdefault(table, []).append(record)
            except Exception:
                logger.exception(
                    "Collector '%s' failed for account %s",
                    service_key, account["alias"],
                )

        # Ingest all tables for this account
        for table, records in table_batches.items():
            sent = ingester.send_batch(table, records)
            cycle_total += sent

    logger.info("Cycle complete — %d records ingested across all accounts", cycle_total)


# ── entry point ─────────────────────────────────────────────────────────────

def run() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)-8s %(name)s — %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )

    config_path = os.environ.get("ACCOUNTS_CONFIG_PATH", "config/accounts.yaml")
    poll_interval = int(os.environ.get("POLL_INTERVAL_SECONDS", "60"))

    accounts = _load_accounts(config_path)
    if not accounts:
        logger.error("No accounts loaded from %s — exiting", config_path)
        return
    logger.info("Loaded %d account(s) from %s", len(accounts), config_path)

    ingester = ZerobusIngester(
        server_endpoint=os.environ["DATABRICKS_ZEROBUS_ENDPOINT"],
        workspace_id=os.environ["DATABRICKS_WORKSPACE_ID"],
        catalog=os.environ.get("DATABRICKS_CATALOG", "main"),
        schema=os.environ.get("DATABRICKS_SCHEMA", "aws_health"),
    )

    logger.info(
        "Starting collection loop — interval: %ds, accounts: %s",
        poll_interval,
        [a["alias"] for a in accounts],
    )

    try:
        while True:
            t0 = time.monotonic()
            _collect_and_ingest(accounts, ingester)
            elapsed = time.monotonic() - t0
            sleep_for = max(0.0, poll_interval - elapsed)
            logger.info(
                "Next cycle in %.1fs (collection took %.1fs)", sleep_for, elapsed
            )
            time.sleep(sleep_for)
    except KeyboardInterrupt:
        logger.info("Interrupted — shutting down gracefully")
    finally:
        ingester.close()
        logger.info("Zerobus streams closed. Goodbye.")
