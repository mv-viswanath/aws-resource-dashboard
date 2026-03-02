"""Delta table names and service→table routing.

Three Delta tables are used:
  aws_resource_health   — EC2, RDS, ECS, EKS resources
  aws_cloudwatch_alarms — CloudWatch metric and composite alarms
  aws_health_events     — AWS Health API open/upcoming events

The DDL for all three tables (plus latest-state views) lives in
databricks/setup_tables.sql.  Run it once in your Databricks workspace
before starting the collector.
"""

RESOURCE_HEALTH_TABLE = "aws_resource_health"
CLOUDWATCH_ALARMS_TABLE = "aws_cloudwatch_alarms"
HEALTH_EVENTS_TABLE = "aws_health_events"

# Services whose events go to a dedicated table; everything else → resource health
_ROUTING: dict[str, str] = {
    "CloudWatch": CLOUDWATCH_ALARMS_TABLE,
    "AWSHealth": HEALTH_EVENTS_TABLE,
}

ALL_TABLES = [RESOURCE_HEALTH_TABLE, CLOUDWATCH_ALARMS_TABLE, HEALTH_EVENTS_TABLE]


def get_target_table(service: str) -> str:
    """Return the Delta table name for a given service."""
    return _ROUTING.get(service, RESOURCE_HEALTH_TABLE)
