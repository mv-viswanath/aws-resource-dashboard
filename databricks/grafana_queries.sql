-- ============================================================================
-- Grafana Panel SQL Queries — AWS Health Dashboard
-- ============================================================================
-- Data source: Databricks SQL endpoint connected to the aws_health schema.
-- All queries reference the latest-state views (not the raw history tables).
-- Replace <catalog> and <schema> appropriately in your Grafana data source
-- or prefix every table/view reference accordingly.
-- ============================================================================


-- ── STAT PANELS (Row 1) ──────────────────────────────────────────────────────

-- [P01] Total resources monitored
SELECT COUNT(*) AS total_resources
FROM aws_all_resources_latest;

-- [P02] Resources in CRITICAL state
SELECT COUNT(*) AS critical_count
FROM aws_all_resources_latest
WHERE status = 'CRITICAL';

-- [P03] Resources in WARNING state
SELECT COUNT(*) AS warning_count
FROM aws_all_resources_latest
WHERE status = 'WARNING';

-- [P04] Resources in OK state
SELECT COUNT(*) AS ok_count
FROM aws_all_resources_latest
WHERE status = 'OK';

-- [P05] Overall health score (%)  — OK resources / total resources
SELECT ROUND(
  100.0 * SUM(CASE WHEN status = 'OK' THEN 1 ELSE 0 END) / COUNT(*), 1
) AS health_score_pct
FROM aws_all_resources_latest;

-- [P06] Number of accounts monitored
SELECT COUNT(DISTINCT account_id) AS accounts_monitored
FROM aws_all_resources_latest;

-- [P07] Data freshness — seconds since last collection
SELECT
  ROUND(
    (unix_timestamp(current_timestamp()) - unix_timestamp(MAX(collected_at)))
  ) AS seconds_since_last_collection
FROM aws_all_resources_latest;


-- ── BAR CHART — Status by Service (Row 2 Left) ───────────────────────────────

-- [P08] Resource count by service and status
SELECT
  service,
  status,
  COUNT(*) AS resource_count
FROM aws_all_resources_latest
GROUP BY service, status
ORDER BY service, status;


-- ── PIE / DONUT — Status distribution (Row 2 Right) ─────────────────────────

-- [P09] Overall status distribution
SELECT
  status,
  COUNT(*) AS resource_count
FROM aws_all_resources_latest
GROUP BY status
ORDER BY resource_count DESC;


-- ── TABLE — Critical resources drill-down (Row 3) ────────────────────────────

-- [P10] All CRITICAL and WARNING resources (most recent first)
SELECT
  account_alias        AS Account,
  region               AS Region,
  service              AS Service,
  resource_type        AS Type,
  resource_name        AS Resource,
  status               AS Status,
  raw_state            AS `AWS State`,
  collected_at         AS `Last Checked`
FROM aws_all_resources_latest
WHERE status IN ('CRITICAL', 'WARNING')
ORDER BY
  CASE status WHEN 'CRITICAL' THEN 0 WHEN 'WARNING' THEN 1 ELSE 2 END,
  collected_at DESC;


-- ── TABLE — CloudWatch alarms in ALARM state (Row 4 Left) ───────────────────

-- [P11] Active CloudWatch alarms
SELECT
  account_alias                        AS Account,
  region                               AS Region,
  resource_name                        AS `Alarm Name`,
  detail['namespace']                  AS Namespace,
  detail['metric_name']                AS Metric,
  detail['linked_resource_id']         AS `Linked Resource`,
  detail['threshold']                  AS Threshold,
  detail['state_reason']               AS Reason,
  collected_at                         AS `Last Seen`
FROM aws_cloudwatch_alarms_latest
WHERE status = 'CRITICAL'
ORDER BY collected_at DESC;


-- ── TABLE — Active AWS Health events (Row 4 Right) ──────────────────────────

-- [P12] Open and upcoming AWS Health events
SELECT
  account_alias                        AS Account,
  region                               AS Region,
  detail['aws_service']                AS `AWS Service`,
  resource_name                        AS `Event Type`,
  raw_state                            AS State,
  detail['event_type_category']        AS Category,
  detail['start_time']                 AS `Start Time`,
  detail['description']                AS Description
FROM aws_health_events_latest
WHERE status IN ('CRITICAL', 'WARNING')
ORDER BY
  CASE raw_state WHEN 'open' THEN 0 WHEN 'upcoming' THEN 1 ELSE 2 END,
  detail['start_time'] DESC;


-- ── TIME SERIES — Health trend over time (Row 5) ─────────────────────────────

-- [P13] CRITICAL count per 5-minute window (last 24 hours)
SELECT
  date_trunc('minute', collected_at) -
    INTERVAL (minute(collected_at) % 5) MINUTES AS window_start,
  service,
  COUNT(*) AS critical_count
FROM aws_resource_health
WHERE
  status = 'CRITICAL'
  AND collected_at >= current_timestamp() - INTERVAL 24 HOURS
GROUP BY 1, 2
ORDER BY 1;


-- ── TIME SERIES — CloudWatch alarm trend (Row 5, alternative) ───────────────

-- [P14] Total ALARM-state CloudWatch alarms per 5-minute window (last 24h)
SELECT
  date_trunc('minute', collected_at) -
    INTERVAL (minute(collected_at) % 5) MINUTES AS window_start,
  COUNT(*) AS alarm_count
FROM aws_cloudwatch_alarms
WHERE
  raw_state = 'ALARM'
  AND collected_at >= current_timestamp() - INTERVAL 24 HOURS
GROUP BY 1
ORDER BY 1;


-- ── HEATMAP — Region health overview (Row 6) ─────────────────────────────────

-- [P15] Health score per account × region
SELECT
  account_alias                                                         AS Account,
  region                                                                AS Region,
  COUNT(*)                                                              AS total,
  SUM(CASE WHEN status = 'CRITICAL' THEN 1 ELSE 0 END)                 AS critical,
  SUM(CASE WHEN status = 'WARNING'  THEN 1 ELSE 0 END)                 AS warning,
  SUM(CASE WHEN status = 'OK'       THEN 1 ELSE 0 END)                 AS ok,
  ROUND(100.0 * SUM(CASE WHEN status = 'OK' THEN 1 ELSE 0 END) / COUNT(*), 1) AS health_pct
FROM aws_all_resources_latest
GROUP BY account_alias, region
ORDER BY health_pct ASC;
