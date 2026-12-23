-- Databricks SQL. Set :workspace_id and :job_id to the workspace and FULL job IDs.
-- Run as one statement. Input timestamps are UTC.
-- FULL launches scheduled Dec 22, 16:00-20:40 Brasilia. Eight slots, each 40 minutes.
-- Select runs by start, then include all associated usage even if it arrives later.
WITH runs AS (
  SELECT workspace_id, job_id, run_id,
         min(period_start_time) AS started_at,
         max(period_end_time) AS last_seen_at,
         max_by(result_state,period_end_time) AS result_state
  FROM system.lakeflow.job_run_timeline
  WHERE workspace_id = CAST(:workspace_id AS STRING) AND job_id = CAST(:job_id AS STRING)
  GROUP BY workspace_id, job_id, run_id
  HAVING min(period_start_time) >= TIMESTAMP '2026-12-22 19:00:00+00:00'
     AND min(period_start_time) < TIMESTAMP '2026-12-23 00:20:00+00:00'
), charges AS (
  SELECT r.run_id, count(*) AS records,
         max(u.usage_end_time) AS latest_billed_interval_end,
         sum(u.usage_quantity) AS dbus,
         count_if(p.pricing.effective_list.default IS NULL) AS missing_prices,
         sum(u.usage_quantity * p.pricing.effective_list.default) AS list_usd
  FROM runs r
  JOIN system.billing.usage u
    ON u.workspace_id = r.workspace_id
   AND u.usage_metadata.job_id = r.job_id
   AND u.usage_metadata.job_run_id = r.run_id
  LEFT JOIN system.billing.list_prices p
    ON u.sku_name = p.sku_name AND u.cloud = p.cloud AND u.usage_unit = p.usage_unit
   AND p.currency_code = 'USD'
   AND u.usage_start_time >= p.price_start_time
   AND (u.usage_start_time < p.price_end_time OR p.price_end_time IS NULL)
  WHERE u.usage_unit = 'DBU' AND u.usage_date >= DATE '2026-12-22'
  GROUP BY r.run_id
)
SELECT 1 + floor(timestampdiff(SECOND,TIMESTAMP '2026-12-22 19:00:00+00:00',r.started_at)/2400) AS slot_no,
       CASE WHEN r.started_at >= TIMESTAMP '2026-12-23 00:00:00+00:00' THEN 'CHECK UTC CUTOFF'
            WHEN r.result_state = 'SUCCEEDED' THEN 'OK' ELSE 'CHECK JOB STATUS' END AS run_check,
       r.run_id, r.result_state, r.started_at, r.last_seen_at,
       timestampdiff(MILLISECOND,r.started_at,r.last_seen_at)/1000.0 AS elapsed_seconds,
       count(*) OVER () AS runs_found, count(c.records) OVER () AS runs_with_usage,
       c.latest_billed_interval_end, round(c.dbus,6) AS dbus,
       CASE WHEN c.missing_prices=0 THEN round(c.list_usd,6) END AS estimated_usd,
       CASE WHEN c.records IS NULL THEN 'NO USAGE VISIBLE'
            WHEN c.missing_prices>0 THEN 'MISSING PRICE'
            ELSE 'USAGE VISIBLE - MAY BE PARTIAL' END AS billing_status
FROM runs r LEFT JOIN charges c ON r.run_id=c.run_id
ORDER BY r.started_at;
