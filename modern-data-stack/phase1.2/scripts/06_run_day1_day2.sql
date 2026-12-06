-- Run the pipeline, one business day at a time.
--
-- Before each CALL dw.sp_load_staging_to_dw('<day>'), load that day into staging with the
-- phase 1.1 script (BATCH_DATE=<day>). The procedure reads staging as it is *now*:
--   day 1 = 2025-01-01, day 2 = 2025-01-02 (role / tenant changes => new SCD2 versions), day 3 = 2025-01-03.

-- Reference data (safe to re-run)
CALL dw.sp_seed_dim_feature();

-- Day 1: staging loaded with BATCH_DATE=2025-01-01
CALL dw.sp_load_staging_to_dw('2025-01-01');

-- Day 2: load staging with BATCH_DATE=2025-01-02 first, then:
-- CALL dw.sp_load_staging_to_dw('2025-01-02');

-- Day 3 (optional): load staging with BATCH_DATE=2025-01-03 first, then:
-- CALL dw.sp_load_staging_to_dw('2025-01-03');

-- Inspect run status
SELECT * FROM dq.etl_run ORDER BY started_at DESC;

-- Quick DQ summary for the latest run
SELECT reject_reason, reject_severity, COUNT(*)
FROM dq.rejected_rows
WHERE run_id = (SELECT run_id FROM dq.etl_run ORDER BY started_at DESC LIMIT 1)
GROUP BY reject_reason, reject_severity
ORDER BY COUNT(*) DESC;

-- Fact counts by day
SELECT date_id, COUNT(*) AS usage_events
FROM dw.fact_feature_usage
GROUP BY date_id
ORDER BY date_id;

-- Users with a history (SCD2): only those with more than one version
SELECT user_id, tenant_id, email, role, valid_from, valid_to, is_current
FROM dw.dim_user
WHERE user_id IN (SELECT user_id FROM dw.dim_user GROUP BY user_id HAVING COUNT(*) > 1)
ORDER BY user_id, valid_from;
