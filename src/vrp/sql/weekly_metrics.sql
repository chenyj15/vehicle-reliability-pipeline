-- Weekly complaint metrics with a trailing baseline and an anomaly flag.
--
-- Grain: one row per ({dims}, received week) that has at least one complaint.
-- Rendered by vrp.gold with str.format; {dims} is a fixed, whitelisted column list.
--
-- Counting rules
--   complaints      COUNT(DISTINCT odino): a complaint citing two components in the
--                   same group counts once for that group.
--   share_of_week   complaints / all distinct complaints received that week. A complaint
--                   can cite several groups, so shares across groups can sum above 1.
--
-- Baseline
--   The window orders by an integer week index and uses RANGE, so weeks with no
--   complaints (no row) still count as zero: the baseline is SUM / {baseline_weeks},
--   not AVG over whichever rows happen to exist.
--   effective_std = GREATEST(sample std, SQRT(mean) [Poisson], 1) keeps tiny or very
--   regular series from producing huge z-scores on a handful of complaints.

WITH weekly AS (
    SELECT
        {dims},
        received_week                                                   AS week_start,
        CAST(DATEDIFF(received_week, DATE'1970-01-05') DIV 7 AS INT)    AS week_idx,
        COUNT(DISTINCT odino)                                           AS complaints,
        COUNT(DISTINCT CASE WHEN crash THEN odino END)                  AS crash_complaints,
        COUNT(DISTINCT CASE WHEN fire THEN odino END)                   AS fire_complaints,
        COUNT(DISTINCT CASE WHEN injured > 0 OR deaths > 0 THEN odino END) AS injury_complaints,
        PERCENTILE_APPROX(report_lag_days, 0.5)                         AS median_report_lag_days
    FROM current_events
    GROUP BY {dims}, received_week
),

week_totals AS (
    SELECT received_week AS week_start, COUNT(DISTINCT odino) AS week_total_complaints
    FROM current_events
    GROUP BY received_week
),

rolled AS (
    SELECT
        w.*,
        SUM(complaints) OVER trailing_4w                                         AS complaints_4w,
        COALESCE(SUM(complaints) OVER baseline, 0) / {baseline_weeks}D              AS baseline_mean,
        COALESCE(SUM(complaints * complaints) OVER baseline, 0) / {baseline_weeks}D AS baseline_sq_mean,
        week_idx - (SELECT MIN(week_idx) FROM weekly) >= {baseline_weeks}        AS has_full_history
    FROM weekly w
    WINDOW
        trailing_4w AS (PARTITION BY {dims} ORDER BY week_idx
                        RANGE BETWEEN 3 PRECEDING AND CURRENT ROW),
        baseline    AS (PARTITION BY {dims} ORDER BY week_idx
                        RANGE BETWEEN {baseline_weeks} PRECEDING AND 1 PRECEDING)
),

scored AS (
    SELECT
        r.*,
        SQRT(GREATEST(baseline_sq_mean - baseline_mean * baseline_mean, 0D)) AS baseline_std
    FROM rolled r
),

final AS (
    SELECT
        s.*,
        (complaints - baseline_mean) / GREATEST(baseline_std, SQRT(baseline_mean), 1D) AS z
    FROM scored s
)

SELECT
    {dims},
    f.week_start,
    complaints,
    crash_complaints,
    fire_complaints,
    injury_complaints,
    median_report_lag_days,
    complaints_4w,
    t.week_total_complaints,
    ROUND(complaints / t.week_total_complaints, 4)               AS share_of_week,
    ROUND(baseline_mean, 3)                                      AS baseline_mean,
    ROUND(baseline_std, 3)                                       AS baseline_std,
    ROUND(z, 2)                                                  AS z_score,
    has_full_history AND complaints >= {min_complaints} AND z >= {z_threshold} AS is_anomaly
FROM final f
JOIN week_totals t ON f.week_start = t.week_start
