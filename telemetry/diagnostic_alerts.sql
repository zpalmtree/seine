BEGIN READ ONLY;
SET LOCAL statement_timeout = '30s';
SET LOCAL lock_timeout = '2s';
-- Row estimates for the jsonb expansions are far too high, and the planner would
-- keep the shorter scans on one process; decode payloads in parallel.
SET LOCAL parallel_tuple_cost = 0.01;
SET LOCAL parallel_setup_cost = 0;
SET LOCAL min_parallel_index_scan_size = 0;
SET LOCAL min_parallel_table_scan_size = 0;
SET LOCAL enable_memoize = off;
SET LOCAL jit = off;
-- Row estimates for the grouped CTEs are far too low; a nested loop joining
-- unclean runs to their installations takes over a minute.
SET LOCAL enable_nestloop = off;
SET LOCAL work_mem = '64MB';
SET LOCAL TIME ZONE 'America/New_York';
-- Alert evaluation needs counts, not the full seven-day hardware/event clusters.
WITH installations AS MATERIALIZED (
    -- Seven days of narrow derived rows (src/schema.sql), reduced to one row per
    -- installation, version and build.
    SELECT installation_id, version, build_commit,
           min(received_at) AS first_seen, max(received_at) AS last_seen
    FROM telemetry_report_facts
    WHERE received_at >= now() - interval '7 days'
      AND NOT debug_build AND has_diagnostics
    GROUP BY 1, 2, 3
), recent AS MATERIALIZED (
    -- The last 25 hours of the same derived rows, with their diagnostic flags.
    SELECT installation_id, received_at, version, previous_run_unclean,
           previous_run_rebooted, previous_miner_version, previous_build_commit,
           install_failures, unsupported_work_paused AS paused, error_event AS error,
           pool_warning, pool_refused_at_limit AS refused_at_limit
    FROM telemetry_report_facts
    WHERE received_at >= now() - interval '25 hours'
      AND NOT debug_build AND has_diagnostics
), build_versions AS (
    SELECT build_commit, min(version) AS version
    FROM installations
    WHERE build_commit <> 'unknown'
    GROUP BY 1 HAVING count(DISTINCT version) = 1
), unclean AS (
    SELECT c.*,
           coalesce(c.previous_miner_version, b.version, 'unknown') AS previous_version
    FROM recent c LEFT JOIN build_versions b
      ON b.build_commit = c.previous_build_commit
    WHERE c.received_at >= now() - interval '24 hours'
      AND c.previous_run_unclean
), unclean_installations AS (
    -- Same rule as diagnostics.sql: a reboot, or one restart of an installation first
    -- seen in the last day, is listed but not counted toward attention.
    SELECT u.installation_id, u.restarts, f.first_seen >= now() - interval '24 hours' AS new_installation
    FROM (SELECT installation_id, count(*) AS restarts FROM unclean GROUP BY 1) u
    JOIN (SELECT installation_id, min(first_seen) AS first_seen FROM installations
          WHERE installation_id IN (SELECT installation_id FROM unclean) GROUP BY 1) f USING (installation_id)
), recent_unclean AS (
    SELECT u.previous_version AS version, count(DISTINCT u.installation_id) AS affected_installations,
           count(DISTINCT u.installation_id) FILTER (
             WHERE u.previous_run_rebooted) AS rebooted_installations,
           count(DISTINCT u.installation_id) FILTER (
             WHERE i.new_installation AND i.restarts = 1
               AND u.previous_run_rebooted IS NOT TRUE) AS new_installation_single_restarts,
           count(DISTINCT u.installation_id) FILTER (
             WHERE u.previous_run_rebooted IS NOT TRUE
               AND NOT (i.new_installation AND i.restarts = 1)) AS counted_installations,
           jsonb_agg(DISTINCT u.version ORDER BY u.version) AS reporting_versions
    FROM unclean u JOIN unclean_installations i USING (installation_id)
    GROUP BY 1
), recent_installations AS (
    SELECT version, count(DISTINCT installation_id) AS installations
    FROM installations WHERE last_seen >= now() - interval '24 hours'
    GROUP BY 1
), release_lines AS (
    -- Same release-line rule as data_quality.sql: the newest major.minor among
    -- v-prefixed release builds; source builds and commits never set it.
    SELECT DISTINCT version,
           (regexp_match(version, '^v?(\d+)\.(\d+)\.\d+$'))[1]::int AS major,
           (regexp_match(version, '^v?(\d+)\.(\d+)\.\d+$'))[2]::int AS minor,
           version ~ '^v\d+\.\d+\.\d+$' AS release_build
    FROM recent_installations
), newest_line AS (
    SELECT major, minor FROM release_lines WHERE release_build
    ORDER BY major DESC, minor DESC LIMIT 1
), legacy_versions AS (
    SELECT l.version FROM release_lines l, newest_line n
    WHERE l.major IS NOT NULL AND (l.major, l.minor) < (n.major, n.minor)
), recent_errors AS (
    SELECT version, count(DISTINCT installation_id) AS affected_installations
    FROM recent WHERE received_at >= now() - interval '24 hours' AND error
    GROUP BY 1
), recent_install_failures AS (
    SELECT version, count(DISTINCT installation_id) AS affected_installations
    FROM recent
    WHERE received_at >= now() - interval '24 hours' AND install_failures
    GROUP BY 1
), recent_paused AS (
    SELECT version, count(DISTINCT installation_id) AS affected_installations
    FROM recent
    WHERE received_at >= now() - interval '24 hours' AND paused
    GROUP BY 1
), pool_connection AS (
    SELECT installation_id, received_at, refused_at_limit
    FROM recent WHERE pool_warning
), recent_hardware AS MATERIALIZED (
    SELECT installation_id, version, hardware_hash, max(report_id) AS report_id
    FROM telemetry_report_facts
    WHERE received_at >= now() - interval '24 hours'
      AND NOT debug_build AND has_diagnostics AND hardware_hash IS NOT NULL
    GROUP BY 1, 2, 3
), hardware_shapes AS MATERIALIZED (
    -- Derived rows hold only a hash of the hardware. Decode one report per hash; the
    -- sub-select keeps this an index lookup whatever join methods are enabled.
    SELECT hardware_hash, (
        SELECT jsonb_build_object('os', h->'os', 'logical_cpus', h->'logical_cpus',
                                  'memory_gib', h->'memory_gib',
                                  'requested_threads', h #> '{resources,requested_threads}')
        FROM telemetry_reports r CROSS JOIN LATERAL unnest(ARRAY[r.payload->'hardware']) h
        WHERE r.report_id = k.report_id) AS shape
    FROM (SELECT hardware_hash, max(report_id) AS report_id FROM recent_hardware GROUP BY 1) k
), installation_shapes AS MATERIALIZED (
    SELECT DISTINCT installation_id, version, shape
    FROM recent_hardware JOIN hardware_shapes USING (hardware_hash)
), pool_connection_shapes AS (
    SELECT s.shape, count(DISTINCT p.installation_id) AS installations,
           bool_or(p.refused_at_limit) AS refused_at_limit
    FROM pool_connection p
    JOIN (SELECT DISTINCT installation_id, shape FROM installation_shapes) s USING (installation_id)
    WHERE p.received_at >= now() - interval '1 hour'
    GROUP BY 1
), pool_fleet AS (
    -- One operator's network can drop thousands of identical machines at once. The
    -- group is rated apart when it is most of the last hour's warnings; a pool fault
    -- still shows among everyone else. Refusals at the limit are never set aside.
    SELECT shape, installations FROM pool_connection_shapes
    WHERE installations >= 100 AND refused_at_limit IS NOT TRUE
      AND 2 * installations > (SELECT count(DISTINCT installation_id) FROM pool_connection
                               WHERE received_at >= now() - interval '1 hour')
    ORDER BY installations DESC, shape::text LIMIT 1
), pool_connection_rated AS MATERIALIZED (
    SELECT p.* FROM pool_connection p
    WHERE NOT EXISTS (SELECT 1 FROM installation_shapes s JOIN pool_fleet f USING (shape)
                      WHERE s.installation_id = p.installation_id)
), pool_connection_hours AS (
    SELECT date_trunc('hour', received_at) AS hour, count(DISTINCT installation_id) AS installations
    FROM pool_connection_rated WHERE received_at < now() - interval '1 hour'
    GROUP BY 1
), unclean_shapes AS (
    SELECT u.previous_version AS version, s.shape,
           count(DISTINCT u.installation_id) AS counted_installations
    FROM unclean u JOIN unclean_installations i USING (installation_id)
    JOIN (SELECT DISTINCT installation_id, shape FROM installation_shapes) s USING (installation_id)
    WHERE u.previous_run_rebooted IS NOT TRUE
      AND NOT (i.new_installation AND i.restarts = 1)
    GROUP BY 1, 2
), identical_machines AS (
    -- One operator's fleet can outnumber everyone else. The group of identical machines
    -- with the most unclean runs is rated apart when it has at least 100 of them, at
    -- 10% or more and above the version's overall rate; setting aside a healthier
    -- group would only raise the rate of the rest.
    SELECT DISTINCT ON (g.version) g.version, g.shape, g.counted_installations, g.installations_24h
    FROM (SELECT u.version, u.shape, u.counted_installations,
                 greatest(coalesce(s.installations, 0), u.counted_installations) AS installations_24h
          FROM unclean_shapes u
          LEFT JOIN (SELECT version, shape, count(DISTINCT installation_id) AS installations
                     FROM installation_shapes GROUP BY 1, 2) s USING (version, shape)) g
    JOIN recent_unclean r USING (version)
    LEFT JOIN recent_installations i USING (version)
    WHERE g.counted_installations >= 100
      AND g.counted_installations >= 0.10 * g.installations_24h
      AND g.counted_installations * greatest(coalesce(i.installations, 0), r.affected_installations)
          > r.counted_installations * g.installations_24h
    ORDER BY g.version, g.counted_installations DESC, g.shape::text
), recent_errors_rated AS (
    -- Errors and unclean runs scale with each version's fleet: attention needs at
    -- least three installations and 5% (errors) or 10% (unclean runs) of the
    -- version's installations reporting in 24 hours. Older release lines and
    -- unattributed runs are listed but only an upgrade changes them. Unclean runs are
    -- rated without the group in identical_machines.
    SELECT r.version, r.affected_installations,
           greatest(coalesce(i.installations, 0), r.affected_installations) AS installations_24h,
           r.version IN (SELECT version FROM legacy_versions) AS legacy,
           r.affected_installations >= 3
             AND r.affected_installations >= 0.05 * greatest(coalesce(i.installations, 0), r.affected_installations)
             AND r.version NOT IN (SELECT version FROM legacy_versions) AS needs_attention
    FROM recent_errors r LEFT JOIN recent_installations i USING (version)
), recent_unclean_rated AS (
    SELECT r.version, r.affected_installations, r.counted_installations,
           r.rebooted_installations, r.new_installation_single_restarts, r.reporting_versions,
           greatest(coalesce(i.installations, 0), r.affected_installations) AS installations_24h,
           CASE WHEN g.version IS NOT NULL THEN
             g.shape || jsonb_build_object('counted_installations', g.counted_installations,
                                           'installations_24h', g.installations_24h) END AS identical_machines,
           r.version IN (SELECT version FROM legacy_versions) AS legacy,
           r.counted_installations - coalesce(g.counted_installations, 0) >= 3
             AND r.counted_installations - coalesce(g.counted_installations, 0)
                 >= 0.10 * (greatest(coalesce(i.installations, 0), r.affected_installations)
                            - coalesce(g.installations_24h, 0))
             AND r.version <> 'unknown'
             AND r.version NOT IN (SELECT version FROM legacy_versions) AS needs_attention
    FROM recent_unclean r LEFT JOIN recent_installations i USING (version)
    LEFT JOIN identical_machines g USING (version)
)
SELECT jsonb_build_object(
    'recent_error_versions', coalesce((SELECT jsonb_agg(recent_errors ORDER BY version) FROM recent_errors_rated recent_errors), '[]'::jsonb),
    'recent_unclean_versions', coalesce((SELECT jsonb_agg(recent_unclean ORDER BY version) FROM recent_unclean_rated recent_unclean), '[]'::jsonb),
    'recent_install_failure_versions', coalesce((SELECT jsonb_agg(r ORDER BY version) FROM recent_install_failures r), '[]'::jsonb),
    'recent_unsupported_work_versions', coalesce((SELECT jsonb_agg(r ORDER BY version) FROM recent_paused r), '[]'::jsonb),
    'pool_connection_warnings', jsonb_build_object(
        'last_hour_installations', (SELECT count(DISTINCT installation_id) FROM pool_connection_rated WHERE received_at >= now() - interval '1 hour'),
        'last_hour_limit_installations', (SELECT count(DISTINCT installation_id) FROM pool_connection_rated WHERE received_at >= now() - interval '1 hour' AND refused_at_limit),
        'baseline_hourly_installations', (SELECT coalesce(sum(installations), 0) / 24.0 FROM pool_connection_hours),
        'identical_machines', (SELECT shape || jsonb_build_object('installations', installations) FROM pool_fleet)
    ),
    'status', CASE WHEN EXISTS (SELECT 1 FROM recent_errors_rated WHERE needs_attention)
                    OR EXISTS (SELECT 1 FROM recent_unclean_rated WHERE needs_attention)
                    OR EXISTS (SELECT 1 FROM recent_install_failures WHERE affected_installations >= 3)
                    OR EXISTS (SELECT 1 FROM recent_paused WHERE affected_installations >= 3) THEN 'attention'
                   WHEN NOT EXISTS (SELECT 1 FROM installations) THEN 'unavailable' ELSE 'ok' END
);
ROLLBACK;
