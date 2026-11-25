-- Grafana PostgreSQL data source, Time series format, unit seconds (0-60).
-- These are per-minute durations, not instantaneous 0/1 state samples.
-- Always display coverage: missing/unobserved time is not inactivity.
SELECT time, ch_active_seconds, dhw_active_seconds,
       flame_on_seconds, status_known_seconds
FROM grafana_boiler_states
WHERE $__timeFilter(time) AND stream_id = 'default'
ORDER BY time;
