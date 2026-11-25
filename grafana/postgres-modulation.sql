-- Grafana PostgreSQL data source, Time series format, unit percent (0-100).
SELECT time, value AS modulation
FROM grafana_modulation
WHERE $__timeFilter(time) AND stream_id = 'default'
ORDER BY time;
