-- Grafana PostgreSQL data source, Time series format, unit bar.
SELECT time, value AS water_pressure
FROM grafana_pressure
WHERE $__timeFilter(time) AND stream_id = 'default'
ORDER BY time;
