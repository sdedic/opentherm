-- Grafana PostgreSQL data source, Code mode, Time series format.
SELECT time, metric, value
FROM grafana_temperatures
WHERE $__timeFilter(time) AND stream_id = 'default'
ORDER BY time, metric;
