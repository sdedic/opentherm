-- Linear estimate from modulation and a nominal 17 kW output; unit kW.
SELECT time, value AS boiler_output_kw
FROM gf_boiler_output
WHERE $__timeFilter(time) AND stream_id = 'default'
ORDER BY time;
