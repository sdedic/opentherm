-- Schema v2: minute summaries and ingestion metadata only. Raw logs stay in backup.
PRAGMA foreign_keys = ON;
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS schema_version (version INTEGER PRIMARY KEY CHECK (version = 2));
INSERT OR IGNORE INTO schema_version VALUES (2);

CREATE TABLE IF NOT EXISTS capture_streams (
    id TEXT PRIMARY KEY,
    source_uri TEXT NOT NULL,
    last_values TEXT,
    checkpoint_version INTEGER NOT NULL DEFAULT 0,
    status_timestamp_utc TEXT,
    status_bits INTEGER CHECK (status_bits BETWEEN 0 AND 255),
    accounted_until_utc TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
-- One file-level cursor; no per-message rows or persistent sensor counters.
CREATE TABLE IF NOT EXISTS source_files (
    id INTEGER PRIMARY KEY,
    stream_id TEXT NOT NULL REFERENCES capture_streams(id),
    path TEXT NOT NULL,
    identity TEXT,
    prefix_length INTEGER NOT NULL DEFAULT 0,
    prefix_sha256 TEXT,
    anchor_length INTEGER NOT NULL DEFAULT 0,
    anchor_sha256 TEXT,
    observed_size INTEGER NOT NULL DEFAULT 0,
    mtime_ns INTEGER NOT NULL DEFAULT 0,
    committed_offset INTEGER NOT NULL DEFAULT 0 CHECK (committed_offset >= 0),
    committed_lines INTEGER NOT NULL DEFAULT 0 CHECK (committed_lines >= 0),
    completed INTEGER NOT NULL DEFAULT 0 CHECK (completed IN (0,1)),
    message_count INTEGER NOT NULL DEFAULT 0,
    event_count INTEGER NOT NULL DEFAULT 0,
    rejected_count INTEGER NOT NULL DEFAULT 0,
    invalid_count INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    UNIQUE (stream_id, path)
);

CREATE TABLE IF NOT EXISTS minute_records (
    stream_id TEXT NOT NULL REFERENCES capture_streams(id),
    minute_utc TEXT NOT NULL,
    flow_temperature DOUBLE PRECISION,
    return_temperature DOUBLE PRECISION,
    dhw_temperature DOUBLE PRECISION,
    room_temperature DOUBLE PRECISION,
    outside_temperature DOUBLE PRECISION,
    exhaust_temperature DOUBLE PRECISION,
    water_pressure DOUBLE PRECISION,
    modulation DOUBLE PRECISION,
    status INTEGER CHECK (status BETWEEN 0 AND 65535),
    boiler_output_kw DOUBLE PRECISION
        GENERATED ALWAYS AS (CASE WHEN status_known_seconds = 60 AND flame_on_seconds = 0 THEN 0.0 WHEN status_known_seconds = 60 THEN (2.6 + modulation * 15.7 / 100.0) * flame_on_seconds / 60.0 ELSE NULL END) STORED,
    status_known_seconds DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (status_known_seconds BETWEEN 0 AND 60),
    ch_active_seconds DOUBLE PRECISION CHECK (ch_active_seconds BETWEEN 0 AND status_known_seconds),
    dhw_active_seconds DOUBLE PRECISION CHECK (dhw_active_seconds BETWEEN 0 AND status_known_seconds),
    flame_on_seconds DOUBLE PRECISION CHECK (flame_on_seconds BETWEEN 0 AND status_known_seconds),
    burner_starts INTEGER CHECK (burner_starts >= 0),
    ch_changes INTEGER CHECK (ch_changes >= 0),
    dhw_changes INTEGER CHECK (dhw_changes >= 0),
    flame_changes INTEGER CHECK (flame_changes >= 0),
    PRIMARY KEY (stream_id, minute_utc)
);
CREATE INDEX IF NOT EXISTS minute_records_time ON minute_records(minute_utc);

-- Gas estimates below use 10.55 kWh/m3, without a boiler-efficiency adjustment.
-- Stable database-facing views for Grafana. Temperatures are degrees Celsius.
CREATE VIEW IF NOT EXISTS gf_temperatures AS
SELECT CAST(strftime('%s', minute_utc) AS INTEGER) AS time, minute_utc, stream_id, 'Boiler flow' AS metric, flow_temperature AS value, 'degC' AS unit FROM minute_records WHERE flow_temperature IS NOT NULL
UNION ALL
SELECT CAST(strftime('%s', minute_utc) AS INTEGER) AS time, minute_utc, stream_id, 'Return water' AS metric, return_temperature AS value, 'degC' AS unit FROM minute_records WHERE return_temperature IS NOT NULL
UNION ALL
SELECT CAST(strftime('%s', minute_utc) AS INTEGER) AS time, minute_utc, stream_id, 'DHW' AS metric, dhw_temperature AS value, 'degC' AS unit FROM minute_records WHERE dhw_temperature IS NOT NULL
UNION ALL
SELECT CAST(strftime('%s', minute_utc) AS INTEGER) AS time, minute_utc, stream_id, 'Room' AS metric, room_temperature AS value, 'degC' AS unit FROM minute_records WHERE room_temperature IS NOT NULL
UNION ALL
SELECT CAST(strftime('%s', minute_utc) AS INTEGER) AS time, minute_utc, stream_id, 'Outside' AS metric, outside_temperature AS value, 'degC' AS unit FROM minute_records WHERE outside_temperature IS NOT NULL
UNION ALL
SELECT CAST(strftime('%s', minute_utc) AS INTEGER) AS time, minute_utc, stream_id, 'Exhaust' AS metric, exhaust_temperature AS value, 'degC' AS unit FROM minute_records WHERE exhaust_temperature IS NOT NULL;

CREATE VIEW IF NOT EXISTS gf_boiler_states AS
SELECT CAST(strftime('%s', minute_utc) AS INTEGER) AS time, minute_utc, stream_id,
       status_known_seconds, ch_active_seconds, dhw_active_seconds,
       flame_on_seconds, burner_starts, modulation, water_pressure, boiler_output_kw, status,
       ch_changes, dhw_changes, flame_changes
FROM minute_records;

CREATE VIEW IF NOT EXISTS gf_modulation AS
SELECT CAST(strftime('%s', minute_utc) AS INTEGER) AS time,
       minute_utc, stream_id, 'Relative modulation' AS metric,
       modulation AS value, '%' AS unit
FROM minute_records WHERE modulation IS NOT NULL;

CREATE VIEW IF NOT EXISTS gf_pressure AS
SELECT CAST(strftime('%s', minute_utc) AS INTEGER) AS time,
       minute_utc, stream_id, 'CH water pressure' AS metric,
       water_pressure AS value, 'bar' AS unit
FROM minute_records WHERE water_pressure IS NOT NULL;

CREATE VIEW IF NOT EXISTS gf_boiler_output AS
SELECT CAST(strftime('%s', minute_utc) AS INTEGER) AS time,
       minute_utc, stream_id, 'Estimated boiler output' AS metric,
       boiler_output_kw AS value, 'kW' AS unit
FROM minute_records WHERE boiler_output_kw IS NOT NULL;

DROP VIEW IF EXISTS hourly_stats;
CREATE VIEW hourly_stats AS
SELECT CAST(strftime('%s', strftime('%Y-%m-%dT%H:00:00Z', minute_utc)) AS INTEGER) AS time, stream_id,
       AVG(outside_temperature) AS outside_temperature,
       COUNT(outside_temperature) AS minute_count,
       AVG(CASE WHEN ch_seen = 1 AND dhw_known = 1 AND dhw_seen = 0 THEN boiler_output_kw END) AS heating_pwr,
       SUM(CASE WHEN ch_seen = 1 OR dhw_seen = 1 THEN boiler_output_kw / 60.0
                WHEN ch_known = 1 AND dhw_known = 1 THEN 0.0 END) AS boiler_consumption,
       SUM(CASE WHEN ch_seen = 1 AND dhw_known = 1 AND dhw_seen = 0 THEN boiler_output_kw / 60.0
                WHEN (ch_known = 1 AND ch_seen = 0) OR dhw_seen = 1 THEN 0.0 END) AS heating_consumption,
       COUNT(CASE WHEN ch_seen = 1 OR dhw_seen = 1 THEN boiler_output_kw END) AS power_minute_count,
       COUNT(CASE WHEN ch_seen = 1 AND dhw_known = 1 AND dhw_seen = 0 THEN boiler_output_kw END) AS heating_minute_count,
       SUM(CASE WHEN ch_seen = 1 AND dhw_known = 1 AND dhw_seen = 0 THEN boiler_output_kw / 60.0
                WHEN (ch_known = 1 AND ch_seen = 0) OR dhw_seen = 1 THEN 0.0 END) / 10.55 AS heating_consumption_gas
FROM (
    SELECT stream_id, minute_utc, outside_temperature, boiler_output_kw,
           CASE WHEN status IS NOT NULL OR (status_known_seconds = 60 AND ch_active_seconds IS NOT NULL)
                THEN 1 ELSE 0 END AS ch_known,
           CASE WHEN (status & 2) <> 0 OR ch_active_seconds > 0 THEN 1 ELSE 0 END AS ch_seen,
           CASE WHEN status IS NOT NULL OR (status_known_seconds = 60 AND dhw_active_seconds IS NOT NULL)
                THEN 1 ELSE 0 END AS dhw_known,
           CASE WHEN (status & 4) <> 0 OR dhw_active_seconds > 0 THEN 1 ELSE 0 END AS dhw_seen
    FROM minute_records
) AS classified_minutes
WHERE outside_temperature IS NOT NULL OR boiler_output_kw IS NOT NULL
GROUP BY stream_id, CAST(strftime('%s', strftime('%Y-%m-%dT%H:00:00Z', minute_utc)) AS INTEGER);

DROP VIEW IF EXISTS daily_stats;
CREATE VIEW daily_stats AS
SELECT CAST(strftime('%s', strftime('%Y-%m-%dT00:00:00Z', minute_utc)) AS INTEGER) AS time, stream_id,
       AVG(outside_temperature) AS outside_temperature,
       COUNT(outside_temperature) AS minute_count,
       AVG(CASE WHEN ch_seen = 1 AND dhw_known = 1 AND dhw_seen = 0 THEN boiler_output_kw END) AS heating_pwr,
       SUM(CASE WHEN ch_seen = 1 OR dhw_seen = 1 THEN boiler_output_kw / 60.0
                WHEN ch_known = 1 AND dhw_known = 1 THEN 0.0 END) AS boiler_consumption,
       SUM(CASE WHEN ch_seen = 1 AND dhw_known = 1 AND dhw_seen = 0 THEN boiler_output_kw / 60.0
                WHEN (ch_known = 1 AND ch_seen = 0) OR dhw_seen = 1 THEN 0.0 END) AS heating_consumption,
       COUNT(CASE WHEN ch_seen = 1 OR dhw_seen = 1 THEN boiler_output_kw END) AS power_minute_count,
       COUNT(CASE WHEN ch_seen = 1 AND dhw_known = 1 AND dhw_seen = 0 THEN boiler_output_kw END) AS heating_minute_count,
       SUM(CASE WHEN ch_seen = 1 AND dhw_known = 1 AND dhw_seen = 0 THEN boiler_output_kw / 60.0
                WHEN (ch_known = 1 AND ch_seen = 0) OR dhw_seen = 1 THEN 0.0 END) / 10.55 AS heating_consumption_gas,
       SUM(CASE WHEN dhw_seen = 1 THEN boiler_output_kw / 60.0
                WHEN dhw_known = 1 THEN 0.0 END) AS dhw_consumption,
       SUM(CASE WHEN dhw_seen = 1 THEN boiler_output_kw / 60.0
                WHEN dhw_known = 1 THEN 0.0 END) / 10.55 AS dhw_consumption_gas
FROM (
    SELECT stream_id, minute_utc, outside_temperature, boiler_output_kw,
           CASE WHEN status IS NOT NULL OR (status_known_seconds = 60 AND ch_active_seconds IS NOT NULL)
                THEN 1 ELSE 0 END AS ch_known,
           CASE WHEN (status & 2) <> 0 OR ch_active_seconds > 0 THEN 1 ELSE 0 END AS ch_seen,
           CASE WHEN status IS NOT NULL OR (status_known_seconds = 60 AND dhw_active_seconds IS NOT NULL)
                THEN 1 ELSE 0 END AS dhw_known,
           CASE WHEN (status & 4) <> 0 OR dhw_active_seconds > 0 THEN 1 ELSE 0 END AS dhw_seen
    FROM minute_records
) AS classified_minutes
WHERE outside_temperature IS NOT NULL OR boiler_output_kw IS NOT NULL
GROUP BY stream_id, CAST(strftime('%s', strftime('%Y-%m-%dT00:00:00Z', minute_utc)) AS INTEGER);

CREATE VIEW IF NOT EXISTS source_progress AS
SELECT stream_id,path,observed_size,committed_offset,
       observed_size-committed_offset AS pending_bytes,
       committed_lines,completed,message_count,event_count,rejected_count,invalid_count,updated_at
FROM source_files;
COMMIT;
