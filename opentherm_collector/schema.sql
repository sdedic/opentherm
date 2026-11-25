-- Schema v2: minute summaries and ingestion metadata only. Raw logs stay in backup.
PRAGMA foreign_keys = ON;
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS schema_version (version INTEGER PRIMARY KEY CHECK (version = 2));
INSERT OR IGNORE INTO schema_version VALUES (2);

CREATE TABLE IF NOT EXISTS capture_streams (
    id TEXT PRIMARY KEY,
    source_uri TEXT NOT NULL,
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
    boiler_output_kw DOUBLE PRECISION
        GENERATED ALWAYS AS (modulation * 17.0 / 100.0) STORED,
    status_known_seconds DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (status_known_seconds BETWEEN 0 AND 60),
    ch_active_seconds DOUBLE PRECISION CHECK (ch_active_seconds BETWEEN 0 AND status_known_seconds),
    dhw_active_seconds DOUBLE PRECISION CHECK (dhw_active_seconds BETWEEN 0 AND status_known_seconds),
    flame_on_seconds DOUBLE PRECISION CHECK (flame_on_seconds BETWEEN 0 AND status_known_seconds),
    burner_starts INTEGER CHECK (burner_starts >= 0),
    PRIMARY KEY (stream_id, minute_utc)
);
CREATE INDEX IF NOT EXISTS minute_records_time ON minute_records(minute_utc);

-- Stable database-facing views for Grafana. Temperatures are degrees Celsius.
CREATE VIEW IF NOT EXISTS grafana_temperatures AS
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

CREATE VIEW IF NOT EXISTS grafana_boiler_states AS
SELECT CAST(strftime('%s', minute_utc) AS INTEGER) AS time, minute_utc, stream_id,
       status_known_seconds, ch_active_seconds, dhw_active_seconds,
       flame_on_seconds, burner_starts, modulation, water_pressure, boiler_output_kw
FROM minute_records;

CREATE VIEW IF NOT EXISTS grafana_modulation AS
SELECT CAST(strftime('%s', minute_utc) AS INTEGER) AS time,
       minute_utc, stream_id, 'Relative modulation' AS metric,
       modulation AS value, '%' AS unit
FROM minute_records WHERE modulation IS NOT NULL;

CREATE VIEW IF NOT EXISTS grafana_pressure AS
SELECT CAST(strftime('%s', minute_utc) AS INTEGER) AS time,
       minute_utc, stream_id, 'CH water pressure' AS metric,
       water_pressure AS value, 'bar' AS unit
FROM minute_records WHERE water_pressure IS NOT NULL;

CREATE VIEW IF NOT EXISTS grafana_boiler_output AS
SELECT CAST(strftime('%s', minute_utc) AS INTEGER) AS time,
       minute_utc, stream_id, 'Estimated boiler output' AS metric,
       boiler_output_kw AS value, 'kW' AS unit
FROM minute_records WHERE boiler_output_kw IS NOT NULL;

CREATE VIEW IF NOT EXISTS source_progress AS
SELECT stream_id,path,observed_size,committed_offset,
       observed_size-committed_offset AS pending_bytes,
       committed_lines,completed,message_count,event_count,rejected_count,invalid_count,updated_at
FROM source_files;
COMMIT;
