# Database structure

Schema version 2 stores one-minute state summaries for historical comparisons.
SQLite and PostgreSQL are supported. Original raw logs remain in backup: there
are **no messages, events, rejected-lines, or per-sample tables**. This replaces
the earlier raw-message design and its proposed per-message derived fields.

Schema files: [SQLite](opentherm_collector/schema.sql) and
[PostgreSQL](opentherm_collector/schema_postgres.sql).

The user authorized implementation of this structure. Initialization does not
migrate or erase version-1 databases; create a fresh database and reimport.

## Tables

| Table | Purpose |
| --- | --- |
| `minute_records` | One row per capture stream and UTC minute, with numeric sensor averages and operating durations. |
| `capture_streams` | Source identity and the small operating-state checkpoint needed to resume calculations. |
| `source_files` | File identity, committed byte/line positions, completion state and diagnostic counters. |
| `schema_version` | Supported schema version, currently 2. |

## Minute records

The primary key is `(stream_id, minute_utc)`. Averages are stored directly;
there are no persistent per-sensor sums/counts and no averaging view is needed.
Numeric sensor field names omit `_avg`: minute averaging is their defined
meaning. Duration fields remain seconds per minute and `burner_starts` is a
count, not an average.

| Field | Meaning |
| --- | --- |
| `stream_id` | Stable identifier of an independent boiler/capture stream. Sources are never mixed. |
| `minute_utc` | Start of a UTC capture-time minute, e.g. `2021-04-01T12:34:00Z`. Upload/import time does not determine the bucket. |
| `flow_temperature` | Boiler outgoing/supply-side water temperature, degrees Celsius, data ID 25. "Flow" is not a volume flow rate or a requested temperature. |
| `return_temperature` | Water returning to the boiler, degrees Celsius, ID 28. |
| `dhw_temperature` | Domestic hot-water temperature, degrees Celsius, ID 26. |
| `room_temperature` | Reported room temperature, degrees Celsius, ID 24. |
| `outside_temperature` | Outside temperature, degrees Celsius, ID 27. |
| `exhaust_temperature` | Exhaust temperature, degrees Celsius, ID 33. |
| `water_pressure` | Average CH water pressure in bar, ID 18. Missing readings remain NULL; the same first-file/fill-missing rule applies. |
| `modulation` | Reported relative modulation level, percent, ID 17. It is distinct from maximum-modulation setting ID 14. |
| `boiler_output_kw` | Stored generated estimate: `modulation * 17 / 100`, in kW, using the user's nominal 17 kW output model. NULL if modulation is unknown. |
| `status_known_seconds` | Amount of the minute with known operating state, from 0 to 60 seconds. |
| `ch_active_seconds` | Known central-heating active duration in that minute. |
| `dhw_active_seconds` | Known domestic hot-water active duration. |
| `flame_on_seconds` | Known flame-on duration. |
| `burner_starts` | Observed off-to-on flame transitions. Unknown-to-on alone does not establish a start. |

SQLite stores UTC timestamps as ISO 8601 text; PostgreSQL uses `TIMESTAMPTZ`.
Averages and durations use double-precision floating point. Missing sensor
readings are NULL, including modulation; zero is a real value. If no status
duration is known, active durations are NULL and coverage is zero. A status
sample can establish a transition count even if no elapsed interval follows it.

`boiler_output_kw` is calculated automatically by the database from the
stored modulation mean, so it cannot drift from that mean. For example, 50%
gives 8.5 kW and 100% gives 17 kW. It is the minute mean of a linear estimate
of instantaneous output, not a measured thermal output. OpenTherm's relative
modulation is not itself a calibrated heat-output measurement. No extra
flame-based zeroing or minimum-power correction is applied to the requested
formula. All streams currently use the fixed nominal 17 kW model.

### Averaging and file boundaries

Readings at `12:34:00` through times strictly before `12:35:00` belong to minute
`12:34:00`. The importer calculates separate temporary sums/counts per signal
within each file/minute fragment. It stores their arithmetic means once that
fragment is complete. Counts are not retained in SQL.

Boiler marker B READ_ACK supplies the selected numeric readings; ID 24 also
accepts the boiler's WRITE_ACK of the controller-reported room temperature.
Controller requests/writes and gateway echoes do not become duplicate readings.
Decode f8.8 as signed 16-bit two's complement divided by 256. ID 33 uses signed
16-bit integer degrees. Errors/negative replies do not contribute averages.

The first file establishing a non-NULL average wins independently for each
sensor. Later files fill only missing columns:

```sql
flow_temperature = COALESCE(minute_records.flow_temperature,
                                excluded.flow_temperature)
```

Thus a flow average of 45 from the first file stays 45 even if the next file
has readings averaging 55; a missing room average can still be filled. This
accepted loss of boundary-minute samples eliminates persistent count columns.
File processing order is therefore significant. Numeric rotation names sort
naturally. Use the original ordered file sequence consistently.

One observation is sufficient to establish an average. Missing minutes are
not filled with zero. Different sensors in the same record can represent
different portions of a boundary minute. Sample means are not time-weighted:
uneven sampling can bias them toward frequently sampled portions. Setpoints,
optional extrema and water flow rate are not currently minute columns.

### Operating states and coverage

Status comes from valid boiler marker B READ_ACK data ID 0. Slave-status bits
1, 2 and 3 indicate CH activity, DHW activity and flame. Controller enable bits
are not treated as actual activity.

Use the last reported status as a step function, carrying it forward for at
most `--max-status-gap` seconds (default 120). Beyond that, coverage is unknown.
Integrate the known CH/DHW/flame intervals into their minute durations. A minute
with 20 seconds known and 10 seconds flame-on must not be interpreted as 50
seconds of confirmed flame-off operation.

Calculations stop at the observed capture-time horizon and at minute boundaries.
They never create future-minute rows. A following file can add the remaining
known interval of a boundary minute without changing established sensor means.
An `accounted_until_utc` checkpoint prevents intervals or starts being counted
twice after restart. Only a known off-to-on transition within the configured
status-gap limit counts as a burner start. Brief cycles are summarized through
durations/start counts; exact transition records remain in the raw backup.

The 120-second gap threshold is configurable, not a protocol-defined guarantee.
Choose it for the capture cadence. This rule replaces earlier undecided
coverage/interpolation proposals.

## Stream checkpoint fields

| Field | Meaning |
| --- | --- |
| `id`, `source_uri` | Stable stream ID and bound source location/pattern. Reusing an ID for a different source is rejected. Source URI contains no private key or database password. |
| `checkpoint_version` | Incremented with each fragment transaction. Detects concurrent changes so a stale reader replays rather than losing updates. |
| `status_timestamp_utc`, `status_bits` | Timestamp and low-byte status flags of the last committed boiler status. This is one restart-state snapshot per stream, not a history of raw frames. |
| `accounted_until_utc` | Capture-time horizon already covered by duration/transition calculations. |
| `created_at` | Database creation time for the stream, distinct from capture time. |

## File checkpoints and diagnostics

`source_files` has one row per `(stream_id, path)`; stable names are part of the
source identity. It does not contain file contents.

| Fields | Meaning |
| --- | --- |
| `identity` | Local filesystem device/inode token when available; standard SFTP has no equivalent token, so remote sources use size and content fingerprints. |
| `prefix_length`, `prefix_sha256` | Fixed-length initial prefix fingerprint detecting replacement; length does not change as the file grows. |
| `anchor_length`, `anchor_sha256` | Fingerprint of up to 64 bytes immediately preceding the committed position. Detects changes near a restart checkpoint. |
| `observed_size`, `mtime_ns` | Last observed file metadata. SFTP modification times have second precision, represented in nanoseconds for a common interface. |
| `committed_offset` | Byte offset following input committed to SQL. It is not the reader's in-memory position. |
| `committed_lines` | Number of physical lines covered by that checkpoint; supports diagnostic line numbers after restart. |
| `completed` | Whether rotation/archive mode established that the file is closed and all bytes were committed. EOF alone is insufficient. |
| `message_count` | Number of parsed frames committed from the file, including frames with protocol errors. |
| `event_count` | Number of recognized timestamped non-frame entries, such as a thermostat disconnection. Text stays in backup; debug logging can display the event. |
| `rejected_count` | Number of lines with invalid syntax/date/encoding or backwards capture minutes within a file. Reasons and file/line positions are logged. |
| `invalid_count` | Number of parsed frames failing protocol validation. A subset of `message_count`. |
| `updated_at` | Time the checkpoint was last committed. |

Fingerprints detect truncation/replacement and checkpoint changes, not arbitrary
edits elsewhere in a file. Sources must be append-only; rotated files must be
immutable. Renamed copies are distinct file identities, not content-deduplicated.

Protocol errors are computed transiently as a bitmask: 1 parity, 2 direction,
4 reserved-field violation (nonzero spare bits or reserved message type 3).
Zero means the implemented checks passed. Error combinations and file/line
locations go to collector logs; no per-frame error column is stored in SQL.
Unknown data IDs can have valid framing but do not supply a configured signal.

## Incremental SSH ingestion

The collector runs away from the Pi and initiates read-only SSH/SFTP requests.
Address/key are command-line options. Defaults are `/root/kotel.*.log`. There
is no persistent local file cache and no Pi-side ingestion agent.

1. List regular files, ordered by natural filename order.
2. Resume each file at its committed position, verifying fingerprints and size.
3. Read newly available bytes into memory; buffer incomplete last lines.
4. Finalize a file/minute fragment on the next capture minute, or confirmed
   rotation. Update minute records, stream context and file checkpoint in one
   transaction.
5. After failure/restart, reread the unfinished fragment directly from the Pi,
   reconstructing its temporary statistics from the committed position.

The in-memory read position can be ahead of the committed offset. No database
checkpoint skips past an unfinished fragment. An SSH outage leaves the cursor
unchanged. A missing unfinished source is an error, so logs must remain on the
Pi until processed. The active file is never closed based on quiet time alone.
A newer file plus an unchanged observation interval establishes rotation.

The newest pending minute remains in memory during a pause. Archive `import`
explicitly treats all local files as closed. Continuous ingestion or scheduled
`ingest --once` use the same durable checkpoints. Provisional minute updates
are not implemented. Stream/file cursor conflicts are retried on the next scan.

## Grafana views

* `grafana_temperatures`: unpivots stored means into `time`, `stream_id`,
  `metric`, `value`, `unit` series.
* `grafana_boiler_states`: exposes minute durations, known coverage, starts and
  modulation. Durations are seconds, not instantaneous 0/1 states.
* `grafana_modulation`: exposes non-NULL modulation averages as `time`,
  `stream_id`, `metric`, `value`, `unit` series, with unit `%`.
* `grafana_pressure`: exposes water pressure in the same series shape, unit `bar`.
* `grafana_boiler_output`: exposes estimated output in the same shape, unit `kW`.
* `source_progress`: exposes file cursor positions, pending bytes and counters.

SQLite Grafana views use epoch seconds for `time`; PostgreSQL views use native
timestamps. The wide table can also be queried directly. Keep missing periods
visible; the database does not infer idle behaviour during capture gaps.

## Capture-frequency measurements

The supplied 233 files in `/space/svata/kotel/data/202104-202106` contain
2,317,375 lines: 2,317,198 frames, 175 timestamped text events and two damaged
lines. All parsed frames pass the current protocol checks.

| Selected boiler observation | Readings | Median interval | Occupied minutes |
| --- | ---: | --- | ---: |
| Flow temperature, ID 25 | 42,673 | 25 seconds | 17,825 |
| DHW temperature, ID 26 | 42,673 | 25 seconds | 17,825 |
| Outside temperature, ID 27 | 42,672 | 25 seconds | 17,825 |
| Return temperature, ID 28 | 128,021 | 4 seconds | 17,825 |
| Exhaust temperature, ID 33 | 42,675 | 25 seconds | 17,826 |
| Room temperature acknowledgement, ID 24 | 42,672 | 25 seconds | 17,824 |

Most sensors have 2-3 readings per minute. Return-water samples have common
1-, 4-, and 20-second intervals; the median does not imply uniform spacing.
The archive has a long April-May gap, so overall elapsed-time frequency would
be misleading. Reimporting into v2 produced 17,827 minute rows and 233 file
checkpoints in a 3.04 MiB SQLite database, with no raw-data tables. Physical size
varies with backend and index/layout choices.
