# Database structure

Schema version 2 stores one-minute state summaries for historical comparisons.
SQLite and PostgreSQL are supported. Original raw logs remain in backup: there
are **no messages, events, rejected-lines, or per-sample tables**. This replaces
the earlier raw-message design and its proposed per-message derived fields.

Schema files: [SQLite](opentherm_collector/schema-sqlite.sql) and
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

The full bit mapping and SQL examples for `status` are in [OpenTherm.md](OpenTherm.md).

The primary key is `(stream_id, minute_utc)`. Averages are stored directly;
there are no persistent per-sensor sums/counts and no averaging view is needed.
Numeric sensor field names omit `_avg`: minute averaging is their defined
meaning. Duration fields remain seconds per minute and `burner_starts` is a
count, not an average.

| Field | Meaning |
| --- | --- |
| `stream_id` | Stable capture stream identifier. File offsets and minute rows belong to their stream; initial value bootstrap searches history across all streams in this database. |
| `minute_utc` | Start of a UTC capture-time minute, e.g. `2021-04-01T12:34:00Z`. Upload/import time does not determine the bucket. |
| `flow_temperature` | Boiler outgoing/supply-side water temperature, degrees Celsius, data ID 25. "Flow" is not a volume flow rate or a requested temperature. |
| `return_temperature` | Water returning to the boiler, degrees Celsius, ID 28. |
| `dhw_temperature` | Domestic hot-water temperature, degrees Celsius, ID 26. |
| `room_temperature` | Reported room temperature, degrees Celsius, ID 24. |
| `outside_temperature` | Outside temperature, degrees Celsius, ID 27. |
| `exhaust_temperature` | Exhaust temperature, degrees Celsius, ID 33. |
| `water_pressure` | Average CH water pressure in bar, ID 18. Last known pressure is carried when no new reading arrives; unknown until first established. |
| `modulation` | Reported relative modulation level, percent, ID 17. It is distinct from maximum-modulation setting ID 14. |
| `status` | Bitwise OR of all valid boiler READ_ACK data-ID-0 payloads observed in this minute plus the state carried into the minute (until replaced). Full unsigned 16-bit word: controller flags in the high byte and boiler flags in the low byte. NULL means no status has yet been established; zero means all bits clear in the known states of this minute. |
| `boiler_output_kw` | Stored generated minute-average heat-output estimate for a natural-gas Geminox THRi 2–17 at 50/30 °C; flame-duration weighted, kW. NULL if flame coverage or firing modulation is unknown. |
| `status_known_seconds` | Amount of the minute with known operating state, from 0 to 60 seconds. |
| `ch_active_seconds` | Known central-heating active duration in that minute. |
| `dhw_active_seconds` | Known domestic hot-water active duration. |
| `flame_on_seconds` | Known flame-on duration. |
| `burner_starts` | Observed off-to-on flame transitions. Unknown-to-on alone does not establish a start. |
| `ch_changes`, `dhw_changes`, `flame_changes` | Counts of both on-to-off and off-to-on transitions for CH, DHW and flame, respectively. First observation is not a change; repeated identical states are not changes. A transition exactly at a minute boundary belongs to the new minute. NULL until a status is known, then zero if no transition occurs. |

SQLite stores UTC timestamps as ISO 8601 text; PostgreSQL uses `TIMESTAMPTZ`.
Averages and durations use double-precision floating point. Each sensor remains NULL until first established. Thereafter its last received
value is carried until another valid reading arrives, including modulation; zero
is a real value. Inherited values are estimates of continuing state, not new measurements. If no status
duration is known, active durations are NULL and coverage is zero. A status
sample can establish a transition count even if no elapsed interval follows it.

`boiler_output_kw` is generated automatically from stored minute data. With full
status coverage (`status_known_seconds = 60`), it uses:

```text
(2.6 + modulation * 15.7 / 100) * flame_on_seconds / 60
```

The firing range is 2.6–18.3 kW, using the natural-gas Geminox THRi 2–17 C
ratings at 50/30 °C flow/return. OpenTherm ID 17 spans minimum to maximum
modulation: 0%, 50%, and 100% correspond to estimated firing outputs of
2.6, 10.45, and 18.3 kW. Flame off for a fully known minute gives zero,
even with missing or stale modulation. Flame on at 0% for 30 seconds gives
1.3 kW averaged over the minute. Incomplete status coverage gives NULL;
missing modulation during a firing minute also gives NULL. A minute's ORed
`status` flag alone cannot establish flame duration.

This is an approximation: the arithmetic modulation mean includes samples
outside flame-on intervals and is not time weighted. Multiplying it by flame
duration cannot reconstruct the exact overlap of modulation and flame. It is
not measured delivered heat; actual water temperatures and operating conditions
also affect output. All streams use this model. Energy views divide this
already duration-weighted minute power by 60; they do not apply flame duration again.

Existing databases automatically recompute historical generated values on the
next connection without reimporting logs or resetting checkpoints. Historical
minutes lacking full flame coverage become NULL. PostgreSQL locks the table
during recomputation; SQLite rebuilds it transactionally. The expression uses
CASE and arithmetic supported by MySQL generated columns too; no MySQL-specific
alternative is required. The collector itself supports SQLite and PostgreSQL.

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

The first file containing actual readings establishes the average independently
for each sensor. Later files preserve that measured mean. A carried value is
a fallback, and does not block replacement by the first actual readings in a
later file fragment of the same minute. The checkpoint remembers which columns
have actual readings in its current minute.

Thus a flow average of 45 from the first file stays 45 even if the next file
has readings averaging 55; an inherited room value can still be replaced by its first measured mean. This
accepted loss of boundary-minute samples eliminates persistent count columns.
File processing order is therefore significant. Numeric rotation names sort
naturally. Use the original ordered file sequence consistently.

One observation is sufficient to establish an average. If a minute has no
readings for a sensor, it inherits that sensor's last individual reading, not
the preceding minute average. Entirely missing minutes between committed
history and the next observed minute are filled with carried values, never zero.
No rows beyond the observed capture-time horizon are created. Different sensors in the same record can represent
different portions of a boundary minute. Sample means are not time-weighted:
uneven sampling can bias them toward frequently sampled portions. Setpoints,
optional extrema and water flow rate are not currently minute columns.

### Operating states and coverage

`status` records whether each bit was set at least once during the minute; it
includes inherited state for the part before the next status observation; it
does not describe a single instant or how long the bit was set. OR is also
applied across file boundaries, independently of the first-file rule for
sensor averages. Invalid frames, read requests and gateway marker A do not
contribute. A new status exactly at the minute boundary replaces the inherited
state immediately; the previous state is not ORed into that new minute merely
because it was active in the preceding minute.

Startup adds missing status/change-counter columns and the stream's `last_values`
checkpoint to existing v2 databases without deleting data. Historical rows and
file offsets are not rewritten. Reimport raw backups into a fresh database/stream
if you need the new semantics throughout the old history.

Status comes from valid boiler marker B READ_ACK data ID 0. Slave-status bits
1, 2 and 3 indicate CH activity, DHW activity and flame. Controller enable bits
are not treated as actual activity.

Use the last reported status as a step function, valid until the next valid
status. There is **no expiry by default**. `--max-status-gap` is an optional
legacy limit on duration/transition inference only; it does not expire sensor
values or the carried full status. Omit it for indefinite carry-forward.
Integrate CH/DHW/flame intervals into minute durations. Coverage denotes an
inferred continuing state, not proof that a message arrived each second.

Calculations stop at observed capture time. Following files extend the remaining
interval of a boundary minute. File offsets, exact last values, transition state
and the accounted horizon commit atomically, preventing double counting on retry
or restart. Both edges count as changes; only off-to-on counts as `burner_starts`.

At startup the first processed minute loads the stream checkpoint from SQL. It
contains exact last individual sensor readings and the complete last status,
not minute means/ORs. If no such checkpoint exists (including an upgrade), the
importer queries the latest non-NULL value of each column strictly before the
first input minute, **across all streams in the database**. Each column uses
its latest available non-NULL value, looking further back if the latest minute
lacks it. A new stream therefore inherits preceding history from other streams.
For equal timestamps the current stream wins, then stream ID gives a stable
tie break. An already committed part of the same minute in the current stream
is also preserved on upgrade. It never seeds from future minutes. An existing
exact checkpoint of the current stream takes precedence over this fallback.
Older database history contains only means and status ORs: this fallback is
necessarily approximate. An old low-byte status checkpoint takes precedence
for boiler bits. Exact last values are retained from then on.

## Stream checkpoint fields

| Field | Meaning |
| --- | --- |
| `id`, `source_uri` | Stable stream ID and bound source location/pattern. Reusing an ID for a different source is rejected. Source URI contains no private key or database password. |
| `last_values` | JSON snapshot of exact last sensor readings, full 16-bit status, current minute and names of sensors actually measured in that minute. One bounded snapshot per stream; no raw messages or per-reading history. Used across minute/file boundaries and restarts. |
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
Closed-file processing wraps registration, all minute writes, and the final
checkpoint in one transaction. A late failure rolls back the complete file
pass. Active-file incremental ingestion continues committing each completed
minute separately, preserving its earlier recovery behaviour.
A newer file plus an unchanged observation interval establishes rotation.
A newer file plus an already-old modification time also permits immediate
historical catch-up. The newest file is never finalized by age alone.
The default poll interval is 45 seconds, configurable with `--poll-seconds`.
SSH uses one open file handle and up to 1 MiB of read-ahead memory at a time;
checkpoint fingerprint reads normally reuse those downloaded bytes. A new scan
discards read-ahead bytes so source validation checks the remote file again.

The newest pending minute remains in memory during a pause. Archive `import`
explicitly treats all local files as closed. Continuous ingestion or scheduled
`ingest --once` use the same durable checkpoints. Provisional minute updates
are not implemented. Stream/file cursor conflicts are retried on the next scan.

## Grafana views

* `gf_temperatures`: unpivots stored means into `time`, `stream_id`,
  `metric`, `value`, `unit` series.
* `gf_boiler_states`: exposes minute durations, known coverage, starts and
  modulation. Durations are seconds, not instantaneous 0/1 states.
* `gf_modulation`: exposes non-NULL modulation averages as `time`,
  `stream_id`, `metric`, `value`, `unit` series, with unit `%`.
* `gf_pressure`: exposes water pressure in the same series shape, unit `bar`.
* `gf_boiler_output`: exposes estimated output in the same shape, unit `kW`.
* `hourly_stats`, `daily_stats`: one row per stream and UTC hour/day,
  with outside-temperature averages, heating-only mean power and estimated
  energy totals. The columns and filtering rules are described below. Both
  views aggregate minute records directly, not hourly means into daily means.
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

### Hourly and daily statistics

`hourly_stats` and `daily_stats` group records by stream and UTC hour/day.
They are ordinary views: new or updated minute data are reflected on query,
without storing additional measurements or requiring refresh jobs.

PostgreSQL uses expression indexes on the UTC hour/day bucket and stream so
filters on `time` can select the relevant minute rows before aggregation.
Existing databases create these indexes on the next collector connection;
the first connection takes longer and index creation blocks minute writes
until it completes. The indexes add storage and some ingestion overhead.
Always supply a time range for dashboard queries: an unbounded query still
aggregates the full history. Filters select whole buckets by their start time.
SQLite retains its existing view definitions and indexes. A MySQL implementation
could store and index UTC bucket columns populated by the collector, avoiding
database-specific restrictions on timestamp expressions; no MySQL adapter is
currently provided.

| Column | Meaning |
| --- | --- |
| `time` | UTC start of the hour/day; native timestamp in PostgreSQL, epoch seconds in SQLite. |
| `stream_id` | Capture stream; overlapping streams are never summed together. |
| `outside_temperature` | Arithmetic mean of known minute temperatures, °C. |
| `minute_count` | Number of non-NULL outside-temperature minute values. |
| `heating_pwr` | Mean `boiler_output_kw` over CH-active, DHW-off minutes, kW. Inactive and DHW minutes are excluded from both numerator and denominator. |
| `boiler_consumption` | Sum of `boiler_output_kw / 60`, kWh, only for minutes with CH or DHW activity. Idle minutes contribute no energy. |
| `heating_consumption` | Sum of CH-active, DHW-off minute energy, kWh. Inactive and DHW minutes contribute zero; unknown eligibility is excluded. |
| `heating_consumption_gas` | `heating_consumption / 10.55`, estimated gas volume in m³; hourly and daily. |
| `dhw_consumption` | Daily only: sum of DHW-active minute energy, kWh, including mixed CH/DHW minutes. Known DHW-off minutes contribute zero; unknown DHW state is excluded. |
| `dhw_consumption_gas` | Daily only: `dhw_consumption / 10.55`, estimated gas volume in m³. |
| `power_minute_count` | Number of CH/DHW-active minutes with known power contributing to total energy. |
| `heating_minute_count` | Number of CH-active, DHW-off minutes with known power contributing to heating power/energy. |

Heating-only figures require **CH activity and known DHW-off state**. Total
consumption requires **CH or DHW activity**. Idle minutes are excluded from
all power means and energy sums, even if their stored modulation/power is
nonzero. The flame-weighted minute-level estimate contributes only when
CH/DHW activity qualifies; CH-active without a flame produces zero when
flame coverage is complete.

Activity is established by the corresponding status bit (CH: `status & 2`,
DHW: `status & 4`) or a positive `ch_active_seconds` / `dhw_active_seconds`.
Enable bits and the flame bit alone do not establish CH/DHW activity. The
full minute is excluded from heating-only figures if any DHW activity occurs,
even if CH was active for another part of it. Minute means cannot reconstruct
power separately for the heating and DHW portions of such a mixed minute.

A non-NULL `status` establishes whether each activity is on or off. For older
rows without status, 60 known seconds and a non-NULL duration establish the
corresponding activity; a positive duration also proves some activity with
partial coverage. Unknown state is not treated as activity or inactivity.
Proven CH activity with unknown DHW state can contribute to total consumption,
but cannot establish eligibility for heating-only figures.

If there is no qualifying activity, mean power is NULL and consumption is zero
where inactivity/exclusion is known. When eligibility is entirely unknown,
consumption is NULL too. Unknown power during active minutes is skipped rather
than fabricated as zero; sums represent only the known eligible minute data.

Each eligible stored minute contributes one full minute (`kW / 60 = kWh`), including
carried-forward readings and a partial final capture minute. Missing rows add
no energy; incomplete periods are not scaled up to a full hour/day. Counters
help identify partial data but do not distinguish carried values from fresh
measurements. Power and energy are estimates from the chosen modulation model,
not metered gas use.

Gas-volume columns use the approximate natural-gas conversion **1 m³ = 10.55 kWh**,
so `m³ = kWh / 10.55` (see [ČEZ's conversion explanation](https://www.cez.cz/cs/clanky/plyn/vypocet-z-ceho-se-sklada-cena-plynu-a-jak-prepocitat-m3-na-kwh-188871)).
No boiler-efficiency adjustment is applied. The fixed factor is an estimate;
actual gas energy per cubic metre varies. Gas columns preserve the corresponding
energy column's zero/NULL and missing-data behavior. Daily DHW totals assign the
whole minute to DHW when any DHW activity is known, including mixed CH/DHW
minutes; minute averages cannot separate their individual energy use.
These calculations use ordinary `SUM`, `CASE` and division, also supported by
MySQL; MySQL still requires its own timestamp/grouping syntax and backend adapter.

Existing databases receive the added view columns on the next collector connection;
measurements and checkpoints are preserved.

Daily temperature and power averages are computed directly from minute data,
so a short hour is not weighted equally with a full hour. UTC day/hour boundaries
are independent of the database session's timezone and daylight saving time.
Hours/days with neither a temperature nor a power value have no row.

```sql
SELECT time, outside_temperature, heating_pwr,
       boiler_consumption, heating_consumption
FROM hourly_stats
WHERE stream_id = 'default'
ORDER BY time;
```

Use `daily_stats` for daily results. In a Grafana PostgreSQL time-series panel,
add `AND $__timeFilter(time)` after the stream filter. The filter selects bucket
start timestamps, not a recalculated partial bucket.

### View names and upgrades

Grafana presentation views use the `gf_` prefix: `gf_temperatures`,
`gf_boiler_states`, `gf_modulation`, `gf_pressure` and `gf_boiler_output`.
General-purpose views `hourly_stats`, `daily_stats` and `source_progress`
remain unprefixed. Existing databases automatically rename unprefixed presentation
views and older `grafana_` views on the next collector connection. Stored
measurements and checkpoints are preserved. Update external dashboard queries
to the new names; the old names are not retained as aliases.

The former `hourly_outside_temperature` (and any corresponding daily view) is
renamed to `hourly_stats` / `daily_stats` automatically on connection, then
extended with the new columns. Older `grafana_` names are also migrated. Update
dashboard queries to use the new names. Minute records and checkpoints are
not rewritten by this view migration.
