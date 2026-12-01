# OpenTherm collector

Read timestamped OpenTherm logs from a Raspberry Pi over SSH/SFTP, or from a
local directory, and store historical **one-minute state summaries** in SQLite
or PostgreSQL. The collector runs away from the Pi. The Pi continues reading
USB and rotating files; it needs no new ingestion agent.

Original logs stay in backup. **No raw messages, events, or rejected lines are
stored in SQL.** Only summaries and restart metadata are stored. See
[DATABASE.md](DATABASE.md) for the schema and nontrivial field definitions.

## Install

Python 3.10+ and SQLite 3.31+ (for generated columns) are required for SQLite
use. From this directory:

```sh
python3 -m venv .venv
.venv/bin/pip install '.[ssh,postgres]'
mkdir -p var
```

The optional `ssh` extra installs Paramiko, and `postgres` installs Psycopg 3.
Local-file ingestion into SQLite needs only Python's standard library.
The installed `opentherm-collector` command is equivalent to
`python -m opentherm_collector`.

## Discover files over SSH

Supply the address and private-key **file path** on the command line:

```sh
.venv/bin/python -m opentherm_collector discover \
  --ssh-host PI_ADDRESS --ssh-key /path/to/private_key
```

Defaults: user `root`, port `22`, directory `/root`, pattern `kotel.*.log`.
Override them with `--ssh-user`, `--ssh-port`, `--remote-dir`, and `--pattern`.
Discovery prints paths, sizes and modification times as JSON, marking the
newest file. It reads no file contents and opens no database.

Files sort naturally: `kotel.2.log` precedes `kotel.10.log`. Names must reflect
rotation order. Symlink and non-regular remote files are ignored. SSH patterns
match filenames within one directory; local patterns can include subdirectories.

Host keys must be trusted in the collector account's `~/.ssh/known_hosts`, or
in `--ssh-known-hosts`. Establish trust through ordinary SSH after verifying
the server fingerprint, for example:

```sh
ssh -i /path/to/private_key root@PI_ADDRESS true
```

Unknown/changed host keys are rejected. Key contents are never stored in SQL.
Omit `--ssh-key` to use an unlocked SSH agent/default keys. Hostname and
IdentityFile aliases can be read from `~/.ssh/config` or `--ssh-config`; user
and port are selected by collector flags. ProxyJump/ProxyCommand are not
supported in this initial version.

For old servers such as OpenSSH 6.0 that reject RSA-SHA2 public-key signatures,
add `--ssh-legacy-rsa` to `discover` or `ingest`. This explicitly selects legacy
RSA authentication signatures; host key verification remains enabled. Use
top-level `--verbose` to inspect the negotiated authentication algorithm.

SSH authentication and SFTP startup are logged separately. SFTP startup and
operations have a timeout (`--ssh-timeout`, default 15 seconds). If the last
message is about opening SFTP, verify that `sftp -i /path/to/key root@PI_ADDRESS`
works: an interactive SSH shell alone does not establish SFTP availability.
Normal ingestion prints periodic scan heartbeats, even when no new minute can
be committed. With the default polling interval, this is every 45 seconds.

## Create a PostgreSQL database

On the PostgreSQL host, use an administrator connection:

```sh
sudo -u postgres psql
```

For a new deployment:

```sql
CREATE ROLE opentherm LOGIN;
\password opentherm
CREATE DATABASE opentherm OWNER opentherm;
\quit
```

If PostgreSQL is remote, configure `listen_addresses` and `pg_hba.conf` to allow
the collector host and application user. Replace `DATABASE_HOST` below with
the actual database hostname or IP (`localhost` for the same machine).
Pass the password using PostgreSQL's standard `PGPASSWORD` environment variable.
It is read by the database driver for both initialization and ingestion:

```sh
export PGPASSWORD='YOUR_PASSWORD'
.venv/bin/python -m opentherm_collector \
  --database 'postgresql://opentherm@DATABASE_HOST/opentherm' init-db
```

Or enter it without putting the password in the command text (Bash):

```sh
read -rsp 'PostgreSQL password: ' PGPASSWORD
export PGPASSWORD
```

Cron, systemd, or another supervisor must supply `PGPASSWORD` to its own process
environment; a shell's export does not automatically affect a separately started
service. The collector does not prompt, print the password, or store it in SQL.
Standard libpq password files remain supported as an alternative, but no
password file is required.

Or use the standalone SQL file:

```sh
psql 'postgresql://opentherm@DATABASE_HOST/opentherm' -v ON_ERROR_STOP=1 \
  -f opentherm_collector/schema_postgres.sql
```

The database must already exist; objects use the connection's current schema.
SQL initialization is idempotent on v2. Version-1 databases are refused and left
untouched: choose a fresh v2 database and reimport backup logs. No destructive
migration runs.

## Start incremental ingestion

PostgreSQL:

```sh
.venv/bin/python -m opentherm_collector \
  --database 'postgresql://opentherm@DATABASE_HOST/opentherm' \
  ingest --ssh-host PI_ADDRESS --ssh-key /path/to/private_key
```

SQLite:

```sh
.venv/bin/python -m opentherm_collector --database var/opentherm.sqlite3 \
  ingest --ssh-host PI_ADDRESS --ssh-key /path/to/private_key
```

The SQLite file is created automatically; its parent directory must exist.
`--database` goes before the command. A file path selects SQLite; a
`postgresql://` or `postgres://` URL selects PostgreSQL. Keep a local database
outside the local input directory.

Ingestion polls every 45 seconds (`--poll-seconds`) and reads complete appended
lines directly. There is no persistent file cache. Incomplete final lines stay
in memory until a newline arrives. Logs report discovery and committed byte/line
positions; top-level `--verbose` adds scan details.

For another polling interval, add e.g. `--poll-seconds 90`. Historical catch-up
processes the available file sequence before sleeping; there is no polling
delay between completed files. Confirming rotation may require the next scan.
SSH reads reuse one file handle at a time. A bounded in-memory read-ahead window
(up to 1 MiB, four concurrent SFTP read requests) supplies parsing and checkpoint
fingerprints without repeatedly reopening/re-reading the file. The window is
discarded each scan so fingerprint checks still reach the remote server.

A minute is finalized when the next capture-time minute starts. Rotation also
finalizes the old file's partial minute. The older file must be unchanged for
`--settle-seconds` (default 2) before closure, and rotation must leave it closed.
EOF, an SSH outage, or a quiet file alone does not close the newest file. A
paused logger can leave its latest minute pending indefinitely.

Closed files are imported in one transaction per file, including all minute
updates and the final checkpoint. Failure rolls back that entire file pass.
Incremental processing of an active file retains per-completed-minute commits;
its unfinished minute remains pending as before.

On interruption, the unfinished fragment is reread from its SQL checkpoint,
reconstructing temporary sums/counts. Completed-minute writes and checkpoints
commit atomically. Connections are reused/re-established after failure. Missing
unfinished files, truncation, replacement, or changed prefix/checkpoint bytes
stop advancement and are logged for retry. Retain source files until processed.

For one pass, suitable for a scheduler:

```sh
.venv/bin/python -m opentherm_collector --database var/opentherm.sqlite3 \
  ingest --ssh-host PI_ADDRESS --ssh-key /path/to/private_key --once
```

The active minute remains pending. `watch` is an alias for `ingest`. A
[systemd example](deploy/opentherm-collector.service) is provided; replace its
host, key and database before installation. The example recycles the process
after six hours (`RuntimeMaxSec=6h`) and restarts it after five seconds.
`KillSignal=SIGINT` uses the collector's normal interrupt/cleanup path;
`TimeoutStopSec=60` bounds shutdown if it gets stuck. Durable checkpoints let
the next process resume; an unfinished transaction is replayed rather than
counted twice. A manual systemd stop leaves the service stopped. Adjust the
runtime to your preferred interval; cron is not required for this setup.

## Local archives

The same incremental engine accepts `--input-dir /path/to/logs` instead of
`--ssh-host`. By default, `import` reads available data once and leaves the newest file open:


```sh
python3 -m opentherm_collector --database var/history.sqlite3 import \
  --input-dir /space/svata/kotel/data/202104-202106 --pattern '*.log'
```

The Raspberry Pi may still be writing the newest file. `import` preserves its
unfinished minute and partial final line, then resumes from the durable checkpoint
on the next import or `ingest` run. Older rotated files are finalized after the
settling interval. `import` also accepts the same SSH options as `ingest`.
Initial processing starts from the first available file, including historical files.

For an immutable archive known to be complete, add `--complete-files`. This
finalizes the newest minute and processes an unterminated final line. Do not use
this flag on files still being written or copied. If any previously imported file
grows, the collector verifies its identity and prefix/checkpoint fingerprints,
then resumes at its committed offset even if it was marked completed. This also
supports older archive files arriving in pieces after later files were imported.
Late fragments preserve existing measured minute values and the current stream's
carry and accounted timeline; they can fill missing historical sensor values. Older versions of `import` finalized every file implicitly;
this default has changed to support active captures safely.

Use `--stream-id` for separate capture checkpoints and minute rows. Without an
existing value checkpoint, a new stream seeds its last known values from earlier
minute rows across all streams in the same database. A stream ID is bound to its
source location/pattern. Stable file names are checkpoint identities. Recopying
an archive under new names is not content-deduplicated; keep a canonical input
sequence. Minute averages retain the first actual measured mean for each sensor;
inherited values can be replaced by later actual readings. Diagnostics count
each file.

One-pass commands exit 0 on success and 1 on source/database failure. Continuous
mode retries failures. Invalid protocol/text records are counted and logged
with file/line numbers; their original text is available in the backup logs.

## Clear collected data

Stop all collector processes using the database first. To remove all minute
records, source files/checkpoints and capture streams, while keeping the schema,
views and indexes:

```sh
.venv/bin/python -m opentherm_collector \
  --database 'postgresql://opentherm@DATABASE_HOST/opentherm' clear-db --yes
```

The same command accepts a SQLite file path. PostgreSQL uses `PGPASSWORD` as
usual. Deletion is transactional and requires `--yes`. Raw backup files are
unaffected. The next ingestion starts from the first available source file.
SQLite keeps freed pages for reuse; clearing does not necessarily shrink its
file on disk.

## Grafana and queries

Use the PostgreSQL data source, Code mode, Time series format:

* [Temperature averages](grafana/postgres-temperatures.sql), degrees Celsius.
* [Operating durations/coverage](grafana/postgres-boiler-states.sql), seconds per minute.
* [Modulation](grafana/postgres-modulation.sql), percent.
* [Water pressure](grafana/postgres-pressure.sql), bar.
* [Estimated boiler output](grafana/postgres-boiler-output.sql), minute-average kW,
  estimated as `(2.6 + 15.7 * modulation / 100) * flame_on_seconds / 60`.
  This uses the natural-gas Geminox THRi 2–17's 2.6–18.3 kW firing range at
  50/30 °C. Full flame-status coverage is required; flame off throughout gives
  zero, incomplete coverage or missing firing modulation gives NULL.
  The stored modulation is an arithmetic minute mean, so weighting it by flame
  duration approximates their overlap. Existing databases recalculate historical
  estimates automatically on the next collector connection. See
  [power-estimate details](DATABASE.md) for limitations.

`hourly_stats` and `daily_stats` exclude inactive minutes from power/energy:
`heating_pwr` and `heating_consumption` require active CH with DHW off;
`boiler_consumption` requires CH or DHW activity. Mixed CH/DHW minutes count
towards total consumption and daily `dhw_consumption` (kWh).
Both views expose `heating_consumption_gas` (m³); daily stats also expose
`dhw_consumption_gas` (m³). Gas estimates divide the corresponding kWh by
10.55, without a boiler-efficiency adjustment. The raw minute power estimate is unchanged.

Examples filter stream `default`. SQLite views use Unix seconds for `time`;
PostgreSQL views use native timestamps. The wide table can be queried directly:

```sql
SELECT minute_utc, flow_temperature, return_temperature,
       water_pressure, modulation, boiler_output_kw,
       flame_on_seconds, status_known_seconds
FROM minute_records
WHERE stream_id = 'default'
ORDER BY minute_utc;

SELECT time, outside_temperature, heating_pwr, boiler_consumption, heating_consumption
FROM hourly_stats
WHERE stream_id = 'default'
ORDER BY time;

SELECT time, outside_temperature, heating_pwr, boiler_consumption,
       heating_consumption, heating_consumption_gas,
       dhw_consumption, dhw_consumption_gas
FROM daily_stats
WHERE stream_id = 'default'
ORDER BY time;

SELECT * FROM source_progress ORDER BY path;
```

Last known sensor values and status are carried forward until changed, including
across rotated files and restarts. The stream checkpoint stores exact last
readings; minute rows retain measured averages where available. Missing minutes
up to the next observed minute inherit those values. No future rows are invented.
`ch_changes`, `dhw_changes` and `flame_changes` count both switching directions;
`burner_starts` counts flame off-to-on only. First observation is not a change.
There is no default expiry; `--max-status-gap` optionally limits only the legacy
duration/transition inference. See `DATABASE.md` for migration/bootstrap details.

## Verify

```sh
python3 -m unittest discover -s tests -v
```

Optional tests use real PostgreSQL and a temporary, key-authenticated SSH/SFTP
server on loopback:

```sh
OPENTHERM_TEST_POSTGRES='postgresql://collector@localhost/opentherm_test' \
OPENTHERM_TEST_SSH=1 .venv/bin/python -m unittest discover -s tests -v
```

PostgreSQL tests create/remove unique schemas and require schema-creation
permissions. SSH tests require the ssh extra and permission to bind loopback
sockets. Without these settings, the corresponding tests are skipped.

### Import performance

At startup, import logs name each file as its checkpoint is checked and report
whether it is fully imported, partially imported (resuming), or not imported yet,
including the checkpoint line/byte position and current file size. In watch mode,
these checks are logged when a file's checkpoint is first loaded, not on every poll.

Normal import logs include elapsed seconds and KiB/s for each file pass, including
source reads, parsing, database work and commit. Rates count newly read content;
checkpoint fingerprint probes are not included in the byte count. With `--verbose`,
SSH imports also log cumulative opens, read requests, cache hits and received bytes.

Run the repeatable local SQLite benchmark from the checkout:

```sh
python3 scripts/benchmark_import.py --work-dir .
```

It generates 24 completed files with 172,800 valid messages spanning one day,
then imports them into a temporary database. Generation and database setup are
excluded from the timing. Output includes lines/s, MiB/s, elapsed seconds and a
correctness check of message and minute-row counts. Temporary files are removed
afterwards. `--work-dir` chooses the parent directory for both the input and
SQLite database, so use the disk you want to measure. By default this measures a synthetic
local archive with SQLite, not SSH transfer or PostgreSQL server latency.

For an explicit regression budget and a CPU profile:

```sh
python3 scripts/benchmark_import.py --work-dir . --min-lines-per-second 50000
python3 scripts/benchmark_import.py --profile /tmp/import.prof
python3 -c "import pstats; pstats.Stats('/tmp/import.prof').strip_dirs().sort_stats('cumulative').print_stats(20)"
```

The budget command exits nonzero when throughput falls below the supplied
threshold, or the imported counts are incorrect. Choose the threshold from
repeated measurements on the same machine and disk; 50,000 is only an example.
Profiling adds overhead, so compare throughput using runs without `--profile`.
`--minutes`, `--messages-per-minute` and `--files` adjust the workload.

To benchmark PostgreSQL over your actual network, install the `postgres` extra
and set the benchmark connection URL:

```sh
export OPENTHERM_BENCHMARK_POSTGRES='postgresql://collector@server/opentherm'
python3 scripts/benchmark_import.py --minutes 1440 --messages-per-minute 120
```

Authentication uses the same libpq environment/password-file settings as the
collector. Each run creates a uniquely named temporary schema in that database,
then removes it; existing tables and checkpoints are not used or cleared.
The account needs permission to create schemas. Unset the variable to return to
SQLite. Match `--messages-per-minute` and `--files` to your actual captures:
the number of minute buckets affects database work independently of line count.

To profile an actual local archive import using a fresh diagnostic database:

```sh
python3 -m cProfile -o /tmp/actual-import.prof -m opentherm_collector \
  --database /tmp/import-check.sqlite3 import --input-dir /path/to/archive
```

Use a new database path for each measurement: existing checkpoints otherwise
measure a resumed scan instead of the full import. The same cProfile invocation
can wrap `ingest --once` with the usual SSH or PostgreSQL options. Cumulative
`read` time points to source I/O; database `execute`/`commit` time points to SQL
or storage; `parse_line` time measures protocol/timestamp parsing. Their times
include nested calls and must not be added together. PostgreSQL pipelines completed-file writes and reads both checkpoint guards
in a single query to reduce network waits. This requires libpq 14 or newer;
older clients use synchronous writes. The SQL and transaction behavior also
remain usable for a future MySQL adapter without PostgreSQL pipelining.
Network latency and the number of minute buckets can still dominate throughput. Closed archives use one transaction per file;
live ingestion commits completed minute fragments.

A development comparison using the default 172,800-message workload and a local
PostgreSQL 14 server behind a proxy adding 2 ms per server response measured:

| Import path | Elapsed | Lines/s |
| --- | ---: | ---: |
| Original synchronous queries | 32.12 s | 5,379 |
| Combined checkpoint read and file-level pipeline | 6.61 s | 26,145 |

Both runs imported 1,440 minute rows from 24 files correctly. This demonstrates
latency sensitivity on a synthetic workload; it is not a prediction for another
machine, archive, message density or network. Pipelining preserves file-level
atomicity and synchronizes before commit so deferred database errors trigger
rollback and replay.

### File and stream identity

The stream ID and bare filename identify a checkpoint. Directory paths and
source URIs are not identity checks: moving a capture directory can resume
unfinished files and import new rotated files in the same stream. `source_uri`
records the current location as metadata; `source_files.path` stores only the
filename. Existing full paths are converted on collector startup transactionally.
Duplicate filenames within a stream or input selection are rejected.
Sizes and prefix/checkpoint fingerprints still detect changed or truncated data.
Use distinct stream IDs for independent captures that reuse filenames.
