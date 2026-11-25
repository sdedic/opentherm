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
Normal ingestion prints a scan heartbeat every 30 seconds, even when no new
minute can be committed.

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

Ingestion polls every two seconds (`--poll-seconds`) and reads complete appended
lines directly. There is no persistent file cache. Incomplete final lines stay
in memory until a newline arrives. Logs report discovery and committed byte/line
positions; top-level `--verbose` adds scan details.

A minute is finalized when the next capture-time minute starts. Rotation also
finalizes the old file's partial minute. The older file must be unchanged for
`--settle-seconds` (default 2) before closure, and rotation must leave it closed.
EOF, an SSH outage, or a quiet file alone does not close the newest file. A
paused logger can leave its latest minute pending indefinitely.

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
host, key and database before installation.

## Local archives

The same incremental engine accepts `--input-dir /path/to/logs` instead of
`--ssh-host`. For a local archive known to be complete:

```sh
python3 -m opentherm_collector --database var/history.sqlite3 import \
  --input-dir /space/svata/kotel/data/202104-202106 --pattern '*.log'
```

`import` treats every file as closed and processes an unterminated final line.
It is local-only; use `ingest` for SSH sources with an active file. Initial
processing starts from the first available file, including historical files.

Use `--stream-id` for independent capture streams. A stream ID is bound to its
source location/pattern. Stable file names are checkpoint identities. Recopying
an archive under new names is not content-deduplicated; keep a canonical input
sequence. Minute averages still obey first-non-NULL merging, but diagnostics
count each file.

One-pass commands exit 0 on success and 1 on source/database failure. Continuous
mode retries failures. Invalid protocol/text records are counted and logged
with file/line numbers; their original text is available in the backup logs.

## Grafana and queries

Use the PostgreSQL data source, Code mode, Time series format:

* [Temperature averages](grafana/postgres-temperatures.sql), degrees Celsius.
* [Operating durations/coverage](grafana/postgres-boiler-states.sql), seconds per minute.
* [Modulation](grafana/postgres-modulation.sql), percent.
* [Water pressure](grafana/postgres-pressure.sql), bar.
* [Estimated boiler output](grafana/postgres-boiler-output.sql), kW, calculated
  as modulation percent times the nominal 17 kW output divided by 100.

Examples filter stream `default`. SQLite views use Unix seconds for `time`;
PostgreSQL views use native timestamps. The wide table can be queried directly:

```sql
SELECT minute_utc, flow_temperature, return_temperature,
       water_pressure, modulation, boiler_output_kw,
       flame_on_seconds, status_known_seconds
FROM minute_records
WHERE stream_id = 'default'
ORDER BY minute_utc;

SELECT * FROM source_progress ORDER BY path;
```

State is carried forward for at most `--max-status-gap` seconds (default 120),
then becomes unknown. It is bounded by observed capture time; no future minutes
are invented. Missing coverage must not be interpreted as idle operation.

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
