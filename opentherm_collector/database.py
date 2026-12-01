"""Small database adapter for SQLite paths and PostgreSQL connection URLs."""

from contextlib import contextmanager
from pathlib import Path
import re
import sqlite3


class DatabaseError(RuntimeError):
    """A backend connection or SQL operation failed."""


class DatabasePasswordRequired(DatabaseError):
    """The server requested a password and libpq could not find one."""


def is_postgres(database) -> bool:
    return str(database).startswith(("postgresql://", "postgres://"))


class Database:
    def __init__(self, connection, backend, driver_error):
        self.connection = connection
        self.backend = backend
        self.driver_error = driver_error

    def execute(self, sql, parameters=None):
        # Application SQL uses positional '?' placeholders. Values always go
        # through the driver's binding API, never through SQL interpolation.
        if self.backend == "postgres":
            sql = sql.replace("?", "%s")
        try:
            if parameters is None:
                return self.connection.execute(sql)
            return self.connection.execute(sql, parameters)
        except self.driver_error as exc:
            raise DatabaseError(str(exc)) from exc

    @contextmanager
    def pipeline(self):
        """Batch PostgreSQL writes, surfacing deferred errors before commit.

        SQLite and older libpq clients keep the synchronous path. This is a
        driver optimization; SQL and transaction semantics stay portable.
        """
        if self.backend != 'postgres':
            yield
            return
        from psycopg import pq
        try:
            if pq.version() >= 140000:
                with self.connection.pipeline():
                    yield
            else:
                yield
        except self.driver_error as exc:
            raise DatabaseError(str(exc)) from exc

    def executescript(self, sql):
        try:
            if self.backend == "sqlite":
                self.connection.executescript(sql)
            else:
                self.connection.execute(sql)
        except self.driver_error as exc:
            self.connection.rollback()
            raise DatabaseError(str(exc)) from exc

    def begin_import(self):
        if self.backend == "sqlite":
            self.execute("BEGIN IMMEDIATE")
        else:
            self.execute("BEGIN")
            try:
                # Serializes checkpoint checks across collectors without
                # blocking Grafana readers. Held only for this file import.
                self.execute("LOCK TABLE source_files IN SHARE ROW EXCLUSIVE MODE")
            except BaseException:
                self.rollback()
                raise

    def insert_file(self, stream_id, path, identity):
        sql = "INSERT INTO source_files(stream_id,path,identity) VALUES (?,?,?)"
        values = (stream_id, path, identity)
        if self.backend == "postgres":
            return self.execute(sql + " RETURNING id", values).fetchone()[0]
        return self.execute(sql, values).lastrowid

    def commit(self):
        try:
            self.connection.commit()
        except self.driver_error as exc:
            raise DatabaseError(str(exc)) from exc

    def rollback(self):
        try:
            self.connection.rollback()
        except self.driver_error as exc:
            raise DatabaseError(str(exc)) from exc

    def close(self):
        self.connection.close()

    def clear_data(self):
        """Reset application data/checkpoints, preserving schema and views."""
        self.begin_import()
        try:
            if self.backend == 'postgres':
                self.execute('TRUNCATE TABLE minute_records, source_files, capture_streams RESTART IDENTITY')
            else:
                for table in ('minute_records', 'source_files', 'capture_streams'):
                    self.execute(f'DELETE FROM {table}')
            self.commit()
        except BaseException:
            self.rollback()
            raise


def _rename_legacy_views(db):
    """Rename legacy series/statistics views, retaining dependencies and grants."""
    if db.backend == 'postgres':
        views = db.execute('SELECT viewname FROM pg_views WHERE schemaname=current_schema()').fetchall()
    else:
        views = db.execute("SELECT name,sql FROM sqlite_master WHERE type='view'").fetchall()
    names = {r[0] for r in views}
    rename = {}
    for name in ('temperatures', 'boiler_states', 'modulation', 'pressure', 'boiler_output'):
        for old in (name, 'grafana_' + name):
            if old in names:
                rename[old] = 'gf_' + name
    for period in ('hourly', 'daily'):
        for old in (period + '_outside_temperature', 'grafana_' + period + '_outside_temperature',
                    'grafana_' + period + '_stats'):
            if old in names:
                rename[old] = period + '_stats'
    if not rename:
        return
    if any(name in names for name in rename.values()) or len(set(rename.values())) != len(rename):
        raise ValueError('both prefixed and unprefixed views exist; resolve the naming conflict before reconnecting')
    if db.backend == 'postgres':
        for old, new in rename.items():
            db.execute(f'ALTER VIEW {old} RENAME TO {new}')
        return
    # SQLite has no ALTER VIEW RENAME. Recreate definitions transactionally,
    # including custom dependent views, without touching literals/comments.
    tokens = re.compile(r"'(?:''|[^'])*'|--[^\n]*|/\*[\s\S]*?\*/|"
                        r'"(?:""|[^"])*"|`(?:``|[^`])*`|\[[^\]]*\]|\w+|[^\w\s]')

    def rewrite(sql):
        matches = list(tokens.finditer(sql))
        replacements = []
        previous = ''
        for i, match in enumerate(matches):
            token = match.group()
            if token.startswith(("'", '--', '/*')):
                continue
            identifier = token.strip('"`[]')
            following = matches[i + 1].group() if i + 1 < len(matches) else ''
            # A view can share its name with a column (e.g. modulation).
            # Rewrite relation names and qualified references, never columns.
            if identifier in rename and (previous.upper() in ('VIEW', 'FROM', 'JOIN')
                                         or following == '.'):
                replacement = rename[identifier]
                if token[0] in ('"', '`', '['):
                    replacement = token[0] + replacement + token[-1]
                replacements.append((match.start(), match.end(), replacement))
            previous = token
        for start, end, replacement in reversed(replacements):
            sql = sql[:start] + replacement + sql[end:]
        return sql

    for name, _ in views:
        db.execute('DROP VIEW "' + name.replace('"', '""') + '"')
    for _, sql in views:
        db.execute(rewrite(sql))



def _upgrade_output_estimate(db):
    """Recompute stored estimates without changing readings or checkpoints.

    PostgreSQL 14 cannot replace a stored generation expression in place.
    SQLite cannot add a STORED generated column to an existing populated table.
    Both migrations run inside the caller's transaction.
    """
    expression = (
        'CASE WHEN status_known_seconds = 60 AND flame_on_seconds = 0 THEN 0.0 '
        'WHEN status_known_seconds = 60 THEN '
        '(2.6 + modulation * 15.7 / 100.0) * flame_on_seconds / 60.0 ELSE NULL END')
    if db.backend == 'postgres':
        previous = db.execute(
            "SELECT generation_expression FROM information_schema.columns "
            "WHERE table_schema=current_schema() AND table_name='minute_records' "
            "AND column_name='boiler_output_kw'").fetchone()[0]
        if previous and all(token in previous for token in
                            ('2.6', '15.7', 'flame_on_seconds', 'status_known_seconds')):
            return
        views = db.execute(
            "SELECT viewname,definition FROM pg_views WHERE schemaname=current_schema() "
            "AND viewname IN ('gf_boiler_states','gf_boiler_output','hourly_stats','daily_stats')").fetchall()
        grants = db.execute(
            "SELECT table_name,grantee,privilege_type,is_grantable FROM information_schema.table_privileges "
            "WHERE table_schema=current_schema() "
            "AND table_name IN ('gf_boiler_states','gf_boiler_output','hourly_stats','daily_stats')").fetchall()
        for view in ('gf_boiler_states', 'gf_boiler_output', 'hourly_stats', 'daily_stats'):
            db.execute(f'DROP VIEW IF EXISTS {view}')
        # Deliberately no CASCADE: unexpected external dependencies must cause
        # rollback rather than silently deleting custom views.
        db.execute('ALTER TABLE minute_records DROP COLUMN boiler_output_kw')
        db.execute('ALTER TABLE minute_records ADD COLUMN boiler_output_kw DOUBLE PRECISION '
                   f'GENERATED ALWAYS AS ({expression}) STORED')
        for view, definition in views:
            db.execute(f'CREATE VIEW {view} AS {definition}')
        for view, grantee, privilege, grantable in grants:
            role = 'PUBLIC' if grantee == 'PUBLIC' else '"' + grantee.replace('"', '""') + '"'
            option = ' WITH GRANT OPTION' if grantable == 'YES' else ''
            db.execute(f'GRANT {privilege} ON {view} TO {role}{option}')
        return

    original = db.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='minute_records'").fetchone()[0]
    if re.sub(r'\s+', '', expression) in re.sub(r'\s+', '', original):
        return
    updated, count = re.subn(
        r'(boiler_output_kw\s+DOUBLE PRECISION\s+GENERATED ALWAYS AS\s*\()'
        r'(?:0\.5\s*\+\s*modulation\s*\*\s*16\.5|modulation\s*\*\s*17(?:\.0)?)'
        r'\s*/\s*100(?:\.0)?(\)\s*STORED)',
        lambda match: match[1] + expression + match[2], original, flags=re.I)
    if count != 1:
        raise ValueError('unrecognized boiler_output_kw expression; database was not modified')
    create, count = re.subn(r'(?i)CREATE TABLE (?:IF NOT EXISTS )?["`\[]?minute_records["`\]]?',
                            'CREATE TABLE minute_records_output_upgrade', updated, count=1)
    if count != 1:
        raise ValueError('unrecognized minute_records definition; database was not modified')
    # Preserve custom columns, indexes, triggers and views as well as built-ins.
    # Temporarily dropping views avoids broken-view validation during rename.
    views = db.execute("SELECT name,sql FROM sqlite_master WHERE type='view' AND sql IS NOT NULL").fetchall()
    extras = db.execute("SELECT sql FROM sqlite_master WHERE tbl_name='minute_records' "
                        "AND type IN ('index','trigger') AND sql IS NOT NULL").fetchall()
    columns = [r[1] for r in db.execute('PRAGMA table_xinfo(minute_records)').fetchall() if r[6] == 0]
    quoted = ','.join('"' + c.replace('"', '""') + '"' for c in columns)
    for name, _ in views:
        db.execute('DROP VIEW "' + name.replace('"', '""') + '"')
    db.execute(create)
    db.execute(f'INSERT INTO minute_records_output_upgrade({quoted}) SELECT {quoted} FROM minute_records')
    db.execute('DROP TABLE minute_records')
    db.execute('ALTER TABLE minute_records_output_upgrade RENAME TO minute_records')
    for (sql,) in extras:
        db.execute(sql)
    for _, sql in views:
        db.execute(sql)


def connect(database, *, password=None) -> Database:
    """Connect and initialize; the PostgreSQL driver is an optional dependency."""
    postgres = is_postgres(database)
    if postgres:
        try:
            import psycopg
        except ImportError as exc:
            raise ValueError("PostgreSQL requires psycopg: install '.[postgres]'") from exc
        try:
            options = {} if password is None else {"password": password}
            connection = psycopg.connect(str(database), autocommit=True, connect_timeout=10, **options)
        except psycopg.Error as exc:
            pgconn = getattr(exc, "pgconn", None)
            if getattr(pgconn, "needs_password", False) or "fe_sendauth: no password supplied" in str(exc):
                raise DatabasePasswordRequired(
                    "PostgreSQL requires a password. Set PGPASSWORD in the collector's environment "
                    "and retry. The password does not need to appear in the database URL."
                ) from exc
            raise DatabaseError(str(exc)) from exc
        db = Database(connection, "postgres", psycopg.Error)
    else:
        try:
            connection = sqlite3.connect(database, timeout=30)
        except sqlite3.Error as exc:
            raise DatabaseError(str(exc)) from exc
        db = Database(connection, "sqlite", sqlite3.Error)
    try:
        if postgres:
            db.execute("SET TIME ZONE 'UTC'")
            exists = db.execute("SELECT to_regclass('schema_version')").fetchone()[0] is not None
        else:
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("PRAGMA journal_mode = WAL")
            db.execute("PRAGMA synchronous = FULL")
            exists = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_version'"
            ).fetchone() is not None
        if exists and db.execute("SELECT version FROM schema_version").fetchall() != [(2,)]:
            raise ValueError("database schema is not v2; select a fresh database. Existing data was not modified")
        if exists:
            try:
                db.execute('SELECT water_pressure,boiler_output_kw FROM minute_records LIMIT 0')
            except DatabaseError as exc:
                raise ValueError('database uses an earlier development schema; select a fresh database and reimport backup logs') from exc
            # Additive v2 upgrade: old minutes remain unknown, never fabricate
            # their status from runtime totals or the latest stream checkpoint.
            db.begin_import()
            try:
                _rename_legacy_views(db)
                if postgres:
                    columns = {r[0] for r in db.execute(
                        "SELECT column_name FROM information_schema.columns "
                        "WHERE table_schema=current_schema() AND table_name='minute_records'").fetchall()}
                else:
                    columns = {r[1] for r in db.execute('PRAGMA table_xinfo(minute_records)').fetchall()}
                refresh_boiler_view = any(c not in columns for c in
                                          ('status', 'ch_changes', 'dhw_changes', 'flame_changes'))
                if 'status' not in columns:
                    db.execute('ALTER TABLE minute_records ADD COLUMN status INTEGER CHECK (status BETWEEN 0 AND 65535)')
                for column in ('ch_changes', 'dhw_changes', 'flame_changes'):
                    if column not in columns:
                        db.execute(f'ALTER TABLE minute_records ADD COLUMN {column} INTEGER CHECK ({column} >= 0)')
                if postgres:
                    stream_columns = {r[0] for r in db.execute(
                        "SELECT column_name FROM information_schema.columns "
                        "WHERE table_schema=current_schema() AND table_name='capture_streams'").fetchall()}
                else:
                    stream_columns = {r[1] for r in db.execute('PRAGMA table_info(capture_streams)').fetchall()}
                if 'last_values' not in stream_columns:
                    db.execute('ALTER TABLE capture_streams ADD COLUMN last_values TEXT')
                if not postgres and refresh_boiler_view:
                    db.execute('DROP VIEW IF EXISTS gf_boiler_states')
                _upgrade_output_estimate(db)
                db.commit()
            except BaseException:
                db.rollback()
                raise
        name = "schema_postgres.sql" if postgres else "schema-sqlite.sql"
        db.executescript(Path(__file__).with_name(name).read_text())
        return db
    except BaseException:
        db.close()
        raise
