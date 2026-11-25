"""Small database adapter for SQLite paths and PostgreSQL connection URLs."""

from pathlib import Path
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
        name = "schema_postgres.sql" if postgres else "schema.sql"
        db.executescript(Path(__file__).with_name(name).read_text())
        return db
    except BaseException:
        db.close()
        raise
