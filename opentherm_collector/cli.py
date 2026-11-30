"""Command-line discovery, archive import, and incremental ingestion."""

import argparse
from dataclasses import asdict
import json
import logging
from pathlib import Path
import time

from .collector import Collector
from .database import DatabaseError, connect, is_postgres
from .sources import LocalSource, SSHSource


def nonnegative(value):
    number = float(value)
    if not 0 <= number < float('inf'):
        raise argparse.ArgumentTypeError('must be finite and nonnegative')
    return number


def port(value):
    number = int(value)
    if not 1 <= number <= 65535:
        raise argparse.ArgumentTypeError('must be between 1 and 65535')
    return number


def main(argv=None):
    parser = argparse.ArgumentParser(description='Collect OpenTherm logs into SQLite or PostgreSQL')
    parser.add_argument('--database', default='opentherm.sqlite3', help='SQLite path or postgresql:// URL (schema v2)')
    parser.add_argument('--verbose', action='store_true')
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('init-db', help='initialize a fresh database')
    clear = sub.add_parser('clear-db', help='delete all minute records and checkpoints; stop collectors first')
    clear.add_argument('--yes', action='store_true', help='confirm permanent deletion of all collector data')
    for name in ('discover', 'ingest', 'watch', 'import'):
        command = sub.add_parser(name, help={
            'discover': 'list naturally ordered files without reading contents or opening a database',
            'ingest': 'tail growing/rotating files and commit completed minute fragments',
            'watch': 'alias for ingest',
            'import': 'import currently available data and exit; newest file stays resumable',
        }[name])
        location = command.add_mutually_exclusive_group(required=True)
        location.add_argument('--input-dir', type=Path, help='local capture directory')
        location.add_argument('--ssh-host', help='Raspberry Pi hostname/IP or SSH Host alias')
        command.add_argument('--pattern', help='filename glob (local: *.log; SSH: kotel.*.log)')
        command.add_argument('--stream-id', default='default', help='stable identity of one independent capture stream')
        command.add_argument('--ssh-user', default='root')
        command.add_argument('--ssh-port', type=port, default=22)
        command.add_argument('--ssh-timeout', type=nonnegative, default=15,
                             help='SSH authentication, SFTP startup and operation timeout in seconds')
        command.add_argument('--ssh-key', type=Path, help='private key file path; omit to use SSH agent/default keys')
        command.add_argument('--ssh-known-hosts', type=Path, help='additional trusted host keys file')
        command.add_argument('--ssh-config', type=Path, help='SSH config for hostname/identity-file aliases')
        command.add_argument('--ssh-legacy-rsa', action='store_true',
                             help='use legacy RSA authentication signatures for old SSH servers')
        command.add_argument('--remote-dir', default='/root')
        if name in ('ingest', 'watch', 'import'):
            command.add_argument('--poll-seconds', type=nonnegative, default=45,
                                 help='seconds between source scans (default: 45)')
            command.add_argument('--settle-seconds', type=nonnegative, default=2,
                                 help='unchanged observation interval before finalizing an older rotated file')
            command.add_argument('--max-status-gap', type=nonnegative, default=None,
                                 help='optional legacy limit for state-duration inference; default: no expiry')
        if name in ('ingest', 'watch'):
            command.add_argument('--once', action='store_true', help='read currently available bytes once and exit; latest minute stays pending')
        if name == 'import':
            command.add_argument('--complete-files', action='store_true',
                                 help='finalize every file, including an unterminated final line; '
                                      'only use for an immutable, completed archive')
    args = parser.parse_args(argv)
    if args.command == 'clear-db' and not args.yes:
        parser.error('clear-db deletes all measurements and checkpoints; stop collectors and add --yes to confirm')
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format='%(asctime)s %(levelname)s %(message)s')
    source, db = None, None
    try:
        if args.command == 'clear-db':
            db = connect(args.database)
            db.clear_data()
            logging.info('Cleared all minute records, file checkpoints and capture streams; schema retained')
            return 0
        if args.command == 'init-db':
            db = connect(args.database)
            logging.info('Initialized database schema v2 (%s)', db.backend)
            return 0
        if args.ssh_host:
            source = SSHSource(args.ssh_host, args.remote_dir, args.pattern or 'kotel.*.log',
                               args.ssh_user, args.ssh_port, args.ssh_key,
                               args.ssh_known_hosts, args.ssh_config, timeout=args.ssh_timeout,
                               legacy_rsa=args.ssh_legacy_rsa)
        else:
            source = LocalSource(args.input_dir, args.pattern or '*.log')
            if (args.command != 'discover' and not is_postgres(args.database)
                    and Path(args.database).resolve().is_relative_to(args.input_dir.resolve())):
                parser.error('place the database outside the input directory')
        if args.command == 'discover':
            files = source.list_files()
            print(json.dumps([dict(asdict(f), newest=i == len(files)-1) for i, f in enumerate(files)], indent=2))
            logging.info('Discovered %d matching files', len(files))
            return 0
        if args.poll_seconds <= 0 or (args.max_status_gap is not None and args.max_status_gap <= 0):
            parser.error('--poll-seconds and --max-status-gap must be greater than zero')
        db = connect(args.database)
        complete_files = args.command == 'import' and args.complete_files
        collector = Collector(db, source, args.stream_id, args.settle_seconds,
                              complete_files=complete_files, max_status_gap=args.max_status_gap)
        once = args.command == 'import' or args.once
        logging.info('Starting %s for %s (stream=%s)', args.command, source.uri, args.stream_id)
        last_report = float('-inf')
        while True:
            try:
                if db.backend == 'postgres' and db.connection.closed:
                    replacement = connect(args.database)
                    try:
                        resumed = Collector(replacement, source, args.stream_id, args.settle_seconds,
                                            complete_files=complete_files,
                                            max_status_gap=args.max_status_gap)
                    except BaseException:
                        replacement.close()
                        raise
                    db.close()
                    db, collector = replacement, resumed
                result = collector.scan()
                logging.debug('Scan: %s', result)
                if time.monotonic()-last_report >= 30:
                    logging.info('Scan: %s; following source (latest minute may still be pending)', result)
                    last_report = time.monotonic()
                if once:
                    logging.info('Scan finished: %s', result)
                    return int(result['failed'] > 0)
            except (OSError, ValueError, DatabaseError) as exc:
                logging.error('Source scan failed; checkpoint retained: %s', exc)
                if once:
                    return 1
                source.close()
            time.sleep(args.poll_seconds)
    except KeyboardInterrupt:
        logging.info('Stopped; unfinished minute will be replayed from its checkpoint')
        return 0
    except (OSError, ValueError, DatabaseError) as exc:
        logging.error('%s', exc)
        return 1
    finally:
        if source is not None:
            source.close()
        if db is not None:
            db.close()
