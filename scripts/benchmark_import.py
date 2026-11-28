#!/usr/bin/env python3
"""Benchmark a deterministic archive import into a disposable database/schema."""

import argparse
import cProfile
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
import tempfile
import time
from uuid import uuid4
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

# Also support invocation from a source checkout without installing the package.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opentherm_collector.collector import Collector
from opentherm_collector.database import connect
from opentherm_collector.sources import LocalSource


def positive_int(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError('must be greater than zero')
    return number


def frame(data_id, value):
    word = (4 << 28) | (data_id << 16) | value
    if word.bit_count() % 2:
        word |= 1 << 31
    return f'B{word:08X}'


def generate(directory, minutes, messages_per_minute, files):
    """Generate valid statuses and all sensors with heating/DHW/idle cycles."""
    start = datetime(2021, 1, 1, tzinfo=timezone.utc)
    months = 'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()
    handles = []
    try:
        for index in range(files):
            handles.append((directory / f'capture.{index + 1}.log').open('w'))
        for minute in range(minutes):
            stamp = start + timedelta(minutes=minute)
            weekday = ('Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun')[stamp.weekday()]
            prefix = f'{weekday} {months[stamp.month - 1]} {stamp.day:02} {stamp:%H:%M}:'
            status = (0x030A, 0x030C, 0x0300)[(minute // 20) % 3]
            readings = [(0, status), (25, 50*256), (28, 35*256),
                        (26, 48*256), (24, 21*256), (27, 5*256),
                        (33, 65), (17, 50*256), (18, 384)]
            frames = [frame(*reading) for reading in readings]
            output = handles[min(files - 1, minute * files // minutes)]
            for message in range(messages_per_minute):
                second = message * 60 // messages_per_minute
                output.write(f'{prefix}{second:02} UTC {stamp.year}: {frames[message % len(frames)]}\n')
    finally:
        for handle in handles:
            handle.close()


@contextmanager
def benchmark_database(root, postgres_url):
    if not postgres_url:
        db = connect(root / 'benchmark.sqlite3')
        try:
            yield db
        finally:
            db.close()
        return
    import psycopg
    from psycopg import sql

    # Isolate every run: never initialize or clear the caller's existing schema.
    schema = 'benchmark_' + uuid4().hex
    with psycopg.connect(postgres_url, autocommit=True) as admin:
        admin.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
        try:
            url = urlsplit(postgres_url)
            query = [(key, value) for key, value in parse_qsl(url.query) if key != 'options']
            query.append(('options', f'-csearch_path={schema}'))
            db = connect(urlunsplit(url._replace(query=urlencode(query))))
            try:
                yield db
            finally:
                db.close()
        finally:
            admin.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--minutes', type=positive_int, default=1440)
    parser.add_argument('--messages-per-minute', type=positive_int, default=120)
    parser.add_argument('--files', type=positive_int, default=24)
    parser.add_argument('--work-dir', type=Path, help='parent directory for temporary input/database; choose the target disk')
    parser.add_argument('--postgres-url', default=os.environ.get('OPENTHERM_BENCHMARK_POSTGRES'),
                        help='benchmark PostgreSQL in a temporary schema; defaults to OPENTHERM_BENCHMARK_POSTGRES')
    parser.add_argument('--profile', type=Path, help='save cProfile data (adds profiling overhead)')
    parser.add_argument('--min-lines-per-second', type=positive_int,
                        help='fail below this machine-specific throughput budget')
    args = parser.parse_args(argv)
    if args.postgres_url and not args.postgres_url.startswith(('postgresql://', 'postgres://')):
        parser.error('--postgres-url must be a postgresql:// or postgres:// URL')
    if args.files > args.minutes:
        parser.error('--files must not exceed --minutes')
    with tempfile.TemporaryDirectory(prefix='opentherm-benchmark-', dir=args.work_dir) as folder:
        root = Path(folder)
        source_dir = root / 'input'
        source_dir.mkdir()
        generate(source_dir, args.minutes, args.messages_per_minute, args.files)
        size = sum(path.stat().st_size for path in source_dir.iterdir())
        source = LocalSource(source_dir)
        with benchmark_database(root, args.postgres_url) as db:
            collector = Collector(db, source, complete_files=True)
            profile = cProfile.Profile() if args.profile else None
            start = time.perf_counter()
            if profile:
                profile.enable()
            result = collector.scan()
            if profile:
                profile.disable()
            seconds = time.perf_counter() - start
            if profile:
                profile.dump_stats(str(args.profile))
            lines, rejected, invalid = db.execute(
                'SELECT SUM(message_count),SUM(rejected_count),SUM(invalid_count) FROM source_files').fetchone()
            rows = db.execute('SELECT COUNT(*) FROM minute_records').fetchone()[0]
            expected_lines = args.minutes * args.messages_per_minute
            valid = (result['failed'] == 0 and result['completed'] == args.files
                     and lines == expected_lines and rows == args.minutes and rejected == 0 and invalid == 0)
            lines = int(lines or 0)
            rate = lines / seconds
            print(json.dumps(dict(backend=db.backend, source='local', seconds=round(seconds, 4),
                                  lines=lines, minute_rows=rows, files=args.files, input_bytes=size,
                                  lines_per_second=round(rate, 1), mib_per_second=round(size / seconds / 2**20, 3),
                                  profiled=profile is not None, correct=valid), indent=2))
            return int(not valid or (args.min_lines_per_second is not None and rate < args.min_lines_per_second))


if __name__ == '__main__':
    raise SystemExit(main())
