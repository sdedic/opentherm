"""Checkpointed, direct-source ingestion of append-only rotating capture files."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import logging
import time

from .database import DatabaseError, connect
from .protocol import parse_line
from .sources import natural_key

LOG = logging.getLogger(__name__)
# Only the boiler's authoritative reply/acknowledgement supplies a minute value.
SIGNALS = {25: 'flow_temperature', 28: 'return_temperature',
           26: 'dhw_temperature', 24: 'room_temperature',
           27: 'outside_temperature', 33: 'exhaust_temperature',
           17: 'modulation', 18: 'water_pressure'}
AVERAGES = tuple(SIGNALS.values())
FILE_COLUMNS = ('id', 'identity', 'prefix_length', 'prefix_sha256', 'anchor_length',
                'anchor_sha256', 'observed_size', 'committed_offset', 'committed_lines', 'completed')
MAX_LINE_BYTES = 65536
CHUNK_SIZE = 65536


class ChangedFile(ValueError):
    """A capture was replaced, truncated, or modified behind its checkpoint."""


class CheckpointConflict(ValueError):
    """Another collector advanced a checkpoint; reload before processing more."""


def epoch(stamp):
    if isinstance(stamp, str):
        stamp = datetime.fromisoformat(stamp.replace('Z', '+00:00'))
    return stamp.timestamp()


def iso(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


@dataclass
class PendingFile:
    file_id: int
    checkpoint: int
    committed_lines: int
    read_offset: int
    line_number: int
    prefix_length: int
    prefix_sha256: str | None
    anchor_length: int
    anchor_sha256: str | None
    identity: str | None
    observed_size: int
    completed: bool = False
    status_timestamp: object = None
    status_bits: int | None = None
    accounted_until: object = None
    version: int = 0
    buffer: bytes = b''
    minute: str | None = None
    records: list = field(default_factory=list)


class Collector:
    def __init__(self, db, source, stream_id='default', settle_seconds=2.0,
                 complete_files=False, max_status_gap=120.0):
        self.db, self.source, self.stream_id = db, source, stream_id
        self.settle_seconds = settle_seconds
        self.complete_files = complete_files
        self.max_status_gap = max_status_gap
        self.pending = {}
        self.observed = {}
        db.begin_import()
        try:
            previous = db.execute('SELECT source_uri FROM capture_streams WHERE id=?', (stream_id,)).fetchone()
            if previous and previous[0] != source.uri:
                has_files = db.execute('SELECT 1 FROM source_files WHERE stream_id=? LIMIT 1', (stream_id,)).fetchone()
                has_minutes = db.execute('SELECT 1 FROM minute_records WHERE stream_id=? LIMIT 1', (stream_id,)).fetchone()
                if has_files or has_minutes:
                    raise ValueError(f'stream {stream_id!r} already belongs to a different source; choose a new --stream-id')
                db.execute('UPDATE capture_streams SET source_uri=? WHERE id=?', (source.uri, stream_id))
            db.execute('INSERT INTO capture_streams(id,source_uri) VALUES (?,?) ON CONFLICT(id) DO NOTHING',
                       (stream_id, source.uri))
            db.commit()
        except BaseException:
            db.rollback()
            raise

    def _load(self, info):
        self.db.begin_import()
        try:
            row = self.db.execute('SELECT ' + ','.join(FILE_COLUMNS) +
                                  ' FROM source_files WHERE stream_id=? AND path=?',
                                  (self.stream_id, info.path)).fetchone()
            if not row:
                existing = self.db.execute('SELECT path FROM source_files WHERE stream_id=?',
                                           (self.stream_id,)).fetchall()
                if existing and natural_key(info.path) < max(natural_key(r[0]) for r in existing):
                    raise ChangedFile('older file appeared before the committed rotation sequence: '
                                      f'{info.path}; import a complete ordered archive into a fresh stream')
                file_id = self.db.insert_file(self.stream_id, info.path, info.identity)
                row = (file_id, info.identity, 0, None, 0, None, 0, 0, 0, 0)
                LOG.info('Discovered %s (%d bytes)', info.path, info.size)
            context = self.db.execute('SELECT status_timestamp_utc,status_bits,accounted_until_utc,checkpoint_version '
                                      'FROM capture_streams WHERE id=?', (self.stream_id,)).fetchone()
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise
        r = dict(zip(FILE_COLUMNS, row))
        state = PendingFile(r['id'], r['committed_offset'], r['committed_lines'],
                           r['committed_offset'], r['committed_lines'],
                           r['prefix_length'], r['prefix_sha256'], r['anchor_length'],
                           r['anchor_sha256'], r['identity'], r['observed_size'], bool(r['completed']))
        state.status_timestamp, state.status_bits, state.accounted_until, state.version = context
        return state

    def _validate(self, info, state):
        if info.size < max(state.read_offset, state.observed_size):
            raise ChangedFile(f'source truncated: {info.path}')
        if state.identity and info.identity and state.identity != info.identity:
            raise ChangedFile(f'source replaced: {info.path}')
        if state.completed and info.size != state.observed_size:
            raise ChangedFile(f'completed source grew: {info.path}')
        if state.prefix_length:
            prefix = self.source.read(info.path, 0, state.prefix_length)
            if hashlib.sha256(prefix).hexdigest() != state.prefix_sha256:
                raise ChangedFile(f'source prefix changed: {info.path}')
        elif info.size:
            prefix = self.source.read(info.path, 0, min(256, info.size))
            state.prefix_length = len(prefix)
            state.prefix_sha256 = hashlib.sha256(prefix).hexdigest()
        if state.anchor_length:
            anchor = self.source.read(info.path, state.checkpoint-state.anchor_length, state.anchor_length)
            if hashlib.sha256(anchor).hexdigest() != state.anchor_sha256:
                raise ChangedFile(f'source changed at checkpoint: {info.path}')
        state.observed_size = info.size
        # Persist identity/size even if no complete minute is ready. No sensor counts.
        self.db.execute('UPDATE source_files SET observed_size=?,mtime_ns=?,prefix_length=?,prefix_sha256=? WHERE id=?',
                        (info.size, info.mtime_ns, state.prefix_length, state.prefix_sha256, state.file_id))
        if self.db.backend == 'sqlite':
            self.db.commit()

    def _accept_line(self, info, state, raw, end_offset):
        state.line_number += 1
        line = raw.rstrip(b'\r\n').decode('utf-8', errors='replace')
        record, reason = None, None
        try:
            if '\ufffd' in line or '\x00' in line:
                raise ValueError('invalid text encoding or NUL character')
            record = parse_line(line)
        except ValueError as exc:
            reason = str(exc)
        minute = record['timestamp_utc'][:16] + ':00Z' if record else None
        if minute and state.minute and minute < state.minute:
            reason = 'capture minute moved backwards within a file'
            record, minute = None, None
        if minute and state.minute and minute != state.minute:
            self._flush(info, state, observed_until=record['timestamp_utc'])
        if minute:
            state.minute = minute
        state.records.append((state.line_number, end_offset, line, record, reason))

    def _flush(self, info, state, observed_until=None, complete=False):
        if not state.records and not complete:
            return
        end = state.records[-1][1] if state.records else state.checkpoint
        lines = state.records[-1][0] if state.records else state.committed_lines
        anchor_length = min(64, end)
        anchor = self.source.read(info.path, end-anchor_length, anchor_length) if anchor_length else b''
        if len(anchor) != anchor_length:
            raise ChangedFile(f'source ended before checkpoint: {info.path}')
        counts = {'message': 0, 'event': 0, 'rejected': 0, 'invalid': 0}
        sums, numbers = {}, {}
        last_stamp = observed_until
        status_samples = []
        self.db.begin_import()
        try:
            checkpoint = self.db.execute('SELECT committed_offset,completed FROM source_files WHERE id=?',
                                         (state.file_id,)).fetchone()
            if checkpoint != (state.checkpoint, int(state.completed)):
                raise CheckpointConflict(f'checkpoint advanced for {info.path}; retrying')
            version = self.db.execute('SELECT checkpoint_version FROM capture_streams WHERE id=?',
                                      (self.stream_id,)).fetchone()[0]
            if version != state.version:
                raise CheckpointConflict(f'stream {self.stream_id} advanced; retrying')
            for number, _, line, record, reason in state.records:
                if record is None:
                    counts['rejected'] += 1
                    LOG.warning('%s:%d: rejected: %s', info.path, number, reason)
                    continue
                last_stamp = max(last_stamp or record['timestamp_utc'], record['timestamp_utc'])
                counts[record['kind']] += 1
                if record['kind'] == 'event':
                    LOG.debug('%s:%d: event: %s', info.path, number, record['payload'])
                    continue
                data_id, msg_type = record['data_id'], record['message_type']
                good = record['validation_errors'] == 0
                if not good:
                    counts['invalid'] += 1
                    LOG.warning('%s:%d: validation_errors=%d', info.path, number, record['validation_errors'])
                if good and data_id == 0 and record['marker'] == 'B' and msg_type == 4:
                    status_samples.append((record['timestamp_utc'], record['data_value'] & 255))
                if good and data_id in SIGNALS and record['marker'] == 'B' and msg_type in (4, 5):
                    column = SIGNALS[data_id]
                    value = record['data_value']
                    value = value - 65536 if value >= 32768 else value
                    if data_id != 33:
                        value /= 256.0
                    sums[column] = sums.get(column, 0.0) + value
                    numbers[column] = numbers.get(column, 0) + 1
            if state.minute:
                values = [sums[c]/numbers[c] if c in numbers else None for c in AVERAGES]
                sql = ('INSERT INTO minute_records(stream_id,minute_utc,' + ','.join(AVERAGES) + ') VALUES (' +
                       ','.join('?' for _ in range(2+len(AVERAGES))) + ') ON CONFLICT(stream_id,minute_utc) DO UPDATE SET ' +
                       ','.join(f'{c}=COALESCE(minute_records.{c},excluded.{c})' for c in AVERAGES))
                self.db.execute(sql, (self.stream_id, state.minute, *values))
                new_status, new_bits, accounted = self._summarize_states(
                    state, last_stamp or state.minute, status_samples)
            else:
                new_status, new_bits, accounted = state.status_timestamp, state.status_bits, state.accounted_until
            self.db.execute('UPDATE capture_streams SET status_timestamp_utc=?,status_bits=?,accounted_until_utc=?,'
                            'checkpoint_version=checkpoint_version+1 WHERE id=?',
                            (new_status, new_bits, accounted, self.stream_id))
            self.db.execute('UPDATE source_files SET committed_offset=?,committed_lines=?,anchor_length=?,anchor_sha256=?,'
                            'completed=?,message_count=message_count+?,event_count=event_count+?,rejected_count=rejected_count+?,invalid_count=invalid_count+?,'
                            'updated_at=CURRENT_TIMESTAMP WHERE id=?',
                            (end, lines, anchor_length, hashlib.sha256(anchor).hexdigest(), int(complete),
                             counts['message'], counts['event'], counts['rejected'], counts['invalid'], state.file_id))
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise
        if state.records:
            LOG.info('%s: committed through line %d, byte %d, minute %s; %s',
                     info.path, lines, end, state.minute or '-', counts)
        if complete:
            LOG.info('Completed %s', info.path)
        state.checkpoint, state.committed_lines = end, lines
        state.anchor_length, state.anchor_sha256 = anchor_length, hashlib.sha256(anchor).hexdigest()
        state.completed = complete
        state.status_timestamp, state.status_bits, state.accounted_until = new_status, new_bits, accounted
        state.version += 1
        state.records.clear()
        state.minute = None

    def _summarize_states(self, state, observed_until, status_samples):
        """Add only the unaccounted timeline; retain one restart state, no frames."""
        start = epoch(state.minute)
        left_bound = max(start, epoch(state.accounted_until) if state.accounted_until else start)
        stop = min(start+60, epoch(observed_until))
        previous = ((state.status_timestamp, state.status_bits)
                    if state.status_timestamp is not None else None)
        # A late/overlapping file may fill NULL sensors but must not rewind the
        # already-accounted operating-state timeline.
        samples = ([previous] if previous else []) + [
            r for r in status_samples if previous is None or epoch(r[0]) >= epoch(previous[0])]
        known, durations, starts = 0.0, [0.0, 0.0, 0.0], 0
        for i, (stamp, bits) in enumerate(samples):
            stamp = epoch(stamp)
            next_stamp = epoch(samples[i+1][0]) if i+1 < len(samples) else stop
            left, right = max(left_bound, stamp), min(stop, next_stamp, stamp+self.max_status_gap)
            if right > left:
                known += right-left
                for j, bit in enumerate((2, 4, 8)):
                    if bits & bit:
                        durations[j] += right-left
            is_new = previous is None or i > 0
            if is_new and i and left_bound <= stamp < start+60 and stamp <= stop:
                before_stamp, before_bits = samples[i-1]
                if stamp-epoch(before_stamp) <= self.max_status_gap and not (before_bits & 8) and bits & 8:
                    starts += 1
        self.db.execute(
            'UPDATE minute_records SET '
            'ch_active_seconds=CASE WHEN status_known_seconds+?>0 THEN COALESCE(ch_active_seconds,0)+? ELSE NULL END,'
            'dhw_active_seconds=CASE WHEN status_known_seconds+?>0 THEN COALESCE(dhw_active_seconds,0)+? ELSE NULL END,'
            'flame_on_seconds=CASE WHEN status_known_seconds+?>0 THEN COALESCE(flame_on_seconds,0)+? ELSE NULL END,'
            'burner_starts=CASE WHEN status_known_seconds+?>0 OR ?>0 THEN COALESCE(burner_starts,0)+? ELSE NULL END,'
            'status_known_seconds=status_known_seconds+? WHERE stream_id=? AND minute_utc=?',
            (known,durations[0],known,durations[1],known,durations[2],known,len(status_samples),starts,known,
             self.stream_id,state.minute))
        new_status, new_bits = samples[-1] if samples else (state.status_timestamp,state.status_bits)
        accounted = max(stop, epoch(state.accounted_until) if state.accounted_until else stop)
        return new_status, new_bits, iso(accounted)

    def scan(self):
        counts = {'discovered': 0, 'bytes_read': 0, 'completed': 0, 'pending': 0, 'failed': 0}
        files = self.source.list_files()
        paths = {f.path for f in files}
        # An unfinished checkpoint disappearing is a failure, not permission to
        # silently continue with the next file and lose its uncommitted minute.
        unfinished = self.db.execute('SELECT path FROM source_files WHERE stream_id=? AND completed=0',
                                     (self.stream_id,)).fetchall()
        for (path,) in unfinished:
            if path not in paths:
                raise ChangedFile(f'unfinished source disappeared: {path}')
        now = time.monotonic()
        for i, info in enumerate(files):
            try:
                if info.path not in self.pending:
                    state = self._load(info)
                    self.pending[info.path] = state
                    counts['discovered'] += 1
                state = self.pending[info.path]
                last_sig, since = self.observed.get(info.path, (None, now))
                sig = (info.size, info.mtime_ns)
                since = since if sig == last_sig else now
                self.observed[info.path] = (sig, since)
                same_identity = not (state.identity and info.identity) or state.identity == info.identity
                if state.completed and last_sig == sig and same_identity:
                    continue
                self._validate(info, state)
                if state.completed:
                    continue
                closed = self.complete_files or (i < len(files)-1 and now-since >= self.settle_seconds)
                while state.read_offset < info.size:
                    amount = min(CHUNK_SIZE, info.size-state.read_offset)
                    chunk = self.source.read(info.path, state.read_offset, amount)
                    if not chunk:
                        raise ChangedFile(f'source became shorter while reading: {info.path}')
                    state.read_offset += len(chunk)
                    counts['bytes_read'] += len(chunk)
                    state.buffer += chunk
                    while b'\n' in state.buffer:
                        raw, state.buffer = state.buffer.split(b'\n', 1)
                        if len(raw) > MAX_LINE_BYTES:
                            raise ChangedFile(f'line exceeds {MAX_LINE_BYTES} bytes: {info.path}')
                        end = state.read_offset-len(state.buffer)
                        self._accept_line(info, state, raw+b'\n', end)
                    if len(state.buffer) > MAX_LINE_BYTES:
                        raise ChangedFile(f'line exceeds {MAX_LINE_BYTES} bytes: {info.path}')
                if closed:
                    if state.buffer:
                        self._accept_line(info, state, state.buffer, state.read_offset)
                        state.buffer = b''
                    self._flush(info, state, complete=True)
                    counts['completed'] += 1
                else:
                    counts['pending'] += 1
                    break  # Preserve file priority until rotation is confirmed.
            except (OSError, ValueError, DatabaseError):
                self.pending.pop(info.path, None)
                LOG.exception('Could not ingest %s; checkpoint retained for retry', info.path)
                counts['failed'] += 1
                break  # Do not advance to newer files after a source failure.
        return counts
