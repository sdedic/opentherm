import contextlib
import io
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import quote
from uuid import uuid4

from opentherm_collector.cli import main
from opentherm_collector.collector import ChangedFile, Collector
from opentherm_collector.database import DatabaseError, connect
from opentherm_collector.protocol import parse_line
from opentherm_collector.sources import LocalSource, SSHSource


def capture(payload, minute=0, second=0):
    return f'Wed Mar 31 22:{minute:02}:{second:02} CEST 2021: {payload}\n'


def frame(data_id, value, msg_type=4, marker='B'):
    word = (msg_type << 28) | (data_id << 16) | value
    if word.bit_count() % 2:
        word |= 1 << 31
    return f'{marker}{word:08X}'


class ProtocolTests(unittest.TestCase):
    def test_fields_and_utc(self):
        r = parse_line(capture('B401B0A7C').strip())
        self.assertEqual(r['timestamp_utc'], '2021-03-31T20:00:00Z')
        self.assertEqual((r['data_id'],r['data_value'],r['validation_errors']), (27,2684,0))
        self.assertNotIn('frame_hex', r)
        self.assertNotIn('message_name', r)
        self.assertNotIn('high_byte', r)

    def test_bitmask(self):
        self.assertEqual(parse_line(capture('B401B0A7D').strip())['validation_errors'], 1)
        self.assertEqual(parse_line(capture(frame(25, 0, 4, 'T')).strip())['validation_errors'], 2)
        self.assertEqual(parse_line(capture(frame(25, 0, 3, 'T')).strip())['validation_errors'], 4)
        self.assertEqual(parse_line(capture('T4F1B0A7D').strip())['validation_errors'], 7)

    def test_dst_and_invalid_lines(self):
        for zone, expected in [('CET','01:30:00Z'), ('CEST','00:30:00Z')]:
            r = parse_line(f'Sun Oct 31 02:30:00 {zone} 2021: T00210000')
            self.assertEqual(r['timestamp_utc'], '2021-10-31T'+expected)
        for line in ('garbage', capture('B123').strip(), 'Mon Feb 30 00:00:00 CET 2021: T00210000'):
            with self.assertRaises(ValueError):
                parse_line(line)


class IngestionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.input = self.root/'input'
        self.input.mkdir()
        self.database = self.database_location()
        self.db = connect(self.database)
        self.source = LocalSource(self.input)

    def database_location(self):
        return self.root/'capture.sqlite3'

    def tearDown(self):
        self.db.close()
        self.temp.cleanup()

    def write(self, text, name='kotel.2.log', append=False):
        path = self.input/name
        with path.open('a' if append else 'w') as f:
            f.write(text)
        return path

    def collector(self, complete=False, **kwargs):
        return Collector(self.db, self.source, settle_seconds=0,
                         complete_files=complete, **kwargs)

    def count(self, table):
        return self.db.execute(f'SELECT count(*) FROM {table}').fetchone()[0]

    def test_append_only_complete_lines_and_incremental_reads(self):
        first = capture(frame(25,20*256),second=0) + capture(frame(17,25*256),second=10)
        last = capture(frame(25,40*256),second=30)
        self.write(first+last[:20])
        collector = self.collector()
        collector.scan()
        self.assertEqual(self.count('minute_records'),0)
        self.assertEqual(self.db.execute('SELECT committed_offset FROM source_files').fetchone()[0],0)
        self.write(last[20:]+capture(frame(25,22*256),minute=1),append=True)
        result = collector.scan()
        self.assertEqual(result['bytes_read'],len(last[20:]+capture(frame(25,22*256),minute=1)))
        self.assertEqual(self.db.execute('SELECT flow_temperature,modulation FROM minute_records').fetchone(),(30,25))
        self.assertEqual(self.db.execute('SELECT committed_offset,committed_lines FROM source_files').fetchone(),(len(first+last),3))
        self.assertEqual(collector.scan()['bytes_read'],0)

    def test_restart_replays_pending_minute(self):
        text = capture(frame(25,20*256)) + capture(frame(25,22*256),minute=1)
        self.write(text)
        self.collector().scan()
        self.db.close()
        self.db = connect(self.database)
        self.write(capture(frame(25,24*256),minute=1,second=30)+capture(frame(25,26*256),minute=2),append=True)
        self.collector().scan()
        rows=self.db.execute('SELECT flow_temperature FROM minute_records ORDER BY minute_utc').fetchall()
        self.assertEqual(rows,[(20,),(23,)])
        self.assertEqual(self.db.execute('SELECT message_count FROM source_files').fetchone()[0],3)

    def test_first_file_wins_per_sensor_zero_is_not_missing(self):
        self.write(capture(frame(25,20*256))+capture(frame(17,0)))
        self.write(capture(frame(25,60*256))+capture(frame(28,45*256))+capture(frame(17,50*256)),name='kotel.10.log')
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT flow_temperature,return_temperature,modulation FROM minute_records').fetchone(),(20,45,0))
        self.assertEqual(self.db.execute('SELECT path FROM source_files ORDER BY id').fetchone()[0],'kotel.2.log')

    def test_eof_is_not_rotation(self):
        self.write(capture(frame(25,20*256)))
        collector=self.collector()
        collector.scan()
        collector.scan()
        self.assertEqual(self.count('minute_records'),0)
        self.write(capture(frame(28,30*256)),name='kotel.10.log')
        collector.scan()
        self.assertEqual(self.db.execute('SELECT completed FROM source_files ORDER BY id').fetchall(),[(1,),(0,)])
        self.assertEqual(self.db.execute('SELECT flow_temperature,return_temperature FROM minute_records').fetchone(),(20,None))
        self.write(capture(frame(25,40*256),minute=1),name='kotel.10.log',append=True)
        collector.scan()
        self.assertEqual(self.db.execute('SELECT flow_temperature,return_temperature FROM minute_records').fetchone(),(20,30))

    def test_rotated_file_must_settle(self):
        self.write(capture(frame(25,20*256)))
        collector=Collector(self.db,self.source,settle_seconds=5)
        with patch('opentherm_collector.collector.time.monotonic',return_value=10):
            collector.scan()
        self.write(capture(frame(25,22*256),second=20),append=True)
        self.write(capture(frame(25,24*256),minute=1),name='kotel.10.log')
        with patch('opentherm_collector.collector.time.monotonic',return_value=20):
            collector.scan()
        self.assertEqual(self.count('minute_records'),0)
        with patch('opentherm_collector.collector.time.monotonic',return_value=26):
            collector.scan()
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records').fetchone()[0],21)

    def test_historical_files_do_not_wait_one_poll_per_file(self):
        for n in (2,10,11):
            path=self.write(capture(frame(25,20*256)),name=f'kotel.{n}.log')
            os.utime(path,(0,0))
        collector=Collector(self.db,self.source,settle_seconds=2)
        result=collector.scan()
        self.assertEqual(result['completed'],2)
        self.assertEqual(self.count('source_files'),3)
        self.assertEqual(result['pending'],1)

    def test_sensor_decoding_errors_events_and_raw_details(self):
        self.write(''.join(capture(p) for p in (
            frame(27,0xFAC0),frame(33,0xFFFB),frame(17,0x1580),
            frame(24,21*256,5),frame(25,60*256,4,'A'),frame(25,0,0,'T'),
            frame(250,42),'B401B0A7D','Thermostat disconnected'))+'broken\n')
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT outside_temperature,exhaust_temperature,modulation,room_temperature,flow_temperature FROM minute_records').fetchone(),(-5.25,-5,21.5,21,None))
        self.assertEqual(self.db.execute('SELECT message_count,event_count,rejected_count,invalid_count FROM source_files').fetchone(),(8,1,1,1))

    def test_failure_rolls_back_checkpoint_and_minute(self):
        self.write(capture(frame(0,0x030A))+capture(frame(25,20*256)))
        if self.db.backend=='sqlite':
            self.db.executescript("CREATE TRIGGER fail_checkpoint BEFORE UPDATE ON source_files WHEN NEW.committed_offset>0 BEGIN SELECT RAISE(ABORT,'test'); END;")
        else:
            self.db.executescript("CREATE FUNCTION fail_checkpoint() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.committed_offset>0 THEN RAISE EXCEPTION 'test'; END IF; RETURN NEW; END $$; CREATE TRIGGER fail_checkpoint BEFORE UPDATE ON source_files FOR EACH ROW EXECUTE FUNCTION fail_checkpoint();")
        result=self.collector(complete=True).scan()
        self.assertEqual(result['failed'],1)
        self.assertEqual(self.count('source_files'),0)
        self.assertEqual(self.count('minute_records'),0)
        self.db.execute('DROP TRIGGER fail_checkpoint' + (' ON source_files' if self.db.backend=='postgres' else ''))
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.assertEqual(self.count('minute_records'),1)

    def test_closed_file_has_one_transaction_for_multiple_minutes(self):
        self.write(''.join(capture(frame(25,(20+m)*256),minute=m) for m in range(5)))
        collector=self.collector(complete=True)
        with patch.object(self.db,'commit',wraps=self.db.commit) as commit:
            with patch.object(self.db,'begin_import',wraps=self.db.begin_import) as begin:
                self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(commit.call_count,1)
        self.assertEqual(begin.call_count,1)
        self.assertEqual(self.count('minute_records'),5)

    def test_late_failure_rolls_back_earlier_minutes_of_file(self):
        self.write(''.join(capture(frame(25,(20+m)*256),minute=m) for m in range(5)))
        collector=self.collector(complete=True)
        original=collector._summarize_states
        def fail_late(state,*args):
            if state.minute.endswith('04:00Z'):
                raise DatabaseError('failure after earlier minutes were staged')
            return original(state,*args)
        with patch.object(collector,'_summarize_states',side_effect=fail_late):
            self.assertEqual(collector.scan()['failed'],1)
        self.assertEqual(self.count('minute_records'),0)
        self.assertEqual(self.count('source_files'),0)
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.count('minute_records'),5)

    def test_late_database_error_rolls_back_entire_file_and_can_retry(self):
        self.write(''.join(capture(frame(25,(20+m)*256),minute=m) for m in range(5)))
        if self.db.backend=='sqlite':
            self.db.executescript("CREATE TRIGGER fail_late_checkpoint BEFORE UPDATE ON source_files "
                                  "WHEN NEW.committed_lines>=5 BEGIN SELECT RAISE(ABORT,'late failure'); END;")
        else:
            self.db.executescript("CREATE FUNCTION fail_late_checkpoint() RETURNS trigger LANGUAGE plpgsql AS $$ "
                                  "BEGIN IF NEW.committed_lines>=5 THEN RAISE EXCEPTION 'late failure'; END IF; "
                                  "RETURN NEW; END $$; CREATE TRIGGER fail_late_checkpoint BEFORE UPDATE ON "
                                  "source_files FOR EACH ROW EXECUTE FUNCTION fail_late_checkpoint();")
        collector=self.collector(complete=True)
        self.assertEqual(collector.scan()['failed'],1)
        self.assertEqual(self.count('minute_records'),0)
        self.assertEqual(self.count('source_files'),0)
        self.assertEqual(self.db.execute('SELECT checkpoint_version FROM capture_streams').fetchone(),(0,))
        self.db.execute('DROP TRIGGER fail_late_checkpoint' + (' ON source_files' if self.db.backend=='postgres' else ''))
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.count('minute_records'),5)
        self.assertEqual(self.db.execute('SELECT committed_lines FROM source_files').fetchone(),(5,))

    def test_stale_stream_checkpoint_does_not_overwrite_newer_version(self):
        self.write(capture(frame(25,20*256)))
        collector=self.collector()
        collector.scan()
        self.db.execute('UPDATE capture_streams SET checkpoint_version=checkpoint_version+1')
        self.db.commit()
        self.write(capture(frame(25,30*256),minute=1),append=True)
        self.assertEqual(collector.scan()['failed'],1)
        self.assertEqual(self.count('minute_records'),0)
        self.assertEqual(self.db.execute('SELECT checkpoint_version FROM capture_streams').fetchone(),(1,))
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.count('minute_records'),1)

    def test_pipelined_and_synchronous_imports_produce_identical_results(self):
        self.write(capture(frame(0,0x030A))+capture(frame(25,40*256),second=20)
                   +capture(frame(0,0x030C),minute=1))
        self.write(capture(frame(25,50*256),minute=1,second=30)
                   +capture(frame(0,0x0300),minute=2)
                   +capture(frame(28,35*256),minute=3),name='kotel.10.log')
        def snapshot():
            return (
                self.db.execute('SELECT * FROM minute_records ORDER BY minute_utc').fetchall(),
                self.db.execute('SELECT path,committed_offset,committed_lines,completed,message_count,'
                                'anchor_sha256 FROM source_files ORDER BY path').fetchall(),
                self.db.execute('SELECT status_timestamp_utc,status_bits,accounted_until_utc,'
                                'last_values,checkpoint_version FROM capture_streams').fetchall(),
            )
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        pipelined=snapshot()
        self.db.clear_data()
        with patch.object(self.db,'pipeline',side_effect=contextlib.nullcontext):
            self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.assertEqual(snapshot(),pipelined)

    def test_active_ingestion_keeps_per_minute_transactions(self):
        self.write(''.join(capture(frame(25,(20+m)*256),minute=m) for m in range(5)))
        collector=self.collector()
        original=collector._flush
        commits=[]
        def tracked_flush(*args,**kwargs):
            with patch.object(self.db,'commit',wraps=self.db.commit) as commit:
                result=original(*args,**kwargs)
                commits.append(commit.call_count)
                return result
        with patch.object(collector,'_flush',side_effect=tracked_flush):
            collector.scan()
        self.assertEqual(commits,[1,1,1,1])
        self.assertEqual(self.count('minute_records'),4)
        self.assertEqual(self.db.execute('SELECT committed_lines,completed FROM source_files').fetchone(),(4,0))

    def test_completed_files_are_not_reimported(self):
        self.write(capture(frame(25,20*256))+capture(frame(250,42)))
        self.collector(complete=True).scan()
        self.collector(complete=True).scan()
        self.assertEqual(self.count('source_files'),1)
        self.assertEqual(self.count('minute_records'),1)
        self.assertEqual(self.db.execute('SELECT message_count FROM source_files').fetchone()[0],2)

    def test_last_completed_file_resumes_in_live_ingester_after_restart(self):
        first = capture(frame(25,20*256))
        self.write(first)
        self.collector(complete=True).scan()
        second = capture(frame(25,40*256),minute=1)
        third = capture(frame(25,60*256),minute=2)
        self.write(second+third[:20],append=True)
        collector = self.collector()
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT completed,committed_offset,message_count FROM source_files')
                         .fetchone(),(0,len(first),1))
        self.write(third[20:],append=True)
        self.assertEqual(self.collector().scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records ORDER BY minute_utc')
                         .fetchall(),[(20,),(40,)])
        self.assertEqual(self.db.execute('SELECT completed,committed_offset,message_count FROM source_files')
                         .fetchone(),(0,len(first+second),2))

    def test_last_completed_file_resumes_in_same_archive_importer(self):
        self.write(capture(frame(25,20*256)))
        collector = self.collector(complete=True)
        collector.scan()
        self.write(capture(frame(25,40*256),minute=1),append=True)
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records ORDER BY minute_utc')
                         .fetchall(),[(20,),(40,)])
        self.assertEqual(self.db.execute('SELECT completed,message_count FROM source_files').fetchone(),(1,2))
        self.assertEqual(collector.scan()['bytes_read'],0)

    def test_last_known_completed_file_resumes_before_new_rotation(self):
        self.write(capture(frame(25,20*256)))
        self.collector(complete=True).scan()
        self.write(capture(frame(25,40*256),minute=1),append=True)
        self.write(capture(frame(25,60*256),minute=2),name='kotel.10.log')
        self.assertEqual(self.collector().scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records ORDER BY minute_utc')
                         .fetchall(),[(20,),(40,)])
        self.assertEqual(self.db.execute('SELECT completed,message_count FROM source_files ORDER BY id')
                         .fetchall(),[(1,2),(0,0)])

    def test_completed_historical_file_growth_resumes_without_rewinding_stream(self):
        self.write(capture(frame(25,20*256))+capture(frame(0,0x030A)))
        self.write(capture(frame(25,40*256),minute=1)+capture(frame(0,0x0300),minute=1),
                   name='kotel.10.log')
        self.collector(complete=True).scan()
        context = self.db.execute('SELECT status_timestamp_utc,status_bits,accounted_until_utc,last_values '
                                  'FROM capture_streams').fetchone()
        later = self.db.execute("SELECT * FROM minute_records WHERE minute_utc='2021-03-31T20:01:00Z'").fetchone()
        self.write(capture(frame(25,30*256),second=20)+capture(frame(28,35*256),second=25)
                   +capture(frame(0,0x0300),second=30),append=True)
        collector = self.collector()
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT flow_temperature,return_temperature FROM minute_records '
                                         'ORDER BY minute_utc').fetchall(),[(20,35),(40,None)])
        self.assertEqual(self.db.execute('SELECT completed,message_count FROM source_files ORDER BY id')
                         .fetchall(),[(1,5),(1,2)])
        self.assertEqual(self.db.execute('SELECT status_timestamp_utc,status_bits,accounted_until_utc,last_values '
                                         'FROM capture_streams').fetchone(),context)
        self.assertEqual(self.db.execute("SELECT * FROM minute_records WHERE minute_utc='2021-03-31T20:01:00Z'")
                         .fetchone(),later)
        before = self.db.execute('SELECT * FROM minute_records').fetchall()
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.collector().scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT * FROM minute_records').fetchall(),before)
        self.write(capture(frame(24,21*256),minute=2),name='kotel.11.log')
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.assertEqual(self.db.execute("SELECT flow_temperature,return_temperature,status FROM minute_records "
                                         "WHERE minute_utc='2021-03-31T20:02:00Z'").fetchone(),(40,None,0x0300))

    def test_several_completed_archive_files_can_arrive_in_pieces(self):
        self.write(capture(frame(25,20*256)))
        self.write(capture(frame(25,40*256),minute=1),name='kotel.10.log')
        self.write(capture(frame(25,60*256),minute=3),name='kotel.11.log')
        collector = self.collector(complete=True)
        collector.scan()
        self.write(capture(frame(28,35*256),second=20),append=True)
        self.write(capture(frame(18,2*256),minute=2),name='kotel.10.log',append=True)
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT completed,message_count FROM source_files ORDER BY id')
                         .fetchall(),[(1,2),(1,2),(1,1)])
        self.assertEqual(self.db.execute("SELECT return_temperature FROM minute_records "
                                         "WHERE minute_utc='2021-03-31T20:00:00Z'").fetchone(),(35,))
        self.assertEqual(self.db.execute("SELECT water_pressure FROM minute_records "
                                         "WHERE minute_utc='2021-03-31T20:02:00Z'").fetchone(),(2,))
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT message_count FROM source_files ORDER BY id').fetchall(),
                         [(2,),(2,),(1,)])

    def test_completed_growth_still_checks_fingerprints(self):
        path = self.write(capture(frame(25,20*256)))
        self.collector(complete=True).scan()
        path.write_text(capture(frame(25,30*256))+capture(frame(25,40*256),minute=1))
        self.assertEqual(self.collector().scan()['failed'],1)
        self.assertEqual(self.db.execute('SELECT completed,message_count FROM source_files').fetchone(),(1,1))
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records').fetchall(),[(20,)])

    def test_failed_closed_file_resume_rolls_back_reopening(self):
        self.write(capture(frame(25,20*256)))
        collector = self.collector(complete=True)
        collector.scan()
        before = self.db.execute('SELECT * FROM capture_streams').fetchall()
        files = self.db.execute('SELECT * FROM source_files').fetchall()
        self.write(capture(frame(25,40*256),minute=1),append=True)
        with patch.object(collector,'_flush',side_effect=DatabaseError('resume failed')):
            self.assertEqual(collector.scan()['failed'],1)
        self.assertEqual(self.db.execute('SELECT * FROM capture_streams').fetchall(),before)
        self.assertEqual(self.db.execute('SELECT * FROM source_files').fetchall(),files)
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT completed,message_count FROM source_files').fetchone(),(1,2))

    def test_truncation_fails_and_blocks_later_files(self):
        path=self.write(capture(frame(25,20*256))+capture(frame(25,40*256),minute=1))
        collector=self.collector()
        collector.scan()
        path.write_text('x')
        self.write(capture(frame(25,60*256),minute=2),name='kotel.10.log')
        self.assertEqual(collector.scan()['failed'],1)
        self.assertEqual(self.count('source_files'),1)

    def test_replaced_file_is_detected(self):
        self.write(capture(frame(25,20*256)))
        collector=self.collector()
        collector.scan()
        other=self.input/'replacement.part'
        other.write_text(capture(frame(25,40*256)))
        other.replace(self.input/'kotel.2.log')
        self.assertEqual(collector.scan()['failed'],1)

    def test_checkpoint_anchor_detects_overwrite_after_prefix(self):
        text=capture(frame(25,20*256))*20+capture(frame(25,30*256),minute=1)
        path=self.write(text)
        collector=self.collector()
        collector.scan()
        offset=self.db.execute('SELECT committed_offset FROM source_files').fetchone()[0]
        data=bytearray(path.read_bytes())
        data[offset-5]=ord('1') if data[offset-5]!=ord('1') else ord('2')
        path.write_bytes(data)
        self.assertEqual(collector.scan()['failed'],1)

    def test_missing_unfinished_file_is_an_error(self):
        path=self.write(capture(frame(25,20*256)))
        collector=self.collector()
        collector.scan()
        path.unlink()
        with self.assertRaises(ChangedFile):
            collector.scan()

    def test_late_older_filename_is_not_silently_merged_into_future_state(self):
        self.write(capture(frame(25,40*256)),name='kotel.10.log')
        self.collector(complete=True).scan()
        self.write(capture(frame(25,20*256)))
        self.assertEqual(self.collector(complete=True).scan()['failed'],1)
        self.assertEqual(self.count('source_files'),1)

    def test_remote_error_does_not_advance_checkpoint(self):
        self.write(capture(frame(25,20*256)))
        collector=self.collector()
        collector.scan()
        self.write(capture(frame(25,40*256),minute=1),append=True)
        with patch.object(self.source,'read',side_effect=OSError('connection interrupted')):
            self.assertEqual(collector.scan()['failed'],1)
        self.assertEqual(self.db.execute('SELECT committed_offset FROM source_files').fetchone()[0],0)
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records').fetchone()[0],20)

    def test_state_durations_and_starts(self):
        self.write(capture(frame(0,0x030A))+capture(frame(0,0x030C),second=20)
                   +capture(frame(0,0x0300),second=40)+capture(frame(0,0x030A),second=50)
                   +capture(frame(25,20*256),minute=1))
        self.collector().scan()
        self.assertEqual(self.db.execute('SELECT status_known_seconds,ch_active_seconds,dhw_active_seconds,flame_on_seconds,burner_starts FROM minute_records').fetchone(),(60,30,20,50,1))
        self.assertEqual(self.db.execute('SELECT status FROM minute_records').fetchone()[0],0x030E)

    def test_status_or_across_files_and_both_bytes(self):
        self.write(capture(frame(0,0x0102)))
        self.write(capture(frame(0,0x020C)),name='kotel.10.log')
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT status FROM minute_records').fetchone()[0],0x030E)
        self.assertEqual(self.db.execute('SELECT status FROM gf_boiler_states').fetchone()[0],0x030E)

    def test_status_zero_missing_invalid_and_requests(self):
        invalid=frame(0,0xFFFF)
        invalid=invalid[0]+f'{int(invalid[1:],16)^0x80000000:08X}'
        self.write(capture(frame(0,0))+capture(frame(0,0xFFFF,0,'T'))+capture(frame(0,0xFFFF,4,'A'))
                   +capture(invalid)+capture(frame(25,20*256),minute=1))
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT status FROM minute_records ORDER BY minute_utc').fetchall(),[(0,),(0,)])

    def test_existing_v2_status_migration_preserves_data_and_checkpoints(self):
        self.write(capture(frame(25,20*256)))
        self.collector(complete=True).scan()
        self.db.execute('DROP VIEW gf_boiler_states')
        self.db.execute('DROP VIEW hourly_stats')
        self.db.execute('DROP VIEW daily_stats')
        self.db.execute('ALTER TABLE minute_records DROP COLUMN status')
        self.db.commit()
        self.db.close()
        self.db=connect(self.database)
        self.assertEqual(self.db.execute('SELECT flow_temperature,status FROM minute_records').fetchone(),(20,None))
        self.assertEqual(self.db.execute('SELECT completed FROM source_files').fetchone()[0],1)
        self.assertEqual(self.db.execute('SELECT status FROM gf_boiler_states').fetchone()[0],None)

    def test_status_does_not_expire_and_empty_minutes_are_filled(self):
        self.write(capture(frame(0,0x030A))+capture(frame(25,20*256),minute=2)
                   +capture(frame(25,22*256),minute=3))
        self.collector().scan()
        rows=self.db.execute('SELECT status_known_seconds,ch_active_seconds FROM minute_records ORDER BY minute_utc').fetchall()
        self.assertEqual(rows,[(60,60),(60,60),(60,60)])

    def test_last_sample_not_minute_average_survives_restart_and_gap(self):
        self.write(capture(frame(25,20*256))+capture(frame(25,30*256),second=20)
                   +capture(frame(0,0x010A),second=25)+capture(frame(0,0x0200),second=30))
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.db.close()
        self.db=connect(self.database)
        self.write(capture(frame(18,2*256),minute=3,second=20),name='kotel.10.log')
        collector=self.collector(complete=True)
        self.assertEqual(collector.scan()['failed'],0)
        rows=self.db.execute('SELECT flow_temperature,status,ch_changes,flame_changes '
                             'FROM minute_records ORDER BY minute_utc').fetchall()
        self.assertEqual(rows,[(25,0x030A,1,1),(30,0x0200,0,0),
                               (30,0x0200,0,0),(30,0x0200,0,0)])
        before=self.db.execute('SELECT * FROM minute_records ORDER BY minute_utc').fetchall()
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT * FROM minute_records ORDER BY minute_utc').fetchall(),before)

    def test_all_state_changes_and_first_observation(self):
        self.write(capture(frame(0,0x0300))+capture(frame(0,0x030E),second=10)
                   +capture(frame(0,0x030E),second=15)+capture(frame(0,0x0300),second=20)
                   +capture(frame(0,0x030E),second=30)+capture(frame(25,20*256),minute=1))
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT ch_changes,dhw_changes,flame_changes,burner_starts '
                                        'FROM minute_records ORDER BY minute_utc').fetchall(),
                         [(3,3,3,2),(0,0,0,0)])
        self.assertEqual(self.db.execute('SELECT ch_changes,dhw_changes,flame_changes '
                                        'FROM gf_boiler_states ORDER BY minute_utc').fetchone(),(3,3,3))

    def test_boundary_change_does_not_carry_old_bit_into_new_minute(self):
        self.write(capture(frame(0,0x030A))+capture(frame(0,0x0300),minute=1)
                   +capture(frame(25,20*256),minute=2))
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT status,ch_changes,flame_changes FROM minute_records '
                                        'ORDER BY minute_utc').fetchall(),
                         [(0x030A,0,0),(0x0300,1,1),(0x0300,0,0)])

    def test_inherited_sensor_replaced_by_first_actual_fragment_only(self):
        self.write(capture(frame(25,10*256)))
        self.write(capture(frame(18,2*256),minute=1),name='kotel.10.log')
        self.collector(complete=True).scan()
        self.db.close()
        self.db=connect(self.database)
        self.write(capture(frame(25,20*256),minute=1,second=10)
                   +capture(frame(25,40*256),minute=1,second=20),name='kotel.11.log')
        self.collector(complete=True).scan()
        self.write(capture(frame(25,50*256),minute=1,second=30)
                   +capture(frame(18,3*256),minute=2),name='kotel.12.log')
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT flow_temperature,water_pressure FROM minute_records '
                                        'ORDER BY minute_utc').fetchall(),[(10,None),(30,2),(50,3)])

    def test_db_bootstrap_latest_non_null_per_signal_without_future_leak(self):
        self.db.execute('INSERT INTO capture_streams(id,source_uri) VALUES (?,?)',('default',self.source.uri))
        for minute,flow,pressure,status in [(0,12,None,0x0300),(1,None,2,None),(5,99,9,0xFFFF)]:
            self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,flow_temperature,water_pressure,status) '
                            'VALUES (?,?,?,?,?)',('default',f'2021-03-31T20:{minute:02}:00Z',flow,pressure,status))
        self.db.commit()
        self.write(capture(frame(24,21*256,5),minute=2))
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.assertEqual(self.db.execute("SELECT flow_temperature,water_pressure,status,flame_changes "
                                        "FROM minute_records WHERE minute_utc='2021-03-31T20:02:00Z'").fetchone(),
                         (12,2,0x0300,0))

    def test_new_stream_bootstraps_latest_values_across_all_streams(self):
        for stream in ('old','recent','future'):
            self.db.execute('INSERT INTO capture_streams(id,source_uri) VALUES (?,?)',(stream,self.source.uri))
        for stream,minute,flow,pressure,status in [
                ('old',0,12,2,0x030A),('recent',1,0,None,0x0300),('future',5,99,9,0xFFFF)]:
            self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,flow_temperature,water_pressure,status) '
                            'VALUES (?,?,?,?,?)',(stream,f'2021-03-31T20:{minute:02}:00Z',flow,pressure,status))
        self.db.commit()
        self.write(capture(frame(24,21*256,5),minute=2,second=10)
                   +capture(frame(0,0x030E),minute=2,second=20))
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.assertEqual(self.db.execute("SELECT flow_temperature,water_pressure,room_temperature,status,"
                                        "ch_changes,dhw_changes,flame_changes,burner_starts FROM minute_records "
                                        "WHERE stream_id='default'").fetchone(),(0,2,21,0x030E,1,1,1,1))
        self.db.close()
        self.db=connect(self.database)
        self.write(capture(frame(18,3*256),minute=3,second=10),name='kotel.10.log')
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.assertEqual(self.db.execute("SELECT flow_temperature,water_pressure,status FROM minute_records "
                                        "WHERE stream_id='default' ORDER BY minute_utc DESC LIMIT 1").fetchone(),
                         (0,3,0x030E))

    def test_bootstrap_cross_stream_ties_prefer_own_stream_and_checkpoint(self):
        for stream in ('default','other'):
            self.db.execute('INSERT INTO capture_streams(id,source_uri) VALUES (?,?)',(stream,self.source.uri))
        for stream,flow in [('default',12),('other',30)]:
            self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,flow_temperature) VALUES (?,?,?)',
                            (stream,'2021-03-31T20:00:00Z',flow))
        self.db.commit()
        self.write(capture(frame(24,21*256,5),minute=1))
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute("SELECT flow_temperature FROM minute_records WHERE "
                                        "stream_id='default' ORDER BY minute_utc DESC LIMIT 1").fetchone(),(12,))
        self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,flow_temperature) VALUES (?,?,?)',
                        ('other','2021-03-31T20:02:00Z',80))
        self.db.commit()
        self.write(capture(frame(24,22*256,5),minute=3),name='kotel.10.log')
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute("SELECT flow_temperature FROM minute_records WHERE "
                                        "stream_id='default' ORDER BY minute_utc DESC LIMIT 1").fetchone(),(12,))

    def test_changes_across_rotated_files_and_restart(self):
        self.write(capture(frame(0,0x0300)))
        self.collector(complete=True).scan()
        self.db.close()
        self.db=connect(self.database)
        self.write(capture(frame(0,0x030E),second=10)
                   +capture(frame(0,0x0300),second=20),name='kotel.10.log')
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT ch_changes,dhw_changes,flame_changes,burner_starts '
                                        'FROM minute_records').fetchone(),(2,2,2,1))

    def test_carry_migration_adds_checkpoint_and_nullable_counters(self):
        self.write(capture(frame(25,20*256)))
        self.collector(complete=True).scan()
        self.db.execute('DROP VIEW gf_boiler_states')
        for column in ('ch_changes','dhw_changes','flame_changes'):
            self.db.execute(f'ALTER TABLE minute_records DROP COLUMN {column}')
        self.db.execute('ALTER TABLE capture_streams DROP COLUMN last_values')
        self.db.commit()
        self.db.close()
        self.db=connect(self.database)
        self.assertEqual(self.db.execute('SELECT ch_changes,dhw_changes,flame_changes '
                                        'FROM minute_records').fetchone(),(None,None,None))
        self.write(capture(frame(18,2*256),minute=1),name='kotel.10.log')
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records '
                                        'ORDER BY minute_utc DESC LIMIT 1').fetchone(),(20,))

    def test_upgrade_during_split_minute_preserves_existing_means(self):
        self.write(capture(frame(25,20*256)))
        self.collector(complete=True).scan()
        self.db.execute('UPDATE capture_streams SET last_values=NULL')
        self.db.commit()
        self.write(capture(frame(25,50*256),second=20)+capture(frame(28,30*256),second=30),name='kotel.10.log')
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT flow_temperature,return_temperature FROM minute_records').fetchone(),(20,30))

    def test_failed_file_rolls_back_carried_values_and_change_counts(self):
        self.write(capture(frame(0,0x0300))+capture(frame(25,20*256)))
        self.collector(complete=True).scan()
        before=self.db.execute('SELECT last_values,checkpoint_version FROM capture_streams').fetchone()
        self.write(capture(frame(0,0x030E),second=20)+capture(frame(25,40*256),minute=1),name='kotel.10.log')
        collector=self.collector(complete=True)
        original=collector._flush
        def fail_after_flush(info,state,**kwargs):
            original(info,state,**kwargs)
            if kwargs.get('complete'):
                raise DatabaseError('failure after carry/counter update')
        with patch.object(collector,'_flush',side_effect=fail_after_flush):
            self.assertEqual(collector.scan()['failed'],1)
        self.assertEqual(self.db.execute('SELECT last_values,checkpoint_version FROM capture_streams').fetchone(),before)
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT ch_changes,dhw_changes,flame_changes,burner_starts '
                                        'FROM minute_records ORDER BY minute_utc').fetchall(),[(1,1,1,1),(0,0,0,0)])

    def test_states_continue_across_files_and_extend_boundary_minute(self):
        self.write(capture(frame(0,0x030A))+capture(frame(25,20*256),second=20))
        self.write(capture(frame(0,0x0300),second=30)+capture(frame(25,40*256),minute=1),name='kotel.10.log')
        self.collector().scan()
        self.assertEqual(self.db.execute('SELECT flow_temperature,status_known_seconds,ch_active_seconds,flame_on_seconds FROM minute_records').fetchone(),(20,60,30,30))

    def test_streams_are_isolated_and_source_cannot_be_rebound(self):
        self.write(capture(frame(25,20*256)))
        self.collector(complete=True).scan()
        Collector(self.db,self.source,stream_id='other',complete_files=True).scan()
        self.assertEqual(self.count('minute_records'),2)
        Collector(self.db,LocalSource(self.input,pattern='*.other'))

    def test_completed_files_with_different_source_selection_are_skipped(self):
        self.write(capture(frame(25,20*256)))
        self.collector(complete=True).scan()
        before=[self.db.execute(f'SELECT * FROM {table}').fetchall()
                for table in ('capture_streams','source_files','minute_records')]
        source=LocalSource(self.input,pattern='kotel.*.log')
        collector=Collector(self.db,source,complete_files=True)
        self.assertEqual(collector.scan()['bytes_read'],0)
        self.assertEqual(self.db.execute('SELECT * FROM source_files').fetchall(),before[1])
        self.assertEqual(self.db.execute('SELECT * FROM minute_records').fetchall(),before[2])
        self.write(capture(frame(25,30*256)),name='kotel.10.log')
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.count('minute_records'),1)

    def test_changed_completed_file_is_not_skipped_for_another_origin(self):
        path=self.write(capture(frame(25,20*256)))
        self.collector(complete=True).scan()
        path.write_text(capture(frame(25,30*256)))
        collector=Collector(self.db,LocalSource(self.input,pattern='kotel.*.log'),complete_files=True)
        self.assertEqual(collector.scan()['failed'],1)

    def test_relocated_completed_files_match_by_filename(self):
        original=self.write(capture(frame(25,20*256)))
        self.collector(complete=True).scan()
        relocated=self.root/'relocated'
        relocated.mkdir()
        moved=relocated/original.name
        moved.write_bytes(original.read_bytes())
        before=self.db.execute('SELECT * FROM source_files').fetchall()
        collector=Collector(self.db,LocalSource(relocated),complete_files=True)
        self.assertEqual(collector.scan()['bytes_read'],0)
        self.assertEqual(self.db.execute('SELECT committed_offset,committed_lines FROM source_files').fetchone(),(41,1))
        moved.write_text(capture(frame(25,30*256)))
        self.assertEqual(collector.scan()['failed'],1)

    def test_moved_source_resumes_legacy_checkpoint_and_imports_new_files(self):
        original=self.write(capture(frame(25,20*256))+capture(frame(25,30*256),minute=1))
        self.collector().scan()
        # Simulate a database created before basename checkpoint identities.
        self.db.execute('UPDATE source_files SET path=?',(str(original),))
        self.db.commit()
        moved=self.root/'moved'
        moved.mkdir()
        (moved/original.name).write_bytes(original.read_bytes())
        (moved/'kotel.10.log').write_text(capture(frame(25,40*256),minute=2))
        collector=Collector(self.db,LocalSource(moved),complete_files=True)
        self.assertEqual(collector.scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT path FROM source_files ORDER BY id').fetchall(),
                         [('kotel.2.log',),('kotel.10.log',)])
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records ORDER BY minute_utc').fetchall(),
                         [(20,),(30,),(40,)])

    def test_empty_stream_can_adopt_corrected_filename_pattern(self):
        Collector(self.db,LocalSource(self.input,pattern='wrong.*'))
        self.write(capture(frame(25,20*256)))
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.assertEqual(self.count('minute_records'),1)

    def test_schema_and_field_removal(self):
        name='schema_postgres.sql' if self.db.backend=='postgres' else 'schema-sqlite.sql'
        script=(Path('opentherm_collector')/name).read_text()
        self.db.executescript(script)
        self.db.executescript(script)
        for table in ('messages','events','rejected_lines','message_details'):
            with self.assertRaises(DatabaseError):
                self.db.execute(f'SELECT * FROM {table} LIMIT 0')
        cursor=self.db.execute('SELECT * FROM minute_records LIMIT 0')
        self.assertFalse(any(d[0].endswith(('_count','_sum')) for d in cursor.description))
        self.assertFalse(any(d[0].endswith('_avg') for d in cursor.description))
        self.assertEqual(self.db.execute('SELECT version FROM schema_version').fetchall(),[(2,)])

    def test_clear_database_retains_schema_and_allows_reimport(self):
        self.write(capture(frame(25,20*256)))
        self.collector(complete=True).scan()
        self.db.clear_data()
        for table in ('minute_records','source_files','capture_streams'):
            self.assertEqual(self.count(table),0)
        self.assertEqual(self.count('gf_temperatures'),0)
        self.assertEqual(self.db.execute('SELECT version FROM schema_version').fetchall(),[(2,)])
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.assertEqual(self.count('minute_records'),1)

    def test_cli_clear_requires_explicit_confirmation(self):
        with patch('opentherm_collector.cli.connect') as connector:
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as caught:
                main(['--database',str(self.database),'clear-db'])
            self.assertEqual(caught.exception.code,2)
            connector.assert_not_called()

    def test_cli_clear(self):
        self.write(capture(frame(25,20*256)))
        self.collector(complete=True).scan()
        self.assertEqual(main(['--database',str(self.database),'clear-db','--yes']),0)
        self.assertEqual(self.count('minute_records'),0)
        self.assertEqual(self.count('source_files'),0)

    def test_cli_archive_import_and_discovery(self):
        self.write(capture(frame(25,20*256)))
        self.write(capture(frame(25,40*256)),name='kotel.10.log')
        output=io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(main(['discover','--input-dir',str(self.input)]),0)
        rows=json.loads(output.getvalue())
        self.assertEqual([Path(r['path']).name for r in rows],['kotel.2.log','kotel.10.log'])
        self.assertTrue(rows[1]['newest'])
        self.assertEqual(main(['--database',str(self.database),'import','--input-dir',str(self.input),'--complete-files']),0)
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records').fetchone()[0],20)

    def test_cli_import_resumes_growing_file_and_partial_line(self):
        first = capture(frame(25,20*256))
        second = capture(frame(25,40*256),second=30)
        next_minute = capture(frame(25,50*256),minute=1)
        path = self.write(first+second[:20])
        args = ['--database',str(self.database),'import','--input-dir',str(self.input)]
        self.assertEqual(main(args),0)
        self.assertEqual(self.count('minute_records'),0)
        self.assertEqual(self.db.execute('SELECT completed,committed_offset,rejected_count '
                                         'FROM source_files').fetchone(),(0,0,0))
        self.write(second[20:]+next_minute,append=True)
        self.assertEqual(main(args),0)
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records').fetchall(),[(30,)])
        self.assertEqual(self.db.execute('SELECT completed,committed_offset,message_count,rejected_count '
                                         'FROM source_files').fetchone(),(0,len(first+second),2,0))
        # A repeated import and a handoff to the live ingester must be idempotent.
        before = self.db.execute('SELECT * FROM minute_records').fetchall()
        self.assertEqual(main(args),0)
        self.assertEqual(self.collector().scan()['failed'],0)
        self.assertEqual(self.db.execute('SELECT * FROM minute_records').fetchall(),before)
        self.assertEqual(main(args+['--complete-files']),0)
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records ORDER BY minute_utc')
                         .fetchall(),[(30,),(50,)])
        self.assertEqual(self.db.execute('SELECT completed,committed_offset,message_count,rejected_count '
                                         'FROM source_files').fetchone(),(1,path.stat().st_size,3,0))

    def test_cli_import_finishes_pending_file_after_rotation(self):
        first = capture(frame(25,20*256))
        second = capture(frame(25,40*256),second=30)
        self.write(first)
        args = ['--database',str(self.database),'import','--input-dir',str(self.input),
                '--settle-seconds','0']
        self.assertEqual(main(args),0)
        self.write(second,append=True)
        self.write(capture(frame(25,50*256),minute=1),name='kotel.10.log')
        self.assertEqual(main(args),0)
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records').fetchall(),[(30,)])
        self.assertEqual(self.db.execute('SELECT completed,message_count FROM source_files ORDER BY id')
                         .fetchall(),[(1,2),(0,0)])

    def test_cli_import_accepts_active_ssh_source(self):
        self.write(capture(frame(25,20*256)))
        with patch('opentherm_collector.cli.SSHSource',return_value=self.source):
            self.assertEqual(main(['--database',str(self.database),'import','--ssh-host','pi.example']),0)
        self.assertEqual(self.count('minute_records'),0)
        self.assertEqual(self.db.execute('SELECT completed,committed_offset FROM source_files').fetchone(),(0,0))

    def test_cli_completed_archive_accepts_unterminated_line(self):
        path = self.write(capture(frame(25,20*256)).rstrip('\n'))
        self.assertEqual(main(['--database',str(self.database),'import','--input-dir',str(self.input),
                               '--complete-files']),0)
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records').fetchone(),(20,))
        self.assertEqual(self.db.execute('SELECT completed,committed_offset,message_count '
                                         'FROM source_files').fetchone(),(1,path.stat().st_size,1))

    def test_cli_once_preserves_active_minute(self):
        self.write(capture(frame(25,20*256)))
        self.assertEqual(main(['--database',str(self.database),'ingest','--input-dir',str(self.input),'--once']),0)
        self.assertEqual(self.count('minute_records'),0)
        self.assertEqual(self.db.execute('SELECT completed,committed_offset FROM source_files').fetchone(),(0,0))

    def test_unterminated_line_only_processed_when_closed(self):
        self.write(capture(frame(25,20*256)).rstrip('\n'))
        self.collector().scan()
        self.assertEqual(self.count('minute_records'),0)
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records').fetchone()[0],20)

    def test_grafana_views(self):
        self.write(capture(frame(25,20*256))+capture(frame(27,0xFAC0))+capture(frame(17,50*256))
                   +capture(frame(18,0x0180))+capture(frame(18,0x0200))+capture(frame(0,0x030A))
                   +capture(frame(25,20*256),minute=1))
        self.collector(complete=True).scan()
        rows=self.db.execute('SELECT metric,value FROM gf_temperatures ORDER BY metric').fetchall()
        self.assertEqual(rows,[('Boiler flow',20),('Boiler flow',20),('Outside',-5.25),('Outside',-5.25)])
        self.assertEqual(self.db.execute('SELECT modulation FROM gf_boiler_states').fetchone()[0],50)
        self.assertEqual(self.db.execute('SELECT metric,value,unit FROM gf_modulation').fetchone(),
                         ('Relative modulation',50,'%'))
        self.assertEqual(self.db.execute('SELECT water_pressure,boiler_output_kw FROM minute_records').fetchone(),
                         (1.75,10.45))
        self.assertEqual(self.db.execute('SELECT metric,value,unit FROM gf_pressure').fetchone(),
                         ('CH water pressure',1.75,'bar'))
        self.assertEqual(self.db.execute('SELECT metric,value,unit FROM gf_boiler_output').fetchone(),
                         ('Estimated boiler output',10.45,'kW'))

    def test_legacy_view_names_migrate_without_changing_data_or_checkpoints(self):
        self.check_view_names_migrate('grafana_')

    def test_unprefixed_grafana_views_migrate_without_changing_columns(self):
        self.check_view_names_migrate('')

    def check_view_names_migrate(self, prefix):
        self.write(capture(frame(27,5*256))+capture(frame(17,50*256)))
        self.collector(complete=True).scan()
        checkpoints=self.db.execute('SELECT * FROM capture_streams').fetchall()
        files=self.db.execute('SELECT * FROM source_files').fetchall()
        rows=self.db.execute('SELECT * FROM minute_records').fetchall()
        views=('gf_temperatures','gf_boiler_states','gf_modulation','gf_pressure','gf_boiler_output')
        for view in views:
            old = prefix + view.removeprefix('gf_')
            if self.db.backend=='postgres':
                self.db.execute(f'ALTER VIEW {view} RENAME TO {old}')
            else:
                sql=self.db.execute("SELECT sql FROM sqlite_master WHERE type='view' AND name=?",(view,)).fetchone()[0]
                self.db.execute(f'DROP VIEW {view}')
                self.db.execute(sql.replace('VIEW '+view+' AS','VIEW '+old+' AS',1))
        self.db.execute(f'CREATE VIEW custom_modulation AS SELECT modulation FROM {prefix}boiler_states')
        self.db.execute('DROP VIEW hourly_stats')
        self.db.execute('CREATE VIEW grafana_hourly_outside_temperature AS SELECT time,stream_id,'
                        'outside_temperature,minute_count FROM daily_stats')
        self.db.execute("CREATE VIEW custom_legacy_reference AS SELECT outside_temperature,"
                        "'grafana_hourly_outside_temperature' AS literal FROM grafana_hourly_outside_temperature")
        if self.db.backend=='postgres':
            self.db.execute(f'GRANT SELECT ON {prefix}temperatures TO PUBLIC')
        self.db.commit()
        self.db.close()
        self.db=connect(self.database)
        self.assertEqual(self.db.execute('SELECT * FROM capture_streams').fetchall(),checkpoints)
        self.assertEqual(self.db.execute('SELECT * FROM source_files').fetchall(),files)
        self.assertEqual(self.db.execute('SELECT * FROM minute_records').fetchall(),rows)
        self.assertEqual(self.db.execute('SELECT * FROM custom_legacy_reference').fetchone(),
                         (5,'grafana_hourly_outside_temperature'))
        self.assertEqual(self.db.execute('SELECT modulation FROM custom_modulation').fetchone(), (50,))
        for view in views:
            self.db.execute(f'SELECT * FROM {view} LIMIT 0')
        if self.db.backend=='postgres':
            names={r[0] for r in self.db.execute('SELECT viewname FROM pg_views WHERE schemaname=current_schema()').fetchall()}
            self.assertIsNotNone(self.db.execute("SELECT 1 FROM information_schema.table_privileges "
                                                "WHERE table_schema=current_schema() AND table_name='gf_temperatures' "
                                                "AND grantee='PUBLIC' AND privilege_type='SELECT'").fetchone())
        else:
            names={r[0] for r in self.db.execute("SELECT name FROM sqlite_master WHERE type='view'").fetchall()}
        self.assertFalse(any(name.startswith('grafana_') for name in names))
        self.assertFalse({'temperatures', 'boiler_states', 'modulation', 'pressure', 'boiler_output'} & names)
        self.db.close()
        self.db=connect(self.database)
        self.assertEqual(self.db.execute('SELECT * FROM minute_records').fetchall(),rows)

    def test_hourly_outside_view_utc_streams_nulls_and_live_updates(self):
        for stream in ('default','other'):
            self.db.execute('INSERT INTO capture_streams(id,source_uri) VALUES (?,?)',(stream,self.source.uri))
        for stream,stamp,value in [
                ('default','2021-10-31T00:00:00Z',5),
                ('default','2021-10-31T00:59:00Z',7),
                ('default','2021-10-31T00:30:00Z',None),
                ('default','2021-10-31T01:00:00Z',-1),
                ('default','2021-10-31T02:00:00Z',None),
                ('other','2021-10-31T00:15:00Z',100)]:
            self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,outside_temperature) VALUES (?,?,?)',
                            (stream,stamp,value))
        self.db.commit()
        if self.db.backend=='postgres':
            self.db.execute("SET TIME ZONE 'Europe/Prague'")
        rows=self.db.execute('SELECT time,stream_id,outside_temperature,minute_count '
                             'FROM hourly_stats ORDER BY time,stream_id').fetchall()
        self.assertEqual([(r[1],r[2],r[3]) for r in rows],[('default',6,2),('other',100,1),('default',-1,1)])
        def seconds(stamp):
            return stamp.timestamp() if hasattr(stamp,'timestamp') else stamp
        self.assertEqual([seconds(r[0]) for r in rows],[1635638400,1635638400,1635642000])
        self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,outside_temperature) VALUES (?,?,?)',
                        ('default','2021-10-31T00:45:00Z',0))
        self.db.commit()
        self.assertEqual(self.db.execute("SELECT outside_temperature,minute_count FROM "
                                        "hourly_stats WHERE stream_id='default' "
                                        "ORDER BY time").fetchall(),[(4,3),(-1,1)])

    def test_existing_database_gets_hourly_view_on_connect(self):
        self.db.execute('DROP VIEW hourly_stats')
        self.db.commit()
        self.db.close()
        self.db=connect(self.database)
        self.assertEqual(self.db.execute('SELECT * FROM hourly_stats').fetchall(),[])

    def test_unprefixed_hourly_daily_views_upgrade_to_stats(self):
        self.write(capture(frame(27,5*256))+capture(frame(17,0))+capture(frame(0,0x0300)))
        self.collector(complete=True).scan()
        for period in ('hourly','daily'):
            self.db.execute(f'DROP VIEW {period}_stats')
            self.db.execute(f'CREATE VIEW {period}_outside_temperature AS '
                            'SELECT minute_utc AS time,stream_id,outside_temperature,'
                            'CAST(1 AS BIGINT) AS minute_count FROM minute_records')
        self.db.commit()
        self.db.close()
        self.db=connect(self.database)
        for period in ('hourly','daily'):
            row=self.db.execute(f'SELECT outside_temperature,heating_pwr,boiler_consumption,'
                                f'heating_consumption FROM {period}_stats').fetchone()
            self.assertEqual(row,(5,None,0,0))
            if self.db.backend=='postgres':
                self.assertIsNone(self.db.execute('SELECT to_regclass(?)',(period+'_outside_temperature',)).fetchone()[0])
            else:
                self.assertIsNone(self.db.execute("SELECT name FROM sqlite_master WHERE type='view' AND name=?",
                                                  (period+'_outside_temperature',)).fetchone())

    def test_stats_energy_heating_filter_coverage_and_direct_daily_means(self):
        for stream in ('default','other'):
            self.db.execute('INSERT INTO capture_streams(id,source_uri) VALUES (?,?)',(stream,self.source.uri))
        entries=[
            # Heating, DHW, mixed, historical no-DHW, unknown status, unknown
            # power, and DHW duration inconsistent with a clear OR bit.
            ('default','2021-04-01T00:00:00Z',0,0x030A,60,0,20),
            ('default','2021-04-01T00:01:00Z',100,0x030C,60,60,24),
            ('default','2021-04-01T00:02:00Z',50,0x030E,60,30,None),
            ('default','2021-04-01T00:03:00Z',100,None,60,0,None),
            ('default','2021-04-01T00:04:00Z',0,None,0,None,None),
            ('default','2021-04-01T00:05:00Z',None,0x030A,60,0,None),
            ('default','2021-04-01T00:06:00Z',0,0x030A,60,5,None),
            ('default','2021-04-01T01:00:00Z',0,0x0300,60,0,10),
            ('default','2021-04-02T00:00:00Z',50,0x030C,60,60,None),
            ('other','2021-04-01T00:00:00Z',100,0x030A,60,0,100)]
        for row in entries:
            self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,modulation,status,'
                            'status_known_seconds,dhw_active_seconds,outside_temperature,flame_on_seconds) '
                            'VALUES (?,?,?,?,?,?,?,?)', (*row, 60 if row[4] == 60 and row[3] != 0x0300 else None))
        self.db.execute("UPDATE minute_records SET ch_active_seconds=60 WHERE stream_id='default' "
                        "AND minute_utc='2021-04-01T00:03:00Z'")
        self.db.commit()
        if self.db.backend=='postgres':
            self.db.execute("SET TIME ZONE 'Europe/Prague'")
        columns=('outside_temperature,minute_count,heating_pwr,boiler_consumption,'
                 'heating_consumption,power_minute_count,heating_minute_count')
        hourly=self.db.execute(f'SELECT {columns} FROM hourly_stats '
                               "WHERE stream_id='default' ORDER BY time").fetchall()
        self.assertEqual(hourly[0][:2],(22,2))
        self.assertAlmostEqual(hourly[0][2],10.45)
        self.assertAlmostEqual(hourly[0][3],52.25/60)
        self.assertAlmostEqual(hourly[0][4],20.9/60)
        self.assertEqual(hourly[0][5:],(5,2))
        self.assertEqual(hourly[1][:3],(10,1,None))
        self.assertEqual(hourly[2][:3],(None,0,None))
        self.assertAlmostEqual(hourly[2][3],10.45/60)
        self.assertEqual(hourly[2][4:],(0,1,0))
        daily=self.db.execute(f'SELECT {columns} FROM daily_stats '
                              "WHERE stream_id='default' ORDER BY time").fetchall()
        self.assertEqual(daily[0][:2],(18,3))
        self.assertAlmostEqual(daily[0][2],10.45)
        self.assertAlmostEqual(daily[0][3],52.25/60)
        self.assertAlmostEqual(daily[0][4],20.9/60)
        self.assertEqual(daily[0][5:],(5,2))
        self.assertEqual(self.db.execute("SELECT heating_pwr,heating_consumption FROM daily_stats "
                                        "WHERE stream_id='other'").fetchone(),(18.3,18.3/60))
        # Appended minutes affect both views immediately, without a refresh.
        self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,modulation,status,status_known_seconds,flame_on_seconds) '
                        'VALUES (?,?,?,?,60,?)',
                        ('default','2021-04-01T01:01:00Z',100,0x030A,60))
        self.db.commit()
        self.assertAlmostEqual(self.db.execute("SELECT boiler_consumption FROM daily_stats WHERE "
                                              "stream_id='default' ORDER BY time").fetchone()[0],70.55/60)

    def test_stats_exclude_idle_and_flame_only_minutes_from_all_energy(self):
        self.db.execute('INSERT INTO capture_streams(id,source_uri) VALUES (?,?)',('default',self.source.uri))
        # Idle high modulation and flame-only must not dilute heating mean
        # or add any energy; CH/DHW activity, not enable flags, determines use.
        for minute,modulation,status in [(0,100,0x0300),(1,0,0x030A),
                                         (2,100,0x030C),(3,50,0x030E),(4,100,0x0308)]:
            self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,modulation,status,status_known_seconds,flame_on_seconds) '
                        'VALUES (?,?,?,?,60,?)',
                            ('default',f'2021-04-01T00:{minute:02}:00Z',modulation,status,60 if status & 8 else 0))
        # An entirely idle hour returns zero energy and no average power.
        self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,modulation,status,status_known_seconds,flame_on_seconds) '
                        'VALUES (?,?,?,?,60,?)',
                        ('default','2021-04-01T01:00:00Z',100,0x0300,0))
        self.db.commit()
        for view in ('hourly_stats','daily_stats'):
            row=self.db.execute('SELECT heating_pwr,boiler_consumption,heating_consumption,'
                                f'power_minute_count,heating_minute_count FROM {view} ORDER BY time').fetchone()
            self.assertEqual(row[0],2.6)
            self.assertAlmostEqual(row[1],(2.6+18.3+10.45)/60)
            self.assertAlmostEqual(row[2],2.6/60)
            self.assertEqual(row[3:],(3,1))
        self.assertEqual(self.db.execute('SELECT heating_pwr,boiler_consumption,heating_consumption,'
                                        'power_minute_count,heating_minute_count FROM hourly_stats '
                                        'ORDER BY time DESC LIMIT 1').fetchone(),(None,0,0,0,0))
        # Fully observed idle minutes have zero output, even with stale modulation.
        self.assertEqual(self.db.execute("SELECT boiler_output_kw FROM minute_records WHERE "
                                        "minute_utc='2021-04-01T01:00:00Z'").fetchone(),(0,))

    def test_stats_unknown_power_and_unknown_activity_remain_unknown(self):
        self.db.execute('INSERT INTO capture_streams(id,source_uri) VALUES (?,?)',('default',self.source.uri))
        # Known CH on but no modulation: do not fabricate zero power/energy.
        self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,status,outside_temperature) VALUES (?,?,?,?)',
                        ('default','2021-04-01T00:00:00Z',0x030A,10))
        # Partial duration proves CH activity, but cannot prove DHW was off.
        self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,modulation,status_known_seconds,'
                        'ch_active_seconds) VALUES (?,?,?,?,?)',
                        ('default','2021-04-01T01:00:00Z',0,10,10))
        self.db.execute("UPDATE minute_records SET outside_temperature=10")
        self.db.commit()
        rows=self.db.execute('SELECT heating_pwr,boiler_consumption,heating_consumption,'
                             'power_minute_count,heating_minute_count FROM hourly_stats ORDER BY time').fetchall()
        self.assertEqual(rows,[(None,None,None,0,0),(None,None,None,0,0)])

    def test_stats_unknown_power_or_dhw_is_not_treated_as_zero(self):
        self.db.execute('INSERT INTO capture_streams(id,source_uri) VALUES (?,?)',('default',self.source.uri))
        self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,outside_temperature) VALUES (?,?,?)',
                        ('default','2021-04-01T00:00:00Z',0))
        self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,modulation) VALUES (?,?,?)',
                        ('default','2021-04-01T01:00:00Z',0))
        self.db.execute("UPDATE minute_records SET outside_temperature=10")
        self.db.commit()
        self.assertEqual(self.db.execute('SELECT heating_pwr,boiler_consumption,heating_consumption,'
                                         'power_minute_count,heating_minute_count FROM hourly_stats ORDER BY time').fetchall(),
                         [(None,None,None,0,0),(None,None,None,0,0)])

    def test_stats_gas_conversion_and_daily_dhw_activity(self):
        self.db.execute('INSERT INTO capture_streams(id,source_uri) VALUES (?,?)',('default',self.source.uri))
        # One day per case: CH, DHW, mixed, idle, unknown state, unknown
        # power, partial DHW coverage, legacy durations, unknown DHW state.
        cases = [
            (50, 0x030A, 0, None, None, 10.45/60, 0),
            (100, 0x030C, 0, None, None, 0, 18.3/60),
            (50, 0x030E, 0, None, None, 0, 10.45/60),
            (100, 0x0300, 0, None, None, 0, 0),
            (50, None, 0, None, None, None, None),
            (None, 0x030C, 0, None, None, 0, None),
            (0, None, 5, None, 5, 0, None),
            (100, None, 60, 60, 0, 18.3/60, 0),
            (50, None, 5, 5, None, None, None),
        ]
        for day, (power, status, known, ch, dhw, _, _) in enumerate(cases, 1):
            self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,modulation,status,'
                            'status_known_seconds,ch_active_seconds,dhw_active_seconds,outside_temperature,flame_on_seconds) '
                            'VALUES (?,?,?,?,?,?,?,?,?)',
                            ('default',f'2021-04-{day:02}T00:00:00Z',power,status,60 if status is not None else known,ch,dhw,10,
                             (60 if status & 8 else 0) if status is not None else (known or None)))
        self.db.commit()
        # Reconnection upgrades existing views and must retain the same values.
        for _ in range(2):
            hourly=self.db.execute('SELECT heating_consumption,heating_consumption_gas '
                                   'FROM hourly_stats ORDER BY time').fetchall()
            daily=self.db.execute('SELECT heating_consumption,heating_consumption_gas,'
                                  'dhw_consumption,dhw_consumption_gas FROM daily_stats ORDER BY time').fetchall()
            self.assertEqual(len(daily),len(cases))
            self.assertEqual(len(hourly),len(cases))
            for case, hour, day in zip(cases, hourly, daily):
                heating, dhw = case[-2:]
                expected=(heating, None if heating is None else heating/10.55,
                          dhw, None if dhw is None else dhw/10.55)
                for actual, value in zip(day, expected):
                    if value is None:
                        self.assertIsNone(actual)
                    else:
                        self.assertAlmostEqual(actual,value)
                self.assertEqual(hour,day[:2])
            self.db.close()
            self.db=connect(self.database)

    def test_existing_stats_views_get_gas_and_dhw_columns_on_connect(self):
        self.write(capture(frame(17,100*256))+capture(frame(0,0x030C))
                   +capture(frame(25,20*256),minute=1))
        self.collector(complete=True).scan()
        rows=self.db.execute('SELECT * FROM minute_records').fetchall()
        checkpoints=self.db.execute('SELECT * FROM source_files').fetchall()
        self.db.execute('DROP VIEW hourly_stats')
        self.db.execute('DROP VIEW daily_stats')
        self.db.commit()
        schema='schema_postgres.sql' if self.db.backend=='postgres' else 'schema-sqlite.sql'
        sql=(Path(__file__).parents[1]/'opentherm_collector'/schema).read_text()
        # Reinstall the previous stats definitions, with their original columns.
        sql=re.sub(r'(AS heating_minute_count),.*?(?=\nFROM \()', r'\1', sql, flags=re.S)
        self.db.executescript(sql)
        self.db.execute('CREATE VIEW custom_daily_energy AS SELECT boiler_consumption FROM daily_stats')
        self.db.commit()
        self.db.close()
        self.db=connect(self.database)
        self.assertEqual(self.db.execute('SELECT * FROM minute_records').fetchall(),rows)
        self.assertEqual(self.db.execute('SELECT * FROM source_files').fetchall(),checkpoints)
        self.assertAlmostEqual(self.db.execute('SELECT boiler_consumption FROM custom_daily_energy').fetchone()[0],18.3/60)
        self.assertEqual(self.db.execute('SELECT heating_consumption_gas FROM hourly_stats').fetchone(),(0,))
        energy,gas=self.db.execute('SELECT dhw_consumption,dhw_consumption_gas FROM daily_stats').fetchone()
        self.assertAlmostEqual(energy,18.3/60)
        self.assertAlmostEqual(gas,18.3/60/10.55)

    def test_pressure_and_power_follow_first_file_and_missing_policy(self):
        self.write(capture(frame(17,0))+capture(frame(18,0))+capture(frame(0,0x030A)))
        self.write(capture(frame(17,100*256))+capture(frame(18,2*256))
                   +capture(frame(25,20*256),minute=1),name='kotel.10.log')
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT water_pressure,modulation,boiler_output_kw FROM minute_records').fetchone(),(0,0,2.6))

    def test_power_estimate_flame_coverage_and_modulation(self):
        self.db.execute('INSERT INTO capture_streams(id,source_uri) VALUES (?,?)',
                        ('default',self.source.uri))
        cases = [
            (0, 60, 60, 2.6), (50, 60, 60, 10.45), (100, 60, 60, 18.3),
            (0, 60, 30, 1.3), (100, 60, 30, 9.15),
            (100, 60, 0, 0), (None, 60, 0, 0),
            (None, 60, 30, None), (0, 30, 30, None),
            (100, 30, 0, None), (100, 0, None, None), (100, 60, None, None),
        ]
        for minute, (modulation, known, flame, expected) in enumerate(cases):
            with self.subTest(modulation=modulation, known=known, flame=flame):
                stamp=f'2021-04-01T00:{minute:02}:00Z'
                # An ORed flame bit is not sufficient to supply duration.
                self.db.execute('INSERT INTO minute_records(stream_id,minute_utc,modulation,'
                                'status_known_seconds,flame_on_seconds,status) VALUES (?,?,?,?,?,?)',
                                ('default',stamp,modulation,known,flame,0x030A))
                actual=self.db.execute('SELECT boiler_output_kw FROM minute_records WHERE minute_utc=?',
                                       (stamp,)).fetchone()[0]
                if expected is None:
                    self.assertIsNone(actual)
                else:
                    self.assertAlmostEqual(actual,expected)

    def test_power_estimate_extends_flame_duration_after_restart(self):
        self.write(capture(frame(17,0))+capture(frame(0,0x030A))
                   +capture(frame(0,0x0300),second=30))
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT status_known_seconds,flame_on_seconds,boiler_output_kw '
                                         'FROM minute_records').fetchone(),(30,30,None))
        self.db.close()
        self.db=connect(self.database)
        self.write(capture(frame(25,20*256),minute=1),name='kotel.10.log')
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT status_known_seconds,flame_on_seconds,boiler_output_kw '
                                         'FROM minute_records ORDER BY minute_utc').fetchone(),(60,30,1.3))
        before=self.db.execute('SELECT * FROM minute_records').fetchall()
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT * FROM minute_records').fetchall(),before)

    def test_missing_modulation_has_unknown_output(self):
        self.write(capture(frame(25,20*256)))
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT water_pressure,boiler_output_kw FROM minute_records').fetchone(),(None,None))

    def test_output_model_migration_recomputes_history_without_reimport(self):
        self.check_output_model_migration('modulation * 17.0 / 100.0', [0, 8.5, 17])

    def test_baseline_output_model_migration_recomputes_history_without_reimport(self):
        self.check_output_model_migration('0.5 + modulation * 16.5 / 100.0', [0.5, 8.75, 17])

    def check_output_model_migration(self, previous, old_outputs):
        # Install the previous generated expression, then ingest with real
        # checkpoints before upgrading through the public connection path.
        for view in ('gf_temperatures','gf_boiler_states','gf_modulation',
                     'gf_pressure','gf_boiler_output','hourly_stats','daily_stats','source_progress'):
            self.db.execute(f'DROP VIEW {view}')
        self.db.execute('DROP TABLE minute_records')
        self.db.commit()
        schema='schema_postgres.sql' if self.db.backend=='postgres' else 'schema-sqlite.sql'
        sql=(Path(__file__).parents[1]/'opentherm_collector'/schema).read_text()
        self.db.executescript(re.sub(r'GENERATED ALWAYS AS \(.*?\) STORED',
                                     f'GENERATED ALWAYS AS ({previous}) STORED', sql))
        self.write(capture(frame(0,0x030A))+capture(frame(17,0))
                   +capture(frame(17,50*256),minute=1)+capture(frame(17,100*256),minute=2)
                   +capture(frame(25,20*256),minute=3))
        self.collector(complete=True).scan()
        self.db.execute("UPDATE minute_records SET modulation=NULL WHERE minute_utc='2021-03-31T20:03:00Z'")
        self.db.execute('CREATE INDEX custom_modulation_index ON minute_records(modulation)')
        if self.db.backend=='sqlite':
            self.db.execute('CREATE VIEW custom_output AS SELECT boiler_output_kw FROM minute_records')
        else:
            self.db.execute('GRANT SELECT ON gf_boiler_output TO PUBLIC')
        self.db.commit()
        checkpoints=self.db.execute('SELECT * FROM capture_streams').fetchall()
        files=self.db.execute('SELECT * FROM source_files').fetchall()
        self.assertEqual(self.db.execute('SELECT boiler_output_kw FROM minute_records '
                                        'ORDER BY minute_utc').fetchall(),[(value,) for value in old_outputs]+[(None,)])
        self.db.close()
        self.db=connect(self.database)
        self.assertEqual(self.db.execute('SELECT boiler_output_kw FROM minute_records '
                                        'ORDER BY minute_utc').fetchall(),[(2.6,),(10.45,),(18.3,),(None,)])
        if self.db.backend=='postgres':
            self.assertIsNotNone(self.db.execute(
                "SELECT 1 FROM information_schema.table_privileges WHERE table_schema=current_schema() "
                "AND table_name='gf_boiler_output' AND grantee='PUBLIC' AND privilege_type='SELECT'").fetchone())
        self.assertEqual(self.db.execute('SELECT * FROM capture_streams').fetchall(),checkpoints)
        self.assertEqual(self.db.execute('SELECT * FROM source_files').fetchall(),files)
        self.assertEqual(self.db.execute('SELECT value FROM gf_boiler_output ORDER BY minute_utc').fetchall(),
                         [(2.6,),(10.45,),(18.3,)])
        if self.db.backend=='sqlite':
            self.assertEqual(self.db.execute('SELECT boiler_output_kw FROM custom_output '
                                            'ORDER BY boiler_output_kw').fetchall(),[(None,),(2.6,),(10.45,),(18.3,)])
            self.assertIsNotNone(self.db.execute("SELECT name FROM sqlite_master WHERE name='custom_modulation_index'").fetchone())
        self.db.close()
        self.db=connect(self.database)
        self.assertEqual(self.db.execute('SELECT * FROM source_files').fetchall(),files)
        self.assertEqual(self.db.execute('SELECT boiler_output_kw FROM minute_records '
                                        'ORDER BY minute_utc').fetchall(),[(2.6,),(10.45,),(18.3,),(None,)])

    def test_full_modulation_means_nominal_output(self):
        self.write(capture(frame(17,100*256))+capture(frame(0,0x030A))
                   +capture(frame(25,20*256),minute=1))
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT boiler_output_kw FROM minute_records').fetchone()[0],18.3)


@unittest.skipUnless(os.environ.get('OPENTHERM_TEST_POSTGRES'),'set OPENTHERM_TEST_POSTGRES for real PostgreSQL integration tests')
class PostgresIngestionTests(IngestionTests):
    def database_location(self):
        import psycopg
        from psycopg import sql
        url=os.environ['OPENTHERM_TEST_POSTGRES']
        self.schema='ot_test_'+uuid4().hex
        self.admin=psycopg.connect(url,autocommit=True)
        self.admin.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(self.schema)))
        self.addCleanup(self.clean_schema)
        return url+('&' if '?' in url else '?')+'options='+quote('-csearch_path='+self.schema)

    def test_stats_time_filters_use_bucket_indexes_after_upgrade(self):
        # Simulate an existing database without bucket indexes. Reconnecting
        # must preserve custom view dependencies and install both indexes.
        for period in ('hourly', 'daily'):
            self.db.execute(f'DROP INDEX minute_records_{period}_time')
        self.db.execute('CREATE VIEW custom_hourly AS SELECT * FROM hourly_stats')
        self.db.execute("INSERT INTO capture_streams(id,source_uri) VALUES ('default','test')")
        self.db.execute("INSERT INTO minute_records(stream_id,minute_utc,outside_temperature) "
                        "SELECT 'default',t,10 FROM generate_series("
                        "'2021-10-01T00:00:00Z'::timestamptz,"
                        "'2021-10-31T23:59:00Z'::timestamptz,interval '1 minute') t")
        self.db.commit()
        self.db.close()
        self.db=connect(self.database)
        self.db.execute('ANALYZE minute_records')
        self.db.execute("SET TIME ZONE 'Europe/Prague'")
        for period, end, minutes in [('hourly','2021-10-31T01:00:00Z',60),
                                     ('daily','2021-11-01T00:00:00Z',1440)]:
            query=(f"SELECT time,minute_count FROM {period}_stats WHERE stream_id='default' "
                   "AND time >= ?::timestamptz AND time < ?::timestamptz ORDER BY time")
            bounds=('2021-10-31T00:00:00Z',end)
            rows=self.db.execute(query,bounds).fetchall()
            self.assertEqual([(r[0].timestamp(),r[1]) for r in rows],[(1635638400,minutes)])
            plan=self.db.execute('EXPLAIN (FORMAT JSON) '+query,bounds).fetchone()[0]
            description=json.dumps(plan)
            self.assertIn(f'minute_records_{period}_time',description)
            self.assertIn('Index Cond',description)
        self.assertEqual(self.db.execute('SELECT count(*) FROM custom_hourly').fetchone(),(744,))

    def clean_schema(self):
        from psycopg import sql
        try:
            self.admin.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(self.schema)))
        finally:
            self.admin.close()


class SchemaCompatibilityTests(unittest.TestCase):
    def test_v1_database_is_not_modified(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'old.sqlite3'
            with sqlite3.connect(path) as db:
                db.executescript('CREATE TABLE schema_version(version INTEGER); INSERT INTO schema_version VALUES(1);')
            with self.assertRaisesRegex(ValueError,'fresh database'):
                connect(path)
            with sqlite3.connect(path) as db:
                self.assertEqual(db.execute('SELECT version FROM schema_version').fetchone()[0],1)
                self.assertEqual(db.execute('SELECT count(*) FROM sqlite_master WHERE name=\'minute_records\'').fetchone()[0],0)

    def test_ssh_arguments_reach_source(self):
        with patch('opentherm_collector.cli.SSHSource') as source:
            source.return_value.list_files.return_value=[]
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(main(['discover','--ssh-host','pi.example','--ssh-key','/tmp/key','--ssh-port','2222']),0)
            args=source.call_args.args
            self.assertEqual(args[:5],('pi.example','/root','kotel.*.log','root',2222))
            self.assertEqual(args[5],Path('/tmp/key'))


if __name__=='__main__':
    unittest.main()
