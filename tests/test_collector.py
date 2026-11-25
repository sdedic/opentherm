import contextlib
import io
import json
import os
from pathlib import Path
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
        self.assertEqual(self.db.execute('SELECT path FROM source_files ORDER BY id').fetchone()[0],str(self.input/'kotel.2.log'))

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
        self.assertEqual(self.db.execute('SELECT message_count FROM source_files').fetchone()[0],0)
        self.assertEqual(self.count('minute_records'),0)
        self.assertEqual(self.db.execute('SELECT committed_offset FROM source_files').fetchone()[0],0)
        self.db.execute('DROP TRIGGER fail_checkpoint' + (' ON source_files' if self.db.backend=='postgres' else ''))
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.assertEqual(self.count('minute_records'),1)

    def test_completed_files_are_not_reimported(self):
        self.write(capture(frame(25,20*256))+capture(frame(250,42)))
        self.collector(complete=True).scan()
        self.collector(complete=True).scan()
        self.assertEqual(self.count('source_files'),1)
        self.assertEqual(self.count('minute_records'),1)
        self.assertEqual(self.db.execute('SELECT message_count FROM source_files').fetchone()[0],2)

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

    def test_old_status_expires(self):
        self.write(capture(frame(0,0x030A))+capture(frame(25,20*256),minute=2)
                   +capture(frame(25,22*256),minute=3))
        self.collector().scan()
        rows=self.db.execute('SELECT status_known_seconds,ch_active_seconds FROM minute_records ORDER BY minute_utc').fetchall()
        self.assertEqual(rows,[(60,60),(0,None)])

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
        with self.assertRaises(ValueError):
            Collector(self.db,LocalSource(self.input,pattern='*.other'))

    def test_empty_stream_can_adopt_corrected_filename_pattern(self):
        Collector(self.db,LocalSource(self.input,pattern='wrong.*'))
        self.write(capture(frame(25,20*256)))
        self.assertEqual(self.collector(complete=True).scan()['failed'],0)
        self.assertEqual(self.count('minute_records'),1)

    def test_schema_and_field_removal(self):
        name='schema_postgres.sql' if self.db.backend=='postgres' else 'schema.sql'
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

    def test_cli_archive_import_and_discovery(self):
        self.write(capture(frame(25,20*256)))
        self.write(capture(frame(25,40*256)),name='kotel.10.log')
        output=io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(main(['discover','--input-dir',str(self.input)]),0)
        rows=json.loads(output.getvalue())
        self.assertEqual([Path(r['path']).name for r in rows],['kotel.2.log','kotel.10.log'])
        self.assertTrue(rows[1]['newest'])
        self.assertEqual(main(['--database',str(self.database),'import','--input-dir',str(self.input)]),0)
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records').fetchone()[0],20)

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
                   +capture(frame(18,0x0180))+capture(frame(18,0x0200)))
        self.collector(complete=True).scan()
        rows=self.db.execute('SELECT metric,value FROM grafana_temperatures ORDER BY metric').fetchall()
        self.assertEqual(rows,[('Boiler flow',20),('Outside',-5.25)])
        self.assertEqual(self.db.execute('SELECT modulation FROM grafana_boiler_states').fetchone()[0],50)
        self.assertEqual(self.db.execute('SELECT metric,value,unit FROM grafana_modulation').fetchone(),
                         ('Relative modulation',50,'%'))
        self.assertEqual(self.db.execute('SELECT water_pressure,boiler_output_kw FROM minute_records').fetchone(),
                         (1.75,8.5))
        self.assertEqual(self.db.execute('SELECT metric,value,unit FROM grafana_pressure').fetchone(),
                         ('CH water pressure',1.75,'bar'))
        self.assertEqual(self.db.execute('SELECT metric,value,unit FROM grafana_boiler_output').fetchone(),
                         ('Estimated boiler output',8.5,'kW'))

    def test_pressure_and_power_follow_first_file_and_missing_policy(self):
        self.write(capture(frame(17,0))+capture(frame(18,0)))
        self.write(capture(frame(17,100*256))+capture(frame(18,2*256)),name='kotel.10.log')
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT water_pressure,modulation,boiler_output_kw FROM minute_records').fetchone(),(0,0,0))

    def test_missing_modulation_has_unknown_output(self):
        self.write(capture(frame(25,20*256)))
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT water_pressure,boiler_output_kw FROM minute_records').fetchone(),(None,None))

    def test_full_modulation_means_nominal_output(self):
        self.write(capture(frame(17,100*256)))
        self.collector(complete=True).scan()
        self.assertEqual(self.db.execute('SELECT boiler_output_kw FROM minute_records').fetchone()[0],17)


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
