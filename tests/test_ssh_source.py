"""Real key-authenticated SSH/SFTP integration over loopback; opt in explicitly."""
import errno
import importlib.util
import os
from pathlib import Path
import socket
import stat
import tempfile
import threading
import unittest

from opentherm_collector.collector import Collector
from opentherm_collector.database import connect
from opentherm_collector.sources import SSHSource, SourceError
from test_collector import capture, frame


@unittest.skipUnless(os.environ.get('OPENTHERM_TEST_SSH') and importlib.util.find_spec('paramiko'),
                     'set OPENTHERM_TEST_SSH=1 and install the ssh extra for real SSH tests')
class SSHIntegrationTests(unittest.TestCase):
    def setUp(self):
        import paramiko
        self.temp=tempfile.TemporaryDirectory()
        self.root=Path(self.temp.name)
        self.remote=self.root/'remote'
        self.remote.mkdir()
        host_key=paramiko.RSAKey.generate(2048)
        client_key=paramiko.RSAKey.generate(2048)
        self.key_path=self.root/'client_key'
        client_key.write_private_key_file(str(self.key_path))
        allowed_key=client_key.asbytes()
        remote=self.remote
        self.open_files=[]
        open_files=self.open_files

        class Auth(paramiko.ServerInterface):
            def check_auth_publickey(self, username, key):
                return paramiko.AUTH_SUCCESSFUL if username=='root' and key.asbytes()==allowed_key else paramiko.AUTH_FAILED
            def get_allowed_auths(self, username):
                return 'publickey'
            def check_channel_request(self, kind, channel_id):
                return paramiko.OPEN_SUCCEEDED if kind=='session' else paramiko.OPEN_FAILED_ADMINISTRATIVELY_PROHIBITED

        class Files(paramiko.SFTPServerInterface):
            def local(self,path):
                if not path.startswith('/root'):
                    raise OSError(errno.EACCES,'access denied')
                target=remote/path.removeprefix('/root').lstrip('/')
                if not target.resolve().is_relative_to(remote.resolve()):
                    raise OSError(errno.EACCES,'access denied')
                return target
            def list_folder(self,path):
                try:
                    result=[]
                    for p in self.local(path).iterdir():
                        attrs=paramiko.SFTPAttributes.from_stat(p.lstat())
                        attrs.filename=p.name
                        result.append(attrs)
                    return result
                except OSError as exc:
                    return paramiko.SFTPServer.convert_errno(exc.errno)
            def stat(self,path):
                try:
                    return paramiko.SFTPAttributes.from_stat(self.local(path).stat())
                except OSError as exc:
                    return paramiko.SFTPServer.convert_errno(exc.errno)
            lstat=stat
            def open(self,path,flags,attr):
                if flags & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
                    return paramiko.SFTP_PERMISSION_DENIED
                try:
                    source=self.local(path).open('rb')
                    open_files.append(source)
                    handle=paramiko.SFTPHandle(flags)
                    handle.readfile=source
                    return handle
                except OSError as exc:
                    return paramiko.SFTPServer.convert_errno(exc.errno)

        self.listener=socket.socket()
        self.listener.bind(('127.0.0.1',0))
        self.listener.listen(5)
        self.listener.settimeout(.2)
        self.port=self.listener.getsockname()[1]
        self.transports=[]
        self.workers=[]
        self.stop=threading.Event()

        def session(connection):
            transport=paramiko.Transport(connection)
            self.transports.append(transport)
            try:
                transport.add_server_key(host_key)
                transport.set_subsystem_handler('sftp',paramiko.SFTPServer,Files)
                transport.start_server(server=Auth())
                while transport.is_active() and not self.stop.wait(.05):
                    pass
            except (EOFError,OSError,paramiko.SSHException):
                pass
            finally:
                transport.close()

        def accept():
            while not self.stop.is_set():
                try:
                    connection,_=self.listener.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                worker=threading.Thread(target=session,args=(connection,),daemon=True)
                self.workers.append(worker)
                worker.start()

        self.thread=threading.Thread(target=accept,daemon=True)
        self.thread.start()
        self.known_hosts=self.root/'known_hosts'
        self.known_hosts.write_text(f'[127.0.0.1]:{self.port} {host_key.get_name()} {host_key.get_base64()}\n')
        empty_config=self.root/'ssh_config'
        empty_config.write_text('')
        self.source=SSHSource('127.0.0.1',port=self.port,key_file=self.key_path,
                              known_hosts=self.known_hosts,ssh_config=empty_config,timeout=3)
        self.db=connect(self.root/'capture.sqlite3')

    def tearDown(self):
        self.source.close()
        self.db.close()
        self.stop.set()
        self.listener.close()
        self.thread.join(2)
        for transport in self.transports:
            transport.close()
        for worker in self.workers:
            worker.join(2)
        for source in self.open_files:
            source.close()
        self.temp.cleanup()

    def test_discovery_and_offset_reads(self):
        (self.remote/'kotel.10.log').write_bytes(b'abcdefgh')
        (self.remote/'kotel.2.log').write_bytes(b'first')
        (self.remote/'kotel.11.log.part').write_bytes(b'not published')
        (self.remote/'kotel.12.log').symlink_to(self.remote/'kotel.2.log')
        files=self.source.list_files()
        self.assertEqual([f.path for f in files],['/root/kotel.2.log','/root/kotel.10.log'])
        self.assertEqual(self.source.read('/root/kotel.10.log',3,2),b'de')

    def test_growth_rotation_and_reconnect(self):
        first=self.remote/'kotel.2.log'
        first.write_text(capture(frame(25,20*256)))
        collector=Collector(self.db,self.source,settle_seconds=0)
        collector.scan()
        self.assertEqual(self.db.execute('SELECT count(*) FROM minute_records').fetchone()[0],0)
        with first.open('a') as f:
            f.write(capture(frame(25,40*256),second=30)+capture(frame(25,22*256),minute=1))
        collector.scan()
        self.assertEqual(self.db.execute('SELECT flow_temperature FROM minute_records').fetchone()[0],30)
        self.source.close()
        (self.remote/'kotel.10.log').write_text(capture(frame(28,35*256),minute=1)+capture(frame(25,50*256),minute=2))
        collector.scan()
        rows=self.db.execute('SELECT flow_temperature,return_temperature FROM minute_records ORDER BY minute_utc').fetchall()
        self.assertEqual(rows,[(30,None),(22,35)])
        self.assertEqual(self.db.execute('SELECT completed FROM source_files ORDER BY id').fetchall(),[(1,),(0,)])

    def test_unknown_host_key_rejected(self):
        empty=self.root/'empty_hosts'
        empty.write_text('')
        self.source.known_hosts=empty
        with self.assertRaisesRegex(SourceError,'known_hosts'):
            self.source.list_files()

    def test_pipelined_read_ahead_supplies_checkpoint_probes(self):
        data=bytes(range(256))*1641
        (self.remote/'kotel.20.log').write_bytes(data)
        self.source.list_files()
        for offset in range(0,len(data),65536):
            amount=min(65536,len(data)-offset)
            self.assertEqual(self.source.read('/root/kotel.20.log',offset,amount),data[offset:offset+amount])
            end=offset+amount
            self.assertEqual(self.source.read('/root/kotel.20.log',end-64,64),data[end-64:end])
        self.assertEqual(self.source.read_stats['opens'],1)
        self.assertEqual(self.source.read_stats['requests'],1)
        replacement=self.remote/'replacement.part'
        replacement.write_bytes(b'q'*len(data))
        replacement.replace(self.remote/'kotel.20.log')
        self.source.list_files()
        self.assertEqual(self.source.read('/root/kotel.20.log',0,64),b'q'*64)
        self.assertEqual(self.source.read_stats['opens'],2)


if __name__=='__main__':
    unittest.main()
