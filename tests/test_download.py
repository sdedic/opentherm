import io
import unittest
from unittest.mock import MagicMock

from opentherm_collector.sources import SSHSource


class DownloadTests(unittest.TestCase):
    def source(self, data):
        source = SSHSource('pi.example')
        source.sftp = MagicMock()
        handle = MagicMock()
        handle.readv.side_effect = lambda chunks, **kw: [data[a:a+n] for a,n in chunks]
        stream = io.BytesIO(data)
        handle.seek.side_effect = stream.seek
        handle.read.side_effect = stream.read
        source.sftp.open.return_value = handle
        source._file_versions = {'/root/kotel.1.log': (len(data),1)}
        return source,handle

    def test_one_open_and_one_bulk_transfer_serves_chunks_and_minute_anchors(self):
        data = bytes(range(256))*1641
        source,handle = self.source(data)
        for offset in range(0,len(data),65536):
            self.assertEqual(source.read('/root/kotel.1.log',offset,min(65536,len(data)-offset)),data[offset:offset+65536])
            end = min(offset+65536,len(data))
            self.assertEqual(source.read('/root/kotel.1.log',end-64,64),data[end-64:end])
        self.assertEqual(source.sftp.open.call_count,1)
        self.assertEqual(handle.readv.call_count,1)
        self.assertEqual(source.read_stats['requests'],1)
        self.assertEqual(handle.readv.call_args.kwargs['max_concurrent_prefetch_requests'],4)
        source.close()
        handle.close.assert_called_once()

    def test_read_ahead_is_bounded(self):
        data=b'x'*(3*1024*1024)
        source,handle=self.source(data)
        source.read('/root/kotel.1.log',0,65536)
        self.assertEqual(len(source._window),1024*1024)
        self.assertEqual(source.read('/root/kotel.1.log',1024*1024,65536),b'x'*65536)
        self.assertEqual(handle.readv.call_count,2)
        self.assertEqual(source.sftp.open.call_count,1)
        source.close()

    def test_new_scan_discards_window_even_if_metadata_unchanged(self):
        data=b'x'*1024
        source,_=self.source(data)
        source.read('/root/kotel.1.log',0,1024)
        self.assertTrue(source._window)
        source.sftp.listdir_attr.return_value=[]
        source.list_files()
        self.assertEqual(source._window,b'')
        source.close()

    def test_rotating_to_another_path_closes_previous_handle(self):
        source,handle=self.source(b'x'*1024)
        source.read('/root/kotel.1.log',0,64)
        source.read('/root/kotel.2.log',0,64)
        self.assertEqual(source.sftp.open.call_count,2)
        self.assertEqual(handle.close.call_count,1)
        source.close()
