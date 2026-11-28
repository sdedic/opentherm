"""Read-only local and SSH/SFTP capture sources. No persistent file cache."""

from dataclasses import dataclass
import fnmatch
import logging
from pathlib import Path, PurePosixPath
import re
import stat
import threading

LOG = logging.getLogger(__name__)


class SourceError(OSError):
    """Source unavailable or changed in a way that cannot be replayed safely."""


@dataclass(frozen=True)
class FileInfo:
    path: str
    size: int
    mtime_ns: int
    identity: str | None = None


def natural_key(path):
    # Numeric rotation sequences must sort 2 before 10, even without padding.
    return tuple((1, int(part)) if part.isdigit() else (0, part)
                 for part in re.split(r"(\d+)", path))


class LocalSource:
    def __init__(self, directory: Path, pattern="*.log"):
        self.directory = directory.resolve()
        self.pattern = pattern
        self.uri = self.directory.as_uri() + "?pattern=" + pattern

    def list_files(self):
        if not self.directory.is_dir():
            raise SourceError(f"input directory does not exist: {self.directory}")
        files = []
        for path in self.directory.glob(self.pattern):
            if path.is_symlink() or not path.is_file():
                continue
            info = path.stat()
            files.append(FileInfo(str(path), info.st_size, info.st_mtime_ns,
                                  f"{info.st_dev}:{info.st_ino}"))
        return sorted(files, key=lambda f: natural_key(f.path))

    def read(self, path, offset, size):
        with Path(path).open("rb") as source:
            source.seek(offset)
            return source.read(size)

    def close(self):
        pass


class SSHSource:
    def __init__(self, host, directory="/root", pattern="kotel.*.log", user="root",
                 port=22, key_file=None, known_hosts=None, ssh_config=None, timeout=15,
                 legacy_rsa=False):
        if not PurePosixPath(directory).is_absolute():
            raise ValueError("SSH input directory must be absolute")
        if "/" in pattern:
            raise ValueError("SSH pattern must match filenames in one directory")
        self.host = host
        self.directory = directory
        self.pattern = pattern
        self.user = user
        self.port = port
        self.key_file = str(Path(key_file).expanduser()) if key_file else None
        self.known_hosts = known_hosts
        self.ssh_config = ssh_config
        self.timeout = timeout
        self.legacy_rsa = legacy_rsa
        self.client = None
        self.sftp = None
        self._last_listing = None
        self._file_versions = {}
        self._handle = None
        self._handle_path = None
        self._window = b''
        self._window_offset = 0
        self.read_stats = {'opens': 0, 'requests': 0, 'cache_hits': 0, 'bytes_received': 0}
        self.uri = f"ssh://{user}@{host}:{port}{directory}?pattern={pattern}"

    def _connect(self):
        if self.sftp is not None:
            return
        try:
            import paramiko
        except ImportError as exc:
            raise SourceError("SSH ingestion requires the optional dependency: pip install '.[ssh]'") from exc
        client = paramiko.SSHClient()
        try:
            client.load_system_host_keys()
            if self.known_hosts:
                client.load_host_keys(str(Path(self.known_hosts).expanduser()))
            # Unknown or changed host keys are never silently accepted.
            client.set_missing_host_key_policy(paramiko.RejectPolicy())
            options = {}
            config_path = Path(self.ssh_config).expanduser() if self.ssh_config else Path.home()/".ssh/config"
            if config_path.is_file():
                with config_path.open() as source:
                    config = paramiko.SSHConfig.from_file(source).lookup(self.host)
                if config.get("proxycommand") or config.get("proxyjump"):
                    raise SourceError("SSH ProxyCommand/ProxyJump is not supported; use a directly reachable host")
                options["hostname"] = config.get("hostname", self.host)
                options["key_filename"] = self.key_file or config.get("identityfile")
            else:
                options["hostname"] = self.host
                options["key_filename"] = self.key_file
            if self.legacy_rsa:
                # Old OpenSSH servers cannot verify RSA-SHA2 user signatures.
                # This only selects the legacy RSA authentication signature;
                # host key verification remains enabled.
                options['disabled_algorithms'] = {'pubkeys': ['rsa-sha2-512', 'rsa-sha2-256']}
            client.connect(**options, username=self.user, port=self.port,
                           timeout=self.timeout, banner_timeout=self.timeout,
                           auth_timeout=self.timeout, channel_timeout=self.timeout,
                           allow_agent=self.key_file is None,
                           look_for_keys=self.key_file is None)
            client.get_transport().set_keepalive(30)
            LOG.info('SSH authenticated to %s; opening SFTP (timeout %ss)', self.host, self.timeout)
            # A socket timeout set after open_sftp() is too late: subsystem
            # negotiation itself can block indefinitely on old/broken servers.
            expired = threading.Event()
            def expire():
                expired.set()
                client.close()
            timer = threading.Timer(self.timeout, expire)
            timer.daemon = True
            timer.start()
            try:
                sftp = client.open_sftp()
            except Exception as exc:
                if expired.is_set():
                    raise SourceError(f'SFTP startup timed out after {self.timeout}s; '
                                      'check that the server has a working SFTP subsystem') from exc
                raise
            finally:
                timer.cancel()
            sftp.get_channel().settimeout(self.timeout)
            self.client, self.sftp = client, sftp
            LOG.info('SFTP ready on %s; listing %s/%s', self.host, self.directory, self.pattern)
        except Exception as exc:
            client.close()
            raise SourceError(f"SSH connection to {self.host} failed: {exc}") from exc

    def list_files(self):
        self._connect()
        try:
            # Reopen by pathname on each scan so a replacement cannot be
            # hidden by a handle that still refers to the previous inode.
            if self._handle is not None:
                handle, self._handle = self._handle, None
                self._handle_path = None
                handle.close()
            files = sorted(
                (FileInfo(str(PurePosixPath(self.directory)/a.filename), a.st_size,
                          int(a.st_mtime)*1_000_000_000)
                 for a in self.sftp.listdir_attr(self.directory)
                 if fnmatch.fnmatchcase(a.filename, self.pattern) and stat.S_ISREG(a.st_mode)),
                key=lambda f: natural_key(f.path))
            listing = tuple((f.path, f.size, f.mtime_ns) for f in files)
            versions = {f.path: (f.size, f.mtime_ns) for f in files}
            # A new scan must verify prefix/checkpoint bytes against the server,
            # even when size and second-resolution mtime have not changed.
            self._window = b''
            self._file_versions = versions
            if listing != self._last_listing:
                if files:
                    LOG.info('SSH discovery: %d matching files; newest=%s (%d bytes)',
                             len(files), files[-1].path, files[-1].size)
                else:
                    LOG.warning('SSH discovery: no files match %s/%s', self.directory, self.pattern)
                self._last_listing = listing
            return files
        except Exception as exc:
            self.close()
            raise SourceError(f"Cannot list SSH source {self.directory}: {exc}") from exc

    def read(self, path, offset, size):
        self._connect()
        try:
            if path != self._handle_path:
                if self._handle is not None:
                    self._handle.close()
                self._handle = self.sftp.open(path, 'rb')
                self._handle_path = path
                self._window = b''
                self.read_stats['opens'] += 1
            relative = offset-self._window_offset
            if relative >= 0 and relative+size <= len(self._window):
                self.read_stats['cache_hits'] += 1
                return self._window[relative:relative+size]
            self.read_stats['requests'] += 1
            if size > 256:
                # A bounded, in-memory window: usually the whole 10k-line file.
                # Pipelining is limited for compatibility with small/old servers.
                known_size = self._file_versions.get(path, (offset+size,))[0]
                length = min(1024*1024, max(size, known_size-offset))
                chunks = [(position, min(32768, offset+length-position))
                          for position in range(offset, offset+length, 32768)]
                data = b''.join(self._handle.readv(chunks, max_concurrent_prefetch_requests=4))
                self._window_offset, self._window = offset, data
            else:
                # Fingerprint probes outside the window must reach the server.
                self._handle.seek(offset)
                data = self._handle.read(size)
            self.read_stats['bytes_received'] += len(data)
            return data[:size]
        except Exception as exc:
            self.close()
            raise SourceError(f"Cannot read SSH source {path} at {offset}: {exc}") from exc

    def close(self):
        if self._handle is not None:
            try:
                self._handle.close()
            except Exception:
                pass
            self._handle = None
        self._handle_path = None
        self._window = b''
        if self.sftp is not None:
            try:
                self.sftp.close()
            except Exception:
                pass  # Cleanup must not hide the original transport failure.
            finally:
                self.sftp = None
        if self.client is not None:
            try:
                self.client.close()
            except Exception:
                pass
            finally:
                self.client = None
