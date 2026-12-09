"""Offline backup/restore for a stopped local product, with exclusive DB lock.

Only the database and its reviewed immutable snapshots enter an archive. Keys,
environment and host configuration are never archived. No service is stopped.
"""
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
from tempfile import TemporaryDirectory, NamedTemporaryFile
import zipfile

from .config import local_path
from ..domain.errors import InvalidInput, InstanceLocked
from ..domain.types import content_hash
from ..tools.snapshots import open_root, read_raw


def maintenance_path(value):
    # Preserve the operator's spelling until symlinks are rejected. Resolving
    # first would erase a link into an unrelated directory.
    path = Path(value).absolute()
    checked = local_path(value)
    for component in (path, *path.parents):
        if component.is_symlink():
            raise InvalidInput('maintenance paths must not contain symbolic links')
    return checked


def owned_directory(path):
    info = path.stat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or
            info.st_mode & 0o022):
        raise InvalidInput('maintenance directory ownership is not confirmed')


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def make_directory(path):
    """Persist newly created directory entries, including missing ancestors."""
    path = Path(path)
    if not path.exists():
        make_directory(path.parent)
        path.mkdir(mode=0o700)
    # A prior interrupted call may have made the entry without confirming it.
    # Reconfirm even existing ancestors; existence is not a durability receipt.
    sync_directory(path)
    sync_directory(path.parent)


@contextmanager
def stopped_database(data_dir):
    data_dir = maintenance_path(data_dir)
    owned_directory(data_dir)
    fd = os.open(data_dir / 'runtime.db', os.O_RDWR | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1:
            raise InvalidInput('maintenance database ownership is not confirmed')
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise InstanceLocked('stop the local product before maintenance') from None
        conn = sqlite3.connect((data_dir / 'runtime.db').as_uri() + '?mode=ro', uri=True)
        conn.row_factory = sqlite3.Row
        try:
            if conn.execute('PRAGMA quick_check').fetchone()[0] != 'ok':
                raise InvalidInput('database integrity check failed')
            yield data_dir, conn
        finally:
            conn.close()
    finally:
        os.close(fd)


def backup(data_dir, output):
    output = maintenance_path(output)
    if output.exists():
        raise InvalidInput('backup destination already exists')
    with stopped_database(data_dir) as (data_dir, conn), TemporaryDirectory(prefix='atp-backup-') as temporary:
        copy = Path(temporary) / 'runtime.db'
        target = sqlite3.connect(copy)
        try:
            conn.backup(target)
        finally:
            target.close()
        manifest = dict(version='atp-backup-v1', original_data_dir=str(data_dir), files={})
        make_directory(output.parent)
        with NamedTemporaryFile(prefix='.atp-backup-', dir=output.parent) as archive_file:
            _write_archive(archive_file, copy, conn, data_dir, manifest)
            archive_file.flush()
            os.fsync(archive_file.fileno())
            # Atomic no-overwrite publication. Failure after link retains the
            # complete archive, but never reports a completed durability barrier.
            os.link(archive_file.name, output)
            sync_directory(output.parent)
        sync_directory(output.parent)  # Persist removal of temporary name too.
        return dict(archive=str(output), files=len(manifest['files']), credentials_included=False,
                    validated=True, published=True, durability='fsync_completed')


def _write_archive(archive_file, copy, conn, data_dir, manifest):
    with zipfile.ZipFile(archive_file, 'w', compression=zipfile.ZIP_STORED) as archive:
        def put(name, raw):
            manifest['files'][name] = dict(size=len(raw), sha256=hashlib.sha256(raw).hexdigest())
            archive.writestr(name, raw)
        put('runtime.db', copy.read_bytes())
        for row in conn.execute('SELECT snapshot_id,root_ref,manifest_json FROM snapshots'):
            root = local_path(row['root_ref'])
            if root != data_dir / 'snapshots' / row['snapshot_id']:
                raise InvalidInput('snapshot root is not owned by this product directory')
            fd = open_root(root)
            try:
                for name, entry in json.loads(row['manifest_json'])['files'].items():
                    put('snapshots/' + row['snapshot_id'] + '/' + name, read_raw(fd, name, expected=entry))
            finally:
                os.close(fd)
        archive.writestr('manifest.json', json.dumps(manifest, sort_keys=True))


def restore(archive_path, destination):
    archive_path, destination = maintenance_path(archive_path), maintenance_path(destination)
    if destination.exists():
        owned_directory(destination)
        if any(destination.iterdir()):
            raise InvalidInput('restore requires an empty destination; never overwrite a live database')
    with zipfile.ZipFile(archive_path) as archive:
        if len(archive.infolist()) > 25602 or archive.getinfo('manifest.json').file_size > 4_194_304:
            raise InvalidInput('backup archive limit')
        manifest = json.loads(archive.read('manifest.json'))
        if manifest.get('version') != 'atp-backup-v1' or local_path(manifest['original_data_dir']) != destination:
            raise InvalidInput('restore to original configured directory; snapshot roots are immutable')
        names = archive.namelist()
        if type(manifest.get('files')) is not dict or 'runtime.db' not in manifest['files']:
            raise InvalidInput('backup database missing')
        if len(set(names)) != len(names) or set(names) != set(manifest['files']) | {'manifest.json'}:
            raise InvalidInput('unexpected backup archive members')
        total = 0
        # Validate every member BEFORE creating the restored directory.
        for name, expected in manifest['files'].items():
            path = Path(name)
            if (path.is_absolute() or '..' in path.parts or
                    any(part in ('', '.', '..') for part in name.split('/')) or
                    (name != 'runtime.db' and (len(path.parts) < 4 or path.parts[0] != 'snapshots'))):
                raise InvalidInput('invalid backup member path')
            info = archive.getinfo(name)
            mode = info.external_attr >> 16
            if stat.S_ISLNK(mode) or info.file_size != expected['size'] or info.file_size > 536_870_912:
                raise InvalidInput('invalid backup member')
            total += info.file_size
            if total > 1_073_741_824:
                raise InvalidInput('backup archive size limit')
            raw = archive.read(name)
            if hashlib.sha256(raw).hexdigest() != expected['sha256']:
                raise InvalidInput('backup digest mismatch')
        make_directory(destination.parent)
        with TemporaryDirectory(prefix='.atp-restore-', dir=destination.parent) as temporary:
            temporary = Path(temporary)
            for name in manifest['files']:
                path = temporary / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(archive.read(name))
                path.chmod(0o600 if name == 'runtime.db' else 0o400)
            conn = sqlite3.connect(temporary / 'runtime.db')
            try:
                if conn.execute('PRAGMA integrity_check').fetchone()[0] != 'ok' or conn.execute('PRAGMA foreign_key_check').fetchone():
                    raise InvalidInput('restored database integrity failed')
                conn.row_factory = sqlite3.Row
                registered = {'runtime.db'}
                for row in conn.execute('SELECT * FROM snapshots'):
                    snapshot = json.loads(row['manifest_json'])
                    if (content_hash(snapshot) != row['manifest_hash'] or
                            content_hash(dict(project=row['project_id'], manifest=snapshot)) != row['snapshot_id'] or
                            row['root_ref'] != str(destination / 'snapshots' / row['snapshot_id'])):
                        raise InvalidInput('restored snapshot registration mismatch')
                    for name, entry in snapshot['files'].items():
                        member = 'snapshots/' + row['snapshot_id'] + '/' + name
                        archived = manifest['files'].get(member)
                        if archived != dict(size=entry['size'], sha256=entry['hash']):
                            raise InvalidInput('restored snapshot files mismatch')
                        registered.add(member)
                if registered != set(manifest['files']):
                    raise InvalidInput('unregistered restored files')
            finally:
                conn.close()
            # Include SQLite's final metadata changes in the file barriers.
            directories = {temporary}
            for name in manifest['files']:
                path = temporary / name
                fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
                directories.update(parent for parent in path.parents if parent == temporary or temporary in parent.parents)
            for directory in sorted(directories, key=lambda item: len(item.parts), reverse=True):
                sync_directory(directory)
            # Publish the complete directory atomically. A concurrent host
            # which populated destination makes rmdir/rename fail; never
            # replace a numeric FD's database underneath that host.
            if destination.exists():
                destination.rmdir()
            os.rename(temporary, destination)
            sync_directory(destination.parent)
        return dict(restored=True, files=len(manifest['files']), credentials_restored=False,
                    validated=True, published=True, durability='fsync_completed')
