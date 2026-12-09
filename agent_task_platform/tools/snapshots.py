"""Explicit administrator import into an independent content-addressed package."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
from tempfile import mkdtemp

from ..domain.types import canonical_json, content_hash, identifier
from ..domain.errors import Conflict, InvalidInput, NotFound
from .contracts import ToolCode, ToolError, safe_path, safe_content


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def open_root(path):
    # Anchor every component, including the administrator-supplied root path.
    parts = Path(path).absolute().parts
    fd = os.open('/', os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in parts[1:]:
            next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        return fd
    except BaseException:
        os.close(fd)
        raise ToolError(ToolCode.FORBIDDEN) from None


def read_raw(root_fd, path, *, expected=None):
    safe_path(path)
    fd = os.dup(root_fd)
    try:
        parts = path.split('/')
        for part in parts[:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        file_fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        try:
            before = os.fstat(file_fd)
            if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
                raise ToolError(ToolCode.FORBIDDEN)
            if before.st_size > 1_048_576:
                raise ToolError(ToolCode.FILE_LIMIT)
            raw = bytearray()
            while len(raw) <= 1_048_576:
                block = os.read(file_fd, min(65536, 1_048_577 - len(raw)))
                if not block:
                    break
                raw.extend(block)
            after = os.fstat(file_fd)
            if len(raw) > 1_048_576:
                raise ToolError(ToolCode.FILE_LIMIT)
            if (before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns):
                raise ToolError(ToolCode.SOURCE_CHANGED)
            raw = bytes(raw)
            if expected and (len(raw) != expected['size'] or digest(raw) != expected['hash']):
                raise ToolError(ToolCode.SOURCE_CHANGED)
            try:
                safe_content(raw.decode('utf-8'))
            except UnicodeError:
                raise ToolError(ToolCode.SOURCE_INVALID) from None
            return raw
        finally:
            os.close(file_fd)
    except ToolError:
        raise
    except OSError:
        raise ToolError(ToolCode.SOURCE_UNAVAILABLE) from None
    finally:
        os.close(fd)


class SnapshotRepository:
    def __init__(self, db):
        self.db = db

    def import_snapshot(self, command_id, project_id, source_root, store_root, files, *, reviewed=False):
        """Trusted operator only, never exposed to a model/tool.

        files is an explicit path→kind mapping. No recursive discovery. Source
        and destination must be outside the project (answers/code/tests/data).
        Review attests synthetic or already-redacted input, not automated truth.
        """
        identifier(project_id, 'project')
        repo_root = Path(__file__).resolve().parents[2]
        source, store = Path(source_root).absolute(), Path(store_root).absolute()
        if not reviewed or type(files) is not dict or not 1 <= len(files) <= 256:
            raise InvalidInput('explicit reviewed manifest required')
        for path in (source, store):
            canonical = path.resolve()
            if '..' in path.parts or canonical == repo_root or repo_root in canonical.parents:
                raise ToolError(ToolCode.FORBIDDEN)
        if source == store or source in store.parents or store in source.parents:
            raise InvalidInput('independent snapshot store required')
        entries, total = {}, 0
        source_fd = open_root(source)
        try:
            # Bound all I/O before taking the DB write lock.
            contents = {}
            for path, kind in sorted(files.items()):
                safe_path(path)
                if kind not in ('code', 'config', 'log', 'release', 'experiment'):
                    raise InvalidInput('source kind')
                if kind == 'config' and not path.startswith('config/') or kind == 'log' and not path.startswith('logs/'):
                    raise InvalidInput('source category')
                if Path(path).suffix.lower() not in ('.py','.cpp','.h','.hpp','.c','.json','.jsonl','.yaml','.yml','.toml','.ini','.log','.txt','.md'):
                    raise ToolError(ToolCode.FORBIDDEN)
                raw = read_raw(source_fd, path)
                total += len(raw)
                if total > 10_485_760:
                    raise ToolError(ToolCode.FILE_LIMIT)
                entries[path] = {'kind': kind, 'size': len(raw), 'hash': digest(raw)}
                contents[path] = raw
        finally:
            os.close(source_fd)
        manifest = dict(version='snapshot-v1', policy='reviewed-redacted-v1', files=entries)
        snapshot_id = content_hash({'project': project_id, 'manifest': manifest})
        store.mkdir(parents=True, exist_ok=True)
        check_fd = open_root(store)
        os.close(check_fd)
        destination = store / snapshot_id
        if not destination.exists():
            temporary = Path(mkdtemp(prefix='.import-', dir=store))
            try:
                for path, raw in contents.items():
                    output = temporary / path
                    output.parent.mkdir(parents=True, exist_ok=True)
                    with output.open('xb') as sink:
                        sink.write(raw)
                        sink.flush()
                        os.fchmod(sink.fileno(), 0o400)
                        os.fsync(sink.fileno())
                # Rename publishes only the complete package; never touch source.
                os.rename(temporary, destination)
                for directory, _, _ in os.walk(destination, topdown=False):
                    Path(directory).chmod(0o500)
            finally:
                if temporary.exists():
                    shutil.rmtree(temporary)
        frozen_fd = open_root(destination)
        try:
            for path, entry in entries.items():
                read_raw(frozen_fd, path, expected=entry)
        finally:
            os.close(frozen_fd)
        # Child entries and permissions must reach disk before the DB can
        # register the snapshot. Reconfirm on retry after a failed barrier;
        # an existing destination is not a durability receipt.
        for directory, _, _ in os.walk(destination, topdown=False):
            directory_fd = open_root(directory)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        for directory in (store, *store.parents):
            directory_fd = open_root(directory)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        def operation(conn):
            row = conn.execute('SELECT * FROM snapshots WHERE snapshot_id=?', (snapshot_id,)).fetchone()
            if row and (row['manifest_json'] != canonical_json(manifest) or row['root_ref'] != str(destination)):
                raise Conflict('snapshot binding changed')
            if not row:
                conn.execute('INSERT INTO snapshots VALUES(?,?,?,?,?)',
                    (snapshot_id, project_id, str(destination), content_hash(manifest), canonical_json(manifest)))
            return {'snapshot_id': snapshot_id}
        return self.db.command(command_id, 'import_snapshot', {'id': snapshot_id, 'root_ref': str(destination)}, operation)

    def get(self, snapshot_id, project_id):
        with self.db.read() as conn:
            row = conn.execute('SELECT * FROM snapshots WHERE snapshot_id=? AND project_id=?', (snapshot_id, project_id)).fetchone()
            if not row:
                raise NotFound('authorized snapshot unavailable')
            manifest = json.loads(row['manifest_json'])
            if content_hash(manifest) != row['manifest_hash']:
                raise ToolError(ToolCode.SOURCE_CHANGED)
            return dict(row) | {'manifest': manifest}
