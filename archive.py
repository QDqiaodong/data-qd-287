"""Incremental backup archive with managed disk-budget reclamation.

Legacy layout: a single SQLite database file (original behaviour, unchanged).

Managed layout: a dedicated directory (the *managed root*) that owns every
regular file counted against the capture budget::

    config                       stored capture limit
    GEN                          current generation number (atomic pointer)
    gen-<n>/catalog.db[-wal|-shm]  one immutable-at-publication catalog per gen
    keep-<n>/                    files retained for in-flight readers
    tmp-*                        independent compaction build directories
    lock                         flock serialising writers/publication
    restore-0/, restore-1/       in-flight restore slots (at most two)

A maintenance run builds a new generation with pruned rows and publishes it by
atomically replacing GEN.  Restores pin the generation they started on, so old
readers keep reading the old directory while new restores see the new one.
"""
import fcntl
import hashlib
import os
import shutil
import sqlite3
import stat
import time
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

BLOCK = 4096
MAX_IMAGE = 16 * 1024 * 1024
MIN_LIMIT = 1
MAX_LIMIT = 1 << 40
MAX_RETAIN = 128
MAX_IN_FLIGHT_RESTORES = 2
LOCK_TIMEOUT = 2.0

CATALOG = 'catalog.db'
SIDECARS = ('', '-wal', '-shm')
GEN = 'GEN'
CONFIG = 'config'
GEN_PREFIX = 'gen-'
KEEP_PREFIX = 'keep-'
TMP_PREFIX = 'tmp-'
SLOT_PREFIX = 'restore-'


class CorruptBackup(Exception):
    pass


class CaptureFull(Exception):
    """Raised when a capture cannot fit inside the managed capture limit."""

    def __init__(self, used_bytes, reserve_bytes, limit):
        super().__init__('capture budget exceeded: used=%d reserve=%d limit=%d'
                         % (used_bytes, reserve_bytes, limit))
        self.used_bytes = used_bytes
        self.reserve_bytes = reserve_bytes
        self.limit = limit


class ArchiveBusy(Exception):
    """Raised on a short contention window; the call may be retried as-is."""


def reserve_for(image_bytes):
    """Reservation charged for a capture of ``image_bytes`` bytes."""
    return 16384 + BLOCK * ((image_bytes + BLOCK - 1) // BLOCK)


def _connect_legacy(path):
    db = sqlite3.connect(path, timeout=LOCK_TIMEOUT)
    db.execute('PRAGMA foreign_keys=ON')
    return db


def _connect_managed(path):
    db = sqlite3.connect(path, timeout=LOCK_TIMEOUT)
    db.execute('PRAGMA foreign_keys=ON')
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA busy_timeout=%d' % int(LOCK_TIMEOUT * 1000))
    return db


def _ensure_schema(db):
    db.execute('CREATE TABLE IF NOT EXISTS point (name TEXT PRIMARY KEY NOT NULL, '
               'parent TEXT REFERENCES point(name), digest TEXT NOT NULL, size INTEGER NOT NULL)')
    db.execute('CREATE TABLE IF NOT EXISTS blocks (name TEXT REFERENCES point(name) ON DELETE CASCADE, '
               'idx INTEGER NOT NULL, contents BLOB NOT NULL, PRIMARY KEY(name,idx))')


def _pid_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _open_fd_inodes():
    """Map (dev, ino) -> fstat result for every regular file open on the host."""
    held = {}
    proc = '/proc'
    if not os.path.isdir(proc):
        return held
    for entry in os.listdir(proc):
        if not entry.isdigit():
            continue
        fddir = os.path.join(proc, entry, 'fd')
        try:
            names = os.listdir(fddir)
        except OSError:
            continue
        for name in names:
            fdpath = os.path.join(fddir, name)
            try:
                st = os.stat(fdpath)
            except OSError:
                continue
            if stat.S_ISREG(st.st_mode):
                held.setdefault((st.st_dev, st.st_ino), st)
    return held


def _open_deleted_inodes(root):
    """Regular files unlinked but still open, originally located under root."""
    found = {}
    proc = '/proc'
    root = str(root)
    if not os.path.isdir(proc):
        return found
    for entry in os.listdir(proc):
        if not entry.isdigit():
            continue
        fddir = os.path.join(proc, entry, 'fd')
        try:
            names = os.listdir(fddir)
        except OSError:
            continue
        for name in names:
            fdpath = os.path.join(fddir, name)
            try:
                target = os.readlink(fdpath)
                st = os.stat(fdpath)
            except OSError:
                continue
            if not stat.S_ISREG(st.st_mode):
                continue
            original = target[:-10] if target.endswith(' (deleted)') else target
            # Restore-slot scratch space is excluded from the budget.
            if ('/%s' % SLOT_PREFIX) in original:
                continue
            if target.endswith(' (deleted)') and original.startswith(root):
                found.setdefault((st.st_dev, st.st_ino), st)
    return found


class _ManagedState:
    def __init__(self, root, generation, limit):
        self.root = Path(root)
        self.generation = generation
        self.limit = limit

    @property
    def catalog(self):
        return self.root / ('%s%d' % (GEN_PREFIX, self.generation)) / CATALOG


class Archive:
    def __init__(self, path, capture_limit=None):
        self.path = Path(path)
        if capture_limit is not None:
            self._validate_limit(capture_limit)
        if self.path.is_dir() and (self.path / GEN).is_file():
            state = self._read_state()
            if capture_limit is not None and capture_limit != state.limit:
                raise ValueError('capture_limit %d differs from stored limit %d'
                                 % (capture_limit, state.limit))
            self._try_sweep(state.root)
        elif capture_limit is not None:
            self._enable(capture_limit)
        # A missing path or an existing legacy file stays legacy until enabled.

    # ------------------------------------------------------------------ state
    @staticmethod
    def _validate_limit(limit):
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise ValueError('capture_limit must be an integer number of bytes')
        if not MIN_LIMIT <= limit <= MAX_LIMIT:
            raise ValueError('capture_limit must be between %d and %d bytes'
                             % (MIN_LIMIT, MAX_LIMIT))

    def _read_state(self):
        root = self.path
        generation = int((root / GEN).read_text().strip())
        limit = None
        for line in (root / CONFIG).read_text().splitlines():
            key, _, value = line.partition('=')
            if key == 'limit':
                limit = int(value)
        if limit is None:
            raise CorruptBackup('managed archive is missing its capture limit')
        return _ManagedState(root, generation, limit)

    def _current_state(self):
        """Re-read layout state so pre-enablement instances honour new limits."""
        if self.path.is_dir() and (self.path / GEN).is_file():
            return self._read_state()
        return None

    def _enable(self, limit):
        path = self.path
        staging = path.with_name('%s.enroll-%d-%d' % (path.name, os.getpid(), time.time_ns()))
        staging.mkdir()
        try:
            gen_dir = staging / ('%s0' % GEN_PREFIX)
            gen_dir.mkdir()
            if path.exists() and path.is_file():
                # Adopt the pre-existing legacy database (and any sidecars) as
                # generation 0, preserving every existing point.
                shutil.move(str(path), str(gen_dir / CATALOG))
                for suffix in SIDECARS[1:]:
                    side = path.with_name(path.name + suffix)
                    if side.exists():
                        shutil.move(str(side), str(gen_dir / (CATALOG + suffix)))
            with closing(_connect_managed(gen_dir / CATALOG)) as db:
                _ensure_schema(db)
                db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            (staging / CONFIG).write_text('limit=%d\n' % limit)
            self._write_pointer(staging, 0)
            os.rename(staging, path)
            self._fsync(path.parent)
        except BaseException:
            shutil.rmtree(staging, ignore_errors=True)
            raise

    @staticmethod
    def _write_pointer(root, generation):
        tmp = root / ('%s.tmp-%d' % (GEN, os.getpid()))
        tmp.write_text('%d\n' % generation)
        os.replace(tmp, root / GEN)
        fd = os.open(str(root), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    @staticmethod
    def _fsync(directory):
        try:
            fd = os.open(str(directory), os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    # ---------------------------------------------------------------- locking
    @contextmanager
    def _locked(self, root):
        lock = open(root / 'lock', 'a+b')
        try:
            deadline = time.monotonic() + LOCK_TIMEOUT
            while True:
                try:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise ArchiveBusy('archive lock is held by another process')
                    time.sleep(0.02)
            yield
        finally:
            lock.close()

    @contextmanager
    def _restore_slot(self, root):
        acquired = None
        for _ in range(3):
            for index in range(MAX_IN_FLIGHT_RESTORES):
                slot = root / ('%s%d' % (SLOT_PREFIX, index))
                try:
                    os.mkdir(slot)
                except FileExistsError:
                    pid_file = slot / 'pid'
                    try:
                        pid = int(pid_file.read_text())
                    except (OSError, ValueError):
                        pid = -1
                    if pid >= 0 and not _pid_alive(pid):
                        shutil.rmtree(slot, ignore_errors=True)
                        try:
                            os.mkdir(slot)
                        except FileExistsError:
                            continue
                    else:
                        continue
                (slot / 'pid').write_text(str(os.getpid()))
                acquired = slot
                break
            if acquired is not None:
                break
        if acquired is None:
            raise ArchiveBusy('at most %d restores may be in flight at once'
                              % MAX_IN_FLIGHT_RESTORES)
        try:
            yield
        finally:
            shutil.rmtree(acquired, ignore_errors=True)

    # ------------------------------------------------------------- sqlite bits
    def _open(self):
        state = self._current_state()
        if state is None:
            return _connect_legacy(self.path)
        return _connect_managed(state.catalog)

    @staticmethod
    def _chain(db, name):
        seen = set()
        while name is not None:
            if name in seen:
                raise CorruptBackup('cycle in backup ancestry')
            seen.add(name)
            row = db.execute('SELECT parent,digest,size FROM point WHERE name=?', (name,)).fetchone()
            if row is None:
                raise KeyError(name)
            yield (name, *row)
            name = row[0]

    def _materialize(self, db, name):
        chain = tuple(self._chain(db, name))
        if not chain:
            raise KeyError(name)
        data = bytearray()
        for step, _, digest, length in reversed(chain):
            if type(length) is not int or not 0 <= length <= MAX_IMAGE:
                raise CorruptBackup(step)
            del data[length:]
            if len(data) < length:
                data.extend(bytes(length - len(data)))
            for index, chunk in db.execute('SELECT idx,contents FROM blocks WHERE name=?', (step,)):
                position = index * BLOCK
                if not 0 <= position < length or len(chunk) != min(BLOCK, length - position):
                    raise CorruptBackup(step)
                data[position:position + len(chunk)] = chunk
            if hashlib.sha256(data).hexdigest() != digest:
                raise CorruptBackup(step)
        return data

    # --------------------------------------------------------------- capture
    def capture(self, name, source, *, parent=None):
        if not isinstance(name, str) or not name:
            raise ValueError('point requires an ID')
        with open(source, 'rb') as file:
            image = file.read(MAX_IMAGE + 1)
        if len(image) > MAX_IMAGE:
            raise ValueError('image exceeds backup limit')
        state = self._current_state()
        if state is None:
            return self._capture_legacy(name, image, parent)
        reserve = reserve_for(len(image))
        with self._locked(state.root):
            self._sweep(state.root)
            used = self._measure(state.root)
            if used + reserve > state.limit:
                raise CaptureFull(used, reserve, state.limit)
            with closing(_connect_managed(state.catalog)) as db, db:
                db.execute('BEGIN IMMEDIATE')
                previous = self._materialize(db, parent) if parent is not None else b''
                db.execute('INSERT INTO point VALUES (?,?,?,?)',
                           (name, parent, hashlib.sha256(image).hexdigest(), len(image)))
                changed = 0
                for offset in range(0, len(image), BLOCK):
                    data = image[offset:offset + BLOCK]
                    if data == previous[offset:offset + len(data)]:
                        continue
                    db.execute('INSERT INTO blocks VALUES (?,?,?)', (name, offset // BLOCK, data))
                    changed += 1
                return changed

    def _capture_legacy(self, name, image, parent):
        with closing(_connect_legacy(self.path)) as db, db:
            _ensure_schema(db)
            db.execute('BEGIN IMMEDIATE')
            previous = self._materialize(db, parent) if parent is not None else b''
            db.execute('INSERT INTO point VALUES (?,?,?,?)',
                       (name, parent, hashlib.sha256(image).hexdigest(), len(image)))
            changed = 0
            for offset in range(0, len(image), BLOCK):
                data = image[offset:offset + BLOCK]
                if data == previous[offset:offset + len(data)]:
                    continue
                db.execute('INSERT INTO blocks VALUES (?,?,?)', (name, offset // BLOCK, data))
                changed += 1
            return changed

    # --------------------------------------------------------------- restore
    def restore(self, name, target, *, on_snapshot=None):
        target = Path(target)
        state = self._current_state()
        if state is None:
            self._restore_legacy(name, target, on_snapshot)
            return
        with self._restore_slot(state.root):
            # Pin the generation visible before any directory switch.
            catalog = state.root / ('%s%d' % (GEN_PREFIX, state.generation)) / CATALOG
            db = _connect_managed(catalog)
            try:
                db.execute('BEGIN')
                if db.execute('SELECT 1 FROM point WHERE name=?', (name,)).fetchone() is None:
                    raise KeyError(name)
                if target.exists():
                    raise FileExistsError(str(target))
                if on_snapshot is not None:
                    on_snapshot()
                data = self._materialize(db, name)
            finally:
                db.close()
        self._publish(target, data)

    def _restore_legacy(self, name, target, on_snapshot):
        if target.exists():
            raise FileExistsError(str(target))
        with closing(_connect_legacy(self.path)) as db, db:
            db.execute('BEGIN')
            if db.execute('SELECT 1 FROM point WHERE name=?', (name,)).fetchone() is None:
                raise KeyError(name)
            if on_snapshot is not None:
                on_snapshot()
            data = self._materialize(db, name)
        self._publish(target, data)

    @staticmethod
    def _publish(target, data):
        with TemporaryDirectory(dir=target.parent) as work:
            staged = Path(work) / 'restored.bin'
            staged.write_bytes(data)
            os.link(staged, target)

    # ----------------------------------------------------------------- prune
    def prune(self, retain):
        """Remove everything outside the retained points and their ancestor closure."""
        retain = tuple(retain)
        if not retain or any(not isinstance(name, str) or not name for name in retain):
            raise ValueError('state at least one retained point ID')
        state = self._current_state()
        if state is None:
            connector = lambda: _connect_legacy(self.path)
        else:
            connector = lambda: _connect_managed(state.catalog)
        with closing(connector()) as db, db:
            _ensure_schema(db)
            db.execute('BEGIN IMMEDIATE')
            protected = {step for name in retain for step, *_ in self._chain(db, name)}
            pending = {name: parent for name, parent in db.execute('SELECT name,parent FROM point')
                       if name not in protected}
            removed = []
            while pending:
                ancestors = set(pending.values())
                leaves = sorted(pending.keys() - ancestors)
                if not leaves:
                    raise CorruptBackup('cycle in unretained points')
                for name in leaves:
                    db.execute('DELETE FROM point WHERE name=?', (name,))
                    del pending[name]
                    removed.append(name)
            return tuple(removed)

    # --------------------------------------------------------------- reclaim
    @staticmethod
    def _validate_retain(retain):
        if not isinstance(retain, (list, tuple)):
            raise ValueError('retain must be a list or tuple of point names')
        if not 1 <= len(retain) <= MAX_RETAIN:
            raise ValueError('retain must contain between 1 and %d point names' % MAX_RETAIN)
        if any(not isinstance(name, str) or not name for name in retain):
            raise ValueError('retained point names must be non-empty strings')
        if len(set(retain)) != len(retain):
            raise ValueError('retain contains duplicate point names')

    def reclaim(self, retain, *, phase_hook=None):
        state = self._current_state()
        if state is None:
            raise ValueError('reclaim requires a managed archive')
        self._validate_retain(retain)
        retain = tuple(retain)

        # Phase A: pin the preparation view. Nothing is published here, so a
        # process killed before publication leaves the old directory intact.
        with self._locked(state.root):
            generation = state.generation
            catalog = state.catalog
            with closing(_connect_managed(catalog)) as db:
                db.execute('BEGIN')
                visible = {row[0] for row in db.execute('SELECT name FROM point')}
                for name in retain:
                    if name not in visible:
                        raise KeyError(name)
                protected = {step for name in retain for step, *_ in self._chain(db, name)}
                initial_deletions = visible - protected
        # The lock is released for the hook: captures and restores started by
        # other processes must keep working while maintenance is paused here.
        if phase_hook is not None:
            phase_hook('prepared')

        # Phase B: reconcile with captures committed while the hook was paused,
        # build the new generation and atomically publish it.
        with self._locked(state.root):
            current = self._read_state()
            if current.generation != generation:
                # Another maintenance published while this one was paused.
                raise ArchiveBusy('archive generation changed while reclaim was paused')
            catalog = current.catalog
            with closing(_connect_managed(catalog)) as db:
                db.execute('BEGIN')
                live_names = {row[0] for row in db.execute('SELECT name FROM point')}
                late = live_names - visible
                protected_final = set(protected)
                for name in late:
                    protected_final.update(step for step, *_ in self._chain(db, name))
                deletions = sorted(live_names - protected_final)
                parents = dict(db.execute('SELECT name,parent FROM point'))

            build = state.root / ('%s%d-%d' % (TMP_PREFIX, os.getpid(), time.time_ns()))
            build.mkdir()
            try:
                copied = build / 'catalog.db'
                # Snapshot the live catalog into the independent build dir.
                with closing(_connect_managed(catalog)) as source:
                    source.execute('VACUUM INTO ?', (str(copied),))
                new_generation = current.generation + 1
                new_dir = state.root / ('%s%d' % (GEN_PREFIX, new_generation))
                if new_dir.exists():
                    raise ArchiveBusy('target generation already exists')
                with closing(_connect_managed(copied)) as db:
                    db.execute('BEGIN IMMEDIATE')
                    self._delete_points(db, deletions, parents)
                    db.commit()
                    # Rebuild the file so the freed pages return to the OS.
                    db.execute('VACUUM')
                    db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
                for suffix in SIDECARS[1:]:
                    side = build / (CATALOG + suffix)
                    if side.exists():
                        side.unlink()
                os.rename(build, new_dir)
                self._fsync(state.root)
                self._write_pointer(state.root, new_generation)
            except BaseException:
                shutil.rmtree(build, ignore_errors=True)
                raise
        if phase_hook is not None:
            phase_hook('published')
        try:
            with self._locked(state.root):
                self._sweep(state.root)
        except ArchiveBusy:
            pass
        return tuple(deletions)

    def _delete_points(self, db, deletions, parents):
        pending = {name: parents.get(name) for name in deletions}
        while pending:
            ancestors = set(pending.values())
            leaves = sorted(pending.keys() - ancestors)
            if not leaves:
                raise CorruptBackup('cycle in unretained points')
            for name in leaves:
                db.execute('DELETE FROM point WHERE name=?', (name,))
                del pending[name]

    # ------------------------------------------------------------- accounting
    def storage_bytes(self):
        """Bytes currently occupied by the (managed) archive on disk."""
        state = self._current_state()
        if state is None:
            total = 0
            if self.path.exists():
                total += self.path.stat().st_size
                for suffix in SIDECARS[1:]:
                    side = self.path.with_name(self.path.name + suffix)
                    if side.exists():
                        total += side.stat().st_size
            return total
        lock = open(state.root / 'lock', 'a+b')
        try:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except (BlockingIOError, OSError):
                pass
            else:
                self._sweep(state.root)
        finally:
            lock.close()
        return self._measure(state.root)

    @staticmethod
    def _measure(root):
        seen = set()
        total = 0
        for current, dirs, files in os.walk(root):
            # In-flight restore bookkeeping and its scratch space are never
            # billed against the capture budget.
            dirs[:] = [d for d in dirs if not d.startswith(SLOT_PREFIX)]
            for name in files:
                path = os.path.join(current, name)
                try:
                    st = os.stat(path)
                except FileNotFoundError:
                    continue
                if not stat.S_ISREG(st.st_mode):
                    continue
                key = (st.st_dev, st.st_ino)
                if key in seen:
                    continue
                seen.add(key)
                total += st.st_size
        # Entities whose directory entries were removed but which a reader still
        # holds open remain billable until the reader exits.
        for key, st in _open_deleted_inodes(root).items():
            if key not in seen:
                seen.add(key)
                total += st.st_size
        return total

    # ----------------------------------------------------------------- sweep
    def _try_sweep(self, root):
        lock = open(root / 'lock', 'a+b')
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except (BlockingIOError, OSError):
            lock.close()
            return
        try:
            self._sweep(root)
        finally:
            lock.close()

    def _sweep(self, root):
        held = _open_fd_inodes()
        try:
            current = int((root / GEN).read_text().strip())
        except (OSError, ValueError):
            current = None
        for entry in list(root.iterdir()):
            try:
                if entry.name.startswith(TMP_PREFIX) and entry.is_dir():
                    shutil.rmtree(entry, ignore_errors=True)
                elif entry.name.startswith(KEEP_PREFIX) and entry.is_dir():
                    self._sweep_keep(entry, held)
                elif (entry.name.startswith(GEN_PREFIX) and entry.is_dir()
                      and current is not None
                      and entry.name != '%s%d' % (GEN_PREFIX, current)):
                    self._sweep_generation(entry, held)
            except FileNotFoundError:
                continue

    @staticmethod
    def _inode_held(path, held):
        try:
            st = path.stat()
        except FileNotFoundError:
            return False, None
        return (st.st_dev, st.st_ino) in held, st

    def _sweep_generation(self, gen_dir, held):
        keep_dir = gen_dir.parent / (KEEP_PREFIX + gen_dir.name[len(GEN_PREFIX):])
        retained = []
        for path in sorted(gen_dir.iterdir()):
            is_held, _st = self._inode_held(path, held)
            if is_held:
                keep_dir.mkdir(exist_ok=True)
                os.rename(path, keep_dir / path.name)
                retained.append(path.name)
            else:
                path.unlink()
        if retained:
            (keep_dir / 'MANIFEST').write_text('\n'.join(retained) + '\n')
        try:
            gen_dir.rmdir()
        except OSError:
            pass

    def _sweep_keep(self, keep_dir, held):
        manifest = keep_dir / 'MANIFEST'
        for path in list(keep_dir.iterdir()):
            if path == manifest:
                continue
            is_held, _ = self._inode_held(path, held)
            if not is_held:
                path.unlink()
        try:
            manifest.unlink()
        except FileNotFoundError:
            pass
        try:
            keep_dir.rmdir()
        except OSError:
            pass
