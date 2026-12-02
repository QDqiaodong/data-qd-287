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
import json
import os
import re
import shutil
import sqlite3
import stat
import struct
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

# Rescue bundle limits and wire format.
MAX_RESCUE_LIMIT = 32 * 1024 * 1024
MAX_NAME_BYTES = 128
RESCUE_MAGIC = b'RSCB'
RESCUE_VERSION = 1
_RESCUE_HEADER_FIXED = 4 + 1 + 8
_HEX64 = re.compile(r'[0-9a-f]{64}')

# Verified adoption limits.
MAX_ADOPT_BYTES = 128 * 1024 * 1024
MAX_ADOPT_NAMES = 8

# Live (online) image limits.
LIVE_MAX_BLOCKS = 4096
LIVE_MIN_BLOCKS = 1
MAX_LIVE_BATCH = 16
MAX_LIVE_LIMIT = 64

# Online block-device rollback limits and state layout (all state lives in the
# dedicated directory handed to RollbackVolume).
ROLLBACK_FORMAT = 1
MAX_ROLLBACK_LIMIT = 64
ROLLBACK_DEVICE_ID_MAX_BYTES = MAX_NAME_BYTES
ROLLBACK_META = 'VOLUME.json'
ROLLBACK_DB = 'volume.db'
ROLLBACK_LOCK = 'rollback.lock'
ROLLBACK_UNDO_PREFIX = 'undo-'
ROLLBACK_PHASE_PLAN = 'plan'
ROLLBACK_PHASE_WRITING = 'writing'
ROLLBACK_PHASE_PUBLISHED = 'published'

# Disaster-recovery volume limits and state layout (all state lives in the
# dedicated directory handed to RecoveryVolume; every payload byte lives in
# the caller-supplied device slots).
RECOVERY_FORMAT = 1
RECOVERY_MAX_BLOCKS = 4096
RECOVERY_DEVICE_ID_MAX_BYTES = MAX_NAME_BYTES
RECOVERY_META = 'RECOVERY.json'
RECOVERY_DB = 'recovery.db'
RECOVERY_LOCK = 'hydrate.lock'
# State-directory growth budget measured from the post-`create` total:
# 128 KiB + 64 bytes per manifest block.
RECOVERY_GROWTH_BASE = 128 * 1024
RECOVERY_GROWTH_PER_BLOCK = 64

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


class RescueTooLarge(Exception):
    """Raised when a rescue bundle cannot fit inside the requested byte limit."""


class RescueUnavailable(Exception):
    """Raised at the offline site when the rescue cannot be published."""

    def __init__(self, reason):
        super().__init__('rescue unavailable: %s' % reason)
        self.reason = reason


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


class SnapshotFull(Exception):
    """Raised when a live write would exceed the capture's extra-block budget.

    ``required_blocks`` is the whole extra-version total the batch would occupy
    if it took effect, and ``limit_blocks`` is the capture's limit.  The batch
    did not take effect and no budget was consumed.
    """

    def __init__(self, required_blocks, limit_blocks):
        super().__init__('snapshot budget exceeded: need %d block versions, '
                         'limit is %d' % (required_blocks, limit_blocks))
        self.required_blocks = required_blocks
        self.limit_blocks = limit_blocks


class AdoptionRejected(Exception):
    """Raised when a verified adoption batch cannot be accepted.

    ``reason`` is one of ``name_exists`` (destination already stores the
    requested point name), ``missing_point`` (the source has no such point),
    ``unverified_point`` (no complete, digest-matching image can be rebuilt
    from the damaged source) or ``payload_limit`` (no capture-rule layout fits
    the byte budget; ``name`` is then ``None``).
    """

    def __init__(self, reason, name=None):
        super().__init__('adoption rejected: %s%s'
                         % (reason, '' if name is None else ' (%s)' % name))
        self.reason = reason
        self.name = name


class RollbackTooLarge(Exception):
    """Raised when the fixed delta set needs more blocks than the quota.

    ``required_blocks`` is the size of the fixed difference set ``D`` and
    ``limit_blocks`` is the requested ``delta_limit_blocks``.  The volume and
    the device are untouched and no rollback state is published.
    """

    def __init__(self, required_blocks, limit_blocks):
        super().__init__('rollback delta exceeds quota: required=%d limit=%d'
                         % (required_blocks, limit_blocks))
        self.required_blocks = required_blocks
        self.limit_blocks = limit_blocks


class RollbackProtected(Exception):
    """A normal write hit a block of the fixed delta set before publication.

    The requested block's value is unchanged.  Retrying the same write after the
    rollback generation is published is an ordinary overwrite.
    """

    def __init__(self, index):
        super().__init__('block %d is protected while the rollback is unpublished'
                         % index)
        self.index = index


class RecoveryUnavailable(Exception):
    """A cold block could not be obtained from the recovery origin.

    ``reason`` is ``origin_required`` (the block is still served by the origin
    but no read interface was supplied) or ``origin_unusable`` (the interface
    raised ``OSError``, returned a short/over-long block, or returned bytes
    whose SHA-256 does not match the trusted manifest).  ``index`` is the
    requested block number.
    """

    def __init__(self, reason, index):
        super().__init__('recovery origin cannot serve block %d: %s'
                         % (index, reason))
        self.reason = reason
        self.index = index


class RecoveryIncomplete(Exception):
    """``detach`` was requested while blocks still depend on the origin.

    ``missing`` is the ascending tuple of block numbers that were neither
    verifiably hydrated nor durably overwritten by the guest at the time of
    the call.  The volume is unchanged; retry after hydrating or overwriting
    those blocks.
    """

    def __init__(self, missing):
        super().__init__('recovery incomplete: %d block(s) still depend on '
                         'the origin' % len(missing))
        self.missing = missing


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


def _live_connect(dbpath):
    db = sqlite3.connect(dbpath, timeout=LOCK_TIMEOUT, isolation_level=None)
    db.execute('PRAGMA busy_timeout=%d' % int(LOCK_TIMEOUT * 1000))
    db.execute('PRAGMA synchronous=NORMAL')
    db.execute('PRAGMA foreign_keys=OFF')
    return db


def _proc_start_time(pid):
    """Kernel start time of ``pid`` (clock ticks since boot), or None."""
    try:
        with open('/proc/%d/stat' % pid, 'rb') as handle:
            data = handle.read().decode('ascii', 'replace')
        fields = data[data.rindex(')') + 2:].split()
        return int(fields[19])
    except (OSError, ValueError, IndexError):
        return None


def _live_owner_alive(pid, start):
    """True while the capture owner still runs (guards against PID reuse)."""
    if not _pid_alive(pid):
        return False
    if start is None:
        return True
    current = _proc_start_time(pid)
    if current is None:
        return True
    return current == start


def _fsync_path(path):
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class LiveImage:
    """A fixed-length image that an online process overwrites block by block.

    ``LiveImage.create(path, source)`` copies a stable regular file into a
    dedicated directory at ``path``; afterwards the image consists of a fixed
    number (1..4096) of complete 4096-byte blocks.  Writers may overwrite any
    block at any time, while a single concurrent ``Archive.capture_live`` reads
    one coherent point-in-time view and publishes it as a normal restore point.

    The directory holds exactly two regular files: ``live.db`` (a small SQLite
    database with the current blocks, one preserved pre-capture version per
    charged block, and the active-capture bookkeeping) and ``MANIFEST``.  No
    WAL is used, so the observable file length stays bounded.
    """

    def __init__(self, path):
        self.path = Path(path)
        if not self.path.is_dir():
            raise FileNotFoundError(str(self.path))
        manifest_path = self.path / 'MANIFEST'
        try:
            manifest = json.loads(manifest_path.read_text())
        except FileNotFoundError:
            raise FileNotFoundError(str(self.path)) from None
        except (OSError, ValueError) as exc:
            raise CorruptBackup('live image manifest is unreadable') from exc
        if not isinstance(manifest, dict) or manifest.get('format') != 1:
            raise CorruptBackup('live image manifest has an unknown format')
        blocks = manifest.get('blocks')
        if type(blocks) is not int or not LIVE_MIN_BLOCKS <= blocks <= LIVE_MAX_BLOCKS:
            raise CorruptBackup('live image manifest has an invalid block count')
        dbpath = self.path / 'live.db'
        if not dbpath.is_file():
            raise FileNotFoundError(str(self.path))
        self._dbpath = str(dbpath)
        self._blocks = blocks

    # ------------------------------------------------------------------ create
    @classmethod
    def create(cls, path, source):
        path = Path(path)
        source = Path(source)
        if os.path.lexists(str(path)):
            raise FileExistsError(str(path))
        if source.is_dir():
            raise ValueError('source must be a regular file')
        with open(source, 'rb') as handle:
            image = handle.read(MAX_IMAGE + 1)
        if len(image) > MAX_IMAGE:
            raise ValueError('source image exceeds the %d-byte live limit' % MAX_IMAGE)
        if len(image) % BLOCK:
            raise ValueError('live image needs whole %d-byte blocks' % BLOCK)
        blocks = len(image) // BLOCK
        if not LIVE_MIN_BLOCKS <= blocks <= LIVE_MAX_BLOCKS:
            raise ValueError('live image needs between %d and %d blocks'
                             % (LIVE_MIN_BLOCKS, LIVE_MAX_BLOCKS))

        staging = path.with_name('%s.live-%d-%d' % (path.name, os.getpid(), time.time_ns()))
        try:
            os.mkdir(staging)
            dbpath = staging / 'live.db'
            db = _live_connect(str(dbpath))
            try:
                db.execute('PRAGMA journal_mode=DELETE')
                db.execute('CREATE TABLE blocks (idx INTEGER PRIMARY KEY, '
                           'data BLOB NOT NULL)')
                db.execute('CREATE TABLE versions (idx INTEGER PRIMARY KEY, '
                           'data BLOB NOT NULL)')
                db.execute('CREATE TABLE capture (id INTEGER PRIMARY KEY, '
                           'owner INTEGER NOT NULL, ostart INTEGER NOT NULL, '
                           'token TEXT NOT NULL, total INTEGER NOT NULL, '
                           'copied INTEGER NOT NULL, lim INTEGER NOT NULL)')
                db.execute('BEGIN IMMEDIATE')
                for index in range(blocks):
                    chunk = image[index * BLOCK:(index + 1) * BLOCK]
                    db.execute('INSERT INTO blocks VALUES (?,?)', (index, chunk))
                db.execute('COMMIT')
            finally:
                db.close()
            (staging / 'MANIFEST').write_text(
                json.dumps({'format': 1, 'blocks': blocks, 'block_size': BLOCK},
                           sort_keys=True) + '\n')
            _fsync_path(staging / 'live.db')
            _fsync_path(staging / 'MANIFEST')
            _fsync_path(staging)
            os.rename(staging, path)
            _fsync_path(path.parent)
        except BaseException:
            shutil.rmtree(staging, ignore_errors=True)
            raise
        return cls(path)

    # -------------------------------------------------------------- validation
    def _validate_indices(self, indices, what):
        if not isinstance(indices, (list, tuple)):
            raise ValueError('%s must be a list or tuple' % what)
        if not 1 <= len(indices) <= MAX_LIVE_BATCH:
            raise ValueError('%s must contain between 1 and %d indices'
                             % (what, MAX_LIVE_BATCH))
        seen = set()
        for index in indices:
            if isinstance(index, bool) or not isinstance(index, int):
                raise ValueError('block indices must be integers')
            if not 0 <= index < self._blocks:
                raise ValueError('block index %d is out of range' % index)
            if index in seen:
                raise ValueError('block indices must be distinct')
            seen.add(index)

    # ------------------------------------------------------------------ reading
    def read_blocks(self, indices):
        self._validate_indices(indices, 'indices')
        db = _live_connect(self._dbpath)
        try:
            db.execute('BEGIN')
            values = tuple(bytes(db.execute(
                'SELECT data FROM blocks WHERE idx=?', (index,)).fetchone()[0])
                for index in indices)
            db.execute('COMMIT')
            return values
        finally:
            db.close()

    # --------------------------------------------------- internal transactions
    @staticmethod
    def _rollback(db):
        try:
            db.execute('ROLLBACK')
        except sqlite3.Error:
            pass

    def _sweep_stale(self, db):
        """Drop an active-capture record whose owning process has died."""
        row = db.execute('SELECT owner,ostart FROM capture WHERE id=1').fetchone()
        if row is None:
            return False
        if _live_owner_alive(row[0], row[1]):
            return False
        db.execute('DELETE FROM versions')
        db.execute('DELETE FROM capture')
        return True

    # ------------------------------------------------------------------ writing
    def write_blocks(self, updates):
        if not isinstance(updates, (list, tuple)):
            raise ValueError('updates must be a list or tuple of (index, bytes) pairs')
        if not 1 <= len(updates) <= MAX_LIVE_BATCH:
            raise ValueError('updates must contain between 1 and %d pairs'
                             % MAX_LIVE_BATCH)
        parsed = []
        seen = set()
        for pair in updates:
            if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                raise ValueError('each update must be an (index, bytes) pair')
            index, value = pair
            if isinstance(index, bool) or not isinstance(index, int):
                raise ValueError('block indices must be integers')
            if not 0 <= index < self._blocks:
                raise ValueError('block index %d is out of range' % index)
            if index in seen:
                raise ValueError('block indices must be distinct')
            if not isinstance(value, bytes) or len(value) != BLOCK:
                raise ValueError('each update value must be exactly %d bytes' % BLOCK)
            seen.add(index)
            parsed.append((index, value))

        db = _live_connect(self._dbpath)
        try:
            db.execute('BEGIN IMMEDIATE')
            self._sweep_stale(db)
            row = db.execute('SELECT copied,lim FROM capture WHERE id=1').fetchone()
            active = row is not None
            copied, limit = (row[0], row[1]) if active else (0, None)

            versions = {index: bytes(data) for index, data in db.execute(
                'SELECT idx,data FROM versions')}
            wanted = dict(parsed)
            needed = set(wanted) | set(versions)
            current = {index: bytes(db.execute(
                'SELECT data FROM blocks WHERE idx=?', (index,)).fetchone()[0])
                for index in needed}

            # Blocks outside the delivered prefix whose new value would differ
            # from the fixed start-point value must preserve that old value.
            keep = set()
            charged = 0
            for index in needed:
                if not active or index < copied:
                    continue
                point = versions.get(index, current[index])
                result = wanted.get(index, current[index])
                if result != point:
                    keep.add(index)
                    charged += 1
            if active and charged > limit:
                self._rollback(db)
                raise SnapshotFull(charged, limit)

            # Restoring a start-point value frees its charge immediately.
            for index in set(versions) - keep:
                db.execute('DELETE FROM versions WHERE idx=?', (index,))
            for index in keep - set(versions):
                db.execute('INSERT INTO versions VALUES (?,?)',
                           (index, current[index]))
            for index, value in wanted.items():
                db.execute('UPDATE blocks SET data=? WHERE idx=?', (value, index))
            db.execute('COMMIT')
            return len(parsed)
        except BaseException:
            self._rollback(db)
            raise
        finally:
            db.close()

    # -------------------------------------------------------------- snapshots
    def snapshot_usage(self):
        db = _live_connect(self._dbpath)
        try:
            db.execute('BEGIN IMMEDIATE')
            self._sweep_stale(db)
            db.execute('COMMIT')
            db.execute('BEGIN')
            row = db.execute('SELECT copied,total,lim FROM capture '
                             'WHERE id=1').fetchone()
            if row is None:
                db.execute('COMMIT')
                return None
            copied, total, limit = row[0], row[1], row[2]
            charged = db.execute('SELECT COUNT(*) FROM versions WHERE idx>=?',
                                 (copied,)).fetchone()[0]
            db.execute('COMMIT')
            return (copied, total, charged, limit)
        finally:
            db.close()

    # --------------------------------------------------- capture-side protocol
    def _begin_capture(self, limit):
        token = os.urandom(8).hex()
        db = _live_connect(self._dbpath)
        try:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT owner,ostart FROM capture WHERE id=1').fetchone()
            if row is not None and _live_owner_alive(row[0], row[1]):
                self._rollback(db)
                raise ArchiveBusy('a live capture is already active for this image')
            # A dead owner's leftover start-point versions are superseded by
            # the current blocks, which hold every confirmed byte.  Drop them
            # so the fresh start point is exactly the confirmed state.
            db.execute('DELETE FROM versions')
            db.execute('DELETE FROM capture')
            db.execute('INSERT INTO capture VALUES (1,?,?,?,?,?,?)',
                       (os.getpid(), _proc_start_time(os.getpid()), token,
                        self._blocks, 0, limit))
            db.execute('COMMIT')
            return token
        except BaseException:
            self._rollback(db)
            raise
        finally:
            db.close()

    def _deliver(self, token, index):
        """Hand the fixed point value of ``index`` to the capture, in place.

        The preserved version of an undelivered block (or, when none is
        needed, its untouched current value, since a charged block always has
        a preserved version) is returned and the capture cursor advances.  Any
        later overwrite of this block no longer needs a version.
        """
        db = _live_connect(self._dbpath)
        try:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT copied,token FROM capture WHERE id=1').fetchone()
            if row is None or row[1] != token:
                self._rollback(db)
                raise ArchiveBusy('the live capture is no longer active')
            if row[0] != index:
                self._rollback(db)
                raise ArchiveBusy('the live capture cursor moved unexpectedly')
            version = db.execute('SELECT data FROM versions WHERE idx=?',
                                 (index,)).fetchone()
            if version is not None:
                value = bytes(version[0])
                db.execute('DELETE FROM versions WHERE idx=?', (index,))
            else:
                value = bytes(db.execute('SELECT data FROM blocks WHERE idx=?',
                                         (index,)).fetchone()[0])
            db.execute('UPDATE capture SET copied=? WHERE id=1', (index + 1,))
            db.execute('COMMIT')
            return value
        except BaseException:
            self._rollback(db)
            raise
        finally:
            db.close()

    def _end_capture(self, token):
        db = _live_connect(self._dbpath)
        try:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT token FROM capture WHERE id=1').fetchone()
            if row is not None and row[0] == token:
                # Current blocks hold every confirmed byte; preserved start
                # point values are no longer needed once this capture ends.
                db.execute('DELETE FROM versions')
                db.execute('DELETE FROM capture')
            db.execute('COMMIT')
        except sqlite3.Error:
            self._rollback(db)
        finally:
            db.close()

    # --------------------------------------------------------------- accounting
    def storage_bytes(self):
        """Total ``st_size`` of the regular files in this live directory."""
        seen = set()
        total = 0
        for current, _dirs, names in os.walk(self.path):
            for name in names:
                path = os.path.join(current, name)
                try:
                    st = os.stat(path)
                except OSError:
                    continue
                if not stat.S_ISREG(st.st_mode):
                    continue
                key = (st.st_dev, st.st_ino)
                if key in seen:
                    continue
                seen.add(key)
                total += st.st_size
        return total


def _validate_block_device(device):
    """Validate the caller-supplied block device identity and geometry."""
    device_id = getattr(device, 'device_id', None)
    if not isinstance(device_id, str) or not device_id:
        raise ValueError('device_id must be a non-empty UTF-8 string')
    if not 1 <= len(device_id.encode('utf-8')) <= ROLLBACK_DEVICE_ID_MAX_BYTES:
        raise ValueError('device_id must be 1..%d UTF-8 bytes'
                         % ROLLBACK_DEVICE_ID_MAX_BYTES)
    block_count = getattr(device, 'block_count', None)
    if isinstance(block_count, bool) or not isinstance(block_count, int):
        raise ValueError('block_count must be an integer')
    if not LIVE_MIN_BLOCKS <= block_count <= LIVE_MAX_BLOCKS:
        raise ValueError('block_count must be between %d and %d'
                         % (LIVE_MIN_BLOCKS, LIVE_MAX_BLOCKS))
    if not callable(getattr(device, 'read_block', None)) \
            or not callable(getattr(device, 'write_block', None)):
        raise ValueError('device must provide read_block(index) and '
                         'write_block(index, data)')
    return device_id, block_count


_ROLLBACK_SCHEMA = """
CREATE TABLE IF NOT EXISTS kv (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rollback (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    owner_pid INTEGER NOT NULL,
    owner_start TEXT,
    target_epoch INTEGER NOT NULL,
    d_indices TEXT NOT NULL,
    phase TEXT NOT NULL,
    limit_blocks INTEGER NOT NULL,
    point_name TEXT NOT NULL
);
"""


class RollbackVolume:
    """A fixed block device with a durable, generation-aware state directory.

    The device itself is supplied by the caller (any object exposing stable
    ``device_id``, ``block_count`` and whole-block ``read_block`` /
    ``write_block`` methods).  ``path`` is a dedicated directory outside the
    device that holds only small bookkeeping plus one immutable 4 KiB undo
    file per block of the fixed rollback delta.  The public epoch starts at 0
    and advances by one at each rollback publication; ordinary writes never
    change it.

    While a rollback is fixed but not yet published, reads of delta blocks are
    served from the undo files, so every observer sees one coherent old
    generation even while the device is being overwritten block by block.  The
    epoch pointer and the rollback phase commit in one SQLite transaction;
    publication is the single generation switch.  A rollback process killed
    at any point leaves a recoverable boundary: a new ``RollbackVolume`` on
    the same directory finishes the undo (pre-publication) or the cleanup
    (post-publication) automatically.
    """

    def __init__(self, path, device):
        self.path = Path(path)
        if not self.path.is_dir():
            raise FileNotFoundError(str(self.path))
        self.device = device
        device_id, block_count = _validate_block_device(device)
        self.block_count = block_count
        self._blocks = block_count

        meta_path = self.path / ROLLBACK_META
        try:
            meta = json.loads(meta_path.read_text())
        except FileNotFoundError:
            raise FileNotFoundError(str(meta_path)) from None
        except (OSError, ValueError) as exc:
            raise CorruptBackup('rollback volume manifest is unreadable') from exc
        if not isinstance(meta, dict) or meta.get('format') != ROLLBACK_FORMAT:
            raise CorruptBackup('rollback volume manifest has an unknown format')
        if meta.get('device_id') != device_id \
                or meta.get('block_count') != block_count:
            raise ValueError('device identity or block count does not match '
                             'the rollback volume state')
        self._device_id = meta['device_id']
        self._dbpath = str(self.path / ROLLBACK_DB)
        if not os.path.isfile(self._dbpath):
            raise FileNotFoundError(str(self._dbpath))
        # Reconcile a rollback left by a process that exited (or a call that
        # raised after persisting its boundary).  When the rollback lock is
        # held, another rollback is live and this object is an observer.
        self._recover_if_unlocked()

    # ------------------------------------------------------------------ create
    @classmethod
    def create(cls, path, device):
        path = Path(path)
        if os.path.lexists(str(path)):
            raise FileExistsError(str(path))
        device_id, block_count = _validate_block_device(device)
        path.mkdir()
        try:
            manifest = {
                'format': ROLLBACK_FORMAT,
                'device_id': device_id,
                'block_count': block_count,
                'block_size': BLOCK,
            }
            (path / ROLLBACK_META).write_text(
                json.dumps(manifest, sort_keys=True) + '\n')
            db = sqlite3.connect(str(path / ROLLBACK_DB), timeout=LOCK_TIMEOUT)
            try:
                db.execute('PRAGMA busy_timeout=%d'
                           % int(LOCK_TIMEOUT * 1000))
                db.executescript(_ROLLBACK_SCHEMA)
                db.execute("INSERT INTO kv(k, v) VALUES ('epoch', '0')")
                db.commit()
            finally:
                db.close()
            _fsync_path(path / ROLLBACK_META)
            _fsync_path(path / ROLLBACK_DB)
            _fsync_path(path)
        except BaseException:
            shutil.rmtree(path, ignore_errors=True)
            raise
        return cls(path, device)

    # ------------------------------------------------------------------ state
    def _connect(self):
        db = sqlite3.connect(self._dbpath, timeout=LOCK_TIMEOUT,
                             isolation_level=None)
        db.execute('PRAGMA busy_timeout=%d' % int(LOCK_TIMEOUT * 1000))
        return db

    def _lock_fd(self):
        return os.open(str(self.path / ROLLBACK_LOCK),
                       os.O_RDWR | os.O_CREAT, 0o644)

    def _try_acquire_lock(self):
        """Acquire the rollback lock without waiting.

        Returns the open fd on success; ``None`` when another rollback holds
        it.  The caller owns the fd and must unlock/close it.
        """
        fd = self._lock_fd()
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            return None
        except OSError:
            os.close(fd)
            raise
        return fd

    @staticmethod
    def _release_lock(fd):
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def _recover_if_unlocked(self):
        fd = self._try_acquire_lock()
        if fd is None:
            return
        try:
            self._recover_locked()
        finally:
            self._release_lock(fd)

    def _undo_path(self, index):
        return self.path / ('%s%d.bin' % (ROLLBACK_UNDO_PREFIX, index))

    def _sweep_undo_files(self, indices=None):
        """Remove undo files for ``indices`` (or every undo artifact)."""
        if indices is None:
            names = list(self.path.glob(ROLLBACK_UNDO_PREFIX + '*'))
        else:
            names = [self._undo_path(index) for index in indices]
            names.extend(self.path.glob(ROLLBACK_UNDO_PREFIX + '*.tmp'))
        for path in names:
            try:
                if path.is_file() or path.is_symlink():
                    path.unlink()
            except FileNotFoundError:
                pass

    def _recover_locked(self):
        """Finish the boundary recorded in the rollback table.

        The caller must already hold the rollback lock (or be the constructor
        that just acquired it).  A pre-publication plan is undone by writing
        its saved old blocks back to the device; a published plan only needs
        its bookkeeping removed because every delta block was physically
        written before the epoch switch.
        """
        db = self._connect()
        try:
            row = db.execute(
                'SELECT phase, d_indices FROM rollback WHERE id = 1').fetchone()
            if row is None:
                # Orphaned undo files from a plan whose row never committed.
                self._sweep_undo_files(None)
                return
            phase, d_json = row
            try:
                d_indices = tuple(json.loads(d_json))
            except ValueError as exc:
                raise CorruptBackup('rollback plan has an invalid block list') from exc
            if phase != ROLLBACK_PHASE_PUBLISHED:
                for index in d_indices:
                    undo_path = self._undo_path(index)
                    try:
                        old = undo_path.read_bytes()
                    except FileNotFoundError as exc:
                        raise CorruptBackup(
                            'missing undo record for rollback block %d' % index) from exc
                    if len(old) != BLOCK:
                        raise CorruptBackup(
                            'undo record for block %d is not %d bytes'
                            % (index, BLOCK))
                    # Idempotent: a write whose call never returned may or may
                    # not have landed; restoring the fixed old value settles it.
                    self.device.write_block(index, old)
            self._sweep_undo_files(d_indices)
            db.execute('DELETE FROM rollback WHERE id = 1')
        finally:
            db.close()

    # ------------------------------------------------------------- public API
    def epoch(self):
        db = self._connect()
        try:
            row = db.execute("SELECT v FROM kv WHERE k = 'epoch'").fetchone()
            return int(row[0]) if row is not None else 0
        finally:
            db.close()

    def _validate_indices(self, indices):
        if not isinstance(indices, (list, tuple)):
            raise ValueError('indices must be a list or tuple')
        if not 1 <= len(indices) <= MAX_LIVE_BATCH:
            raise ValueError('indices must contain between 1 and %d indices'
                             % MAX_LIVE_BATCH)
        seen = set()
        for index in indices:
            if isinstance(index, bool) or not isinstance(index, int):
                raise ValueError('block indices must be integers')
            if not 0 <= index < self._blocks:
                raise ValueError('block index %d is out of range' % index)
            if index in seen:
                raise ValueError('block indices must be distinct')
            seen.add(index)

    def _pre_publish_delta(self):
        """Return the fixed D set while a rollback is unpublished, else None."""
        db = self._connect()
        try:
            row = db.execute(
                'SELECT phase, d_indices FROM rollback WHERE id = 1').fetchone()
        finally:
            db.close()
        if row is None or row[0] == ROLLBACK_PHASE_PUBLISHED:
            return None
        try:
            return frozenset(json.loads(row[1]))
        except ValueError as exc:
            raise CorruptBackup('rollback plan has an invalid block list') from exc

    def read_blocks(self, indices):
        self._validate_indices(indices)
        wanted = tuple(indices)
        # Under a pre-publication rollback every delta block's fixed old value
        # lives in an immutable undo file; serving those guarantees that one
        # batch never mixes generations, even mid-write.  If the plan is being
        # finalized or recovered while we read, its undo files may vanish: at
        # that point the device already sits at one coherent boundary, so the
        # whole batch is served from the device instead of mixing sources.
        overlay = {}
        delta = self._pre_publish_delta()
        if delta is not None:
            try:
                for index in wanted:
                    if index in delta:
                        old = self._undo_path(index).read_bytes()
                        if len(old) != BLOCK:
                            raise CorruptBackup(
                                'undo record for block %d is not %d bytes'
                                % (index, BLOCK))
                        overlay[index] = old
            except FileNotFoundError:
                overlay = {}
        values = []
        for index in wanted:
            if index in overlay:
                values.append(overlay[index])
            else:
                values.append(bytes(self.device.read_block(index)))
        return tuple(values)

    def write_block(self, index, data):
        if isinstance(index, bool) or not isinstance(index, int):
            raise ValueError('block index must be an integer')
        if not 0 <= index < self._blocks:
            raise ValueError('block index %d is out of range' % index)
        if isinstance(data, str) or not isinstance(
                data, (bytes, bytearray, memoryview)):
            raise ValueError('block data must be bytes')
        payload = bytes(data)
        if len(payload) != BLOCK:
            raise ValueError('block data must be exactly %d bytes' % BLOCK)
        delta = self._pre_publish_delta()
        if delta is not None and index in delta:
            raise RollbackProtected(index)
        self.device.write_block(index, payload)

    # ------------------------------------------------- rollback protocol only
    def begin_rollback(self, name, d_indices, old_values, limit_blocks):
        """Persist the fixed plan and all old D values.

        The undo files are written and fsynced before the plan row commits, so
        a committed plan always has its complete old-generation overlay.
        Returns the target (new) epoch.
        """
        d_indices = tuple(sorted(int(i) for i in d_indices))
        target_epoch = self.epoch() + 1
        for index in d_indices:
            old = old_values[index]
            if not isinstance(old, (bytes, bytearray)) or len(old) != BLOCK:
                raise ValueError('fixed old value for block %d is invalid' % index)
            tmp = self.path / ('%s%d.tmp' % (ROLLBACK_UNDO_PREFIX, index))
            final = self._undo_path(index)
            tmp.write_bytes(bytes(old))
            _fsync_path(tmp)
            os.replace(str(tmp), str(final))
        _fsync_path(self.path)

        db = self._connect()
        try:
            db.execute('BEGIN IMMEDIATE')
            if db.execute('SELECT 1 FROM rollback WHERE id = 1').fetchone():
                db.execute('ROLLBACK')
                raise ArchiveBusy('a rollback plan already exists for this volume')
            db.execute(
                'INSERT INTO rollback (id, owner_pid, owner_start, target_epoch, '
                'd_indices, phase, limit_blocks, point_name) '
                'VALUES (1, ?, ?, ?, ?, ?, ?, ?)',
                (os.getpid(), _proc_start_time(os.getpid()), target_epoch,
                 json.dumps(list(d_indices)), ROLLBACK_PHASE_PLAN,
                 limit_blocks, name))
            db.execute('COMMIT')
        except BaseException:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            db.close()
        return target_epoch

    def publish_rollback(self):
        """Atomically advance the public epoch and mark the plan published."""
        db = self._connect()
        try:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute(
                'SELECT target_epoch FROM rollback WHERE id = 1').fetchone()
            if row is None:
                db.execute('ROLLBACK')
                raise ArchiveBusy('no rollback plan to publish')
            target_epoch = int(row[0])
            db.execute("UPDATE kv SET v = ? WHERE k = 'epoch'",
                       (str(target_epoch),))
            db.execute('UPDATE rollback SET phase = ? WHERE id = 1',
                       (ROLLBACK_PHASE_PUBLISHED,))
            db.execute('COMMIT')
            return target_epoch
        except BaseException:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            db.close()

    def clear_rollback(self):
        """Remove a fully published plan and its undo overlay files."""
        db = self._connect()
        try:
            row = db.execute(
                'SELECT d_indices FROM rollback WHERE id = 1').fetchone()
            if row is not None:
                try:
                    d_indices = tuple(json.loads(row[0]))
                except ValueError:
                    d_indices = ()
                self._sweep_undo_files(d_indices)
                db.execute('DELETE FROM rollback WHERE id = 1')
            else:
                self._sweep_undo_files(None)
        finally:
            db.close()

    # --------------------------------------------------------------- accounting
    def storage_bytes(self):
        """Total ``st_size`` of regular files in the state directory.

        Each hard-linked inode is counted once; sidecars and leftover
        temporary/undo files are included.
        """
        seen = set()
        total = 0
        for current, _dirs, names in os.walk(self.path):
            for name in names:
                path = os.path.join(current, name)
                try:
                    st = os.stat(path)
                except OSError:
                    continue
                if not stat.S_ISREG(st.st_mode):
                    continue
                key = (st.st_dev, st.st_ino)
                if key in seen:
                    continue
                seen.add(key)
                total += st.st_size
        return total


def _validate_recovery_manifest(manifest):
    """Validate the trusted ``(image_sha256, block_sha256s)`` pair."""
    if not isinstance(manifest, (tuple, list)) or len(manifest) != 2:
        raise ValueError('manifest must be a (image_sha256, block_digests) pair')
    image_digest, block_digests = manifest
    if not isinstance(image_digest, str) or not _HEX64.fullmatch(image_digest):
        raise ValueError('manifest image digest must be 64 lowercase hex chars')
    if not isinstance(block_digests, (tuple, list)):
        raise ValueError('manifest block digests must be a tuple or list')
    if not 1 <= len(block_digests) <= RECOVERY_MAX_BLOCKS:
        raise ValueError('manifest must cover between 1 and %d blocks'
                         % RECOVERY_MAX_BLOCKS)
    for digest in block_digests:
        if not isinstance(digest, str) or not _HEX64.fullmatch(digest):
            raise ValueError('manifest block digests must be 64 lowercase hex '
                             'chars')
    return image_digest, tuple(block_digests)


def _validate_recovery_device(device, block_count):
    """Validate the caller-supplied slot device identity and geometry."""
    device_id = getattr(device, 'device_id', None)
    if not isinstance(device_id, str) or not device_id:
        raise ValueError('device_id must be a non-empty UTF-8 string')
    if not 1 <= len(device_id.encode('utf-8')) <= RECOVERY_DEVICE_ID_MAX_BYTES:
        raise ValueError('device_id must be 1..%d UTF-8 bytes'
                         % RECOVERY_DEVICE_ID_MAX_BYTES)
    slot_count = getattr(device, 'slot_count', None)
    if isinstance(slot_count, bool) or not isinstance(slot_count, int):
        raise ValueError('slot_count must be an integer')
    if slot_count != block_count + 1:
        raise ValueError('slot_count must be the manifest block count plus one '
                         '(%d)' % (block_count + 1))
    if not callable(getattr(device, 'read_slot', None)) \
            or not callable(getattr(device, 'write_slot', None)):
        raise ValueError('device must provide read_slot(index) and '
                         'write_slot(index, data)')
    return device_id, slot_count


_RECOVERY_SCHEMA = """
CREATE TABLE IF NOT EXISTS mapping (
    block INTEGER PRIMARY KEY,
    slot INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS staging (
    slot INTEGER PRIMARY KEY,
    block INTEGER NOT NULL,
    owner_pid INTEGER NOT NULL,
    owner_start TEXT
);
"""


class RecoveryVolume:
    """A writable disaster-recovery volume that serves a restore point while
    its blocks are still being copied off a slow origin.

    ``manifest`` is the trusted ``(image_sha256, block_sha256s)`` pair obtained
    from :meth:`Archive.recovery_manifest` over a trusted channel.  The device
    is supplied by the caller and exposes ``device_id``, ``slot_count`` (the
    manifest block count plus one), and whole-slot ``read_slot(index)`` /
    ``write_slot(index, data)`` methods; every slot is exactly 4096 bytes and
    slot writes take effect atomically and durably.  All persistent image
    payload lives in the device slots; the dedicated state directory at
    ``path`` holds only the manifest and small SQLite bookkeeping (which
    logical block currently owns which slot, plus at most one in-flight
    hydration record).

    A logical block is either *cold* (still owned by the origin) or *local*
    (verifiably hydrated or durably overwritten by the guest).  Local blocks
    are served from their device slot with zero origin calls; cold blocks are
    read through the caller's ``read_origin`` and verified against the
    manifest before delivery.  Logical-to-slot placement is decided by the
    volume: a hydration stages its verified block into a free slot and
    publishes the mapping in one SQLite commit, so a guest write confirmed
    while the background device write is paused keeps final authority.  At
    most one hydration runs per volume (a concurrent second one raises
    :class:`ArchiveBusy`); guest writes and reads never wait for it.

    The fault domain is the background hydration process exiting.  A killed
    hydration leaves a durable staging record; a new ``RecoveryVolume`` on the
    same directory reconciles it without touching still-running owners: the
    staged slot is re-read and, only if its content hashes to the manifest
    digest, the block is adopted as local (no origin re-read); otherwise the
    slot returns to the free pool and the block stays cold, so it can never
    unlock :meth:`detach`.  State-directory growth from the post-``create``
    total stays within ``128 KiB + 64 * block_count`` bytes.
    """

    def __init__(self, path, device):
        self.path = Path(path)
        if not self.path.is_dir():
            raise FileNotFoundError(str(self.path))
        meta_path = self.path / RECOVERY_META
        try:
            meta = json.loads(meta_path.read_text())
        except FileNotFoundError:
            raise FileNotFoundError(str(meta_path)) from None
        except (OSError, ValueError) as exc:
            raise CorruptBackup('recovery volume manifest is unreadable') from exc
        if not isinstance(meta, dict) or meta.get('format') != RECOVERY_FORMAT:
            raise CorruptBackup('recovery volume manifest has an unknown format')
        block_digests = meta.get('blocks')
        if not isinstance(block_digests, list) or not block_digests:
            raise CorruptBackup('recovery volume manifest has no block digests')
        block_count = len(block_digests)
        if meta.get('slot_count') != block_count + 1:
            raise CorruptBackup('recovery volume manifest is inconsistent')
        device_id, slot_count = _validate_recovery_device(device, block_count)
        if device_id != meta.get('device_id') or slot_count != meta['slot_count']:
            raise ValueError('device identity or slot count does not match '
                             'the recovery volume state')
        self.device = device
        self.block_count = block_count
        self.slot_count = slot_count
        self._device_id = device_id
        self._image_digest = meta.get('image_sha256')
        self._block_digests = tuple(block_digests)
        self._dbpath = str(self.path / RECOVERY_DB)
        if not os.path.isfile(self._dbpath):
            raise FileNotFoundError(str(self._dbpath))
        # Reconcile hydration records whose owner process is gone.  Records
        # with a live owner belong to a still-running hydration and are left
        # untouched.
        self._recover_staging()

    # ------------------------------------------------------------------ create
    @classmethod
    def create(cls, path, device, manifest):
        path = Path(path)
        if os.path.lexists(str(path)):
            raise FileExistsError(str(path))
        image_digest, block_digests = _validate_recovery_manifest(manifest)
        device_id, slot_count = _validate_recovery_device(
            device, len(block_digests))
        path.mkdir()
        try:
            meta = {
                'format': RECOVERY_FORMAT,
                'device_id': device_id,
                'slot_count': slot_count,
                'block_size': BLOCK,
                'image_sha256': image_digest,
                'blocks': list(block_digests),
            }
            (path / RECOVERY_META).write_text(
                json.dumps(meta, sort_keys=True) + '\n')
            db = sqlite3.connect(str(path / RECOVERY_DB), timeout=LOCK_TIMEOUT)
            try:
                db.execute('PRAGMA busy_timeout=%d'
                           % int(LOCK_TIMEOUT * 1000))
                db.executescript(_RECOVERY_SCHEMA)
                db.commit()
            finally:
                db.close()
            _fsync_path(path / RECOVERY_META)
            _fsync_path(path / RECOVERY_DB)
            _fsync_path(path)
        except BaseException:
            shutil.rmtree(path, ignore_errors=True)
            raise
        return cls(path, device)

    # ------------------------------------------------------------------ state
    def _connect(self):
        db = sqlite3.connect(self._dbpath, timeout=LOCK_TIMEOUT,
                             isolation_level=None)
        db.execute('PRAGMA busy_timeout=%d' % int(LOCK_TIMEOUT * 1000))
        return db

    def _hydrate_lock_fd(self):
        return os.open(str(self.path / RECOVERY_LOCK),
                       os.O_RDWR | os.O_CREAT, 0o644)

    def _try_acquire_hydrate_lock(self):
        """Acquire the single hydration lock without waiting.

        Returns the open fd on success; ``None`` while another hydration holds
        it.  The caller owns the fd and must unlock/close it.
        """
        fd = self._hydrate_lock_fd()
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            return None
        except OSError:
            os.close(fd)
            raise
        return fd

    @staticmethod
    def _release_hydrate_lock(fd):
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def _local_slot(self, index):
        """Physical slot of a local block, or ``None`` while it is cold."""
        db = self._connect()
        try:
            row = db.execute('SELECT slot FROM mapping WHERE block=?',
                             (index,)).fetchone()
            return None if row is None else row[0]
        finally:
            db.close()

    def _allocate_slot(self, db):
        """Smallest slot neither mapped nor staged (inside BEGIN IMMEDIATE)."""
        used = {row[0] for row in db.execute('SELECT slot FROM mapping')}
        used.update(row[0] for row in db.execute('SELECT slot FROM staging'))
        for slot in range(self.slot_count):
            if slot not in used:
                return slot
        # Unreachable by construction: local blocks plus the single staged
        # slot never exceed the manifest block count, and the device has one
        # slot more than that.
        raise CorruptBackup('recovery volume has no free device slot')

    def _drop_staging(self, slot):
        """Best-effort removal of our own staging record after a failure."""
        db = self._connect()
        try:
            db.execute('DELETE FROM staging WHERE slot=?', (slot,))
        finally:
            db.close()

    def _recover_staging(self):
        """Reconcile staging records left behind by dead hydration processes.

        A record whose owner is still alive belongs to a running hydration and
        is left alone.  For a dead owner the staged slot is re-read: only when
        its content hashes to the manifest digest is the block adopted as
        local (the interrupted device write had fully landed); otherwise the
        slot returns to the free pool and the block stays cold, so an
        unverifiable hydration never unlocks detach.  The reconciliation is
        idempotent and serialized with concurrent recoveries in SQLite.
        """
        db = self._connect()
        try:
            rows = list(db.execute(
                'SELECT slot, block, owner_pid, owner_start FROM staging'))
        finally:
            db.close()
        for slot, block, pid, start in rows:
            try:
                start_time = None if start is None else int(start)
            except (TypeError, ValueError):
                start_time = None
            if _live_owner_alive(pid, start_time):
                continue
            verified = False
            if isinstance(block, int) and 0 <= block < self.block_count \
                    and isinstance(slot, int) and 0 <= slot < self.slot_count:
                try:
                    data = bytes(self.device.read_slot(slot))
                    verified = len(data) == BLOCK and \
                        hashlib.sha256(data).hexdigest() \
                        == self._block_digests[block]
                except OSError:
                    verified = False
            db = self._connect()
            try:
                db.execute('BEGIN IMMEDIATE')
                gone = db.execute('SELECT 1 FROM staging WHERE slot=?',
                                  (slot,)).fetchone() is None
                mapped = db.execute('SELECT 1 FROM mapping WHERE block=?',
                                    (block,)).fetchone() is not None
                if not gone:
                    if mapped or verified:
                        if not mapped:
                            db.execute(
                                'INSERT INTO mapping(block, slot) VALUES (?,?)',
                                (block, slot))
                        db.execute('DELETE FROM staging WHERE slot=?', (slot,))
                    else:
                        # Content never landed or cannot be verified: the
                        # block stays cold and the slot becomes free again.
                        db.execute('DELETE FROM staging WHERE slot=?', (slot,))
                db.execute('COMMIT')
            except BaseException:
                try:
                    db.execute('ROLLBACK')
                except sqlite3.Error:
                    pass
                raise
            finally:
                db.close()

    # ------------------------------------------------------------- public API
    def _validate_index(self, index):
        if isinstance(index, bool) or not isinstance(index, int):
            raise ValueError('block index must be an integer')
        if not 0 <= index < self.block_count:
            raise ValueError('block index %d is out of range' % index)

    @staticmethod
    def _validate_origin(read_origin):
        if read_origin is not None and not callable(read_origin):
            raise ValueError('read_origin must be callable')

    def _read_cold(self, index, read_origin):
        """Fetch and verify one cold block from the origin (no state change)."""
        if read_origin is None:
            raise RecoveryUnavailable('origin_required', index)
        try:
            data = read_origin(index)
        except OSError as exc:
            raise RecoveryUnavailable('origin_unusable', index) from exc
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise RecoveryUnavailable('origin_unusable', index)
        data = bytes(data)
        if len(data) != BLOCK \
                or hashlib.sha256(data).hexdigest() != self._block_digests[index]:
            raise RecoveryUnavailable('origin_unusable', index)
        return data

    def read_block(self, index, *, read_origin=None):
        """Read one logical block.

        Local blocks are served from their device slot with zero origin calls
        (guest-written blocks included, even where they differ from the
        manifest).  Cold blocks are fetched through ``read_origin`` and
        delivered only after their length and SHA-256 match the manifest; the
        block stays cold afterwards.
        """
        self._validate_index(index)
        self._validate_origin(read_origin)
        slot = self._local_slot(index)
        if slot is not None:
            data = bytes(self.device.read_slot(slot))
            if len(data) != BLOCK:
                raise CorruptBackup('device slot %d did not return a full '
                                    'block' % slot)
            return data
        return self._read_cold(index, read_origin)

    def write_block(self, index, data):
        """Durably overwrite one logical block with guest-authoritative bytes.

        A confirmed write is persistent, replaces the manifest content for
        this block, releases its origin dependency, and survives reopen; an
        identical retry is an ordinary overwrite.  The origin is never
        called.
        """
        self._validate_index(index)
        if isinstance(data, str) or not isinstance(
                data, (bytes, bytearray, memoryview)):
            raise ValueError('block data must be bytes')
        payload = bytes(data)
        if len(payload) != BLOCK:
            raise ValueError('block data must be exactly %d bytes' % BLOCK)
        slot = self._local_slot(index)
        if slot is not None:
            # Already local: overwrite its slot in place; the mapping is
            # insert-only, so no bookkeeping changes.
            self.device.write_slot(slot, payload)
            return
        db = self._connect()
        try:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT slot FROM mapping WHERE block=?',
                             (index,)).fetchone()
            if row is not None:
                # Became local between the first check and this transaction;
                # our write is the later one and wins in place.
                db.execute('COMMIT')
                self.device.write_slot(row[0], payload)
                return
            slot = self._allocate_slot(db)
            # The device write runs inside the immediate transaction, so two
            # cold-block writes can never claim the same slot; a process that
            # exits mid-write simply never commits and the block stays cold.
            self.device.write_slot(slot, payload)
            db.execute('INSERT INTO mapping(block, slot) VALUES (?,?)',
                       (index, slot))
            db.execute('COMMIT')
        except BaseException:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            db.close()

    def hydrate(self, index, *, read_origin=None):
        """Copy one cold block off the origin into a local device slot.

        Returns ``True`` once the block is verified and durably published as
        local.  Returns ``False`` without calling the origin when the block is
        already local, and also when a guest write confirmed while this
        hydration was in flight superseded it (the guest value keeps final
        authority).  Origin validation and errors match the cold-read path.
        A concurrent second hydration raises :class:`ArchiveBusy`.
        """
        self._validate_index(index)
        self._validate_origin(read_origin)
        lock_fd = self._try_acquire_hydrate_lock()
        if lock_fd is None:
            raise ArchiveBusy('another hydration is active for this volume')
        try:
            # Pick up records a killed hydration of another process left
            # behind before claiming a staging slot for ourselves.
            self._recover_staging()
            if self._local_slot(index) is not None:
                return False
            data = self._read_cold(index, read_origin)
            db = self._connect()
            try:
                db.execute('BEGIN IMMEDIATE')
                if db.execute('SELECT 1 FROM mapping WHERE block=?',
                              (index,)).fetchone() is not None:
                    # Became local while the origin was being read.
                    db.execute('COMMIT')
                    return False
                slot = self._allocate_slot(db)
                # The durable staging record must precede the device write:
                # it is the only evidence a later recovery can verify.
                db.execute('INSERT INTO staging(slot, block, owner_pid, '
                           'owner_start) VALUES (?,?,?,?)',
                           (slot, index, os.getpid(),
                            _proc_start_time(os.getpid())))
                db.execute('COMMIT')
            except BaseException:
                try:
                    db.execute('ROLLBACK')
                except sqlite3.Error:
                    pass
                raise
            finally:
                db.close()
            try:
                self.device.write_slot(slot, data)
            except BaseException:
                self._drop_staging(slot)
                raise
            db = self._connect()
            try:
                db.execute('BEGIN IMMEDIATE')
                if db.execute('SELECT 1 FROM mapping WHERE block=?',
                              (index,)).fetchone() is not None:
                    # A guest write confirmed while our device write was in
                    # flight; the guest value keeps final authority.
                    db.execute('DELETE FROM staging WHERE slot=?', (slot,))
                    db.execute('COMMIT')
                    return False
                db.execute('INSERT INTO mapping(block, slot) VALUES (?,?)',
                           (index, slot))
                db.execute('DELETE FROM staging WHERE slot=?', (slot,))
                db.execute('COMMIT')
                return True
            except BaseException:
                try:
                    db.execute('ROLLBACK')
                except sqlite3.Error:
                    pass
                raise
            finally:
                db.close()
        finally:
            self._release_hydrate_lock(lock_fd)

    def detach(self):
        """Succeed only when no block depends on the origin any more.

        Raises :class:`RecoveryIncomplete` carrying the ascending tuple of
        blocks that are still cold.  After success the origin may be removed
        physically; this and reopened instances keep reading and writing every
        block locally.
        """
        db = self._connect()
        try:
            mapped = {row[0] for row in db.execute('SELECT block FROM mapping')}
        finally:
            db.close()
        missing = tuple(index for index in range(self.block_count)
                        if index not in mapped)
        if missing:
            raise RecoveryIncomplete(missing)

    # --------------------------------------------------------------- accounting
    def storage_bytes(self):
        """Total ``st_size`` of regular files in the state directory.

        Each hard-linked inode is counted once; sidecars and leftover
        temporary files are included.
        """
        seen = set()
        total = 0
        for current, _dirs, names in os.walk(self.path):
            for name in names:
                path = os.path.join(current, name)
                try:
                    st = os.stat(path)
                except OSError:
                    continue
                if not stat.S_ISREG(st.st_mode):
                    continue
                key = (st.st_dev, st.st_ino)
                if key in seen:
                    continue
                seen.add(key)
                total += st.st_size
        return total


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

    def _open_readonly(self):
        """Open this archive's catalog in enforced read-only mode.

        The ``mode=ro`` URI guarantees the connection cannot create or modify
        anything on the source medium, including the schema of an empty or
        half-initialised database.  Returns ``None`` when no catalog file has
        ever been created.
        """
        state = self._current_state()
        catalog = self.path if state is None else state.catalog
        if not catalog.exists():
            return None
        db = sqlite3.connect(catalog.resolve(strict=False).as_uri() + '?mode=ro',
                             uri=True, timeout=LOCK_TIMEOUT)
        db.execute('PRAGMA query_only=ON')
        return db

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
        return self.capture_image(name, image, parent=parent)

    def capture_image(self, name, image, *, parent=None):
        """The ordinary capture flow for an already stable byte image."""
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

    def capture_live(self, name, live, *, snapshot_limit_blocks, parent=None,
                     on_progress=None):
        """Capture one fixed point of an online :class:`LiveImage`.

        ``live`` must be an already-opened :class:`LiveImage`.  Its start point
        includes every write confirmed before the call.  Blocks are read in
        increasing index order and each one is handed to the backup as soon as
        it is consumed, so ``on_progress(copied, total)`` runs with
        ``copied = 0`` once the point is fixed and then once per consumed
        block; on return, the first ``copied`` blocks' bytes are in the backup's
        custody.  The callback may block: it holds no lock that would stop
        other processes from reading, writing or inspecting the image, and a
        writer is admitted or refused without waiting for the backup.  The
        point is published only after the whole image has entered the ordinary
        capture flow.

        ``snapshot_limit_blocks`` bounds the number of preserved pre-point
        versions of blocks that have not been delivered yet; a write that would
        exceed it raises :class:`SnapshotFull`.  A capture that fails, is
        interrupted by the death of its process (detected by any later reader,
        writer or inspector without that process), or whose callback raises
        releases every such budget again and leaves the latest confirmed bytes
        readable.  Only one online capture may run per image at a time; a
        second attempt raises :class:`ArchiveBusy`.
        """
        if not isinstance(live, LiveImage):
            raise ValueError('live must be an already-opened LiveImage')
        if not isinstance(name, str) or not name:
            raise ValueError('point requires an ID')
        if isinstance(snapshot_limit_blocks, bool) \
                or not isinstance(snapshot_limit_blocks, int):
            raise ValueError('snapshot_limit_blocks must be an integer')
        if not 0 <= snapshot_limit_blocks <= MAX_LIVE_LIMIT:
            raise ValueError('snapshot_limit_blocks must be between 0 and %d'
                             % MAX_LIVE_LIMIT)
        if on_progress is not None and not callable(on_progress):
            raise ValueError('on_progress must be callable')

        token = live._begin_capture(snapshot_limit_blocks)
        try:
            return self._capture_stream(name, live, token, parent, on_progress)
        finally:
            # Success releases the budget after the point is published; any
            # failure (rejected capture, raising callback, process exit) also
            # releases it, leaving the latest confirmed bytes in place.
            live._end_capture(token)

    def _capture_stream(self, name, live, token, parent, on_progress):
        """Deliver every block in index order, then enter the ordinary capture flow.

        Delivered blocks are kept in memory only; the archive receives the
        complete image in one piece once the last block has been delivered,
        exactly as it would receive a stable file.  The callback is never
        invoked while the live database lock is held.
        """
        total = live._blocks
        chunks = []
        if on_progress is not None:
            on_progress(0, total)
        for index in range(total):
            chunks.append(live._deliver(token, index))
            if on_progress is not None:
                on_progress(index + 1, total)
        image = b''.join(chunks)
        return self.capture_image(name, image, parent=parent)

    # ------------------------------------------------------------- rollback
    def _verified_point_image(self, name):
        """Materialize ``name`` with the same whole-chain verification as
        ``restore`` (unknown point -> KeyError, corrupt chain -> CorruptBackup).
        """
        state = self._current_state()
        if state is None:
            db = _connect_legacy(self.path)
            try:
                db.execute('BEGIN')
                if db.execute('SELECT 1 FROM point WHERE name=?',
                              (name,)).fetchone() is None:
                    raise KeyError(name)
                return self._materialize(db, name)
            finally:
                db.close()
        catalog = state.catalog
        db = _connect_managed(catalog)
        try:
            db.execute('BEGIN')
            if db.execute('SELECT 1 FROM point WHERE name=?',
                          (name,)).fetchone() is None:
                raise KeyError(name)
            return self._materialize(db, name)
        finally:
            db.close()

    def recovery_manifest(self, name):
        """Trusted checksum manifest of one restore point for a recovery site.

        The point and its entire parent chain are verified through the same
        directory view as ``restore`` (unknown point -> KeyError, damaged
        chain -> CorruptBackup), for legacy and managed archives alike.  Only
        images of 1..4096 complete 4096-byte blocks are accepted; any other
        length raises ValueError.  Returns ``(image_sha256, block_sha256s)``:
        the whole-image SHA-256 and one SHA-256 per 4096-byte block, all as
        lowercase hex.  Hand the pair to :meth:`RecoveryVolume.create` at the
        recovery site over a trusted channel.
        """
        data = bytes(self._verified_point_image(name))
        if not data or len(data) % BLOCK != 0:
            raise ValueError('restore point %r does not consist of complete '
                             '%d-byte blocks' % (name, BLOCK))
        if len(data) // BLOCK > RECOVERY_MAX_BLOCKS:
            raise ValueError('restore point %r exceeds %d blocks'
                             % (name, RECOVERY_MAX_BLOCKS))
        digests = tuple(
            hashlib.sha256(data[offset:offset + BLOCK]).hexdigest()
            for offset in range(0, len(data), BLOCK))
        return hashlib.sha256(data).hexdigest(), digests

    def rollback_live(self, name, volume, *, delta_limit_blocks, phase_hook=None):
        """Roll the delta blocks of an online :class:`RollbackVolume` back to
        the verified restore point ``name`` (legacy or managed archive).

        The target point and its entire parent chain are verified exactly like
        ``restore`` and the reconstructed length must equal the device size
        (``block_count * 4096``).  The difference set ``D`` is fixed from one
        full logical read of the volume; ``|D| > delta_limit_blocks`` raises
        :class:`RollbackTooLarge` before any state or device write.  An empty
        ``D`` returns ``0`` without an epoch change or hook call.

        The rollback holds the volume's rollback lock for the whole call, so a
        concurrent second rollback raises :class:`ArchiveBusy`.  From ``D``
        fixation until publication, ordinary writes to ``D`` raise
        :class:`RollbackProtected`; writes outside ``D`` proceed and are never
        touched by the rollback.  All ``D`` device blocks are written with
        their fixed old values preserved as undo files, then the epoch
        switches atomically (the single generation boundary); the
        ``published`` hook runs only after that commit.  After publication the
        rollback performs no device writes, so confirmed ordinary writes to
        ``D`` (including a retried protected write) survive.  A failure or
        process exit leaves the boundary durable; reopening the volume
        reconciles it.  Returns ``|D|`` on success.
        """
        if not isinstance(volume, RollbackVolume):
            raise ValueError('volume must be an already-opened RollbackVolume')
        if not isinstance(name, str) or not name:
            raise ValueError('point requires an ID')
        if isinstance(delta_limit_blocks, bool) \
                or not isinstance(delta_limit_blocks, int):
            raise ValueError('delta_limit_blocks must be an integer')
        if not 0 <= delta_limit_blocks <= MAX_ROLLBACK_LIMIT:
            raise ValueError('delta_limit_blocks must be between 0 and %d'
                             % MAX_ROLLBACK_LIMIT)
        if phase_hook is not None and not callable(phase_hook):
            raise ValueError('phase_hook must be callable')

        lock_fd = volume._try_acquire_lock()
        if lock_fd is None:
            raise ArchiveBusy('another rollback is active for this volume')
        try:
            # Reconcile a boundary left by an earlier failed/killed attempt
            # before starting a new one.  The lock is held by this call.
            volume._recover_locked()

            approved = self._verified_point_image(name)
            expected_len = volume.block_count * BLOCK
            if len(approved) != expected_len:
                raise ValueError(
                    'archive point %r has length %d but the device has %d '
                    'blocks (%d bytes); lengths must match exactly'
                    % (name, len(approved), volume.block_count, expected_len))

            # Fix the logical view at one point: every block is read through
            # the volume (which is the only sanctioned device front end).
            current = []
            for start in range(0, volume.block_count, MAX_LIVE_BATCH):
                stop = min(start + MAX_LIVE_BATCH, volume.block_count)
                current.extend(volume.read_blocks(list(range(start, stop))))

            d_indices = []
            for index, value in enumerate(current):
                wanted = approved[index * BLOCK:(index + 1) * BLOCK]
                if value != wanted:
                    d_indices.append(index)

            if len(d_indices) > delta_limit_blocks:
                raise RollbackTooLarge(len(d_indices), delta_limit_blocks)
            if not d_indices:
                return 0

            old_values = {index: current[index] for index in d_indices}
            volume.begin_rollback(name, d_indices, old_values,
                                   delta_limit_blocks)
            if phase_hook is not None:
                phase_hook('prepared')

            # Apply the approved values to the device.  Until publication the
            # read path serves the saved old values for these blocks, so the
            # public generation stays coherent throughout the block-by-block
            # physical write.
            for index in d_indices:
                volume.device.write_block(
                    index, approved[index * BLOCK:(index + 1) * BLOCK])

            volume.publish_rollback()
            if phase_hook is not None:
                phase_hook('published')
            volume.clear_rollback()
            return len(d_indices)
        finally:
            RollbackVolume._release_lock(lock_fd)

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

    # ----------------------------------------------------------- rescue export
    def export_rescue(self, name, reference, target, *, byte_limit):
        """Export a self-contained rescue bundle for restore point ``name``.

        Blocks already present (byte-for-byte, same length) in the read-only
        ``reference`` image are referenced instead of embedded.  An XOR parity
        blob per block length is shipped alongside them, so the offline site can
        survive one permanently unusable reference block number without any
        extra reference reads.  The bundle is published at ``target`` only when
        its real file size is at most ``byte_limit`` bytes.
        """
        if not isinstance(name, str):
            raise ValueError('point name must be a string')
        name_bytes = name.encode('utf-8')
        if not 1 <= len(name_bytes) <= MAX_NAME_BYTES:
            raise ValueError('point name must be 1..%d UTF-8 bytes' % MAX_NAME_BYTES)
        if isinstance(byte_limit, bool) or not isinstance(byte_limit, int):
            raise ValueError('byte_limit must be an integer number of bytes')
        if not 1 <= byte_limit <= MAX_RESCUE_LIMIT:
            raise ValueError('byte_limit must be between 1 and %d bytes'
                             % MAX_RESCUE_LIMIT)
        target = Path(target)
        if target.exists():
            raise FileExistsError(str(target))
        reference = Path(reference)
        if reference.exists() and not reference.is_file():
            raise ValueError('reference must be a regular file')
        if reference.exists() and reference.stat().st_size > MAX_IMAGE:
            raise ValueError('reference image exceeds %d bytes' % MAX_IMAGE)

        # Read the point and every required ancestor through the same SQLite
        # view used by capture/restore; this verifies every chain digest.
        with closing(self._open()) as db:
            db.execute('BEGIN')
            image = bytes(self._materialize(db, name))
        digest = hashlib.sha256(image).hexdigest()

        # content digest -> reference block index, only complete equal-length
        # blocks may be reused (the tail block keeps its own true length).
        ref_index = {}
        ref_length = {}
        if reference.exists():
            with open(reference, 'rb') as handle:
                index = 0
                while True:
                    chunk = handle.read(BLOCK)
                    if not chunk:
                        break
                    ref_index.setdefault(hashlib.sha256(chunk).digest(), index)
                    ref_length[index] = len(chunk)
                    index += 1

        payload = bytearray()
        blobs = []          # (kind, key, length, sha256)
        blob_sha = {}       # (kind, key) -> digest bytes
        entries = []
        target_chunks = [image[off:off + BLOCK] for off in range(0, len(image), BLOCK)]
        used_refs = set()

        def append_blob(kind, key, data):
            full = (kind, key)
            if full in blob_sha:
                return
            offset = len(payload)
            payload.extend(data)
            checksum = hashlib.sha256(data).digest()
            blob_sha[full] = checksum
            blobs.append({'kind': kind, 'key': key, 'off': offset,
                          'len': len(data), 'sha256': checksum.hex()})

        for position, chunk in enumerate(target_chunks):
            found = ref_index.get(hashlib.sha256(chunk).digest())
            if found is not None and ref_length[found] == len(chunk):
                entries.append({'pos': position, 'ref': found})
                used_refs.add(found)
            else:
                key = 'b%d' % position
                append_blob('inline', key, chunk)
                entries.append({'pos': position, 'blob': key, 'len': len(chunk)})

        # One XOR parity blob per distinct block length: XOR of every distinct
        # referenced block of that length.  A single bad reference index is
        # reconstructed from the parity and the still-readable blocks.
        parity_groups = {}
        for found in used_refs:
            parity_groups.setdefault(ref_length[found], []).append(found)
        parity = []
        ref_digests = {}
        for length in sorted(parity_groups):
            indices = sorted(parity_groups[length])
            acc = bytearray(length)
            for found in indices:
                block = _read_reference_file(reference, found, length)
                if len(block) != length:
                    raise CorruptBackup('reference block %d has the wrong length' % found)
                ref_digests[str(found)] = hashlib.sha256(block).hexdigest()
                for byte in range(length):
                    acc[byte] ^= block[byte]
            key = 'p%d' % length
            append_blob('parity', key, bytes(acc))
            parity.append({'len': length, 'blob': key, 'refs': indices})

        header = {
            'magic': RESCUE_MAGIC.decode('ascii'),
            'version': RESCUE_VERSION,
            'name': name,
            'digest': digest,
            'size': len(image),
            'block': BLOCK,
            'entries': entries,
            'blobs': blobs,
            'parity': parity,
            'ref_digests': ref_digests,
        }
        bundle = _encode_rescue(header, bytes(payload))
        if len(bundle) > byte_limit:
            raise RescueTooLarge('rescue bundle needs %d bytes, limit is %d'
                                 % (len(bundle), byte_limit))
        # Publish only after the size check; failure never creates the target.
        with TemporaryDirectory(dir=target.parent) as work:
            staged = Path(work) / 'rescue.bin'
            staged.write_bytes(bundle)
            os.link(staged, target)
        return digest, len(bundle)

    # --------------------------------------------------------------- adoption
    def adopt_verified(self, source, names, *, payload_limit):
        """Adopt a batch of still-verifiable restore points from ``source``.

        The source archive is opened in a read-only view.  Each requested
        point is rebuilt tolerantly from its parent chain and surviving block
        rows: truncated rows contribute only their surviving prefix, and the
        point is accepted only when every final byte is deterministically
        known and the rebuilt image matches the point's stored SHA-256.
        Damaged ancestors are tolerated as long as those two conditions hold.

        On success the whole batch commits in one transaction and
        ``(points, added_bytes)`` is returned; on failure nothing is written.
        """
        if not isinstance(source, Archive):
            raise ValueError('source must be an Archive instance')
        if self._same_archive(source):
            raise ValueError('source and destination must be different archives')
        if self._current_state() is not None:
            raise ValueError('the destination archive must not be managed')
        if not isinstance(names, (list, tuple)):
            raise ValueError('names must be a list or tuple of point names')
        if not 1 <= len(names) <= MAX_ADOPT_NAMES:
            raise ValueError('names must contain between 1 and %d points'
                             % MAX_ADOPT_NAMES)
        if any(not isinstance(name, str)
               or not 1 <= len(name.encode('utf-8')) <= MAX_NAME_BYTES
               for name in names):
            raise ValueError('point names must be strings of 1..%d UTF-8 bytes'
                             % MAX_NAME_BYTES)
        if len(set(names)) != len(names):
            raise ValueError('names must not contain duplicates')
        if isinstance(payload_limit, bool) or not isinstance(payload_limit, int):
            raise ValueError('payload_limit must be an integer number of bytes')
        if not 0 <= payload_limit <= MAX_ADOPT_BYTES:
            raise ValueError('payload_limit must be between 0 and %d bytes'
                             % MAX_ADOPT_BYTES)

        # Everything happens inside one transaction; any rejection rolls back
        # so pre-existing destination points and payloads stay untouched.
        with closing(_connect_legacy(self.path)) as dest_db, dest_db:
            _ensure_schema(dest_db)
            dest_db.execute('BEGIN IMMEDIATE')

            # Step 1: destination name conflicts are checked first.
            for name in names:
                if dest_db.execute('SELECT 1 FROM point WHERE name=?',
                                   (name,)).fetchone() is not None:
                    dest_db.rollback()
                    raise AdoptionRejected('name_exists', name)

            # Step 2: verify source points in request order.  The source
            # connection is read-only at the SQLite level.
            verified = {}
            src_db = source._open_readonly()
            if src_db is None:
                # No catalog file at all: every requested name is missing.
                raise AdoptionRejected('missing_point', names[0])
            with closing(src_db):
                src_db.execute('BEGIN')
                for name in names:
                    try:
                        rebuilt = self._rebuild_verified(src_db, name)
                    except sqlite3.OperationalError:
                        # No readable schema on the source medium.
                        rebuilt = None
                    if rebuilt is None:
                        try:
                            exists = src_db.execute(
                                'SELECT 1 FROM point WHERE name=?',
                                (name,)).fetchone() is not None
                        except sqlite3.OperationalError:
                            exists = False
                        if not exists:
                            raise AdoptionRejected('missing_point', name)
                        raise AdoptionRejected('unverified_point', name)
                    verified[name] = rebuilt

            # Step 3: find a capture-rule layout inside the byte budget.
            order, parents, cheapest = self._adopt_plan(dest_db, names, verified)
            if cheapest > payload_limit:
                raise AdoptionRejected('payload_limit', None)

            # Step 4: materialise the layout.  Parents are inserted first, so
            # the point foreign keys and materialisation chain stay valid.
            added_bytes = 0
            for name in order:
                image, digest = verified[name]
                parent = parents[name]
                previous = self._materialize(dest_db, parent) \
                    if parent is not None else b''
                dest_db.execute('INSERT INTO point VALUES (?,?,?,?)',
                                (name, parent, digest, len(image)))
                for offset in range(0, len(image), BLOCK):
                    chunk = image[offset:offset + BLOCK]
                    if chunk == previous[offset:offset + len(chunk)]:
                        continue
                    dest_db.execute('INSERT INTO blocks VALUES (?,?,?)',
                                    (name, offset // BLOCK, chunk))
                    added_bytes += len(chunk)
            points = tuple((name, verified[name][1]) for name in names)
            return points, added_bytes

    def _same_archive(self, other):
        try:
            return os.path.samefile(self.path, other.path)
        except OSError:
            try:
                return (self.path.resolve(strict=False)
                        == other.path.resolve(strict=False))
            except OSError:
                return False

    @staticmethod
    def _rebuild_verified(db, name):
        """Tolerantly rebuild point ``name`` from a possibly damaged archive.

        Returns ``(image, digest)`` when every final byte is deterministically
        known and matches the stored digest, otherwise ``None``.  Unlike
        ``_materialize``, per-layer ancestor digests are not enforced: a layer
        whose own bytes are damaged may still be fully repaired by descendant
        layers, and truncated block rows only donate their surviving prefix.
        """
        layers = []
        seen = set()
        cursor = name
        while cursor is not None:
            if cursor in seen:
                return None
            seen.add(cursor)
            row = db.execute(
                'SELECT parent,digest,size FROM point WHERE name=?',
                (cursor,)).fetchone()
            if row is None:
                return None
            parent, digest, length = row
            if not isinstance(digest, str) or not _HEX64.fullmatch(digest) \
                    or type(length) is not int \
                    or not 0 <= length <= MAX_IMAGE:
                return None
            layers.append((cursor, digest, length))
            cursor = parent

        data = bytearray()
        known = bytearray()
        for step, _digest, length in reversed(layers):
            if length < len(data):
                # Shortening discards the tail, unknown bytes included.
                del data[length:]
                del known[length:]
            elif length > len(data):
                # Extension follows the archive's normal zero-fill rule, and
                # those zero bytes are deterministic.
                extra = length - len(data)
                data.extend(b'\0' * extra)
                known.extend(b'\1' * extra)
            for index, chunk in db.execute(
                    'SELECT idx,contents FROM blocks WHERE name=?', (step,)):
                if type(index) is not int \
                        or not isinstance(chunk, (bytes, bytearray)):
                    return None
                position = index * BLOCK
                if not 0 <= position < length:
                    return None
                span = min(len(chunk), length - position)
                if span:
                    data[position:position + span] = bytes(chunk[:span])
                    known[position:position + span] = b'\1' * span
                # A truncated row leaves its missing suffix marked unknown;
                # it must never be treated as inherited or zero bytes.

        target_digest, target_length = layers[0][1], layers[0][2]
        if len(data) != target_length or not all(known):
            return None
        if hashlib.sha256(data).hexdigest() != target_digest:
            return None
        return bytes(data), target_digest

    @staticmethod
    def _adopt_plan(db, names, verified):
        """Cheapest acyclic parent layout for the batch under capture rules.

        Each new point may be a full point or an incremental child of any
        already-visible destination point or an earlier new point (the subset
        mask ordering keeps the parent graph acyclic).  The cost is exactly
        the number of SQLite BLOB bytes the capture rule would write, so the
        minimum computed here is the delivery boundary promised by
        ``adopt_verified``.
        """
        existing = tuple(row[0] for row in db.execute('SELECT name FROM point'))

        def block_list(image):
            return [image[off:off + BLOCK] for off in range(0, len(image), BLOCK)]

        blocks = {name: block_list(verified[name][0]) for name in names}
        parent_cache = {}

        def parent_blocks(parent):
            if parent in blocks:
                return blocks[parent]
            if parent not in parent_cache:
                helper = object.__new__(Archive)
                parent_cache[parent] = block_list(
                    bytes(helper._materialize(db, parent)))
            return parent_cache[parent]

        def diff_cost(name, parent):
            mine = blocks[name]
            if parent is None:
                return sum(len(chunk) for chunk in mine)
            other = parent_blocks(parent)
            cost = 0
            for index, chunk in enumerate(mine):
                if index >= len(other) or chunk != other[index]:
                    cost += len(chunk)
            return cost

        size = len(names)
        full_mask = (1 << size) - 1
        index_of = {name: i for i, name in enumerate(names)}
        infinity = float('inf')
        # state[mask] = (cheapest cost, insertion order, parent per name)
        state = {0: (0, (), {})}
        for mask in range(full_mask + 1):
            if mask not in state:
                continue
            total, order, chosen = state[mask]
            for name in names:
                bit = 1 << index_of[name]
                if mask & bit:
                    continue
                candidates = [None]
                candidates.extend(
                    other for other in names
                    if other != name and (mask & (1 << index_of[other])))
                candidates.extend(existing)
                for parent in candidates:
                    new_total = total + diff_cost(name, parent)
                    new_mask = mask | bit
                    if new_total >= state.get(new_mask, (infinity,))[0]:
                        continue
                    new_chosen = dict(chosen)
                    new_chosen[name] = parent
                    state[new_mask] = (new_total, order + (name,), new_chosen)

        cheapest, order, chosen = state[full_mask]
        return order, chosen, cheapest


# ------------------------------------------------------------- rescue internals
def _read_reference_file(reference, index, length):
    with open(reference, 'rb') as handle:
        handle.seek(index * BLOCK)
        return handle.read(length)


def _encode_rescue(header, payload):
    header_bytes = (json.dumps(header, sort_keys=True,
                               separators=(',', ':')).encode('utf-8'))
    head = RESCUE_MAGIC + struct.pack('>BQ', RESCUE_VERSION, len(header_bytes))
    body = head + header_bytes + payload
    return body + hashlib.sha256(body).digest()


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _parse_rescue(raw):
    """Validate every structural detail of a rescue bundle.

    Any malformed, truncated or tampered bundle raises ValueError.  Returned
    blobs are additionally keyed by their declared digests.
    """
    if not isinstance(raw, (bytes, bytearray)) or len(raw) < _RESCUE_HEADER_FIXED + 32:
        raise ValueError('rescue bundle is truncated')
    if raw[:4] != RESCUE_MAGIC:
        raise ValueError('not a rescue bundle (bad magic)')
    version, header_len = struct.unpack('>BQ', raw[4:13])
    if version != RESCUE_VERSION:
        raise ValueError('unsupported rescue bundle version %d' % version)
    if header_len <= 0 or _RESCUE_HEADER_FIXED + header_len + 32 > len(raw):
        raise ValueError('rescue bundle header is out of range')
    payload_end = len(raw) - 32
    payload = bytes(raw[_RESCUE_HEADER_FIXED + header_len:payload_end])
    if hashlib.sha256(raw[:payload_end]).digest() != raw[payload_end:]:
        raise ValueError('rescue bundle checksum mismatch')
    try:
        header = json.loads(raw[13:13 + header_len].decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError('rescue bundle header is not valid JSON') from exc
    if not isinstance(header, dict):
        raise ValueError('rescue bundle header is not an object')
    name = header.get('name')
    digest = header.get('digest')
    size = header.get('size')
    block = header.get('block')
    entries = header.get('entries')
    blobs = header.get('blobs')
    parity = header.get('parity')
    ref_digests = header.get('ref_digests')
    if not isinstance(name, str) or not (1 <= len(name.encode('utf-8')) <= MAX_NAME_BYTES):
        raise ValueError('rescue bundle carries an invalid point name')
    if not isinstance(digest, str) or not _HEX64.fullmatch(digest):
        raise ValueError('rescue bundle carries an invalid image digest')
    if not _is_int(size) or not 0 <= size <= MAX_IMAGE:
        raise ValueError('rescue bundle declares an invalid image size')
    if block != BLOCK:
        raise ValueError('rescue bundle uses an unsupported block size')
    if not isinstance(entries, list) or not isinstance(blobs, list) \
            or not isinstance(parity, list):
        raise ValueError('rescue bundle sections have the wrong type')
    expected_blocks = (size + BLOCK - 1) // BLOCK
    if len(entries) != expected_blocks:
        raise ValueError('rescue bundle entry count does not match image size')

    blob_map = {}
    for blob in blobs:
        if not isinstance(blob, dict):
            raise ValueError('rescue bundle blob descriptor is invalid')
        key, kind, off, length, checksum = (blob.get('key'), blob.get('kind'),
                                           blob.get('off'), blob.get('len'),
                                           blob.get('sha256'))
        if not isinstance(key, str) or kind not in ('inline', 'parity'):
            raise ValueError('rescue bundle blob descriptor is invalid')
        if not all(_is_int(v) for v in (off, length)) or off < 0 or length < 0:
            raise ValueError('rescue bundle blob range is invalid')
        if not isinstance(checksum, str) or not _HEX64.fullmatch(checksum):
            raise ValueError('rescue bundle blob digest is invalid')
        if off + length > len(payload) or key in blob_map:
            raise ValueError('rescue bundle blob range overlaps or is duplicated')
        data = payload[off:off + length]
        if hashlib.sha256(data).hexdigest() != checksum:
            raise ValueError('rescue bundle blob checksum mismatch')
        blob_map[key] = (kind, data)

    seen_positions = set()
    for entry in entries:
        if not isinstance(entry, dict) or not _is_int(entry.get('pos')):
            raise ValueError('rescue bundle entry is invalid')
        pos = entry['pos']
        if not 0 <= pos < expected_blocks or pos in seen_positions:
            raise ValueError('rescue bundle entry position is invalid or repeated')
        seen_positions.add(pos)
        true_length = min(BLOCK, size - pos * BLOCK)
        if 'ref' in entry:
            ref = entry['ref']
            if not _is_int(ref) or ref < 0 or 'blob' in entry:
                raise ValueError('rescue bundle reference entry is invalid')
        elif 'blob' in entry:
            key = entry['blob']
            if not _is_int(entry.get('len', -1)) or entry['len'] != true_length:
                raise ValueError('rescue bundle inline entry has the wrong length')
            if key not in blob_map or blob_map[key][0] != 'inline' \
                    or len(blob_map[key][1]) != true_length:
                raise ValueError('rescue bundle inline blob is missing')
        else:
            raise ValueError('rescue bundle entry has no source')

    plan = {}       # reference index -> true request length
    parity_by_len = {}
    for group in parity:
        if not isinstance(group, dict):
            raise ValueError('rescue bundle parity descriptor is invalid')
        length, key, refs = group.get('len'), group.get('blob'), group.get('refs')
        if not _is_int(length) or not 1 <= length <= BLOCK:
            raise ValueError('rescue bundle parity length is invalid')
        if not isinstance(key, str) or key not in blob_map \
                or blob_map[key][0] != 'parity' or len(blob_map[key][1]) != length:
            raise ValueError('rescue bundle parity blob is missing')
        if not isinstance(refs, list) or not refs or len(set(refs)) != len(refs):
            raise ValueError('rescue bundle parity member list is invalid')
        for ref in refs:
            if not _is_int(ref) or ref < 0:
                raise ValueError('rescue bundle parity member is invalid')
            if ref in plan and plan[ref] != length:
                raise ValueError('reference block reused with conflicting lengths')
            plan[ref] = length
        parity_by_len[length] = (key, tuple(refs))

    if not isinstance(ref_digests, dict) or len(ref_digests) != len(plan):
        raise ValueError('rescue bundle reference digests are invalid')
    expected_ref_digests = {}
    for label, checksum in ref_digests.items():
        if not isinstance(label, str) or not label.isdigit() \
                or not isinstance(checksum, str) or not _HEX64.fullmatch(checksum):
            raise ValueError('rescue bundle reference digest is invalid')
        ref = int(label)
        if ref not in plan:
            raise ValueError('rescue bundle reference digest names an unused block')
        expected_ref_digests[ref] = checksum
    if set(expected_ref_digests) != set(plan):
        raise ValueError('rescue bundle reference digest set is incomplete')

    # Every referenced entry must belong to exactly one parity group, and
    # parity groups must not name indices the entries never use.
    for entry in entries:
        if 'ref' in entry:
            ref = entry['ref']
            if ref not in plan:
                raise ValueError('referenced block is missing parity protection')
    for length, (_key, refs) in parity_by_len.items():
        for ref in refs:
            if plan.get(ref) != length:
                raise ValueError('parity group names an unknown reference block')
    return header, blob_map, plan, parity_by_len, expected_ref_digests


def restore_rescue(bundle, target, *, expected_name, expected_sha256,
                   read_reference, read_limit):
    """Restore an image at the offline site from a rescue bundle.

    The dispatcher-supplied name and image digest are checked before any
    reference read.  Reference blocks are read at most once per distinct block
    number; one persistently failing block number per length class is rebuilt
    from the XOR parity carried inside the bundle.
    """
    if not isinstance(expected_name, str) \
            or not (1 <= len(expected_name.encode('utf-8')) <= MAX_NAME_BYTES):
        raise ValueError('expected_name must be a non-empty string of <= %d UTF-8 bytes'
                         % MAX_NAME_BYTES)
    if not isinstance(expected_sha256, str) or not _HEX64.fullmatch(expected_sha256):
        raise ValueError('expected_sha256 must be 64 lowercase hexadecimal characters')
    if not callable(read_reference):
        raise ValueError('read_reference must be callable')
    if not _is_int(read_limit) or not 0 <= read_limit <= MAX_IMAGE:
        raise ValueError('read_limit must be an integer between 0 and %d bytes'
                         % MAX_IMAGE)

    bundle = Path(bundle)
    try:
        raw = bundle.read_bytes()
    except FileNotFoundError:
        raise
    if len(raw) > MAX_RESCUE_LIMIT:
        raise ValueError('rescue bundle exceeds the 32 MiB package limit')

    header, blob_map, plan, parity_by_len, expected_ref_digests = _parse_rescue(raw)

    # Identity checks happen with zero reference reads, so a same-named point
    # from a different archive is rejected before touching the medium.
    if header['name'] != expected_name or header['digest'] != expected_sha256:
        raise RescueUnavailable('wrong_point')

    target = Path(target)
    if target.exists():
        raise FileExistsError(str(target))

    size = header['size']
    needed = sum(plan.values())
    if needed > read_limit:
        # Fail before issuing the request that would breach the allowance.
        raise RescueUnavailable('read_limit')

    fetched = {}
    spent = 0
    failed = set()
    for ref in sorted(plan):
        length = plan[ref]
        spent += length
        if spent > read_limit:
            raise RescueUnavailable('read_limit')
        try:
            result = read_reference(ref, length)
        except OSError:
            failed.add(ref)
            continue
        # A short read or equal-length wrong content both count as the one
        # promised failure for this block number.
        if not isinstance(result, (bytes, bytearray)) or len(result) != length \
                or hashlib.sha256(result).hexdigest() != expected_ref_digests[ref]:
            failed.add(ref)
            continue
        fetched[ref] = bytes(result)

    # Reconstruct failed reference blocks per length class from its parity blob
    # and the blocks that did read back correctly.
    failed_by_len = {}
    for ref in failed:
        failed_by_len.setdefault(plan[ref], set()).add(ref)
    for length, members in failed_by_len.items():
        if length not in parity_by_len or len(members) > 1:
            raise RescueUnavailable('reference_unusable')
        broken = next(iter(members))
        _key, refs = parity_by_len[length]
        if broken not in refs:
            raise RescueUnavailable('reference_unusable')
        acc = bytearray(blob_map[parity_by_len[length][0]][1])
        for ref in refs:
            if ref == broken:
                continue
            if ref not in fetched:
                raise RescueUnavailable('reference_unusable')
            for byte in range(length):
                acc[byte] ^= fetched[ref][byte]
        fetched[broken] = bytes(acc)

    # Assemble the image.  Referenced content is checked against its own length
    # here; the dispatcher digest below is the final authority.
    image = bytearray(size)
    for entry in header['entries']:
        pos = entry['pos']
        offset = pos * BLOCK
        true_length = min(BLOCK, size - offset)
        if 'ref' in entry:
            ref = entry['ref']
            chunk = fetched.get(ref)
            if chunk is None or len(chunk) != true_length:
                raise RescueUnavailable('reference_unusable')
        else:
            chunk = blob_map[entry['blob']][1]
        image[offset:offset + true_length] = chunk

    if hashlib.sha256(image).hexdigest() != expected_sha256:
        raise RescueUnavailable('reference_unusable')
    # Same publication guarantee as Archive.restore: the target appears only
    # after the full image is verified against the dispatcher digest.
    with TemporaryDirectory(dir=target.parent) as work:
        staged = Path(work) / 'restored.bin'
        staged.write_bytes(bytes(image))
        os.link(staged, target)
    return size
