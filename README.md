# Incremental archive retention

`Archive.capture` reads an immutable input image of at most 16 MiB and creates
a named full or incremental restore point. An incremental point records changed
4 KiB blocks, its final length, and an image digest. `restore` resolves the
ancestor chain, verifies each reconstruction and only then publishes the output
to a previously unused path. `prune` takes the full set of points to retain,
protects every ancestor needed to restore them, and removes other points in a
transaction. An unknown retained point aborts pruning.

One trusted SQLite database holds the catalog and block bytes. The archive is
intended for small, stable regular-file images. Restore uses bounded in-memory
reconstruction and a local filesystem supporting hard links. Python 3.9+ and
the standard library only (plus the local SQLite build).

## Managed mode: returning disk space to the capture disk

Plain `prune` releases logical block rows for SQLite reuse but does not shrink
the database file. When the backup disk is filling up, **managed mode** adds a
byte budget plus physical reclamation.

Enable it by constructing the archive with `capture_limit` while no other
operation is running. An existing legacy database is adopted in place:

```python
from pathlib import Path
from archive import Archive, CaptureFull

archive = Archive(Path('/srv/backup/archive.db'), capture_limit=200 * 1024 * 1024)
```

The path becomes a dedicated managed directory (sources and restore targets
stay outside it). The limit is an integer between `1` and `2**40` bytes
(booleans are rejected) and is stored with the archive: reopening without an
argument keeps it, reopening with the same value is allowed, and a different
value raises `ValueError`. Archives opened without a limit keep the original
single-file behaviour.

Each capture reserves `16384 + 4096 * ceil(image_bytes / 4096)` bytes. The
admission check first reclaims maintenance space no reader holds, then compares
the measured usage plus the reservation against the limit; equality fits. When
it does not fit, `CaptureFull` is raised carrying `used_bytes`,
`reserve_bytes`, and `limit`, and no point or block is created.

`reclaim(retain)` prunes to the retained points and their ancestor closure,
writes a compacted new generation, and atomically publishes a new directory.
Restores already in progress pin the generation they started on, so they keep
reading the old directory (and its bytes stay billable) while new restores see
the new one. Once those readers exit, the space is reclaimed automatically and
the same capture can be retried without running another maintenance pass.

```python
# Retain the points you still need; ancestors are protected automatically.
archive.reclaim(['daily-2026-11-30'])

try:
    archive.capture('daily-2026-12-01', source)
except CaptureFull as full:
    # Nothing was written. Reclaim, or simply wait for old readers to exit so
    # their retained files return to the pool, then retry the identical call.
    print(full.used_bytes, full.reserve_bytes, full.limit)
    archive.reclaim(['daily-2026-11-30'])
    archive.capture('daily-2026-12-01', source)  # retry as-is
```

`restore(name, target, on_snapshot=...)` accepts a zero-argument `on_snapshot`
callback invoked once the read view is fixed and before any block is read. A
restore that reached that point still completes and verifies the original image
(and required ancestors) even if the point is reclaimed afterwards. A restore
of an already-removed point started after publication is rejected with
`KeyError` and never creates the target. Existing targets are never
overwritten, and corrupt data is never published.

`storage_bytes()` sums `st_size` over the regular files the managed archive
currently occupies, counting each hard-linked inode once. The catalog, SQLite
sidecars, and files still held for in-flight restores are included; entities
unlinked but still open by a reader stay billable, while restore/capture
scratch files outside the catalog generations are not.

### Phase hooks and crash boundaries

`reclaim(retain, phase_hook=hook)` calls `hook('prepared')` after the initial
view is fixed but before publication (captures may still commit and are then
auto-protected with their ancestors), and `hook('published')` after the new
directory is durable while old readers may still be reading. A short
contention window may raise `ArchiveBusy`; retry the call unchanged. A
`SIGKILL` at `prepared` leaves the old directory and every confirmed write in
place; at `published` the new directory is live, confirmed writes survive, old
readers finish, and the inodes they hold keep billing until they close.

## Rescue bundles: restoring at an offline site

When the disaster site only keeps an older, read-only reference image and the
transport medium can carry just one small file, `Archive.export_rescue`
packages one restore point for delivery without the source archive.

```python
from archive import Archive, RescueTooLarge

archive = Archive('/srv/backup/archive.db')          # legacy or managed
try:
    digest, packed = archive.export_rescue(
        'checkpoint', '/srv/backup/reference.bin',   # stable during the call, <= 16 MiB
        '/media/rescue.bin', byte_limit=32 * 1024)
except RescueTooLarge as exc:
    # Nothing was written; raise the transport budget or change the point.
    print(exc)
```

The image is still split into 4 KiB blocks (with the true short tail length).
Every target block already present byte-for-byte in the reference image is
referenced by its block number instead of being embedded, so one reference
block may serve several target positions; all other blocks travel inside the
bundle together with the point name, image digest, final length and an XOR
parity blob per block length. The bundle is published only when its real file
size fits `byte_limit` (1..32 MiB; booleans rejected), an existing target
raises `FileExistsError`, and every ancestor digest is verified through the
same SQLite view used by `capture`/`restore` (corrupt data raises
`CorruptBackup`, an unknown point raises `KeyError`).

At the site, the dispatcher hands the expected point name and image digest
through a trusted channel, and the only local inputs are the bundle and a
`read_reference(index, length)` callback over the old image:

```python
from archive import RescueUnavailable, restore_rescue

def read_reference(index, length):
    return old_image_device.read_block(index, length)   # <= 4096 bytes per call

try:
    size = restore_rescue(
        '/media/rescue.bin', '/srv/restored.img',
        expected_name='checkpoint', expected_sha256=digest,
        read_reference=read_reference,
        read_limit=126 * 4096)          # total bytes billable across all calls
except RescueUnavailable as exc:
    print(exc.reason)                   # 'wrong_point' | 'read_limit' | 'reference_unusable'
```

Each distinct reference block number is read once and every call (including
short reads, `OSError`s and equal-length wrong content) is billed by requested
length. One persistently failing block number is rebuilt from the in-bundle
parity without any extra reads; more failures than promised can only publish
when the reconstructed image still matches the dispatcher digest. A mismatched
name or digest raises `RescueUnavailable('wrong_point')` with **zero**
reference reads; an over-budget request is refused beforehand with
`RescueUnavailable('read_limit')`; a malformed or tampered bundle (including
anything over 32 MiB or declaring an image over 16 MiB) raises `ValueError`.
The target appears only after the full image verifies against the dispatcher
digest, and an existing target keeps its bytes. A runnable walkthrough showing
the actual bundle size, a budget refusal and a medium failure lives in
`rescue_demo.py`.

## Verified adoption: taking over points from a damaged medium

When the primary backup medium develops bad blocks while its SQLite catalog is
still readable, `Archive.adopt_verified` moves the points the operator selects
onto a healthy legacy archive, reading the source archive but never writing
it. A point is rebuilt from its parent chain and the surviving block rows: a
truncated block row only donates the prefix bytes that still exist, and the
point is accepted only when **every** final byte is deterministically known
and the rebuilt image matches the point's stored SHA-256. A damaged ancestor
is tolerated as long as a descendant fully repairs the unknown region, while
ordinary `restore` and `export_rescue` keep verifying every layer as before.

```python
from archive import Archive, AdoptionRejected

standby = Archive('/srv/standby/archive.db')        # existing legacy archive
damaged = Archive('/media/primary/archive.db')      # legacy or managed, read-only
try:
    points, added_bytes = standby.adopt_verified(
        damaged, ['extra', 'cut', 'clean'],
        payload_limit=2 * 4096 + 83)                # new SQLite BLOB bytes only
except AdoptionRejected as exc:
    # exc.reason / exc.name explain the rejection; nothing was written.
    print(exc.reason, exc.name)
```

How the rejection reasons tell a damaged point from a budget refusal:

- `name_exists` (with `name`): the destination already stores that point name;
  name conflicts are reported before any source point is examined.
- `missing_point` (with `name`): the source catalog has no such point.
- `unverified_point` (with `name`): some final byte is unknown (a truncated or
  missing block row that no descendant overwrites) or the rebuilt image does
  not match the stored digest. Such points stay on the damaged medium.
- `payload_limit` (`name=None`): every requested point verified, but no layout
  under the normal capture billing rules fits `payload_limit`. Each new point
  may be a full point or an incremental child of any existing destination
  point or another point in the same batch; identical full blocks and block
  prefixes are shared, and short tail blocks keep their true length. If any
  such layout fits, the batch is delivered.

`payload_limit` is an integer of `0..128 MiB` (booleans rejected), the batch
is one to eight distinct non-empty names of at most 128 UTF-8 bytes each, and
a managed destination or using one archive as both source and destination
raises `ValueError`. On success the whole batch commits in one transaction and
returns `((name, sha256_hex), ...)` in request order plus the BLOB bytes
actually added; on failure the destination keeps its original points and byte
count exactly. After reopening the standby archive without the source medium,
the adopted points work with `restore`, `capture(parent=...)` and `prune`
under their normal verification and retention rules. A runnable walkthrough
(including a truncated ancestor, the budget refusal and post-disconnect
capture/prune) lives in `adopt_demo.py`.

## Live images: capturing one instant while writes continue

An upstream process that keeps overwriting a fixed-length block image cannot
be read by `capture` safely. `LiveImage` turns such a source into a small
SQLite-backed image inside its own directory, so writers can keep acknowledging
writes while a capture fixes one point-in-time view.

```python
from archive import Archive, LiveImage, SnapshotFull

# One-time: copy the stable regular file into a dedicated directory.
live = LiveImage.create('/srv/live/slot', '/srv/stable/initial.bin')
live = LiveImage('/srv/live/slot')          # reopen later, same directory

# Writers use whole 4096-byte blocks, one to sixteen per batch.
live.write_blocks([(3, chunk_a), (7, chunk_b)])
blocks = live.read_blocks([0, 1, 2])        # one current view, request order

# The backup side fixes its start point and reads it in block order.
archive = Archive('/srv/backup/archive.db')
changed = archive.capture_live('nightly', live, snapshot_limit_blocks=8,
                               parent='previous')
```

`create(path, source)` accepts a stable regular file of 1..4096 complete
4096-byte blocks; `path` must not exist (`FileExistsError`) and the image length
is fixed afterwards. The source directory and archive stay independent. `read_blocks`/`write_blocks`
take 1..16 distinct integer indices (booleans and out-of-range values are
`ValueError`, and a rejected call changes nothing). A successful write batch
takes effect as a whole and is immediately visible to readers; retrying an
identical batch is an ordinary overwrite. At most two online writer processes
may run at once (SQLite serialises them).

`capture_live(name, live, *, snapshot_limit_blocks, parent=None,
on_progress=None)` validates its limit (integer `0..64`, booleans rejected) and
otherwise shares `capture`'s parent handling, return value and archive-write
errors, for legacy and managed archives alike. The fixed start point includes
every write confirmed before the call. Blocks are delivered in increasing index
order; `on_progress(copied, total)` fires with `copied=0` once the point is fixed
and then once per consumed block. While paused, the callback holds no lock that
blocks other processes' reads, writes or queries, and each write still gets an
immediate admit/refuse answer. The point appears only after the complete image
entered the ordinary capture flow; a capture killed before the last block
delivery publishes nothing.

For each still-undelivered block whose current value differs from the start
point, one additional version is preserved. A multi-block write is admitted by
the *number of blocks it replaces*, so repeatedly overwriting the same
undelivered block still costs one, and restoring its start-point value frees
the charge immediately. Delivered blocks never add a charge again. Equality
fits; otherwise `SnapshotFull` carries `required_blocks` (the total the batch
would need) and `limit_blocks`, and the batch does not take effect.

```python
try:
    live.write_blocks(batch)
except SnapshotFull as full:
    # Nothing was written. Retry unchanged after the backup has consumed
    # more blocks (check live.snapshot_usage()), or wait for the capture
    # to finish and retry, or shrink the batch.
    copied, total, charged, limit = live.snapshot_usage()
    if charged >= limit:
        pass  # wait / retry later
```

`snapshot_usage()` returns `(copied, total, charged_blocks, limit_blocks)` while
a capture is active and `None` otherwise. The live directory keeps at most
`512 KiB + (snapshot_limit_blocks + 16) * 4096` bytes of growth from its
post-creation length: the current image, one preserved start-point version per
charged block, and transient batch overhead. Delivered blocks are never copied
to a second full image; a backup killed before its last delivery releases
admission automatically (detected by an unrelated instance on the next
read/write), and the latest confirmed bytes stay readable. A capture rejected by
`CaptureFull` or whose callback raises also ends its admission restriction.

A runnable walkthrough (pause at `copied=0`, 192 overwrites, refusals, delivery,
restore verification, and a SIGKILL recovery) lives in `live_demo.py`; the
scripted acceptance (including a second process that writes while the backup's
callback is paused) lives in `test_live.py`.

## Online block-device rollback: switching a serving volume in one generation

`RollbackVolume` fronts a caller-supplied local block device (any object with a
stable non-empty UTF-8 `device_id` of 1..128 bytes, an integer `block_count` of
1..4096, and whole-block `read_block(index)` / `write_block(index, data)`
methods; every block is exactly 4096 bytes). The device is fixed-length and is
never rewritten by `create`:

```python
from archive import RollbackVolume

volume = RollbackVolume.create('/srv/rollback/state', device)  # dir must not exist
volume = RollbackVolume('/srv/rollback/state', device)        # reopen; identity + count checked
```

The state directory is dedicated to the volume and lives **outside** the
device. Reopening a missing directory raises `FileNotFoundError`; reopening with
a different `device_id` or `block_count` raises `ValueError`; `create` on an
existing path raises `FileExistsError`. Different processes may open their own
objects against the same device and directory.

`read_blocks(indices)` takes 1..16 distinct integer indices in a list or tuple
(booleans and out-of-range/duplicate values are `ValueError`) and returns the
blocks in request order as one logical view. `write_block(index, data)` commits
one whole 4096-byte block through the device; a successful write is durable
after the call returns and survives reopen, and the same write may be retried
as an ordinary overwrite. `epoch()` starts at `0`; it increments by one after
each rollback publication and never changes for ordinary writes. At most one
rollback may run per state directory (a concurrent second one raises
`ArchiveBusy`, serialized with an `flock`), alongside the serving business
processes.

`Archive.rollback_live(name, volume, *, delta_limit_blocks, phase_hook=None)`
verifies `name` with the same target lookup and full parent-chain reconstruction
as `restore` on both legacy and managed archives (`KeyError` for a missing
point, `CorruptBackup` for a damaged chain), and requires the point length to
equal `block_count * 4096` exactly (`ValueError` otherwise). All verification
happens before any device write. The difference set `D` is fixed from one full
logical read of the volume. If `|D| > delta_limit_blocks` (an integer 0..64,
booleans rejected) it raises `RollbackTooLarge` carrying
`required_blocks` and `limit_blocks` without changing the volume or writing the
device; equality fits. An empty `D` returns `0`, changes no epoch and calls
neither hook. Otherwise the return value is `|D|`.

The protocol is generation-safe with per-block device writes and no device
transaction:

1. The fixed old values of every block in `D` are written as immutable
   `undo-<index>.bin` files in the state directory and the rollback plan
   (with `D`, target epoch and owner) commits in SQLite. The `prepared` hook
   then runs while the public epoch is still the old one.
2. From fixation until publication, a business write to a block in `D` raises
   `RollbackProtected` with `.index` set to the requested block and leaves the
   value unchanged; writes outside `D` succeed and are never touched by the
   rollback (so a confirmed block-4 write survives even if it no longer matches
   the archive). Observers reading during this window are served the saved old
   values for `D` from the undo files, so a batch can never mix halves of two
   generations — including the moment the rollback's first device write has
   landed but its write call has not returned.
3. The rollback writes every `D` block to the archive's approved value, then
   commits the epoch increment and the `published` phase in one SQLite
   transaction. The `published` hook runs only after that new generation is
   durably visible. After publication the rollback performs **no** device
   writes: a retried write to a `D` block (for example the request rejected at
   `prepared`) succeeds as an ordinary overwrite and is never overwritten by
   leftover rollback work.

The state directory grows by at most
`96 KiB + (delta_limit_blocks + 2) * 4096` bytes of regular-file `st_size`
(growth measured from the post-`create` total, inode-deduplicated, including
sidecars and leftover temporaries) at every observation point from `prepared`
through the device-write pause and reopen recovery; the device's fixed capacity
is not counted. Only the `D` undo blocks (at most `delta_limit_blocks`) plus a
small SQLite bookkeeping file are stored — never a second full volume and never
anything written back into the archive.

If the rollback process is `SIGKILL`ed, the device and filesystem remain the
fault domain. A new `RollbackVolume(path, device)` acquires the rollback lock,
finds the durable boundary and reconciles it automatically: an unpublished plan
is undone by writing the saved old `D` values back (restoring the old epoch and
every confirmed non-`D` write), while a published plan is finalized without
touching the device (the new epoch and all confirmed writes — including
post-publication writes to `D` — are already on the device). The epoch after
reopen equals the last publicly observed epoch; raw device blocks then match
volume reads byte-for-byte and business writes continue. The archive may be
moved away for this recovery: all recovery data is in the device and the state
directory. A callback or device I/O error propagates to the caller with the
boundary preserved; confirm the boundary with `epoch()` and reopen to finish.

### Minimal runnable example: a fixed-length regular file as the device

```python
import os, sys, tempfile
from pathlib import Path
sys.path.insert(0, '/path/to/project')
from archive import Archive, RollbackVolume, BLOCK

class FileDevice:
    """A regular file holding exactly block_count whole 4096-byte blocks."""
    def __init__(self, path):
        self.path = Path(path)
        self.device_id = 'my-fixed-file'                 # stable for every open
        self.block_count = self.path.stat().st_size // BLOCK
        self._fd = os.open(str(self.path), os.O_RDWR)
    def read_block(self, index):
        return os.pread(self._fd, BLOCK, index * BLOCK)
    def write_block(self, index, data):
        os.pwrite(self._fd, data, index * BLOCK)
        os.fsync(self._fd)                            # return == persisted

with tempfile.TemporaryDirectory() as td:
    root = Path(td)
    # Eight distinct deterministic 4 KiB blocks.
    blocks = [bytes(((k * 31 + b * 7) % 251 + 1) for b in range(BLOCK))
              for k in range(8)]
    (root / 'device.bin').write_bytes(b''.join(blocks))

    state = root / 'rollback-state'                  # dedicated state directory
    volume = RollbackVolume.create(state, FileDevice(root / 'device.bin'))
    assert volume.epoch() == 0

    archive = Archive(root / 'archive.db')
    (root / 'base.bin').write_bytes(b''.join(blocks))
    archive.capture('base', root / 'base.bin')        # healthy parent point

    approved = bytearray(b''.join(blocks))
    approved[1 * BLOCK:2 * BLOCK] = bytes([0xA1]) * BLOCK   # only blocks 1, 3
    approved[3 * BLOCK:4 * BLOCK] = bytes([0xA3]) * BLOCK
    (root / 'approved.bin').write_bytes(bytes(approved))
    archive.capture('approved', root / 'approved.bin', parent='base')

    changed = archive.rollback_live(
        'approved', volume, delta_limit_blocks=2,
        phase_hook=lambda phase: print('phase:', phase, 'epoch:', volume.epoch()))
    print('rolled back blocks:', changed, 'epoch:', volume.epoch())  # 2, 1

    # The rollback process has exited (or this is a fresh process): reopen and
    # confirm the generation before continuing to serve.
    volume = RollbackVolume(state, FileDevice(root / 'device.bin'))
    print('reopened epoch:', volume.epoch())          # 1
    print('block 1:', volume.read_blocks([1])[0][0],  # 0xa1
          'block 3:', volume.read_blocks([3])[0][0])  # 0xa3
    volume.write_block(5, bytes([0x55]) * BLOCK)     # ordinary service continues
```

For the pause/reject/retry choreography (writes at `prepared`,
`RollbackProtected`, retry at `published`), the SIGKILL-with-pipe barrier and
archive removal, the corrupt-parent `CorruptBackup` check and the state-directory
growth audit, run `python3 -u -B -I test_rollback.py`; the in-process walkthrough
is `rollback_demo.py` and the fast contract tests are `test_rollback_unit.py`.

## Running the tests and demos

```sh
python3 -B -m unittest -v          # legacy + managed + rescue + adoption tests
python3 -B demo.py                 # original single-file walkthrough
python3 -u -B -I managed_demo.py   # enable, fill budget, reclaim, continue
python3 -u -B -I rescue_demo.py    # offline rescue export/restore walkthrough
python3 -u -B -I adopt_demo.py     # verified adoption from a damaged archive
python3 -u -B -I acceptance.py     # multi-process reclamation acceptance
python3 -u -B -I test_rescue.py    # full rescue acceptance scenarios
python3 -u -B -I test_kill.py      # SIGKILL fault-domain checks
python3 -u -B -I test_limits.py    # 128-point and two-restore ceilings
python3 -u -B -I test_live.py      # online capture acceptance (incl. SIGKILL)
python3 -u -B -I live_demo.py      # live write admission walkthrough
python3 -u -B -I test_rollback.py  # block-device rollback acceptance (refusal/retry/SIGKILL)
python3 -B -m unittest test_rollback_unit -v  # rollback contract and recovery unit tests
python3 -u -B -I rollback_demo.py  # minimal file-device rollback walkthrough
```

Original demo output:

```text
delta_blocks=1 pruned=('discard',) bad_retention_rejected=True restored=(8192, 'A', 'C')
```
