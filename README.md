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

## Running the tests and demos

```sh
python3 -B -m unittest -v          # legacy + managed unit tests
python3 -B demo.py                 # original single-file walkthrough
python3 -u -B -I managed_demo.py   # enable, fill budget, reclaim, continue
python3 -u -B -I acceptance.py     # multi-process reclamation acceptance
python3 -u -B -I test_kill.py      # SIGKILL fault-domain checks
python3 -u -B -I test_limits.py    # 128-point and two-restore ceilings
```

Original demo output:

```text
delta_blocks=1 pruned=('discard',) bad_retention_rejected=True restored=(8192, 'A', 'C')
```
