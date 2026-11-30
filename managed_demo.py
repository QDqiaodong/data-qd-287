"""Runnable managed-mode example: enable, fill the budget, reclaim, continue."""
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from archive import Archive, CaptureFull, reserve_for  # noqa: E402

KIB = 1024
BLOCK = 4096


def image(seed, size=128 * KIB):
    return bytes(((seed * 31 + i * 7) % 251 + 1) for i in range(size))


def main():
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        source = root / 'volume.bin'
        db_path = root / 'archive.db'

        # 1. A normal legacy archive is used first.
        legacy = Archive(db_path)
        source.write_bytes(image(1))
        legacy.capture('base', source)
        legacy_bytes = db_path.stat().st_size
        print('legacy archive: %d bytes' % legacy_bytes)

        # 2. Enable managed mode with a deliberately tight budget.
        limit = legacy_bytes + 256 * KIB
        archive = Archive(db_path, capture_limit=limit)
        print('managed limit: %d bytes, current usage: %d bytes'
              % (limit, archive.storage_bytes()))

        # 3. Add points until the budget rejects a capture cleanly.
        seed = 2
        while True:
            source.write_bytes(image(seed))
            try:
                archive.capture('point-%d' % seed, source)
                seed += 1
            except CaptureFull as full:
                print('CaptureFull: used=%d reserve=%d limit=%d'
                      % (full.used_bytes, full.reserve_bytes, full.limit))
                break

        # 4. Reclaim to a single retained point; the file is compacted.
        before = archive.storage_bytes()
        removed = archive.reclaim(['base'])
        after = archive.storage_bytes()
        print('reclaim removed %s; physical usage %d -> %d bytes'
              % (removed, before, after))

        # 5. The identical capture now fits and commits.
        source.write_bytes(image(seed))
        changed = archive.capture('point-%d' % seed, source)
        print('retry capture succeeded, changed blocks=%d' % changed)

        # 6. Reopen and restore the new point byte-for-byte.
        target = root / 'restored.bin'
        Archive(db_path).restore('point-%d' % seed, target)
        print('restore matches source:', target.read_bytes() == image(seed))
        print('reservation for a 512 KiB image would be:',
              reserve_for(512 * KIB), 'bytes')


if __name__ == '__main__':
    main()
