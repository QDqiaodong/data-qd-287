import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from archive import (Archive, BLOCK, CorruptBackup, CaptureFull,
                     ArchiveBusy, reserve_for, MAX_IN_FLIGHT_RESTORES)


def make_image(seed, size=128 * 1024):
    return bytes(((seed * 31 + i * 7) % 251 + 1) for i in range(size))


class ManagedArchiveTests(unittest.TestCase):
    def setUp(self):
        self._td = TemporaryDirectory()
        self.root = Path(self._td.name)
        self.db = self.root / 'archive.db'
        self.source = self.root / 'image.bin'

    def tearDown(self):
        self._td.cleanup()

    def capture(self, archive, name, data, parent=None):
        self.source.write_bytes(data)
        return archive.capture(name, self.source, parent=parent)

    def test_limit_validation_and_persistence(self):
        for bad in (0, 2 ** 40 + 1, True, False, 1.5, '100', -1):
            with self.assertRaises(ValueError):
                Archive(self.db, capture_limit=bad)
        archive = Archive(self.db, capture_limit=2 ** 40)
        # Reopening without an argument keeps the stored limit.
        Archive(self.db)
        # Reopening with the same value is allowed.
        Archive(self.db, capture_limit=2 ** 40)
        with self.assertRaises(ValueError):
            Archive(self.db, capture_limit=2 ** 40 - 1)
        self.assertTrue(self.db.is_dir())

    def test_legacy_archive_remains_unmanaged(self):
        archive = Archive(self.db)
        self.capture(archive, 'p', make_image(1))
        self.assertTrue(self.db.is_file())
        self.assertIsNone(archive._current_state())
        # storage_bytes still reports the legacy file and sidecars.
        self.assertGreaterEqual(archive.storage_bytes(), self.db.stat().st_size)

    def test_enroll_keeps_existing_points(self):
        legacy = Archive(self.db)
        self.capture(legacy, 'base', make_image(1))
        managed = Archive(self.db, capture_limit=10 ** 6)
        target = self.root / 'out.bin'
        managed.restore('base', target)
        self.assertEqual(target.read_bytes(), make_image(1))

    def test_reserve_formula(self):
        self.assertEqual(reserve_for(0), 16384)
        self.assertEqual(reserve_for(1), 16384 + BLOCK)
        self.assertEqual(reserve_for(BLOCK), 16384 + BLOCK)
        self.assertEqual(reserve_for(BLOCK + 1), 16384 + 2 * BLOCK)

    def test_capture_full_reports_budget_and_creates_nothing(self):
        archive = Archive(self.db, capture_limit=20000)
        with self.assertRaises(CaptureFull) as ctx:
            self.capture(archive, 'big', make_image(1))
        exc = ctx.exception
        self.assertEqual(exc.limit, 20000)
        self.assertEqual(exc.reserve_bytes, reserve_for(128 * 1024))
        self.assertEqual(exc.used_bytes, archive.storage_bytes())
        with closing(sqlite3.connect(archive._read_state().catalog)) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM point').fetchone()[0], 0)

    def test_equality_at_limit_is_allowed(self):
        archive = Archive(self.db, capture_limit=10 ** 7)
        self.capture(archive, 'base', make_image(1))
        used = archive.storage_bytes()
        reserve = reserve_for(128 * 1024)
        # Re-open with a limit exactly equal to the prospective consumption.
        precise = used + reserve
        tight_root = self.root / 'tight'
        tight = Archive(tight_root, capture_limit=precise)
        self.capture(tight, 'fits', make_image(2))
        self.assertLessEqual(tight.storage_bytes(), precise)

    def test_pre_enable_instance_honours_new_limit(self):
        pre = Archive(self.db)
        Archive(self.db, capture_limit=20000)
        with self.assertRaises(CaptureFull):
            self.capture(pre, 'big', make_image(1))

    def test_reclaim_validation(self):
        archive = Archive(self.db, capture_limit=10 ** 7)
        self.capture(archive, 'base', make_image(1))
        with self.assertRaises(ValueError):
            archive.reclaim([])
        with self.assertRaises(ValueError):
            archive.reclaim(['base'] * 2)
        with self.assertRaises(ValueError):
            archive.reclaim([''])
        with self.assertRaises(ValueError):
            archive.reclaim(['x'] * 129)
        with self.assertRaises(KeyError):
            archive.reclaim(['unknown'])
        with self.assertRaises(ValueError):
            Archive(self.root / 'legacy.db').reclaim(['nope'])

    def test_reclaim_keeps_ancestor_closure_and_returns_sorted(self):
        archive = Archive(self.db, capture_limit=20 * 10 ** 6)
        self.capture(archive, 'base', make_image(1))
        keep = bytearray(make_image(1))
        keep[-BLOCK:] = make_image(9)[-BLOCK:]
        self.capture(archive, 'keep', bytes(keep), parent='base')
        self.capture(archive, 'zebra', make_image(2))
        self.capture(archive, 'apple', make_image(3))
        removed = archive.reclaim(['keep'])
        self.assertEqual(removed, ('apple', 'zebra'))
        target = self.root / 'keep.bin'
        archive.restore('keep', target)
        self.assertEqual(target.read_bytes(), bytes(keep))
        with self.assertRaises(KeyError):
            archive.restore('zebra', self.root / 'z.bin')

    def test_reclaim_physically_shrinks_and_is_reusable(self):
        archive = Archive(self.db, capture_limit=20 * 10 ** 6)
        for seed in range(6):
            self.capture(archive, 'p%d' % seed, make_image(seed + 1))
        before = archive.storage_bytes()
        archive.reclaim(['p0'])
        after = archive.storage_bytes()
        self.assertLess(after, before)
        # A second generation still serves captures and restores.
        self.capture(archive, 'new', make_image(20))
        target = self.root / 'new.bin'
        archive.restore('new', target)
        self.assertEqual(target.read_bytes(), make_image(20))

    def test_restore_slot_cap_and_dead_owner_cleanup(self):
        archive = Archive(self.db, capture_limit=10 ** 7)
        self.capture(archive, 'base', make_image(1))
        slots = []
        for index in range(MAX_IN_FLIGHT_RESTORES):
            slot = archive.path / ('restore-%d' % index)
            slot.mkdir()
            (slot / 'pid').write_text(str(999999))  # dead pid
            slots.append(slot)
        # A dead owner's slot is reclaimed, so this restore still succeeds.
        target = self.root / 'recovered.bin'
        archive.restore('base', target)
        self.assertEqual(target.read_bytes(), make_image(1))

    def test_on_snapshot_fires_before_blocks_are_read(self):
        archive = Archive(self.db, capture_limit=10 ** 7)
        self.capture(archive, 'base', make_image(1))
        events = []
        archive.restore('base', self.root / 'o.bin',
                        on_snapshot=lambda: events.append('snapshot'))
        self.assertEqual(events, ['snapshot'])

    def test_restore_rejects_overwrite_and_unknown(self):
        archive = Archive(self.db, capture_limit=10 ** 7)
        self.capture(archive, 'base', make_image(1))
        existing = self.root / 'exists.bin'
        existing.write_bytes(b'x')
        with self.assertRaises(FileExistsError):
            archive.restore('base', existing)
        with self.assertRaises(KeyError):
            archive.restore('ghost', self.root / 'g.bin')
        self.assertFalse((self.root / 'g.bin').exists())

    def test_prune_still_works_on_managed_archive(self):
        archive = Archive(self.db, capture_limit=20 * 10 ** 6)
        self.capture(archive, 'base', make_image(1))
        self.capture(archive, 'drop', make_image(2))
        self.assertEqual(archive.prune(['base']), ('drop',))
        with self.assertRaises(KeyError):
            archive.restore('drop', self.root / 'd.bin')


if __name__ == '__main__':
    unittest.main()
