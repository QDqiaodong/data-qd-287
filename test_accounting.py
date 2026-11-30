import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from archive import Archive, BLOCK


def make_image(seed, size=128 * 1024):
    return bytes(((seed * 31 + i * 7) % 251 + 1) for i in range(size))


class AccountingTests(unittest.TestCase):
    def setUp(self):
        self._td = TemporaryDirectory()
        self.root = Path(self._td.name)
        self.db = self.root / 'archive.db'
        self.source = self.root / 'image.bin'
        self.archive = Archive(self.db, capture_limit=50 * 10 ** 6)

    def tearDown(self):
        self._td.cleanup()

    def test_hardlinked_entity_counted_once(self):
        self.source.write_bytes(make_image(1))
        self.archive.capture('p', self.source)
        baseline = self.archive.storage_bytes()
        catalog = self.archive._read_state().catalog
        # A second directory entry for the same inode must not double-count.
        os.link(catalog, catalog.parent / 'catalog-alias.db')
        self.assertEqual(self.archive.storage_bytes(), baseline)

    def test_measure_walks_only_regular_files(self):
        self.source.write_bytes(make_image(1))
        self.archive.capture('p', self.source)
        before = self.archive.storage_bytes()
        # Non-regular and non-archive temp files outside the managed root are
        # never part of the sum.
        fifo = self.root / 'outside.fifo'
        os.mkfifo(fifo)
        self.assertEqual(self.archive.storage_bytes(), before)
        fifo.unlink()

    def test_deleted_but_open_generation_still_billed(self):
        for seed in range(4):
            self.source.write_bytes(make_image(seed + 1))
            self.archive.capture('p%d' % seed, self.source)
        # Pin generation 0 with a live connection, then publish generation 1.
        pinned = self.archive._read_state().catalog
        handle = open(pinned, 'rb')
        old_size = pinned.stat().st_size
        try:
            self.archive.reclaim(['p0'])
            # The old catalog path should have been moved aside, but its inode
            # stays open and therefore remains billable.
            billed = self.archive.storage_bytes()
            self.assertGreaterEqual(billed, old_size)
        finally:
            handle.close()
        # After the reader exits, a re-measure can drop the retained inode.
        self.archive.storage_bytes()


if __name__ == '__main__':
    unittest.main()
