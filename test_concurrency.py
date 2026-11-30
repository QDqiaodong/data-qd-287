import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from archive import Archive, BLOCK


def make_image(seed, size=128 * 1024):
    return bytes(((seed * 31 + i * 7) % 251 + 1) for i in range(size))


class ConcurrencyTests(unittest.TestCase):
    def setUp(self):
        self._td = TemporaryDirectory()
        self.root = Path(self._td.name)
        self.db = self.root / 'archive.db'
        self.source = self.root / 'image.bin'
        self.archive = Archive(self.db, capture_limit=50 * 10 ** 6)
        for seed in range(4):
            self.source.write_bytes(make_image(seed + 1))
            self.archive.capture('p%d' % seed, self.source)

    def tearDown(self):
        self._td.cleanup()

    def test_capture_during_prepared_phase_commits_and_is_protected(self):
        errors = []
        committed = threading.Event()

        def hook(phase):
            if phase == 'prepared':
                # A capture from another Archive must commit while maintenance
                # is paused at the prepared hook (the maintenance lock is free).
                try:
                    late = bytearray(make_image(2))
                    late[:BLOCK] = make_image(50)[:BLOCK]
                    self.source.write_bytes(bytes(late))
                    changed = Archive(self.db).capture('late', self.source, parent='p2')
                    if changed < 1:
                        errors.append('late capture changed no blocks')
                except Exception as exc:  # pragma: no cover - surfaced below
                    errors.append(exc)
                committed.set()

        removed = self.archive.reclaim(['p0'], phase_hook=hook)
        self.assertTrue(committed.wait(5))
        self.assertEqual(errors, [])
        # The late point and its ancestor p2 survive even though p2 was not in
        # the retain list: late captures after preparation are auto-protected.
        Archive(self.db).restore('late', self.root / 'late.bin')
        Archive(self.db).restore('p2', self.root / 'p2.bin')
        self.assertNotIn('late', removed)
        self.assertNotIn('p2', removed)

    def test_reader_pinned_before_publication_completes_after_it(self):
        snapshot_reached = threading.Event()
        release_reader = threading.Event()
        restore_error = []

        def restore_old():
            try:
                Archive(self.db).restore(
                    'p1', self.root / 'p1.bin',
                    on_snapshot=lambda: (snapshot_reached.set(),
                                         release_reader.wait(5)))
            except Exception as exc:  # pragma: no cover
                restore_error.append(exc)

        reader = threading.Thread(target=restore_old)
        reader.start()
        self.assertTrue(snapshot_reached.wait(5))

        def hook(phase):
            return None

        # p1 is not retained, yet the already-started reader must finish it.
        removed = self.archive.reclaim(['p0'], phase_hook=hook)
        self.assertIn('p1', removed)
        release_reader.set()
        reader.join(5)
        self.assertFalse(reader.is_alive())
        self.assertEqual(restore_error, [])
        self.assertEqual((self.root / 'p1.bin').read_bytes(), make_image(2))
        # A new restore after publication cannot see the removed point.
        with self.assertRaises(KeyError):
            Archive(self.db).restore('p1', self.root / 'p1-again.bin')


if __name__ == '__main__':
    unittest.main()
