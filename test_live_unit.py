"""Small unit checks for the live image; acceptance lives in test_live.py."""
import signal
import tempfile
import unittest
from pathlib import Path

from test_live import make_live, seeded_blocks, spawn_capture, usage, wait_paused
from archive import LiveImage, BLOCK, SnapshotFull


class LiveImageUnitTests(unittest.TestCase):
    def test_create_reopen_read_write_and_validation(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            blocks = seeded_blocks(8)
            live = make_live(root, blocks, 'u')
            self.assertEqual(live.read_blocks(list(range(8))), tuple(blocks))
            self.assertEqual(len(live.read_blocks([3])), 1)
            self.assertIsNone(live.snapshot_usage())
            self.assertEqual(live.write_blocks([(3, b'Z' * BLOCK)]), 1)
            self.assertEqual(live.read_blocks([3])[0], b'Z' * BLOCK)
            for bad in ([], [0] * 17, [0, 0], [True], [-1], [8], ['x']):
                with self.assertRaises(ValueError):
                    live.read_blocks(bad)
            for bad in ([], [(0, b'x')] * 17, [(0, b'x' * BLOCK), (0, b'y' * BLOCK)],
                        [(True, b'x' * BLOCK)], [(0, b'x' * (BLOCK - 1))],
                        [(0, bytearray(BLOCK))], [0]):
                with self.assertRaises(ValueError):
                    live.write_blocks(bad)
            self.assertIsNone(LiveImage(live.path).snapshot_usage())

    def test_reopen_and_creation_errors(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            source = root / 'src.bin'
            source.write_bytes(b'A' * BLOCK)
            live = LiveImage.create(root / 'one', source)
            with self.assertRaises(FileExistsError):
                LiveImage.create(root / 'one', source)
            with self.assertRaises(FileNotFoundError):
                LiveImage(root / 'missing')
            source.write_bytes(b'A' * (BLOCK + 1))
            with self.assertRaises(ValueError):
                LiveImage.create(root / 'partial', source)

    def test_owner_death_releases_budget(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            blocks = seeded_blocks(8)
            live = make_live(root, blocks, 'u')
            capture = spawn_capture(live, root / 'u.db', 'p', 4, pauses='0')
            self.assertEqual(wait_paused(capture)['event'], 'paused')
            self.assertEqual(usage(live), (0, 8, 0, 4))
            capture.send_signal(signal.SIGKILL)
            capture.wait()
            self.assertIsNone(LiveImage(live.path).snapshot_usage())
            self.assertEqual(LiveImage(live.path).read_blocks([1]), (blocks[1],))


if __name__ == '__main__':
    unittest.main()
