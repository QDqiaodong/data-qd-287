import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from archive import Archive, BLOCK, CorruptBackup
from demo import exercise


class BackupTests(unittest.TestCase):
    def test_incremental_restore_after_prune(self):
        with TemporaryDirectory() as temp:
            self.assertEqual(exercise(Path(temp)), (1, ('discard',), True, (8192, 'A', 'C')))

    def test_shrink_then_extend_and_reject_corrupt_ancestor(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / 'image.bin'
            archive = Archive(root / 'archive.db')
            source.write_bytes(b'A' * (BLOCK + 3))
            archive.capture('base', source)
            source.write_bytes(b'A' * 3)
            archive.capture('small', source, parent='base')
            source.write_bytes(b'A' * 3 + b'\0' * BLOCK)
            archive.capture('new', source, parent='small')
            archive.restore('new', root / 'ok.bin')
            self.assertEqual((root / 'ok.bin').read_bytes(), source.read_bytes())
            with closing(sqlite3.connect(archive.path)) as db, db:
                db.execute('UPDATE blocks SET contents=? WHERE name=? AND idx=0', (b'X'*BLOCK, 'base'))
            with self.assertRaises(CorruptBackup):
                archive.restore('new', root / 'bad.bin')
            self.assertFalse((root / 'bad.bin').exists())
