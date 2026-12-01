import hashlib
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from archive import (Archive, AdoptionRejected, BLOCK, MAX_ADOPT_BYTES,
                     CorruptBackup)


def block(seed):
    state = (seed * 0x9E3779B97F4A7C15 + 7) & 0xFFFFFFFFFFFFFFFF
    out = bytearray(BLOCK)
    for pos in range(BLOCK):
        state = (state * 6364136223846793005 + 1442695040888963407) \
            & 0xFFFFFFFFFFFFFFFF
        out[pos] = (state >> 33) & 0xFF
    return bytes(out)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def blob_total(path):
    with closing(sqlite3.connect(path)) as db:
        table = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='blocks'"
        ).fetchone()
        if table is None:
            return 0
        return db.execute(
            'SELECT COALESCE(SUM(LENGTH(contents)),0) FROM blocks').fetchone()[0]


class AdoptVerifiedTests(unittest.TestCase):
    def setUp(self):
        self._td = TemporaryDirectory()
        self.root = Path(self._td.name)
        self.src_path = self.root / 'src.db'
        self.dst_path = self.root / 'dst.db'
        self.source = Archive(self.src_path)
        self.dest = Archive(self.dst_path)

    def tearDown(self):
        self._td.cleanup()

    def _capture(self, archive, name, data, parent=None):
        path = self.root / ('img-%s.bin' % name)
        path.write_bytes(data)
        archive.capture(name, path, parent=parent)

    def _healthy_pair(self):
        base = block(1) + block(2)
        self._capture(self.source, 'base', base)
        child = block(1) + block(9)
        self._capture(self.source, 'child', child, parent='base')
        seed = block(5) + block(2)
        self._capture(self.dest, 'seed', seed)
        return base, child, seed

    def test_happy_path_full_points_and_return_value(self):
        # No block of the source images exists at the destination, so even the
        # cheapest layout must write every uncompressed image byte.
        base = block(11) + block(12)
        self._capture(self.source, 'base', base)
        child = block(13) + block(14)
        self._capture(self.source, 'child', child, parent='base')
        seed = block(15) + block(16)
        self._capture(self.dest, 'seed', seed)
        points, added = self.dest.adopt_verified(
            self.source, ['base', 'child'], payload_limit=MAX_ADOPT_BYTES)
        self.assertEqual(points, (('base', digest(base)),
                                  ('child', digest(child))))
        self.assertEqual(added, len(base) + len(child))
        target = self.root / 'out-child.bin'
        self.dest.restore('child', target)
        self.assertEqual(target.read_bytes(), child)
        # Original destination point survives and remains restorable.
        self.dest.restore('seed', self.root / 'out-seed.bin')

    def test_incremental_layout_shares_blocks_inside_batch(self):
        base = block(1) + block(2) + block(3)
        self._capture(self.source, 'base', base)
        child = block(1) + block(9) + block(3)
        self._capture(self.source, 'child', child, parent='base')
        points, added = self.dest.adopt_verified(
            self.source, ['base', 'child'], payload_limit=MAX_ADOPT_BYTES)
        self.assertEqual([n for n, _ in points], ['base', 'child'])
        # Cheapest layout: base full (3 blocks), child only its changed block.
        self.assertEqual(added, 4 * BLOCK)
        self.dest.restore('child', self.root / 'c.bin')
        self.assertEqual((self.root / 'c.bin').read_bytes(), child)

    def test_short_tail_block_billed_by_true_length(self):
        data = block(1) + b'\x07' * 83
        self._capture(self.source, 'tail', data)
        _points, added = self.dest.adopt_verified(
            self.source, ['tail'], payload_limit=MAX_ADOPT_BYTES)
        self.assertEqual(added, BLOCK + 83)
        self.dest.restore('tail', self.root / 'tail.bin')
        self.assertEqual((self.root / 'tail.bin').read_bytes(), data)

    def test_truncated_ancestor_block_repaired_by_descendant(self):
        base = block(1) + block(2)
        self._capture(self.source, 'base', base)
        child = block(7) + block(2)
        self._capture(self.source, 'child', child, parent='base')
        # Damage base: truncate its first block row to a 97-byte prefix.
        with closing(sqlite3.connect(self.src_path)) as db, db:
            db.execute("UPDATE blocks SET contents=SUBSTR(contents,1,97) "
                       "WHERE name='base' AND idx=0")
        # Ordinary restore still rejects layer by layer.
        with self.assertRaises(CorruptBackup):
            self.source.restore('child', self.root / 'bad.bin')
        # Adoption tolerates the damaged ancestor: child fully overwrites the
        # unknown region, so its final image is provably complete.
        points, added = self.dest.adopt_verified(
            self.source, ['child'], payload_limit=MAX_ADOPT_BYTES)
        self.assertEqual(points, (('child', digest(child)),))
        self.assertEqual(added, len(child))
        self.dest.restore('child', self.root / 'good.bin')
        self.assertEqual((self.root / 'good.bin').read_bytes(), child)

    def test_unverified_when_unknown_bytes_remain(self):
        base = block(1) + block(2)
        self._capture(self.source, 'base', base)
        child = block(7) + block(2)
        self._capture(self.source, 'child', child, parent='base')
        with closing(sqlite3.connect(self.src_path)) as db, db:
            # Child's own block row loses its suffix and nothing repairs it.
            db.execute("UPDATE blocks SET contents=SUBSTR(contents,1,10) "
                       "WHERE name='child' AND idx=0")
        before = blob_total(self.dst_path)
        with self.assertRaises(AdoptionRejected) as ctx:
            self.dest.adopt_verified(self.source, ['child'],
                                     payload_limit=MAX_ADOPT_BYTES)
        self.assertEqual(ctx.exception.reason, 'unverified_point')
        self.assertEqual(ctx.exception.name, 'child')
        self.assertEqual(blob_total(self.dst_path), before)

    def test_dirty_full_block_under_descendant_is_unverified(self):
        base = block(1) + block(2)
        self._capture(self.source, 'base', base)
        # Point whose block 0 stays inherited from base; flip base bytes.
        with closing(sqlite3.connect(self.src_path)) as db, db:
            db.execute("UPDATE blocks SET contents=? "
                       "WHERE name='base' AND idx=0",
                       (bytes(b ^ 0xFF for b in block(1)),))
        with self.assertRaises(AdoptionRejected) as ctx:
            self.dest.adopt_verified(self.source, ['base'],
                                     payload_limit=MAX_ADOPT_BYTES)
        self.assertEqual((ctx.exception.reason, ctx.exception.name),
                         ('unverified_point', 'base'))

    def test_dirty_ancestor_repaired_by_descendant_and_cheapest_layout(self):
        base = block(1) + block(2)
        self._capture(self.source, 'base', base)
        child = block(7) + block(2)
        self._capture(self.source, 'child', child, parent='base')
        sib = block(9) + block(2)
        self._capture(self.source, 'sib', sib)
        # A destination point identical to sib: adopting sib then costs zero
        # new bytes, and child can chain under it sharing its second block.
        self._capture(self.dest, 'seedlike', sib)
        with closing(sqlite3.connect(self.src_path)) as db, db:
            db.execute("UPDATE blocks SET contents=? "
                       "WHERE name='base' AND idx=0",
                       (bytes(b ^ 0x01 for b in block(1)),))
        _points, added = self.dest.adopt_verified(
            self.source, ['child', 'sib'], payload_limit=MAX_ADOPT_BYTES)
        # sib: 0 new BLOB bytes; child: only its changed first block.
        self.assertEqual(added, BLOCK)
        for name, data in (('child', child), ('sib', sib)):
            self.dest.restore(name, self.root / ('%s.bin' % name))
            self.assertEqual(
                (self.root / ('%s.bin' % name)).read_bytes(), data)

    def test_missing_point_reason(self):
        with self.assertRaises(AdoptionRejected) as ctx:
            self.dest.adopt_verified(self.source, ['ghost'],
                                     payload_limit=MAX_ADOPT_BYTES)
        self.assertEqual((ctx.exception.reason, ctx.exception.name),
                         ('missing_point', 'ghost'))

    def test_nonexistent_source_database_is_missing_point(self):
        nowhere = Archive(self.root / 'never-created.db')
        with self.assertRaises(AdoptionRejected) as ctx:
            self.dest.adopt_verified(nowhere, ['p'],
                                     payload_limit=MAX_ADOPT_BYTES)
        self.assertEqual((ctx.exception.reason, ctx.exception.name),
                         ('missing_point', 'p'))

    def test_source_archive_is_never_modified(self):
        self._healthy_pair()
        entries_before = sorted(p.name for p in self.src_path.parent.iterdir())
        size_before = self.src_path.stat().st_size
        mtime_before = self.src_path.stat().st_mtime_ns
        self.dest.adopt_verified(self.source, ['base', 'child'],
                                 payload_limit=MAX_ADOPT_BYTES)
        self.assertEqual(
            sorted(p.name for p in self.src_path.parent.iterdir()),
            entries_before)
        self.assertEqual(self.src_path.stat().st_size, size_before)
        self.assertEqual(self.src_path.stat().st_mtime_ns, mtime_before)

    def test_name_exists_checked_before_source_verification_and_budget(self):
        self._healthy_pair()
        # Even with an impossible zero budget, the name conflict wins.
        with self.assertRaises(AdoptionRejected) as ctx:
            self.dest.adopt_verified(self.source, ['seed'], payload_limit=0)
        self.assertEqual((ctx.exception.reason, ctx.exception.name),
                         ('name_exists', 'seed'))

    def test_payload_limit_reason_and_atomic_rollback(self):
        self._healthy_pair()
        before = blob_total(self.dst_path)
        with self.assertRaises(AdoptionRejected) as ctx:
            self.dest.adopt_verified(
                self.source, ['base', 'child'], payload_limit=BLOCK)
        self.assertEqual((ctx.exception.reason, ctx.exception.name),
                         ('payload_limit', None))
        self.assertEqual(blob_total(self.dst_path), before)
        with closing(sqlite3.connect(self.dst_path)) as db:
            names = {r[0] for r in db.execute('SELECT name FROM point')}
        self.assertEqual(names, {'seed'})

    def test_limit_boundary_equality_fits(self):
        data = block(1)
        self._capture(self.source, 'p', data)
        _points, added = self.dest.adopt_verified(
            self.source, ['p'], payload_limit=BLOCK)
        self.assertEqual(added, BLOCK)

    def test_source_may_be_managed_archive(self):
        managed_path = self.root / 'managed'
        managed = Archive(managed_path, capture_limit=10 * 1024 * 1024)
        data = block(3) + block(4)
        img = self.root / 'm.img'
        img.write_bytes(data)
        managed.capture('mp', img)
        points, added = self.dest.adopt_verified(
            managed, ['mp'], payload_limit=MAX_ADOPT_BYTES)
        self.assertEqual(points, (('mp', digest(data)),))
        self.assertEqual(added, len(data))

    def test_managed_destination_rejected(self):
        managed_dst = Archive(self.root / 'mdst',
                              capture_limit=10 * 1024 * 1024)
        with self.assertRaises(ValueError):
            managed_dst.adopt_verified(self.source, ['x'],
                                       payload_limit=MAX_ADOPT_BYTES)

    def test_same_archive_rejected(self):
        with self.assertRaises(ValueError):
            self.dest.adopt_verified(self.dest, ['x'],
                                     payload_limit=MAX_ADOPT_BYTES)

    def test_parameter_validation(self):
        def expect_value_error(**kwargs):
            with self.assertRaises(ValueError):
                self.dest.adopt_verified(self.source, ['p'], **kwargs)

        expect_value_error(payload_limit=True)
        expect_value_error(payload_limit=-1)
        expect_value_error(payload_limit=MAX_ADOPT_BYTES + 1)
        for bad_names in ([], tuple(['n%d' % i for i in range(9)]),
                          [''], ['x' * 129], 'p', ['p', 'p']):
            with self.assertRaises(ValueError):
                self.dest.adopt_verified(self.source, bad_names,
                                         payload_limit=MAX_ADOPT_BYTES)
        with self.assertRaises(ValueError):
            self.dest.adopt_verified('not-an-archive', ['p'],
                                     payload_limit=MAX_ADOPT_BYTES)

    def test_adopted_points_support_capture_and_prune_after_reopen(self):
        base, child, _seed = self._healthy_pair()
        self.dest.adopt_verified(self.source, ['base', 'child'],
                                 payload_limit=MAX_ADOPT_BYTES)
        reopened = Archive(self.dst_path)
        nxt = block(1) + block(9)
        img = self.root / 'nxt.img'
        img.write_bytes(nxt)
        changed = reopened.capture('nxt', img, parent='child')
        self.assertEqual(changed, 0)
        # An unrelated point is outside the retained closure and is pruned;
        # the retained chain itself stays fully restorable regardless of the
        # internal parent layout chosen at adoption time.
        extra_img = self.root / 'extra.img'
        extra_img.write_bytes(block(77))
        reopened.capture('unrelated', extra_img)
        removed = reopened.prune(['nxt'])
        self.assertEqual(removed, ('unrelated',))
        reopened.restore('nxt', self.root / 'nxt.bin')
        self.assertEqual((self.root / 'nxt.bin').read_bytes(), nxt)
        with self.assertRaises(KeyError):
            reopened.restore('unrelated', self.root / 'u.bin')

    def test_empty_image_point_can_be_adopted(self):
        img = self.root / 'empty.img'
        img.write_bytes(b'')
        self.source.capture('empty', img)
        points, added = self.dest.adopt_verified(
            self.source, ['empty'], payload_limit=0)
        self.assertEqual(points, (('empty', digest(b'')),))
        self.assertEqual(added, 0)
        self.dest.restore('empty', self.root / 'empty.out')
        self.assertEqual((self.root / 'empty.out').read_bytes(), b'')


if __name__ == '__main__':
    unittest.main()
