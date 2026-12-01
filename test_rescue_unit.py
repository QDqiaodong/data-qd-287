import hashlib
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from archive import (Archive, BLOCK, RescueTooLarge, RescueUnavailable,
                     restore_rescue)


def block(seed):
    state = seed & 0xFFFFFFFFFFFFFFFF
    out = bytearray(BLOCK)
    for pos in range(BLOCK):
        state = (state * 6364136223846793005 + 1442695040888963407) & 0xFFFFFFFFFFFFFFFF
        out[pos] = (state >> 33) & 0xFF
    return bytes(out)


class RescueTests(unittest.TestCase):
    def setUp(self):
        self._td = TemporaryDirectory()
        self.root = Path(self._td.name)
        self.reference = self.root / 'reference.bin'
        with open(self.reference, 'wb') as handle:
            for index in range(32):
                handle.write(block(index + 100))
        self.db = self.root / 'archive.db'
        self.archive = Archive(self.db, capture_limit=10 * 1024 * 1024)
        self.source = self.root / 'image.bin'

    def tearDown(self):
        self._td.cleanup()

    def _capture(self, data, name='point'):
        self.source.write_bytes(data)
        self.archive.capture(name, self.source)
        return hashlib.sha256(data).hexdigest()

    def _reader(self, log, *, bad=(), wrong=(), limit_refs=None):
        def read_reference(index, length):
            log.append((index, length))
            with open(self.reference, 'rb') as handle:
                handle.seek(index * BLOCK)
                data = handle.read(length)
            if index in bad:
                raise OSError('block %d dead' % index)
            if index in wrong:
                return bytes((b ^ 0x01) for b in data)
            return data
        return read_reference

    def test_round_trip_with_reordered_and_duplicated_blocks(self):
        data = b''.join([block(i) for i in range(108, 100, -1)] +
                        [block(105), b'Q' * BLOCK])
        digest = self._capture(data)
        bundle = self.root / 'r.bin'
        got_digest, packed = self.archive.export_rescue(
            'point', self.reference, bundle, byte_limit=32 * 1024)
        self.assertEqual(got_digest, digest)
        self.assertLessEqual(packed, 32 * 1024)
        log = []
        target = self.root / 'out.bin'
        size = restore_rescue(
            bundle, target, expected_name='point', expected_sha256=digest,
            read_reference=self._reader(log), read_limit=32 * BLOCK)
        self.assertEqual(size, len(data))
        self.assertEqual(target.read_bytes(), data)
        # The duplicated block number is read only once.
        indices = [idx for idx, _ in log]
        self.assertEqual(len(indices), len(set(indices)))

    def test_empty_image_needs_no_reference_reads(self):
        digest = self._capture(b'')
        bundle = self.root / 'empty.bin'
        _d, packed = self.archive.export_rescue(
            'point', self.reference, bundle, byte_limit=32 * 1024)
        log = []
        target = self.root / 'empty.out'
        size = restore_rescue(
            bundle, target, expected_name='point', expected_sha256=digest,
            read_reference=self._reader(log), read_limit=0)
        self.assertEqual(size, 0)
        self.assertEqual(target.read_bytes(), b'')
        self.assertEqual(log, [])

    def test_short_tail_block_keeps_exact_length(self):
        data = block(100) + b'\x01\x02\x03\x04\x05'
        digest = self._capture(data)
        bundle = self.root / 'tail.bin'
        self.archive.export_rescue('point', self.reference, bundle,
                                   byte_limit=32 * 1024)
        target = self.root / 'tail.out'
        size = restore_rescue(
            bundle, target, expected_name='point', expected_sha256=digest,
            read_reference=self._reader([]), read_limit=32 * BLOCK)
        self.assertEqual(size, len(data))
        self.assertEqual(target.read_bytes()[-5:], b'\x01\x02\x03\x04\x05')

    def test_two_bad_blocks_exceed_promise(self):
        data = b''.join(block(i) for i in range(100, 110))
        digest = self._capture(data)
        bundle = self.root / 'two.bin'
        self.archive.export_rescue('point', self.reference, bundle,
                                   byte_limit=32 * 1024)
        log = []
        with self.assertRaises(RescueUnavailable) as ctx:
            restore_rescue(
                bundle, self.root / 'two.out', expected_name='point',
                expected_sha256=digest,
                read_reference=self._reader(log, bad=(2, 7)),
                read_limit=32 * BLOCK)
        self.assertEqual(ctx.exception.reason, 'reference_unusable')
        self.assertFalse((self.root / 'two.out').exists())
        self.assertIn(2, [idx for idx, _ in log])
        self.assertIn(7, [idx for idx, _ in log])

    def test_wrong_content_treated_as_single_failure(self):
        data = b''.join(block(i) for i in range(100, 106))
        digest = self._capture(data)
        bundle = self.root / 'wrong.bin'
        self.archive.export_rescue('point', self.reference, bundle,
                                   byte_limit=32 * 1024)
        log = []
        target = self.root / 'wrong.out'
        restore_rescue(
            bundle, target, expected_name='point', expected_sha256=digest,
            read_reference=self._reader(log, wrong=(3,)),
            read_limit=32 * BLOCK)
        self.assertEqual(target.read_bytes(), data)
        self.assertIn(3, [idx for idx, _ in log])

    def test_read_limit_fires_before_over_budget_request(self):
        data = b''.join(block(i) for i in range(100, 106))
        digest = self._capture(data)
        bundle = self.root / 'rl.bin'
        self.archive.export_rescue('point', self.reference, bundle,
                                   byte_limit=32 * 1024)
        log = []
        with self.assertRaises(RescueUnavailable) as ctx:
            restore_rescue(
                bundle, self.root / 'rl.out', expected_name='point',
                expected_sha256=digest, read_reference=self._reader(log),
                read_limit=3 * BLOCK)
        self.assertEqual(ctx.exception.reason, 'read_limit')
        # Only the requests that fit the allowance were issued.
        self.assertLessEqual(sum(length for _idx, length in log), 3 * BLOCK)
        self.assertFalse((self.root / 'rl.out').exists())

    def test_wrong_name_or_digest_is_zero_read_rejection(self):
        data = block(100)
        digest = self._capture(data)
        bundle = self.root / 'wp.bin'
        self.archive.export_rescue('point', self.reference, bundle,
                                   byte_limit=32 * 1024)
        log = []
        with self.assertRaises(RescueUnavailable) as ctx:
            restore_rescue(
                bundle, self.root / 'wp.out', expected_name='other',
                expected_sha256=digest, read_reference=self._reader(log),
                read_limit=32 * BLOCK)
        self.assertEqual(ctx.exception.reason, 'wrong_point')
        self.assertEqual(log, [])
        log = []
        with self.assertRaises(RescueUnavailable) as ctx:
            restore_rescue(
                bundle, self.root / 'wp2.out', expected_name='point',
                expected_sha256='f' * 64, read_reference=self._reader(log),
                read_limit=32 * BLOCK)
        self.assertEqual(ctx.exception.reason, 'wrong_point')
        self.assertEqual(log, [])

    def test_budget_rejection_leaves_no_target(self):
        self._capture(b'Z' * 8 * BLOCK)
        target = self.root / 'tight.bin'
        with self.assertRaises(RescueTooLarge):
            self.archive.export_rescue('point', self.reference, target,
                                       byte_limit=1)
        self.assertFalse(target.exists())

    def test_parameter_validation(self):
        bundle = self.root / 'p.bin'
        with self.assertRaises(ValueError):
            self.archive.export_rescue('', self.reference, bundle,
                                       byte_limit=1024)
        with self.assertRaises(ValueError):
            self.archive.export_rescue('p', self.reference, bundle,
                                       byte_limit=True)
        with self.assertRaises(ValueError):
            self.archive.export_rescue('p', self.reference, bundle,
                                       byte_limit=0)
        with self.assertRaises(ValueError):
            self.archive.export_rescue('p', self.reference, bundle,
                                       byte_limit=32 * 1024 * 1024 + 1)

    def test_unknown_point_raises_key_error(self):
        with self.assertRaises(KeyError):
            self.archive.export_rescue('ghost', self.reference,
                                       self.root / 'g.bin', byte_limit=1024)

    def test_callback_non_oserror_propagates(self):
        data = block(100)
        digest = self._capture(data)
        bundle = self.root / 'cb.bin'
        self.archive.export_rescue('point', self.reference, bundle,
                                   byte_limit=32 * 1024)

        def boom(index, length):
            raise RuntimeError('not an OSError')

        with self.assertRaises(RuntimeError):
            restore_rescue(
                bundle, self.root / 'cb.out', expected_name='point',
                expected_sha256=digest, read_reference=boom,
                read_limit=32 * BLOCK)
        self.assertFalse((self.root / 'cb.out').exists())

    def test_tampered_bundle_is_value_error(self):
        data = block(100)
        digest = self._capture(data)
        bundle = self.root / 'tamper.bin'
        self.archive.export_rescue('point', self.reference, bundle,
                                   byte_limit=32 * 1024)
        raw = bytearray(bundle.read_bytes())
        raw[-1] ^= 0xFF
        bundle.write_bytes(raw)
        with self.assertRaises(ValueError):
            restore_rescue(
                bundle, self.root / 'tamper.out', expected_name='point',
                expected_sha256=digest,
                read_reference=self._reader([]), read_limit=32 * BLOCK)
        self.assertFalse((self.root / 'tamper.out').exists())

    def test_corrupt_ancestor_blocks_export_even_when_child_covers_block(self):
        import sqlite3
        from contextlib import closing
        from archive import CorruptBackup
        base = block(100) + block(101)
        base_src = self.root / 'base.img'
        base_src.write_bytes(base)
        self.archive.capture('base', base_src)
        child = bytearray(base)
        child[:BLOCK] = b'Z' * BLOCK
        child_src = self.root / 'child.img'
        child_src.write_bytes(child)
        self.archive.capture('child', child_src, parent='base')
        catalog = self.archive._read_state().catalog
        with closing(sqlite3.connect(catalog)) as dbh, dbh:
            dbh.execute('UPDATE blocks SET contents=? WHERE name=? AND idx=1',
                        (b'Q' * BLOCK, 'base'))
        target = self.root / 'no-bundle.bin'
        with self.assertRaises(CorruptBackup):
            self.archive.export_rescue('child', self.reference, target,
                                       byte_limit=32 * 1024 * 1024)
        self.assertFalse(target.exists())

    def test_bundle_declaring_oversized_image_is_value_error(self):
        import json
        import struct
        from archive import (RESCUE_MAGIC, RESCUE_VERSION, _encode_rescue)
        header = {
            'magic': RESCUE_MAGIC.decode('ascii'), 'version': RESCUE_VERSION,
            'name': 'point', 'digest': 'a' * 64,
            'size': 16 * 1024 * 1024 + 1, 'block': BLOCK,
            'entries': [], 'blobs': [], 'parity': [], 'ref_digests': {},
        }
        bogus = self.root / 'bogus.bin'
        bogus.write_bytes(_encode_rescue(header, b''))
        with self.assertRaises(ValueError):
            restore_rescue(
                bogus, self.root / 'bogus.out', expected_name='point',
                expected_sha256='a' * 64,
                read_reference=self._reader([]), read_limit=0)
        self.assertFalse((self.root / 'bogus.out').exists())


if __name__ == '__main__':
    unittest.main()
