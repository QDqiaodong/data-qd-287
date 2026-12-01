"""Fast unit tests for RollbackVolume and Archive.rollback_live."""
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from archive import (Archive, ArchiveBusy, BLOCK, CorruptBackup,
                     RollbackProtected, RollbackTooLarge, RollbackVolume)


class MemDevice:
    """In-memory block device with the caller-supplied device contract."""

    def __init__(self, block_count=16, seed=7, device_id='mem-device-1'):
        self.device_id = device_id
        self.block_count = block_count
        self.blocks = [
            bytes(((seed * 31 + i * 7 + j * 3) % 251 + 1)
                  for j in range(BLOCK))
            for i in range(block_count)
        ]
        self.write_count = 0
        self.fail_writes = set()

    def read_block(self, index):
        return self.blocks[index]

    def write_block(self, index, data):
        if index in self.fail_writes:
            raise OSError('simulated device write failure at %d' % index)
        if not isinstance(data, (bytes, bytearray)) or len(data) != BLOCK:
            raise ValueError('bad block payload')
        self.blocks[index] = bytes(data)
        self.write_count += 1


def fill(value):
    return bytes([value]) * BLOCK


def build_archive(root, device, diffs, name='approved', parent='base',
                  limit=None):
    archive = Archive(root / 'archive.db', capture_limit=limit) if limit \
        else Archive(root / 'archive.db')
    base = b''.join(device.blocks)
    (root / 'base.bin').write_bytes(base)
    archive.capture('base', root / 'base.bin')
    image = bytearray(base)
    approved_values = {}
    for index, value in diffs.items():
        image[index * BLOCK:(index + 1) * BLOCK] = value
        approved_values[index] = value
    source = root / (name + '.bin')
    source.write_bytes(bytes(image))
    archive.capture(name, source, parent=parent)
    return archive, approved_values


class RollbackVolumeTests(unittest.TestCase):
    def setUp(self):
        self._td = TemporaryDirectory()
        self.root = Path(self._td.name)
        self.device = MemDevice()

    def tearDown(self):
        self._td.cleanup()

    def test_create_reopen_and_path_errors(self):
        state = self.root / 'state'
        volume = RollbackVolume.create(state, self.device)
        self.assertEqual(volume.epoch(), 0)
        self.assertEqual(volume.block_count, 16)
        with self.assertRaises(FileExistsError):
            RollbackVolume.create(state, self.device)
        with self.assertRaises(FileNotFoundError):
            RollbackVolume(self.root / 'missing', self.device)
        reopened = RollbackVolume(state, self.device)
        self.assertEqual(reopened.epoch(), 0)

    def test_device_identity_mismatch_is_value_error(self):
        state = self.root / 'state'
        RollbackVolume.create(state, self.device)
        other_id = MemDevice(device_id='different-id')
        with self.assertRaises(ValueError):
            RollbackVolume(state, other_id)
        other_count = MemDevice(block_count=8)
        with self.assertRaises(ValueError):
            RollbackVolume(state, other_count)

    def test_device_attributes_validated(self):
        state = self.root / 'bad'
        bad_id = MemDevice(device_id='')
        with self.assertRaises(ValueError):
            RollbackVolume.create(state, bad_id)
        self.assertFalse(state.exists())
        bad_count = MemDevice(block_count=True)  # bool is not a count
        with self.assertRaises(ValueError):
            RollbackVolume.create(self.root / 'bad2', bad_count)
        long_id = MemDevice(device_id='x' * 129)
        with self.assertRaises(ValueError):
            RollbackVolume.create(self.root / 'bad3', long_id)

    def test_read_validation(self):
        volume = RollbackVolume.create(self.root / 'state', self.device)
        for bad in ([], [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14,
                         15, 16], [0, 0], [True], [1.0], [-1], [16],
                     (0, 'x'), '01'):
            with self.assertRaises(ValueError):
                volume.read_blocks(bad)
        self.assertEqual(volume.read_blocks((0,)), (self.device.blocks[0],))

    def test_write_validation(self):
        volume = RollbackVolume.create(self.root / 'state', self.device)
        for index, data in ((True, fill(1)), (1.0, fill(1)), (-1, fill(1)),
                            (16, fill(1)), (0, b'short'), (0, 'x' * BLOCK),
                            (0, None)):
            with self.assertRaises(ValueError):
                volume.write_block(index, data)
        payload = bytearray(fill(0x5A))
        self.assertIsNone(volume.write_block(2, payload))
        self.assertEqual(volume.read_blocks([2])[0], fill(0x5A))

    def test_rollback_basic_and_reopen(self):
        state = self.root / 'state'
        volume = RollbackVolume.create(state, self.device)
        diffs = {2: fill(0xA2), 7: fill(0xA7)}
        archive, approved = build_archive(self.root, self.device, diffs)
        returned = archive.rollback_live('approved', volume,
                                         delta_limit_blocks=2)
        self.assertEqual(returned, 2)
        self.assertEqual(volume.epoch(), 1)
        self.assertEqual(volume.read_blocks([2, 7]),
                         (approved[2], approved[7]))
        self.assertEqual(self.device.blocks[2], approved[2])
        self.assertEqual(self.device.blocks[7], approved[7])
        self.assertEqual(self.device.write_count, 2)
        # Ordinary write after publication persists and does not move epoch.
        volume.write_block(2, fill(0x02))
        self.assertEqual(volume.epoch(), 1)
        fresh = RollbackVolume(state, self.device)
        self.assertEqual(fresh.epoch(), 1)
        self.assertEqual(fresh.read_blocks([2, 7]),
                         (fill(0x02), approved[7]))
        self.assertEqual(fresh.read_blocks([i for i in range(16)]),
                         tuple(self.device.blocks))

    def test_quota_rejection_changes_nothing(self):
        state = self.root / 'state'
        volume = RollbackVolume.create(state, self.device)
        diffs = {1: fill(1), 3: fill(3), 5: fill(5)}
        archive, _ = build_archive(self.root, self.device, diffs)
        with self.assertRaises(RollbackTooLarge) as caught:
            archive.rollback_live('approved', volume, delta_limit_blocks=2)
        self.assertEqual((caught.exception.required_blocks,
                          caught.exception.limit_blocks), (3, 2))
        self.assertEqual(volume.epoch(), 0)
        self.assertEqual(self.device.write_count, 0)
        self.assertEqual(list(state.glob('undo-*.bin')), [])
        # Equality fits.
        self.assertEqual(
            archive.rollback_live('approved', volume, delta_limit_blocks=3), 3)
        self.assertEqual(volume.epoch(), 1)

    def test_empty_delta_returns_zero_without_hooks(self):
        state = self.root / 'state'
        volume = RollbackVolume.create(state, self.device)
        archive, _ = build_archive(self.root, self.device, {})
        calls = []

        def hook(phase):
            calls.append(phase)

        self.assertEqual(
            archive.rollback_live('approved', volume,
                                  delta_limit_blocks=0, phase_hook=hook), 0)
        self.assertEqual(calls, [])
        self.assertEqual(volume.epoch(), 0)
        self.assertEqual(self.device.write_count, 0)

    def test_bad_arguments_and_missing_or_corrupt_point(self):
        state = self.root / 'state'
        volume = RollbackVolume.create(state, self.device)
        archive, _ = build_archive(self.root, self.device, {1: fill(1)})
        with self.assertRaises(ValueError):
            archive.rollback_live('approved', object(),
                                  delta_limit_blocks=2)
        with self.assertRaises(ValueError):
            archive.rollback_live('approved', volume,
                                  delta_limit_blocks=True)
        for limit in (-1, 65, 1.5, '2'):
            with self.assertRaises(ValueError):
                archive.rollback_live('approved', volume,
                                      delta_limit_blocks=limit)
        with self.assertRaises(ValueError):
            archive.rollback_live('', volume, delta_limit_blocks=2)
        with self.assertRaises(KeyError):
            archive.rollback_live('missing', volume, delta_limit_blocks=2)
        # Length mismatch: point image is 16 blocks but device is small.
        small = MemDevice(block_count=4)
        small_state = self.root / 'small-state'
        small_volume = RollbackVolume.create(small_state, small)
        with self.assertRaises(ValueError):
            archive.rollback_live('approved', small_volume,
                                  delta_limit_blocks=2)

    def test_corrupt_parent_raises_corrupt_backup_and_zero_writes(self):
        state = self.root / 'state'
        volume = RollbackVolume.create(state, self.device)
        diffs = {1: fill(0xA1), 3: fill(0xA3)}
        archive, _ = build_archive(self.root, self.device, diffs)
        import sqlite3
        db = sqlite3.connect(str(self.root / 'archive.db'))
        try:
            db.execute('UPDATE blocks SET contents=? WHERE name=? AND idx=?',
                       (b'Z' * BLOCK, 'base', 1))
            db.commit()
        finally:
            db.close()
        with self.assertRaises(CorruptBackup):
            archive.rollback_live('approved', volume, delta_limit_blocks=2)
        self.assertEqual(self.device.write_count, 0)
        self.assertEqual(volume.epoch(), 0)

    def test_protected_window_retry_and_concurrent_busy(self):
        state = self.root / 'state'
        volume = RollbackVolume.create(state, self.device)
        diffs = {1: fill(0xA1), 3: fill(0xA3)}
        archive, approved = build_archive(self.root, self.device, diffs)
        biz = RollbackVolume(state, self.device)

        prepared = threading.Event()
        release_prepared = threading.Event()
        published = threading.Event()
        release_published = threading.Event()
        result = []

        def hook(phase):
            if phase == 'prepared':
                prepared.set()
                self.assertTrue(release_prepared.wait(5))
            else:
                published.set()
                self.assertTrue(release_published.wait(5))

        def worker():
            try:
                result.append(archive.rollback_live(
                    'approved', volume, delta_limit_blocks=2,
                    phase_hook=hook))
            except Exception as exc:  # pragma: no cover
                result.append(exc)

        thread = threading.Thread(target=worker)
        thread.start()
        self.assertTrue(prepared.wait(5))

        with self.assertRaises(ArchiveBusy):
            archive.rollback_live('approved', biz, delta_limit_blocks=2)

        w4 = fill(0x44)
        biz.write_block(4, w4)
        with self.assertRaises(RollbackProtected) as caught:
            biz.write_block(1, fill(0x71))
        self.assertEqual(caught.exception.index, 1)
        self.assertEqual(
            biz.read_blocks([1, 3, 4]),
            (self.device.blocks[1], self.device.blocks[3], w4))
        self.assertEqual(biz.epoch(), 0)

        release_prepared.set()
        self.assertTrue(published.wait(5))
        self.assertEqual(biz.epoch(), 1)
        w1 = fill(0x71)
        self.assertEqual(biz.read_blocks([1, 3, 4]),
                         (approved[1], approved[3], w4))
        biz.write_block(1, w1)  # identical request retried after publication
        release_published.set()
        thread.join(5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(result, [2])
        self.assertEqual(self.device.blocks[1], w1)
        self.assertEqual(self.device.blocks[3], approved[3])
        self.assertEqual(self.device.blocks[4], w4)

    def test_prepared_hook_error_leaves_recoverable_boundary(self):
        state = self.root / 'state'
        volume = RollbackVolume.create(state, self.device)
        original_one = self.device.blocks[1]
        original_three = self.device.blocks[3]
        archive, _ = build_archive(self.root, self.device,
                                   {1: fill(1), 3: fill(3)})

        class Boom(Exception):
            pass

        def hook(phase):
            raise Boom(phase)

        with self.assertRaises(Boom):
            archive.rollback_live('approved', volume, delta_limit_blocks=2,
                                  phase_hook=hook)
        self.assertEqual(volume.epoch(), 0)
        self.assertTrue((state / 'undo-1.bin').is_file())
        # The hook failed before any device write; the device is untouched.
        self.assertEqual(self.device.blocks[1], original_one)
        self.assertEqual(self.device.blocks[3], original_three)
        # Reopening reconciles the unpublished plan (undo write-back + cleanup).
        fresh = RollbackVolume(state, self.device)
        self.assertEqual(fresh.epoch(), 0)
        self.assertEqual(self.device.blocks[1], original_one)
        self.assertFalse(list(state.glob('undo-*.bin')))
        fresh.write_block(1, fill(0x99))
        self.assertEqual(fresh.read_blocks([1])[0], fill(0x99))

    def test_published_hook_error_keeps_new_epoch(self):
        state = self.root / 'state'
        volume = RollbackVolume.create(state, self.device)
        diffs = {1: fill(0xA1), 3: fill(0xA3)}
        archive, approved = build_archive(self.root, self.device, diffs)

        class Boom(Exception):
            pass

        def hook(phase):
            if phase == 'published':
                raise Boom()

        with self.assertRaises(Boom):
            archive.rollback_live('approved', volume, delta_limit_blocks=2,
                                  phase_hook=hook)
        self.assertEqual(volume.epoch(), 1)
        self.assertEqual(volume.read_blocks([1, 3]),
                         (approved[1], approved[3]))
        fresh = RollbackVolume(state, self.device)
        self.assertEqual(fresh.epoch(), 1)
        self.assertEqual(fresh.read_blocks([1, 3]),
                         (approved[1], approved[3]))
        self.assertFalse((state / 'undo-1.bin').exists())

    def test_crash_recovery_pre_and_post_publication(self):
        state = self.root / 'state'
        volume = RollbackVolume.create(state, self.device)
        diffs = {1: fill(0xA1), 3: fill(0xA3)}
        archive, approved = build_archive(self.root, self.device, diffs)
        old = {i: bytes(self.device.blocks[i]) for i in diffs}

        # Simulate a kill after the plan was fixed and one device write landed
        # but before publication: the lock is free (process gone), so reopen
        # performs undo recovery.
        target = volume.begin_rollback('approved', sorted(diffs), old, 2)
        self.assertEqual(target, 1)
        self.device.write_block(1, approved[1])
        self.assertEqual(self.device.blocks[1], approved[1])
        recovered = RollbackVolume(state, self.device)
        self.assertEqual(recovered.epoch(), 0)
        self.assertEqual(self.device.blocks[1], old[1])
        self.assertEqual(self.device.blocks[3], old[3])
        self.assertEqual(recovered.read_blocks([1, 3]), (old[1], old[3]))
        self.assertFalse(list(state.glob('undo-*.bin')))

        # Simulate a kill after publication committed but before cleanup.
        volume.begin_rollback('approved', sorted(diffs), old, 2)
        volume.publish_rollback()
        self.device.write_block(1, approved[1])
        self.device.write_block(3, approved[3])
        recovered = RollbackVolume(state, self.device)
        self.assertEqual(recovered.epoch(), 1)
        self.assertEqual(recovered.read_blocks([1, 3]),
                         (approved[1], approved[3]))
        self.assertFalse(list(state.glob('undo-*.bin')))

    def test_device_error_propagates_and_reopen_recovers(self):
        state = self.root / 'state'
        volume = RollbackVolume.create(state, self.device)
        diffs = {1: fill(0xA1), 3: fill(0xA3)}
        build_archive(self.root, self.device, diffs)
        self.device.fail_writes.add(3)
        with self.assertRaises(OSError):
            Archive(self.root / 'archive.db').rollback_live(
                'approved', volume, delta_limit_blocks=2)
        self.assertEqual(volume.epoch(), 0)
        self.assertTrue((state / 'undo-1.bin').is_file())
        self.device.fail_writes.clear()
        fresh = RollbackVolume(state, self.device)
        self.assertEqual(fresh.epoch(), 0)
        self.assertEqual(fresh.read_blocks([1, 3]),
                         (self.device.blocks[1], self.device.blocks[3]))

    def test_state_directory_growth_bounded_at_max_delta(self):
        device = MemDevice(block_count=256, seed=11)
        root = Path(self._td.name) / 'big'
        root.mkdir()
        state = root / 'state'
        volume = RollbackVolume.create(state, device)
        baseline = volume.storage_bytes()
        diffs = {i: fill(0x80 + (i % 120)) for i in range(0, 64)}
        archive, _ = build_archive(root, device, diffs)
        measured = {}

        def hook(phase):
            if phase == 'prepared':
                measured['prepared'] = volume.storage_bytes() - baseline

        returned = archive.rollback_live('approved', volume,
                                         delta_limit_blocks=64,
                                         phase_hook=hook)
        self.assertEqual(returned, 64)
        cap = 96 * 1024 + (64 + 2) * BLOCK
        self.assertLessEqual(measured['prepared'], cap,
                             (measured['prepared'], cap))
        self.assertLessEqual(volume.storage_bytes() - baseline, cap)

    def test_managed_archive_rollback(self):
        state = self.root / 'managed-state'
        volume = RollbackVolume.create(state, self.device)
        diffs = {2: fill(0xB2), 9: fill(0xB9)}
        managed = Archive(self.root / 'managed.db',
                          capture_limit=64 * 1024 * 1024)
        base = b''.join(self.device.blocks)
        (self.root / 'm-base.bin').write_bytes(base)
        managed.capture('base', self.root / 'm-base.bin')
        image = bytearray(base)
        for index, value in diffs.items():
            image[index * BLOCK:(index + 1) * BLOCK] = value
        (self.root / 'm-appr.bin').write_bytes(bytes(image))
        managed.capture('approved', self.root / 'm-appr.bin', parent='base')
        returned = managed.rollback_live('approved', volume,
                                         delta_limit_blocks=2)
        self.assertEqual(returned, 2)
        self.assertEqual(volume.epoch(), 1)
        self.assertEqual(volume.read_blocks([2, 9]),
                         (diffs[2], diffs[9]))


if __name__ == '__main__':
    unittest.main()
