"""Fast unit tests for Archive.recovery_manifest and RecoveryVolume."""
import hashlib
import os
import sqlite3
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from archive import (Archive, ArchiveBusy, BLOCK, CorruptBackup,
                     RecoveryIncomplete, RecoveryUnavailable, RecoveryVolume)


class MemSlotDevice:
    """In-memory slot device with the caller-supplied device contract."""

    def __init__(self, slot_count=9, device_id='mem-slots-1'):
        self.device_id = device_id
        self.slot_count = slot_count
        self.slots = [bytes(BLOCK) for _ in range(slot_count)]
        self.writes = []
        self.fail_writes = set()

    def read_slot(self, index):
        return self.slots[index]

    def write_slot(self, index, data):
        if index in self.fail_writes:
            raise OSError('simulated device write failure at %d' % index)
        if not isinstance(data, (bytes, bytearray)) or len(data) != BLOCK:
            raise ValueError('bad slot payload')
        self.slots[index] = bytes(data)
        self.writes.append(index)


def fill(value):
    return bytes([value]) * BLOCK


def block_set(count=8):
    return [fill(0x10 + k) for k in range(count)]


def build_launch_archive(root, blocks, diffs, managed=False, limit=None):
    """Capture a healthy parent and an incremental 'launch' point."""
    if managed:
        archive = Archive(root / 'archive.db',
                          capture_limit=limit or (4 * 1024 * 1024))
    else:
        archive = Archive(root / 'archive.db')
    base = b''.join(blocks)
    (root / 'base.bin').write_bytes(base)
    archive.capture('base', root / 'base.bin')
    image = bytearray(base)
    for index, value in diffs.items():
        image[index * BLOCK:(index + 1) * BLOCK] = value
    (root / 'launch.bin').write_bytes(bytes(image))
    archive.capture('launch', root / 'launch.bin', parent='base')
    return archive, bytes(image)


def make_volume(root, device=None, blocks=8):
    """Create a volume whose manifest matches ``blocks`` worth of digests."""
    device = device or MemSlotDevice(slot_count=blocks + 1)
    digests = tuple(hashlib.sha256(fill(0x10 + k)).hexdigest()
                    for k in range(blocks))
    image_digest = hashlib.sha256(b''.join(fill(0x10 + k)
                                           for k in range(blocks))).hexdigest()
    state = root / 'state'
    volume = RecoveryVolume.create(state, device, (image_digest, digests))
    return volume, state, (image_digest, digests)


class RecoveryManifestTests(unittest.TestCase):
    def setUp(self):
        self._td = TemporaryDirectory()
        self.root = Path(self._td.name)
        self.blocks = block_set()

    def tearDown(self):
        self._td.cleanup()

    def test_manifest_matches_image_and_restore(self):
        archive, image = build_launch_archive(
            self.root, self.blocks, {1: fill(0xA1), 3: fill(0xA3)})
        image_digest, digests = archive.recovery_manifest('launch')
        self.assertEqual(image_digest, hashlib.sha256(image).hexdigest())
        self.assertEqual(len(digests), 8)
        for index, digest in enumerate(digests):
            self.assertEqual(
                digest,
                hashlib.sha256(image[index * BLOCK:(index + 1) * BLOCK])
                .hexdigest())
            self.assertEqual(digest, digest.lower())
        target = self.root / 'restored.bin'
        archive.restore('launch', target)
        self.assertEqual(target.read_bytes(), image)

    def test_manifest_managed_archive(self):
        archive, image = build_launch_archive(
            self.root, self.blocks, {0: fill(0xB0)}, managed=True)
        image_digest, digests = archive.recovery_manifest('launch')
        self.assertEqual(image_digest, hashlib.sha256(image).hexdigest())
        self.assertEqual(digests[0], hashlib.sha256(fill(0xB0)).hexdigest())

    def test_manifest_unknown_point(self):
        archive, _image = build_launch_archive(self.root, self.blocks, {})
        with self.assertRaises(KeyError):
            archive.recovery_manifest('nope')

    def test_manifest_corrupt_parent_chain_rejected(self):
        archive, _image = build_launch_archive(
            self.root, self.blocks, {2: fill(0xC2)})
        connection = sqlite3.connect(str(self.root / 'archive.db'))
        try:
            # Damage the parent's copy of block 2 even though 'launch'
            # overwrites that block with its own row.
            connection.execute(
                'UPDATE blocks SET contents=? WHERE name=? AND idx=?',
                (b'X' * BLOCK, 'base', 2))
            connection.commit()
        finally:
            connection.close()
        with self.assertRaises(CorruptBackup):
            archive.recovery_manifest('launch')

    def test_manifest_length_must_be_whole_blocks(self):
        archive = Archive(self.root / 'odd.db')
        (self.root / 'tiny.bin').write_bytes(b'')
        archive.capture('empty', self.root / 'tiny.bin')
        with self.assertRaises(ValueError):
            archive.recovery_manifest('empty')
        (self.root / 'odd.bin').write_bytes(b'x' * 100)
        archive.capture('odd', self.root / 'odd.bin')
        with self.assertRaises(ValueError):
            archive.recovery_manifest('odd')
        (self.root / 'one.bin').write_bytes(fill(0x77))
        archive.capture('one', self.root / 'one.bin')
        _digest, digests = archive.recovery_manifest('one')
        self.assertEqual(len(digests), 1)


class RecoveryVolumeCreateTests(unittest.TestCase):
    def setUp(self):
        self._td = TemporaryDirectory()
        self.root = Path(self._td.name)
        self.device = MemSlotDevice()

    def tearDown(self):
        self._td.cleanup()

    def manifest(self, blocks=8):
        digests = tuple(hashlib.sha256(fill(k)).hexdigest()
                        for k in range(blocks))
        image = hashlib.sha256(b''.join(fill(k) for k in range(blocks)))
        return image.hexdigest(), digests

    def test_create_reopen_and_path_errors(self):
        state = self.root / 'state'
        volume = RecoveryVolume.create(state, self.device, self.manifest())
        self.assertEqual(volume.block_count, 8)
        self.assertEqual(volume.slot_count, 9)
        with self.assertRaises(FileExistsError):
            RecoveryVolume.create(state, self.device, self.manifest())
        with self.assertRaises(FileNotFoundError):
            RecoveryVolume(self.root / 'missing', self.device)
        reopened = RecoveryVolume(state, self.device)
        self.assertEqual(reopened.block_count, 8)

    def test_create_binds_device_without_writing_it(self):
        RecoveryVolume.create(self.root / 'state', self.device,
                              self.manifest())
        self.assertEqual(self.device.writes, [])

    def test_manifest_validation(self):
        good = self.manifest()
        bad_manifests = [
            None, 'x', (good[0],), (good[0], good[1], good[0]),
            ('zz', good[1]), (good[0].upper(), good[1]),
            (good[0], ()), (good[0], tuple(fill(1).hex() for _ in range(4097))),
            (good[0], ('zz',) + good[1][1:]),
            (good[0], (good[1][0].upper(),) + good[1][1:]),
            (good[0], list(good[1]) + [None] * 0),  # valid list form
        ]
        for position, manifest in enumerate(bad_manifests):
            target = self.root / ('bad%d' % position)
            if position == len(bad_manifests) - 1:
                # The list form of block digests is accepted.
                volume = RecoveryVolume.create(target, self.device, manifest)
                self.assertEqual(volume.block_count, 8)
                continue
            with self.assertRaises(ValueError, msg=repr(manifest)):
                RecoveryVolume.create(target, self.device, manifest)
            self.assertFalse(target.exists())

    def test_device_validation(self):
        manifest = self.manifest()
        with self.assertRaises(ValueError):
            RecoveryVolume.create(self.root / 'a', MemSlotDevice(device_id=''),
                                  manifest)
        with self.assertRaises(ValueError):
            RecoveryVolume.create(self.root / 'b',
                                  MemSlotDevice(device_id='x' * 129), manifest)
        device = MemSlotDevice()
        device.slot_count = True
        with self.assertRaises(ValueError):
            RecoveryVolume.create(self.root / 'c', device, manifest)
        with self.assertRaises(ValueError):
            RecoveryVolume.create(self.root / 'd', MemSlotDevice(slot_count=8),
                                  manifest)
        with self.assertRaises(ValueError):
            RecoveryVolume.create(self.root / 'e', MemSlotDevice(slot_count=10),
                                  manifest)
        for name in ('a', 'b', 'c', 'd', 'e'):
            self.assertFalse((self.root / name).exists())

    def test_reopen_checks_device_identity_and_slots(self):
        state = self.root / 'state'
        RecoveryVolume.create(state, self.device, self.manifest())
        with self.assertRaises(ValueError):
            RecoveryVolume(state, MemSlotDevice(device_id='other-device'))
        with self.assertRaises(ValueError):
            RecoveryVolume(state, MemSlotDevice(slot_count=10))


class RecoveryVolumeIoTests(unittest.TestCase):
    def setUp(self):
        self._td = TemporaryDirectory()
        self.root = Path(self._td.name)
        self.device = MemSlotDevice()
        self.volume, self.state, self.manifest = make_volume(
            self.root, self.device)
        self.calls = []

    def tearDown(self):
        self._td.cleanup()

    def origin(self, index):
        self.calls.append(index)
        return fill(0x10 + index)

    def test_cold_read_uses_origin_once_and_stays_cold(self):
        self.assertEqual(self.volume.read_block(0, read_origin=self.origin),
                         fill(0x10))
        self.assertEqual(self.calls, [0])
        with self.assertRaises(RecoveryIncomplete) as ctx:
            self.volume.detach()
        self.assertEqual(ctx.exception.missing, tuple(range(8)))

    def test_cold_read_requires_origin(self):
        with self.assertRaises(RecoveryUnavailable) as ctx:
            self.volume.read_block(3)
        self.assertEqual(ctx.exception.reason, 'origin_required')
        self.assertEqual(ctx.exception.index, 3)

    def test_cold_read_origin_failures(self):
        def short(_index):
            return b'x' * 100

        def wrong(_index):
            return fill(0xEE)

        def broken(_index):
            raise OSError('link down')

        def other(_index):
            raise RuntimeError('callback bug')

        for failing in (short, wrong, broken):
            with self.assertRaises(RecoveryUnavailable) as ctx:
                self.volume.read_block(1, read_origin=failing)
            self.assertEqual(ctx.exception.reason, 'origin_unusable')
            self.assertEqual(ctx.exception.index, 1)
        with self.assertRaises(RuntimeError):
            self.volume.read_block(1, read_origin=other)
        with self.assertRaises(ValueError):
            self.volume.read_block(1, read_origin='not-callable')

    def test_index_and_data_validation(self):
        for bad in (True, 1.0, -1, 8, '0', None):
            with self.assertRaises(ValueError):
                self.volume.read_block(bad, read_origin=self.origin)
            with self.assertRaises(ValueError):
                self.volume.write_block(bad, fill(1))
            with self.assertRaises(ValueError):
                self.volume.hydrate(bad, read_origin=self.origin)
        for bad_data in (b'short', 'x' * BLOCK, None, fill(1) + b'x'):
            with self.assertRaises(ValueError):
                self.volume.write_block(0, bad_data)

    def test_guest_write_is_local_authoritative_and_durable(self):
        guest = fill(0x55)
        self.assertIsNone(self.volume.write_block(1, guest))
        calls_before = len(self.calls)
        self.assertEqual(self.volume.read_block(1), guest)
        self.assertEqual(len(self.calls), calls_before)
        # Identical retry is an ordinary overwrite; in-place rewrite works.
        self.volume.write_block(1, guest)
        self.volume.write_block(1, fill(0x56))
        self.assertEqual(self.volume.read_block(1), fill(0x56))
        reopened = RecoveryVolume(self.state, self.device)
        self.assertEqual(reopened.read_block(1), fill(0x56))
        with self.assertRaises(RecoveryIncomplete) as ctx:
            reopened.detach()
        self.assertNotIn(1, ctx.exception.missing)

    def test_hydrate_makes_block_local(self):
        self.assertTrue(self.volume.hydrate(2, read_origin=self.origin))
        self.assertEqual(self.calls, [2])
        self.assertFalse(self.volume.hydrate(2, read_origin=self.origin))
        self.assertEqual(self.calls, [2])  # no second origin call
        self.assertEqual(self.volume.read_block(2), fill(0x12))
        self.assertEqual(self.volume.read_block(2, read_origin=self.origin),
                         fill(0x12))
        self.assertEqual(self.calls, [2])  # local reads never call the origin

    def test_hydrate_origin_failures_leave_block_cold(self):
        def broken(_index):
            raise OSError('link down')

        with self.assertRaises(RecoveryUnavailable) as ctx:
            self.volume.hydrate(4, read_origin=broken)
        self.assertEqual(ctx.exception.reason, 'origin_unusable')
        with self.assertRaises(RecoveryUnavailable) as ctx:
            self.volume.hydrate(4)
        self.assertEqual(ctx.exception.reason, 'origin_required')
        # Same block number may be retried after a temporary failure.
        self.assertTrue(self.volume.hydrate(4, read_origin=self.origin))

    def test_hydrate_device_error_reports_and_keeps_guest_blocks(self):
        self.volume.write_block(0, fill(0x99))  # guest block takes slot 0
        self.device.fail_writes.add(1)  # next free slot, used for staging
        with self.assertRaises(OSError):
            self.volume.hydrate(1, read_origin=self.origin)
        self.assertEqual(self.volume.read_block(0), fill(0x99))
        self.device.fail_writes.clear()
        self.assertTrue(self.volume.hydrate(1, read_origin=self.origin))

    def test_concurrent_hydrate_is_busy(self):
        entered = threading.Event()
        release = threading.Event()

        volume = self.volume
        device = self.device

        class BarrierDevice:
            device_id = device.device_id
            slot_count = device.slot_count

            def read_slot(self, index):
                return device.read_slot(index)

            def write_slot(self, index, data):
                entered.set()
                release.wait(10)
                device.write_slot(index, data)

        volume.device = BarrierDevice()
        outcome = []

        def background():
            outcome.append(volume.hydrate(0, read_origin=self.origin))

        worker = threading.Thread(target=background)
        worker.start()
        self.assertTrue(entered.wait(10))
        try:
            with self.assertRaises(ArchiveBusy):
                self.volume.hydrate(1, read_origin=self.origin)
        finally:
            release.set()
        worker.join(10)
        self.assertEqual(outcome, [True])

    def test_guest_write_supersedes_paused_hydration_write(self):
        """Hydration paused inside the device write loses to a guest write."""
        entered = threading.Event()
        release = threading.Event()

        volume = self.volume
        device = self.device

        class BarrierDevice:
            device_id = device.device_id
            slot_count = device.slot_count
            first = True

            def read_slot(self, index):
                return device.read_slot(index)

            def write_slot(self, index, data):
                if self.first:
                    self.first = False
                    entered.set()
                    release.wait(10)
                device.write_slot(index, data)

        volume.device = BarrierDevice()
        outcome = []

        def background():
            outcome.append(volume.hydrate(2, read_origin=self.origin))

        worker = threading.Thread(target=background)
        worker.start()
        self.assertTrue(entered.wait(10))
        guest = fill(0x52)
        self.volume.write_block(2, guest)  # confirmed while hydration is paused
        self.assertEqual(self.volume.read_block(2), guest)
        release.set()
        worker.join(10)
        self.assertEqual(outcome, [False])  # superseded hydration reports False
        self.assertEqual(self.volume.read_block(2), guest)
        reopened = RecoveryVolume(self.state, self.device)
        self.assertEqual(reopened.read_block(2), guest)

    def test_guest_write_during_origin_read_supersedes_hydration(self):
        """Hydration paused in the origin read never touches the device."""
        entered = threading.Event()
        release = threading.Event()
        volume = self.volume
        device_writes_before = len(self.device.writes)

        def slow_origin(index):
            entered.set()
            release.wait(10)
            return fill(0x10 + index)

        outcome = []

        def background():
            outcome.append(volume.hydrate(3, read_origin=slow_origin))

        worker = threading.Thread(target=background)
        worker.start()
        self.assertTrue(entered.wait(10))
        guest = fill(0x53)
        self.volume.write_block(3, guest)
        release.set()
        worker.join(10)
        self.assertEqual(outcome, [False])
        self.assertEqual(len(self.device.writes), device_writes_before + 1)
        self.assertEqual(self.volume.read_block(3), guest)

    def test_detach_requires_every_block(self):
        with self.assertRaises(RecoveryIncomplete) as ctx:
            self.volume.detach()
        self.assertEqual(ctx.exception.missing, tuple(range(8)))
        self.volume.write_block(6, fill(0x66))
        for index in (0, 1, 2, 3, 4, 5, 7):
            self.assertTrue(self.volume.hydrate(index, read_origin=self.origin))
        self.assertIsNone(self.volume.detach())
        self.assertIsNone(self.volume.detach())  # idempotent
        reopened = RecoveryVolume(self.state, self.device)
        self.assertIsNone(reopened.detach())
        self.assertEqual(reopened.read_block(6), fill(0x66))

    def test_storage_growth_budget(self):
        baseline = self.volume.storage_bytes()
        for index in range(8):
            self.volume.hydrate(index, read_origin=self.origin)
        growth = self.volume.storage_bytes() - baseline
        self.assertLessEqual(growth, 128 * 1024 + 64 * 8)


class RecoveryVolumeCrashTests(unittest.TestCase):
    """White-box reconciliation of staging records left by a dead process."""

    def setUp(self):
        self._td = TemporaryDirectory()
        self.root = Path(self._td.name)
        self.device = MemSlotDevice()
        self.volume, self.state, self.manifest = make_volume(
            self.root, self.device)

    def tearDown(self):
        self._td.cleanup()

    def _plant_staging(self, block, slot, pid, start=None):
        db = sqlite3.connect(str(self.state / 'recovery.db'))
        try:
            db.execute('INSERT INTO staging(slot, block, owner_pid, '
                       'owner_start) VALUES (?,?,?,?)',
                       (slot, block, pid, start))
            db.commit()
        finally:
            db.close()

    def test_dead_owner_with_verified_slot_is_adopted(self):
        self.device.slots[3] = fill(0x12)  # manifest block 2 content
        self._plant_staging(block=2, slot=3, pid=999999)
        reopened = RecoveryVolume(self.state, self.device)
        self.assertEqual(reopened.read_block(2), fill(0x12))
        with self.assertRaises(RecoveryIncomplete) as ctx:
            reopened.detach()
        self.assertNotIn(2, ctx.exception.missing)

    def test_dead_owner_with_unverifiable_slot_stays_cold(self):
        self.device.slots[4] = fill(0xEE)  # not the manifest content
        self._plant_staging(block=2, slot=4, pid=999999)
        reopened = RecoveryVolume(self.state, self.device)
        with self.assertRaises(RecoveryUnavailable) as ctx:
            reopened.read_block(2)
        self.assertEqual(ctx.exception.reason, 'origin_required')
        with self.assertRaises(RecoveryIncomplete) as ctx:
            reopened.detach()
        self.assertIn(2, ctx.exception.missing)
        # The freed slot can serve a fresh hydration.
        self.assertTrue(reopened.hydrate(
            2, read_origin=lambda i: fill(0x10 + i)))

    def test_live_owner_record_is_left_alone(self):
        self._plant_staging(block=5, slot=6, pid=os.getpid())
        reopened = RecoveryVolume(self.state, self.device)
        db = sqlite3.connect(str(self.state / 'recovery.db'))
        try:
            rows = list(db.execute('SELECT slot, block FROM staging'))
        finally:
            db.close()
        self.assertEqual(rows, [(6, 5)])
        with self.assertRaises(RecoveryIncomplete) as ctx:
            reopened.detach()
        self.assertIn(5, ctx.exception.missing)

    def test_dead_owner_record_for_local_block_is_freed(self):
        self.volume.write_block(3, fill(0x33))
        self._plant_staging(block=3, slot=7, pid=999999)
        reopened = RecoveryVolume(self.state, self.device)
        self.assertEqual(reopened.read_block(3), fill(0x33))
        db = sqlite3.connect(str(self.state / 'recovery.db'))
        try:
            self.assertEqual(list(db.execute('SELECT * FROM staging')), [])
        finally:
            db.close()


if __name__ == '__main__':
    unittest.main()
