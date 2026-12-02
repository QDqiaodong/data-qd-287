"""Minimal walkthrough: a plain regular file as the recovery device.

Creates a small archive, takes the trusted manifest of a restore point, and
brings up a writable disaster-recovery volume on a fixed-length file.  Shows a
cold read, a failed origin read and how to continue, background hydration,
and when ``detach`` reports the volume may drop the source connection.
"""
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from archive import (Archive, BLOCK, RecoveryIncomplete, RecoveryUnavailable,  # noqa: E402
                     RecoveryVolume)


class FileSlotDevice:
    """A regular file holding exactly slot_count whole 4096-byte slots."""

    def __init__(self, path):
        self.path = Path(path)
        self.device_id = 'my-recovery-file'          # stable for every open
        self.slot_count = self.path.stat().st_size // BLOCK
        self._fd = os.open(str(self.path), os.O_RDWR)

    def read_slot(self, index):
        return os.pread(self._fd, BLOCK, index * BLOCK)

    def write_slot(self, index, data):
        os.pwrite(self._fd, bytes(data), index * BLOCK)
        os.fsync(self._fd)                            # return == persisted


def main():
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        # Eight distinct deterministic 4 KiB blocks at the primary site.
        blocks = [bytes(((k * 31 + b * 7) % 251 + 1) for b in range(BLOCK))
                  for k in range(8)]
        image = b''.join(blocks)
        (root / 'source.bin').write_bytes(image)
        archive = Archive(root / 'archive.db')
        archive.capture('launch', root / 'source.bin')

        # The trusted channel hands the manifest to the recovery site.
        manifest = archive.recovery_manifest('launch')
        print('清单: 镜像摘要=%s…, 块数=%d' % (manifest[0][:16],
                                               len(manifest[1])))

        # The device file has exactly len(blocks) + 1 slots; create only binds
        # it and every logical block starts cold.
        (root / 'device.bin').write_bytes(bytes(BLOCK * 9))
        volume = RecoveryVolume.create(root / 'recovery-state',
                                       FileSlotDevice(root / 'device.bin'),
                                       manifest)

        def read_origin(index):
            """The slow link to the source site (here: the local image)."""
            return image[index * BLOCK:(index + 1) * BLOCK]

        # Business reads work immediately; cold blocks go to the origin once.
        print('冷读块 0 首字节=%02x (来自源)' % volume.read_block(
            0, read_origin=read_origin)[0])

        # A failing origin read is reported; fix the link and retry as-is.
        def broken_origin(index):
            raise OSError('link down')

        try:
            volume.read_block(1, read_origin=broken_origin)
        except RecoveryUnavailable as exc:
            print('冷读失败: reason=%s 块号=%d -> 修复链路后原样重试'
                  % (exc.reason, exc.index))

        # Guest overwrites are durable and never touch the origin.
        volume.write_block(4, bytes([0x44]) * BLOCK)

        # Background hydration copies the remaining blocks one by one.
        for index in range(8):
            volume.hydrate(index, read_origin=read_origin)

        try:
            volume.detach()
        except RecoveryIncomplete as exc:
            print('还不能拆源, 仍缺: %s' % (exc.missing,))
        else:
            print('detach 成功: 全部块已在本地, 可以拆掉源站连接')

        # The source may now go away; a reopened volume serves everything.
        reopened = RecoveryVolume(root / 'recovery-state',
                                  FileSlotDevice(root / 'device.bin'))
        for index in range(8):
            expect = bytes([0x44]) * BLOCK if index == 4 \
                else blocks[index]
            assert reopened.read_block(index) == expect
        print('无源重开逐块核对: 8/8 一致 (块 4 为来宾覆盖值)')


if __name__ == '__main__':
    main()
