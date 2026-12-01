"""Minimal runnable walkthrough: a fixed-length regular file as the block
device behind RollbackVolume, plus an online Archive.rollback_live.

Shows the quota refusal, the prepared/published pause window, the
RollbackProtected rejection and its post-publication retry, and reopening the
volume after the archive has been removed (the state directory plus the device
carry every byte needed to keep serving).

Run:  python3 -u -B -I rollback_demo.py
"""
import os
import sys
import tempfile
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from archive import (  # noqa: E402
    Archive, BLOCK, RollbackProtected, RollbackTooLarge, RollbackVolume)


class FileDevice:
    """The smallest possible caller device: one regular file of whole blocks."""

    def __init__(self, path):
        self.path = Path(path)
        self.device_id = 'demo-fixed-file'          # stable across opens
        self.block_count = self.path.stat().st_size // BLOCK
        self._fd = os.open(str(self.path), os.O_RDWR)

    def read_block(self, index):
        return os.pread(self._fd, BLOCK, index * BLOCK)

    def write_block(self, index, data):
        os.pwrite(self._fd, data, index * BLOCK)
        os.fsync(self._fd)                          # normal return == persisted


def main():
    with tempfile.TemporaryDirectory(prefix='rollback-demo-') as td:
        root = Path(td)
        count = 8

        # 1) Initial device image: eight deterministic, distinct 4 KiB blocks.
        device_path = root / 'device.bin'
        blocks = [bytes(((i * 37 + j * 7) % 251 + 1) for j in range(BLOCK))
                  for i in range(count)]
        device_path.write_bytes(b''.join(blocks))

        state_dir = root / 'volume-state'          # dedicated state outside dev
        vol = RollbackVolume.create(state_dir, FileDevice(device_path))
        print('1) 建卷完成: 设备 %d 块, 状态目录 %s, 初始 epoch=%d'
              % (count, state_dir.name, vol.epoch()))

        # 2) Archive with a healthy parent point; approved differs only at 1, 3.
        archive = Archive(root / 'archive.db')
        (root / 'base.bin').write_bytes(b''.join(blocks))
        archive.capture('base', root / 'base.bin')
        approved_one = bytes([0xA1]) * BLOCK
        approved_three = bytes([0xA3]) * BLOCK
        approved = bytearray(b''.join(blocks))
        approved[BLOCK:2 * BLOCK] = approved_one
        approved[3 * BLOCK:4 * BLOCK] = approved_three
        (root / 'approved.bin').write_bytes(bytes(approved))
        archive.capture('approved', root / 'approved.bin', parent='base')

        # 3) Quota 1 against a two-block delta: refused, nothing written.
        try:
            archive.rollback_live('approved', vol, delta_limit_blocks=1)
        except RollbackTooLarge as exc:
            print('2) 额度=1 拒绝回滚: required=%d limit=%d, epoch=%d'
                  % (exc.required_blocks, exc.limit_blocks, vol.epoch()))

        # 4) Quota 2 with phase pauses; a second object serves business writes.
        biz = RollbackVolume(state_dir, FileDevice(device_path))
        prepared = threading.Event()
        release_prepared = threading.Event()
        published = threading.Event()
        release_published = threading.Event()
        outcome = []

        def phase_hook(phase):
            if phase == 'prepared':
                print('3) 回滚停在 prepared: 仍是旧代 epoch=%d' % vol.epoch())
                prepared.set()
                release_prepared.wait(10)
            else:
                print('5) 回滚停在 published: 新代已持久可见 epoch=%d'
                      % vol.epoch())
                published.set()
                release_published.wait(10)

        def run_rollback():
            outcome.append(archive.rollback_live(
                'approved', vol, delta_limit_blocks=2,
                phase_hook=phase_hook))

        worker = threading.Thread(target=run_rollback)
        worker.start()
        assert prepared.wait(10)

        w4 = bytes([0x44]) * BLOCK
        w1 = bytes([0x71]) * BLOCK
        biz.write_block(4, w4)
        try:
            biz.write_block(1, w1)                    # hits protected D
        except RollbackProtected as exc:
            print('4) prepared 期间: 写块4成功; 写块1 -> '
                  'RollbackProtected(index=%d), 原值不变' % exc.index)
        print('   旧代读 [1,3,4] 首字节 = %s'
              % [biz.read_blocks([i])[0][0] for i in (1, 3, 4)])

        release_prepared.set()
        assert published.wait(10)
        print('   新代读 [1,3,4] 首字节 = %s (期望 [161, 163, 68])'
              % [biz.read_blocks([i])[0][0] for i in (1, 3, 4)])
        biz.write_block(1, w1)                        # identical retry now OK
        print('6) 发布后原样重试块1成功')
        release_published.set()
        worker.join(10)
        assert not worker.is_alive() and outcome == [2], outcome
        print('7) 回滚结束: 返回差分块数=%d, epoch=%d' % (outcome[0], vol.epoch()))

        # 5) The archive is no longer needed: remove it and reopen the volume.
        for sidecar in root.glob('archive.db*'):
            sidecar.unlink()
        fresh = RollbackVolume(state_dir, FileDevice(device_path))
        raw_device = b''.join(FileDevice(device_path).read_block(i)
                              for i in range(count))
        logical = b''.join(fresh.read_blocks(list(range(count))))
        print('8) 移走归档后新对象重开: epoch=%d, 卷读取与设备原始字节一致=%s'
              % (fresh.epoch(), logical == raw_device))
        print('   物理块1=%02x(客户端最后确认) 块3=%02x(approved) '
              '块4=%02x(准备期确认写)'
              % (raw_device[BLOCK], raw_device[3 * BLOCK],
                 raw_device[4 * BLOCK]))
        fresh.write_block(5, bytes([0x55]) * BLOCK)
        print('9) 重开后普通写块5成功, epoch 保持 %d; 示例完成'
              % fresh.epoch())


if __name__ == '__main__':
    main()
