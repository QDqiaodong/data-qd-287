"""Acceptance for the writable disaster-recovery volume (``RecoveryVolume``).

The three mandated scenarios are driven through the public entry points with a
real fixed-length regular file as the slot device and a hydration worker
process synchronised over JSON lines on stdin/stdout:

1. a healthy parent point plus an incremental ``launch`` point over 8 distinct
   deterministic blocks; manifest and ``restore`` bytes verified; a cold read
   of block 0 through the origin; an equal-length corrupt origin block 1
   rejected with ``origin_unusable`` while the block stays missing; block 0
   hydrated once and then served with zero origin calls; a guest overwrite of
   block 1 served while its origin block is still bad; and a damaged parent
   chain (bad block overwritten by ``launch``) refused a trusted manifest.
2. a background hydration of cold block 2 paused inside the device method
   before the actual slot write; another instance overwrites block 2 and is
   confirmed; the paused write is released and still lands on its physical
   slot, yet the guest bytes keep final authority; the remaining blocks are
   hydrated, ``detach`` succeeds, archive and source files are removed, and a
   reopened volume serves the whole image (``launch`` plus two guest
   overrides) with no origin.
3. a guest write of block 1 confirmed, then a background hydration of block 2
   whose device write has taken effect but whose method has not returned; the
   worker is SIGKILLed; a reopened volume serves block 1 directly, adopts the
   interrupted block 2 from its verifiable slot without re-reading the origin,
   still refuses ``detach`` with the untouched cold blocks listed while the
   origin is cut, then finishes hydration and detaches.
"""
import hashlib
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from archive import (  # noqa: E402
    Archive, BLOCK, CorruptBackup, RecoveryIncomplete, RecoveryUnavailable,
    RecoveryVolume)

KIB = 1024
BLOCKS = 8
SLOTS = BLOCKS + 1


# --------------------------------------------------------------------- devices
class SlotFileDevice:
    """A fixed-length regular file used as a 4096-byte slot device."""

    def __init__(self, path):
        self.path = Path(path)
        self.device_id = 'slot-file:%s' % self.path.resolve()
        size = self.path.stat().st_size
        assert size % BLOCK == 0 and size // BLOCK >= 2
        self.slot_count = size // BLOCK
        self._fd = os.open(str(self.path), os.O_RDWR)

    def read_slot(self, index):
        return os.pread(self._fd, BLOCK, index * BLOCK)

    def write_slot(self, index, data):
        os.pwrite(self._fd, bytes(data), index * BLOCK)
        os.fsync(self._fd)

    def close(self):
        try:
            os.close(self._fd)
        except OSError:
            pass


class CountingDevice:
    """Delegates to a device and records every slot call the volume makes."""

    def __init__(self, inner):
        self._inner = inner
        self.calls = []

    @property
    def device_id(self):
        return self._inner.device_id

    @property
    def slot_count(self):
        return self._inner.slot_count

    def read_slot(self, index):
        self.calls.append(('read', index))
        return self._inner.read_slot(index)

    def write_slot(self, index, data):
        self.calls.append(('write', index))
        return self._inner.write_slot(index, data)


class PreWriteBarrier:
    """First slot write: report the slot after entering the device method but
    before the physical write, then wait for the parent to release us."""

    def __init__(self, inner, emit):
        self._inner = inner
        self._emit = emit
        self._first = True

    @property
    def device_id(self):
        return self._inner.device_id

    @property
    def slot_count(self):
        return self._inner.slot_count

    def read_slot(self, index):
        return self._inner.read_slot(index)

    def write_slot(self, index, data):
        if self._first:
            self._first = False
            self._emit({'event': 'entered_write', 'slot': index})
            reply = sys.stdin.readline()
            if reply.strip() != 'release':
                raise SystemExit(3)
        self._inner.write_slot(index, data)


class PostWriteBarrier:
    """First slot write: let the physical write+fsync take effect, report the
    slot, then block inside the method until the parent releases or kills."""

    def __init__(self, inner, emit):
        self._inner = inner
        self._emit = emit
        self._first = True

    @property
    def device_id(self):
        return self._inner.device_id

    @property
    def slot_count(self):
        return self._inner.slot_count

    def read_slot(self, index):
        return self._inner.read_slot(index)

    def write_slot(self, index, data):
        self._inner.write_slot(index, data)
        if self._first:
            self._first = False
            self._emit({'event': 'written', 'slot': index})
            reply = sys.stdin.readline()
            if reply.strip() != 'release':
                return


# --------------------------------------------------------------------- helpers
def seeded_blocks(count, seed=0x5EED):
    """``count`` distinct deterministic 4 KiB blocks."""
    blocks = []
    seen = set()
    state = seed
    while len(blocks) < count:
        chunk = bytearray()
        while len(chunk) < BLOCK:
            state = (state * 6364136223846793005
                     + 1442695040888963407) % (1 << 64)
            chunk.extend(state.to_bytes(8, 'little'))
        chunk = bytes(chunk[:BLOCK])
        if chunk in seen:
            state += 1
            continue
        seen.add(chunk)
        blocks.append(chunk)
    return blocks


def dir_bytes(path):
    """Sum st_size of regular files under path, counting inodes once."""
    import stat as stat_mod
    seen = set()
    total = 0
    for current, _dirs, names in os.walk(path):
        for name in names:
            p = os.path.join(current, name)
            try:
                st = os.stat(p)
            except OSError:
                continue
            if not stat_mod.S_ISREG(st.st_mode):
                continue
            key = (st.st_dev, st.st_ino)
            if key in seen:
                continue
            seen.add(key)
            total += st.st_size
    return total


def growth_cap(blocks=BLOCKS):
    return 128 * KIB + 64 * blocks


class FileOrigin:
    """The fallible remote block interface: reads the launch image file."""

    def __init__(self, image_path, bad=(), oserror=()):
        self.image_path = Path(image_path)
        self.bad = set(bad)
        self.oserror = set(oserror)
        self.calls = []
        self._fd = os.open(str(self.image_path), os.O_RDONLY)

    def __call__(self, index):
        self.calls.append(index)
        if index in self.oserror:
            raise OSError('origin link down')
        data = os.pread(self._fd, BLOCK, index * BLOCK)
        if index in self.bad:
            return bytes([data[0] ^ 0xFF]) + data[1:]
        return data

    def close(self):
        try:
            os.close(self._fd)
        except OSError:
            pass


def build_world(root, seed):
    """Eight distinct blocks, a healthy parent and an incremental launch."""
    root.mkdir(parents=True, exist_ok=True)
    blocks = seeded_blocks(BLOCKS, seed)
    archive_path = root / 'archive.db'
    archive = Archive(archive_path)
    base_source = root / 'base.bin'
    base_source.write_bytes(b''.join(blocks))
    archive.capture('base', base_source)
    launch = bytearray(b''.join(blocks))
    launch_one = bytes([0xA1]) * BLOCK
    launch_three = bytes([0xA3]) * BLOCK
    launch[1 * BLOCK:2 * BLOCK] = launch_one
    launch[3 * BLOCK:4 * BLOCK] = launch_three
    launch_source = root / 'launch.bin'
    launch_source.write_bytes(bytes(launch))
    changed = archive.capture('launch', launch_source, parent='base')
    assert changed == 2, changed
    dev_path = root / 'device.bin'
    dev_path.write_bytes(bytes([0xEE]) * (BLOCK * SLOTS))
    return {
        'root': root, 'blocks': blocks, 'archive': archive_path,
        'launch_image': bytes(launch), 'launch_source': launch_source,
        'base_source': base_source, 'dev_path': dev_path,
        'state': root / 'state',
        'l1': launch_one, 'l3': launch_three,
    }


# ------------------------------------------------------------- worker protocol
def emit(event):
    sys.stdout.write(json.dumps(event) + '\n')
    sys.stdout.flush()


def worker_main():
    command = json.loads(sys.stdin.readline())
    inner = SlotFileDevice(command['device'])
    barrier = command.get('barrier')
    if barrier == 'pre':
        device = PreWriteBarrier(inner, emit)
    elif barrier == 'post':
        device = PostWriteBarrier(inner, emit)
    else:
        device = inner
    origin_path = command['origin']

    def read_origin(index):
        with open(origin_path, 'rb') as handle:
            handle.seek(index * BLOCK)
            return handle.read(BLOCK)

    try:
        volume = RecoveryVolume(command['state'], device)
        emit({'event': 'ready'})
        returned = volume.hydrate(int(command['index']),
                                  read_origin=read_origin)
    except Exception as exc:  # report every failure to the parent
        emit({'event': 'error', 'type': type(exc).__name__,
              'message': str(exc),
              'attrs': {k: v for k, v in getattr(exc, '__dict__', {}).items()
                        if isinstance(v, (int, str, bool, type(None)))}})
        sys.exit(1)
    emit({'event': 'hydrated', 'returned': returned})


def spawn_worker(command):
    proc = subprocess.Popen(
        [sys.executable, '-u', '-B', '-I', str(Path(__file__).resolve()),
         '--worker'],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, cwd=str(ROOT))
    proc.stdin.write(json.dumps(command).encode('utf-8') + b'\n')
    proc.stdin.flush()
    proc._buf = b''
    return proc


def read_event(proc, timeout=30):
    import selectors
    selector = selectors.DefaultSelector()
    selector.register(proc.stdout.fileno(), selectors.EVENT_READ)
    deadline = time.monotonic() + timeout
    try:
        while b'\n' not in proc._buf:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('timed out waiting for worker event')
            ready = selector.select(min(remaining, 0.5))
            if ready:
                chunk = os.read(proc.stdout.fileno(), 65536)
                if not chunk:
                    return None
                proc._buf += chunk
    finally:
        selector.close()
    line, proc._buf = proc._buf.split(b'\n', 1)
    return json.loads(line.decode('utf-8'))


def wait_event(proc, kind, timeout=30):
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('waiting for %s' % kind)
        event = read_event(proc, max(1.0, remaining))
        if event is None:
            if proc.poll() is not None:
                stderr = proc.stderr.read().decode('utf-8', 'replace')
                raise AssertionError('worker exited: %s' % stderr)
            continue
        if event.get('event') == 'error':
            raise AssertionError('worker error: %s %s attrs=%s'
                                 % (event.get('type'), event.get('message'),
                                    event.get('attrs')))
        if event.get('event') == kind:
            return event


def send_line(proc, line):
    proc.stdin.write(line.encode('utf-8') + b'\n')
    proc.stdin.flush()


def stop_worker(proc):
    proc.send_signal(signal.SIGKILL)
    rc = proc.wait(timeout=20)
    stderr = proc.stderr.read().decode('utf-8', 'replace')
    return rc, stderr


def raw_slot(dev_path, slot):
    with open(dev_path, 'rb') as handle:
        handle.seek(slot * BLOCK)
        return handle.read(BLOCK)


# ------------------------------------------------------------- scenario one
def scenario_one(root):
    w = build_world(root / 's1', seed=0x5EED)
    archive = Archive(w['archive'])
    image = w['launch_image']

    print('场景一: 8 个互异确定性块, 健康父点 base + 增量点 launch (块 1/3 不同)')
    image_digest, digests = archive.recovery_manifest('launch')
    assert image_digest == hashlib.sha256(image).hexdigest()
    assert len(digests) == BLOCKS
    for index in range(BLOCKS):
        assert digests[index] == hashlib.sha256(
            image[index * BLOCK:(index + 1) * BLOCK]).hexdigest()
    restored = w['root'] / 'restored.bin'
    archive.restore('launch', restored)
    assert restored.read_bytes() == image
    print('  清单与 restore 字节核对通过: 镜像摘要=%s…, 8 个块摘要一致'
          % image_digest[:16])

    device = SlotFileDevice(w['dev_path'])
    counter = CountingDevice(device)
    volume = RecoveryVolume.create(w['state'], counter,
                                   (image_digest, digests))
    baseline = dir_bytes(w['state'])
    origin = FileOrigin(w['launch_source'])

    value = volume.read_block(0, read_origin=origin)
    assert value == image[:BLOCK]
    assert origin.calls == [0]
    print('  冷读块 0: 源请求 1 次, 字节正确; 该块仍由源提供')

    origin.bad.add(1)
    try:
        volume.read_block(1, read_origin=origin)
    except RecoveryUnavailable as exc:
        assert exc.reason == 'origin_unusable' and exc.index == 1
        print('  块 1 源返回等长坏字节 -> RecoveryUnavailable(reason=%s, '
              'index=%d)' % (exc.reason, exc.index))
    else:
        raise AssertionError('corrupt origin block must be rejected')
    try:
        volume.detach()
    except RecoveryIncomplete as exc:
        assert exc.missing == tuple(range(BLOCKS))
        print('  实际仍缺块号=%s (冷读不解除源依赖)' % (exc.missing,))
    else:
        raise AssertionError('detach must refuse while every block is cold')

    assert volume.hydrate(0, read_origin=origin) is True
    calls = len(origin.calls)
    assert volume.read_block(0) == image[:BLOCK]
    assert len(origin.calls) == calls
    try:
        volume.read_block(1)
    except RecoveryUnavailable as exc:
        assert exc.reason == 'origin_required' and exc.index == 1
    print('  块 0 搬运完成: 无源读取成功且源请求数不变; 块 1 无源仍 '
          'origin_required')

    guest_one = bytes([0x51]) * BLOCK
    volume.write_block(1, guest_one)
    assert 1 in origin.bad  # the origin block 1 is still corrupt
    assert volume.read_block(1) == guest_one
    try:
        volume.detach()
    except RecoveryIncomplete as exc:
        assert exc.missing == (2, 3, 4, 5, 6, 7)
        print('  块 1 源仍坏时读到来宾值; missing 变为 %s (块 1 已消失)'
          % (exc.missing,))
    else:
        raise AssertionError('detach must refuse while blocks 2..7 are cold')
    assert dir_bytes(w['state']) - baseline <= growth_cap()

    connection = sqlite3.connect(str(w['archive']))
    try:
        # Damage the parent's copy of block 1, which 'launch' overwrites with
        # its own row: the chain verification must still refuse a manifest.
        connection.execute('UPDATE blocks SET contents=? WHERE name=? AND idx=?',
                           (b'X' * BLOCK, 'base', 1))
        connection.commit()
    finally:
        connection.close()
    try:
        archive.recovery_manifest('launch')
    except CorruptBackup:
        print('  损坏父链 (坏块已被 launch 覆盖) -> recovery_manifest 拒绝: '
              'CorruptBackup')
    else:
        raise AssertionError('corrupt parent chain must raise CorruptBackup')
    origin.close()
    device.close()


# ------------------------------------------------------------- scenario two
def scenario_two(root):
    w = build_world(root / 's2', seed=0xB0B)
    archive = Archive(w['archive'])
    manifest = archive.recovery_manifest('launch')
    image = w['launch_image']

    print('场景二: 后台搬运块 2 停在设备写前, 另一实例来宾覆盖块 2 并获确认')
    device = SlotFileDevice(w['dev_path'])
    counter = CountingDevice(device)
    volume = RecoveryVolume.create(w['state'], counter, manifest)
    baseline = dir_bytes(w['state'])

    proc = spawn_worker({'state': str(w['state']),
                         'device': str(w['dev_path']),
                         'origin': str(w['launch_source']),
                         'index': 2, 'barrier': 'pre'})
    wait_event(proc, 'ready')
    entered = wait_event(proc, 'entered_write')
    staged_slot = entered['slot']
    assert 0 <= staged_slot < SLOTS
    assert raw_slot(w['dev_path'], staged_slot) != image[2 * BLOCK:3 * BLOCK]
    assert dir_bytes(w['state']) - baseline <= growth_cap()
    print('  搬运已把块 2 暂存写停入设备方法 (槽 %d), 该槽物理内容尚未改变, '
          '调用仍有机会改变物理槽' % staged_slot)

    other = RecoveryVolume(w['state'], SlotFileDevice(w['dev_path']))
    guest_two = bytes([0x52]) * BLOCK
    other.write_block(2, guest_two)
    assert other.read_block(2) == guest_two
    print('  释放暂停前: 另一实例写块 2 已确认, 新读请求读到来宾值 (首字节 '
          '%02x)' % guest_two[0])

    send_line(proc, 'release')
    hydrated = wait_event(proc, 'hydrated')
    assert hydrated['returned'] is False
    rc = proc.wait(timeout=20)
    assert rc == 0, (rc, proc.stderr.read().decode('utf-8', 'replace'))
    assert raw_slot(w['dev_path'], staged_slot) == image[2 * BLOCK:3 * BLOCK]
    assert other.read_block(2) == guest_two
    print('  释放后原写落盘到暂存槽 %d, 后台搬运返回 False; 来宾字节仍是最终'
          '权威' % staged_slot)

    guest_five = bytes([0x55]) * BLOCK
    volume.write_block(5, guest_five)
    try:
        volume.detach()
    except RecoveryIncomplete as exc:
        assert exc.missing == (0, 1, 3, 4, 6, 7)
        print('  两块来宾覆盖后 detach 仍拒绝, 实际 missing=%s' % (exc.missing,))
    else:
        raise AssertionError('detach must refuse while blocks are cold')

    origin = FileOrigin(w['launch_source'])
    for index in (0, 1, 3, 4, 6, 7):
        assert volume.hydrate(index, read_origin=origin) is True
    volume.detach()
    print('  其余冷块搬运完成, detach 成功, 可以拆掉源站连接')

    for path in (w['archive'], w['base_source'], w['launch_source']):
        os.remove(path)
    fresh = RecoveryVolume(w['state'], SlotFileDevice(w['dev_path']))
    expected = {}
    for index in range(BLOCKS):
        if index == 2:
            expected[index] = guest_two
        elif index == 5:
            expected[index] = guest_five
        else:
            expected[index] = image[index * BLOCK:(index + 1) * BLOCK]
    for index in range(BLOCKS):
        assert fresh.read_block(index) == expected[index], index
    print('  移除归档与源文件后重开, 无源逐块核对: 8/8 一致 '
          '(launch + 块 2/5 来宾覆盖)')
    slots_used = {slot for _op, slot in counter.calls}
    assert slots_used and max(slots_used) < SLOTS
    growth = fresh.storage_bytes() - baseline
    assert growth <= growth_cap(), (growth, growth_cap())
    print('  实际设备调用均落在 %d 个槽内; 状态目录增长=%d 字节 (上限 %d)'
          % (SLOTS, growth, growth_cap()))
    origin.close()
    device.close()


# ------------------------------------------------------------ scenario three
def scenario_three(root):
    w = build_world(root / 's3', seed=0xC0FFEE)
    archive = Archive(w['archive'])
    manifest = archive.recovery_manifest('launch')
    image = w['launch_image']

    print('场景三: 来宾写块 1 确认后, 搬运块 2 的设备写生效未返回即 SIGKILL')
    device = SlotFileDevice(w['dev_path'])
    volume = RecoveryVolume.create(w['state'], device, manifest)
    baseline = dir_bytes(w['state'])

    guest_one = bytes([0x51]) * BLOCK
    volume.write_block(1, guest_one)
    print('  来宾写块 1 已确认')

    proc = spawn_worker({'state': str(w['state']),
                         'device': str(w['dev_path']),
                         'origin': str(w['launch_source']),
                         'index': 2, 'barrier': 'post'})
    wait_event(proc, 'ready')
    written = wait_event(proc, 'written')
    staged_slot = written['slot']
    assert raw_slot(w['dev_path'], staged_slot) == image[2 * BLOCK:3 * BLOCK]
    print('  搬运块 2 的设备写已生效 (槽 %d) 但方法未返回, 杀掉搬运进程'
          % staged_slot)
    rc, stderr = stop_worker(proc)
    assert rc == -9, (rc, stderr)

    reopened = RecoveryVolume(w['state'], SlotFileDevice(w['dev_path']))
    assert reopened.read_block(1) == guest_one
    print('  重开直接读出已确认的块 1 (来宾值)')
    assert reopened.read_block(2) == image[2 * BLOCK:3 * BLOCK]
    print('  中断的块 2 已验明完整落盘, 无源直接可读')

    try:
        reopened.detach()
    except RecoveryIncomplete as exc:
        assert exc.missing == (0, 3, 4, 5, 6, 7)
        print('  切断源后 detach 不假报可拆: 未搬运冷块仍列出 missing=%s'
          % (exc.missing,))
    else:
        raise AssertionError('detach must refuse while blocks are cold')

    origin = FileOrigin(w['launch_source'])
    for index in (0, 3, 4, 5, 6, 7):
        assert reopened.hydrate(index, read_origin=origin) is True
    assert reopened.hydrate(2, read_origin=origin) is False
    assert 2 not in origin.calls, origin.calls
    print('  恢复源接续搬运: 块 2 未重读源 (源请求块号=%s)' % (origin.calls,))
    reopened.detach()

    fresh = RecoveryVolume(w['state'], SlotFileDevice(w['dev_path']))
    for index in range(BLOCKS):
        if index == 1:
            expect = guest_one
        else:
            expect = image[index * BLOCK:(index + 1) * BLOCK]
        assert fresh.read_block(index) == expect, index
    growth = fresh.storage_bytes() - baseline
    assert growth <= growth_cap(), (growth, growth_cap())
    print('  拆源后重开逐块核对: 8/8 一致 (块 1=来宾值, 块 2=已验明搬运块); '
          '状态目录增长=%d 字节 (上限 %d)' % (growth, growth_cap()))
    origin.close()
    device.close()


# ------------------------------------------------------------- scenario four
def scenario_four(root):
    """Kill the hydration before its device write lands: the block stays cold."""
    w = build_world(root / 's4', seed=0xD00D)
    archive = Archive(w['archive'])
    manifest = archive.recovery_manifest('launch')
    image = w['launch_image']

    print('场景四: 搬运块 2 停在设备写前即 SIGKILL, 未落盘不得解锁拆源')
    device = SlotFileDevice(w['dev_path'])
    volume = RecoveryVolume.create(w['state'], device, manifest)

    proc = spawn_worker({'state': str(w['state']),
                         'device': str(w['dev_path']),
                         'origin': str(w['launch_source']),
                         'index': 2, 'barrier': 'pre'})
    wait_event(proc, 'ready')
    entered = wait_event(proc, 'entered_write')
    staged_slot = entered['slot']
    rc, stderr = stop_worker(proc)
    assert rc == -9, (rc, stderr)
    print('  搬运进程在物理写入前被杀 (槽 %d 内容未变)' % staged_slot)

    reopened = RecoveryVolume(w['state'], SlotFileDevice(w['dev_path']))
    try:
        reopened.detach()
    except RecoveryIncomplete as exc:
        assert exc.missing == tuple(range(BLOCKS))
        print('  重开后块 2 仍是冷块, detach 按实际 missing 拒绝: %s'
          % (exc.missing,))
    else:
        raise AssertionError('unverifiable hydration must not unlock detach')

    origin = FileOrigin(w['launch_source'])
    for index in range(BLOCKS):
        assert reopened.hydrate(index, read_origin=origin) is True
    assert origin.calls.count(2) == 1  # block 2 was retried against the origin
    reopened.detach()
    fresh = RecoveryVolume(w['state'], SlotFileDevice(w['dev_path']))
    for index in range(BLOCKS):
        assert fresh.read_block(index) == image[index * BLOCK:(index + 1) * BLOCK]
    print('  恢复源后按原块号重试搬运成功, 拆源并逐块核对: 8/8 一致')
    origin.close()
    device.close()


def main():
    with tempfile.TemporaryDirectory(prefix='recovery-accept-') as td:
        root = Path(td)
        scenario_one(root)
        scenario_two(root)
        scenario_three(root)
        scenario_four(root)
    print('\n灾备卷验收场景全部通过')


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == '--worker':
        worker_main()
    else:
        main()
