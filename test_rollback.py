"""Acceptance for online block-device rollback (``RollbackVolume``).

The two mandated scenarios from the task are driven through the public entry
points with a real fixed-length regular file as the block device and a worker
process synchronised over JSON lines on stdin/stdout:

1. quota refusal (required=2, limit=1, zero device writes), a quota-2 rollback
   paused at ``prepared`` (block 4 admitted, block 1 rejected with
   ``RollbackProtected``), the same read paused at ``published`` (approved
   values visible), the identical block-1 write retried successfully, and a
   byte-for-byte physical mirror check after completion.
2. the rollback worker is SIGKILLed while its first real device write is inside
   the instrumented write method (after fsync), the archive is moved away, and
   a fresh ``RollbackVolume`` recovers to the epoch observed before exit; then
   a corrupt parent block makes the next rollback fail with ``CorruptBackup``
   and zero device writes.

A third scenario SIGKILLs the worker while it is paused at ``published`` to
cover the epoch-incremented recovery branch.
"""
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
    Archive, BLOCK, CorruptBackup, RollbackProtected, RollbackTooLarge,
    RollbackVolume)

KIB = 1024


# --------------------------------------------------------------------- devices
class FileDevice:
    """A fixed-length regular file used as a 4096-byte block device."""

    def __init__(self, path):
        self.path = Path(path)
        self.device_id = 'fixed-file:%s' % self.path.resolve()
        size = self.path.stat().st_size
        assert size % BLOCK == 0 and 1 <= size // BLOCK <= 4096
        self.block_count = size // BLOCK
        self._fd = os.open(str(self.path), os.O_RDWR)

    def read_block(self, index):
        return os.pread(self._fd, BLOCK, index * BLOCK)

    def write_block(self, index, data):
        os.pwrite(self._fd, bytes(data), index * BLOCK)
        os.fsync(self._fd)

    def close(self):
        try:
            os.close(self._fd)
        except OSError:
            pass


class CountingDevice:
    """Delegates to a device and counts write_block calls."""

    def __init__(self, inner):
        self._inner = inner
        self.writes = 0
        self.indices = []

    @property
    def device_id(self):
        return self._inner.device_id

    @property
    def block_count(self):
        return self._inner.block_count

    def read_block(self, index):
        return self._inner.read_block(index)

    def write_block(self, index, data):
        self.writes += 1
        self.indices.append(index)
        return self._inner.write_block(index, data)


class BarrierDevice:
    """First rollback write: complete the real write+fsync, report the block
    number, then block inside write_block until the parent replies or kills."""

    def __init__(self, inner, emit):
        self._inner = inner
        self._emit = emit
        self._first = True

    @property
    def device_id(self):
        return self._inner.device_id

    @property
    def block_count(self):
        return self._inner.block_count

    def read_block(self, index):
        return self._inner.read_block(index)

    def write_block(self, index, data):
        self._inner.write_block(index, data)
        if self._first:
            self._first = False
            self._emit({'event': 'first_write', 'index': index})
            reply = sys.stdin.readline()
            if reply == 'release\n':
                return
            # The parent either releases later (unused here) or SIGKILLs us.


# --------------------------------------------------------------------- helpers
def seeded_blocks(count=256, seed=0x5EED):
    """``count`` distinct deterministic 4 KiB blocks (never repeats)."""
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
    seen = set()
    total = 0
    for current, _dirs, names in os.walk(path):
        for name in names:
            p = os.path.join(current, name)
            try:
                st = os.stat(p)
            except OSError:
                continue
            import stat as stat_mod
            if not stat_mod.S_ISREG(st.st_mode):
                continue
            key = (st.st_dev, st.st_ino)
            if key in seen:
                continue
            seen.add(key)
            total += st.st_size
    return total


def budget_cap(limit):
    return 96 * KIB + (limit + 2) * BLOCK


def read_all_raw(device, count):
    return b''.join(device.read_block(i) for i in range(count))


def read_all_logical(volume, count):
    out = []
    for start in range(0, count, 16):
        out.extend(volume.read_blocks(list(range(start, min(start + 16, count)))))
    return b''.join(out)


def build_world(root, seed):
    root.mkdir(parents=True, exist_ok=True)
    blocks = seeded_blocks(256, seed)
    dev_path = root / 'device.bin'
    dev_path.write_bytes(b''.join(blocks))

    archive_path = root / 'archive.db'
    archive = Archive(archive_path)
    base_source = root / 'base.bin'
    base_source.write_bytes(b''.join(blocks))
    archive.capture('base', base_source)

    approved_one = bytes([0xA1]) * BLOCK
    approved_three = bytes([0xA3]) * BLOCK
    approved = bytearray(b''.join(blocks))
    approved[1 * BLOCK:2 * BLOCK] = approved_one
    approved[3 * BLOCK:4 * BLOCK] = approved_three
    approved_source = root / 'approved.bin'
    approved_source.write_bytes(bytes(approved))
    changed = archive.capture('approved', approved_source, parent='base')
    assert changed == 2, changed

    write_four = bytes([0x44]) * BLOCK
    retry_one = bytes([0x71]) * BLOCK
    write_ten = bytes([0x10]) * BLOCK
    write_twelve = bytes([0x12]) * BLOCK
    return {
        'root': root, 'blocks': blocks, 'dev_path': dev_path,
        'archive': archive_path, 'state': root / 'state',
        'appr1': approved_one, 'appr3': approved_three,
        'w4': write_four, 'w1': retry_one, 'w10': write_ten, 'w12': write_twelve,
    }


# ------------------------------------------------------------- worker protocol
def emit(event):
    sys.stdout.write(json.dumps(event) + '\n')
    sys.stdout.flush()


def worker_main():
    command = json.loads(sys.stdin.readline())
    state = command['state']
    dev_path = command['device']
    inner = FileDevice(dev_path)
    if command.get('barrier'):
        device = BarrierDevice(inner, emit)
    else:
        device = inner
    if command.get('create'):
        volume = RollbackVolume.create(state, device)
    else:
        volume = RollbackVolume(state, device)
    emit({'event': 'ready', 'epoch': volume.epoch(),
          'state_bytes': volume.storage_bytes()})

    archive = Archive(command['archive'])

    def phase_hook(phase):
        emit({'event': 'phase', 'phase': phase, 'epoch': volume.epoch(),
              'state_bytes': volume.storage_bytes()})
        reply = sys.stdin.readline()
        if reply.strip() != 'go':
            raise SystemExit(3)

    try:
        returned = archive.rollback_live(
            command['name'], volume,
            delta_limit_blocks=int(command['limit']),
            phase_hook=phase_hook)
    except Exception as exc:  # report every failure to the parent
        emit({'event': 'error', 'type': type(exc).__name__,
              'message': str(exc),
              'attrs': {k: v for k, v in getattr(exc, '__dict__', {}).items()
                        if isinstance(v, (int, str, bool, type(None)))}})
        sys.exit(1)
    emit({'event': 'done', 'returned': returned})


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


def wait_event(proc, kind, phase=None, timeout=30):
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('waiting for %s %s' % (kind, phase))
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
        if event.get('event') == kind and (
                phase is None or event.get('phase') == phase):
            return event


def send_go(proc, line='go'):
    proc.stdin.write(line.encode('utf-8') + b'\n')
    proc.stdin.flush()


def stop_worker(proc):
    proc.send_signal(signal.SIGKILL)
    rc = proc.wait(timeout=20)
    stderr = proc.stderr.read().decode('utf-8', 'replace')
    return rc, stderr


def move_archive(world, away):
    archive_name = world['archive'].name
    if away:
        for path in world['root'].glob(archive_name + '*'):
            shutil.move(str(path), str(world['root'] / ('moved-' + path.name)))
    else:
        for moved in world['root'].glob('moved-' + archive_name + '*'):
            original = world['root'] / moved.name[len('moved-'):]
            shutil.move(str(moved), str(original))


# ------------------------------------------------------------- scenario one
def scenario_one(root):
    w = build_world(root / 's1', seed=0x5EED)
    blocks = w['blocks']
    device = FileDevice(w['dev_path'])
    volume = RollbackVolume.create(w['state'], device)
    baseline = dir_bytes(w['state'])

    print('场景一: 256 个互异确定性块, approved 经健康父点 base 捕获, 仅块 1/3 不同')
    counter = CountingDevice(device)
    volume.device = counter
    try:
        Archive(w['archive']).rollback_live('approved', volume,
                                            delta_limit_blocks=1)
    except RollbackTooLarge as exc:
        assert (exc.required_blocks, exc.limit_blocks) == (2, 1)
        print('  额度=1 尝试回滚 -> RollbackTooLarge(需要=%d, 限额=%d); '
              '当前代数=%d; 设备写入=%d'
              % (exc.required_blocks, exc.limit_blocks, volume.epoch(),
                 counter.writes))
    else:
        raise AssertionError('quota-1 rollback must be rejected')
    assert volume.epoch() == 0 and counter.writes == 0

    proc = spawn_worker({'task': 'rollback', 'state': str(w['state']),
                         'device': str(w['dev_path']),
                         'archive': str(w['archive']), 'name': 'approved',
                         'limit': 2, 'create': False})
    ready = wait_event(proc, 'ready')
    assert ready['epoch'] == 0
    biz = RollbackVolume(w['state'], FileDevice(w['dev_path']))

    prepared = wait_event(proc, 'phase', phase='prepared')
    assert dir_bytes(w['state']) - baseline <= budget_cap(2)
    print('  额度=2 重试, 停在 prepared (事件代数=%d, 状态目录增长=%d <= %d)'
          % (prepared['epoch'], dir_bytes(w['state']) - baseline, budget_cap(2)))

    biz.write_block(4, w['w4'])
    assert biz.read_blocks([4])[0] == w['w4']
    try:
        biz.write_block(1, w['w1'])
    except RollbackProtected as exc:
        assert exc.index == 1
        print('  准备期写块 4 成功; 原样写块 1 -> RollbackProtected(index=%d), '
              '请求块号=%d, 原值不变' % (exc.index, exc.index))
    else:
        raise AssertionError('block 1 must be protected at prepared')

    values = biz.read_blocks([1, 3, 4])
    assert values == (blocks[1], blocks[3], w['w4'])
    print('  读 [1,3,4] -> 旧块1=%02x… 旧块3=%02x… 块4=新写值(%02x)'
          % (blocks[1][0], blocks[3][0], w['w4'][0]))

    send_go(proc)
    published = wait_event(proc, 'phase', phase='published')
    assert published['epoch'] == 1
    assert dir_bytes(w['state']) - baseline <= budget_cap(2)
    values = biz.read_blocks([1, 3, 4])
    assert values == (w['appr1'], w['appr3'], w['w4'])
    print('  停在 published: 公开代数=%d; 同读请求 -> approved块1=%02x… '
          'approved块3=%02x… 块4 仍为准备期写入'
          % (published['epoch'], w['appr1'][0], w['appr3'][0]))

    biz.write_block(1, w['w1'])  # the exact request rejected earlier
    assert biz.read_blocks([1])[0] == w['w1']
    print('  发布后原样重试块 1 成功 (值首字节=%02x), 回滚剩余处理不再写设备'
          % w['w1'][0])

    send_go(proc)
    done = wait_event(proc, 'done')
    assert done['returned'] == 2, done
    rc = proc.wait(timeout=20)
    stderr = proc.stderr.read().decode('utf-8', 'replace')
    assert rc == 0, (rc, stderr)
    print('  回滚进程正常结束, 返回差分块数=%d' % done['returned'])

    raw = read_all_raw(FileDevice(w['dev_path']), 256)
    expected = bytearray(b''.join(blocks))
    expected[1 * BLOCK:2 * BLOCK] = w['w1']
    expected[3 * BLOCK:4 * BLOCK] = w['appr3']
    expected[4 * BLOCK:5 * BLOCK] = w['w4']
    assert raw == bytes(expected), 'physical mirror mismatch'
    fresh = RollbackVolume(w['state'], FileDevice(w['dev_path']))
    assert fresh.epoch() == 1
    logical = read_all_logical(fresh, 256)
    assert logical == raw
    growth = fresh.storage_bytes() - baseline
    assert growth <= budget_cap(2), (growth, budget_cap(2))
    print('  逐字节核对物理卷通过: 块1=客户端最后确认值(%02x), '
          '块3=approved(%02x), 块4=准备期确认值(%02x), 其余=初始块'
          % (w['w1'][0], w['appr3'][0], w['w4'][0]))
    print('  重开实例代数=%d, 卷读取与设备原始块完全一致; 状态目录增长=%d 字节 '
          '(上限 %d)' % (fresh.epoch(), growth, budget_cap(2)))
    device.close()


# ------------------------------------------------------------- scenario two
def scenario_two(root):
    w = build_world(root / 's2', seed=0xB0B)
    blocks = w['blocks']
    device = FileDevice(w['dev_path'])
    volume = RollbackVolume.create(w['state'], device)
    baseline = dir_bytes(w['state'])

    print('场景二: 同样初始卷; 首块设备写入(fsync 完成)后在写方法内暂停并 SIGKILL')
    proc = spawn_worker({'task': 'rollback', 'state': str(w['state']),
                         'device': str(w['dev_path']),
                         'archive': str(w['archive']), 'name': 'approved',
                         'limit': 2, 'create': False, 'barrier': True})
    ready = wait_event(proc, 'ready')
    assert ready['epoch'] == 0
    biz = RollbackVolume(w['state'], FileDevice(w['dev_path']))
    prepared = wait_event(proc, 'phase', phase='prepared')
    assert prepared['epoch'] == 0

    biz.write_block(4, w['w4'])
    assert biz.read_blocks([4])[0] == w['w4']
    print('  prepared 期间确认普通写块 4 (首字节 %02x)' % w['w4'][0])
    send_go(proc)

    first = wait_event(proc, 'first_write')
    first_index = first['index']
    era_reader = RollbackVolume(w['state'], FileDevice(w['dev_path']))
    observed_epoch = era_reader.epoch()
    values = era_reader.read_blocks([1, 3, 4])
    if observed_epoch == 0:
        same_era = values[0] == blocks[1] and values[1] == blocks[3]
        era_name = '旧代'
    else:
        same_era = values[0] == w['appr1'] and values[1] == w['appr3']
        era_name = '新代'
    assert same_era, (observed_epoch, values[:2])
    assert values[2] == w['w4']
    raw_first = FileDevice(w['dev_path']).read_block(first_index)
    approved_at_first = {1: w['appr1'], 3: w['appr3']}[first_index]
    assert raw_first == approved_at_first
    assert dir_bytes(w['state']) - baseline <= budget_cap(2)
    print('  首块写入块号=%d 已 fsync 且写方法尚未返回; 另一实例退出前观测代数=%d,'
          ' 块1/3 同时属于%s, 块4 可读; 物理块%d 已是 approved 而逻辑视图仍整代一致'
          % (first_index, observed_epoch, era_name, first_index))

    rc, stderr = stop_worker(proc)
    assert rc == -9, (rc, stderr)
    print('  回滚进程已 SIGKILL (returncode=%d); 移走归档' % rc)
    move_archive(w, away=True)
    assert not w['archive'].exists()

    recovered = RollbackVolume(w['state'], FileDevice(w['dev_path']))
    assert recovered.epoch() == observed_epoch
    logical = read_all_logical(recovered, 256)
    raw = read_all_raw(FileDevice(w['dev_path']), 256)
    assert logical == raw
    expected = bytearray(b''.join(blocks))
    expected[4 * BLOCK:5 * BLOCK] = w['w4']
    assert raw == bytes(expected), 'post-crash recovery image mismatch'
    assert recovered.read_blocks([1, 3]) == (blocks[1], blocks[3])
    assert recovered.write_block(10, w['w10']) is None
    assert recovered.read_blocks([10])[0] == w['w10']
    growth = recovered.storage_bytes() - baseline
    assert growth <= budget_cap(2), (growth, budget_cap(2))
    print('  新对象重开恢复: 代数=%d 未跳变; 卷读取==设备全部原始块; '
          '全卷=旧代+期间块4确认写; 块10 新写成功' % recovered.epoch())
    print('  状态目录实际增长=%d 字节 (基数=%d, 上限=%d)'
          % (growth, baseline, budget_cap(2)))

    # Damage a parent block that the approved point covers via its chain.
    move_archive(w, away=False)
    connection = sqlite3.connect(str(w['archive']))
    try:
        connection.execute('UPDATE blocks SET contents=? WHERE name=? AND idx=?',
                           (b'X' * BLOCK, 'base', 1))
        connection.commit()
    finally:
        connection.close()
    counter = CountingDevice(recovered.device)
    recovered.device = counter
    try:
        Archive(w['archive']).rollback_live('approved', recovered,
                                             delta_limit_blocks=2)
    except CorruptBackup:
        print('  破坏父点 base 覆盖的块 1 后再回滚 -> CorruptBackup; '
              '设备写入=%d; 当前代数=%d' % (counter.writes, recovered.epoch()))
    else:
        raise AssertionError('corrupt parent block must raise CorruptBackup')
    assert counter.writes == 0 and recovered.epoch() == 0
    device.close()


# ------------------------------------------------------------- scenario three
def scenario_three(root):
    w = build_world(root / 's3', seed=0xC0FFEE)
    blocks = w['blocks']
    device = FileDevice(w['dev_path'])
    volume = RollbackVolume.create(w['state'], device)
    baseline = dir_bytes(w['state'])

    print('场景三(补充故障分支): 停在 published 时 SIGKILL, 代数已增加')
    proc = spawn_worker({'task': 'rollback', 'state': str(w['state']),
                         'device': str(w['dev_path']),
                         'archive': str(w['archive']), 'name': 'approved',
                         'limit': 2, 'create': False})
    wait_event(proc, 'ready')
    biz = RollbackVolume(w['state'], FileDevice(w['dev_path']))
    wait_event(proc, 'phase', phase='prepared')
    biz.write_block(4, w['w4'])
    send_go(proc)
    published = wait_event(proc, 'phase', phase='published')
    assert published['epoch'] == 1
    assert biz.read_blocks([1, 3, 4]) == (w['appr1'], w['appr3'], w['w4'])
    biz.write_block(1, w['w1'])  # confirmed post-publication write to D
    print('  published 暂停: 代数=%d; 块1 已按普通写改为客户端值, 块4 为准备期写入'
          % published['epoch'])

    rc, stderr = stop_worker(proc)
    assert rc == -9, (rc, stderr)
    move_archive(w, away=True)
    recovered = RollbackVolume(w['state'], FileDevice(w['dev_path']))
    assert recovered.epoch() == 1
    logical = read_all_logical(recovered, 256)
    raw = read_all_raw(FileDevice(w['dev_path']), 256)
    assert logical == raw
    expected = bytearray(b''.join(blocks))
    expected[1 * BLOCK:2 * BLOCK] = w['w1']
    expected[3 * BLOCK:4 * BLOCK] = w['appr3']
    expected[4 * BLOCK:5 * BLOCK] = w['w4']
    assert raw == bytes(expected)
    recovered.write_block(12, w['w12'])
    assert recovered.read_blocks([12])[0] == w['w12']
    growth = recovered.storage_bytes() - baseline
    assert growth <= budget_cap(2)
    print('  重开完成新代并保住确认写: 代数=%d; 物理镜像块1=客户端值/块3=approved/'
          '块4=准备期值; 块12 继续写入成功; 目录增长=%d <= %d'
          % (recovered.epoch(), growth, budget_cap(2)))
    device.close()


def main():
    with tempfile.TemporaryDirectory(prefix='rollback-accept-') as td:
        root = Path(td)
        scenario_one(root)
        scenario_two(root)
        scenario_three(root)
    print('\n新回滚验收场景全部通过')


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == '--worker':
        worker_main()
    else:
        main()
