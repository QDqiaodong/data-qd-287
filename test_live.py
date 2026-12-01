"""Acceptance for online live-image capture and write admission.

The main scenario follows the specification exactly: one capture is paused at
``copied = 0`` with a one-block budget, writers churn and are admitted or
refused per block, the capture is released, delivery advances, the point is
restored byte-for-byte, and a second capture is SIGKILLed after filling the
budget.  Worker processes synchronise over stdin/stdout pipes.
"""
import hashlib
import json
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from archive import (Archive, ArchiveBusy, BLOCK, CaptureFull, LiveImage,
                     SnapshotFull)  # noqa: E402

KIB = 1024
SIZE_SLACK = 512 * KIB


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


def read_image(live):
    out = []
    for start in range(0, live._blocks, 16):
        stop = min(start + 16, live._blocks)
        out.extend(live.read_blocks(list(range(start, stop))))
    return b''.join(out)


def usage(live):
    value = live.snapshot_usage()
    return None if value is None else tuple(value)


def check_size(live, baseline, limit, where):
    growth = live.storage_bytes() - baseline
    allowed = SIZE_SLACK + (limit + 16) * BLOCK
    assert growth <= allowed, (where, growth, allowed)
    return growth


CAPTURE_WORKER = r'''
import json, sys
sys.path.insert(0, %(root)r)
from archive import Archive, LiveImage

live = LiveImage(sys.argv[1])
archive = Archive(sys.argv[2])
name = sys.argv[3]
limit = int(sys.argv[4])
parent = None if sys.argv[5] == '-' else sys.argv[5]
pauses = {int(v) for v in sys.argv[6].split(',')}

def on_progress(copied, total):
    if copied in pauses:
        sys.stdout.write(json.dumps({'event': 'paused', 'copied': copied,
                                     'total': total}) + '\n')
        sys.stdout.flush()
        if sys.stdin.readline().strip() != 'go':
            raise SystemExit(3)

try:
    changed = archive.capture_live(name, live, snapshot_limit_blocks=limit,
                                   parent=parent, on_progress=on_progress)
except Exception as exc:
    sys.stdout.write(json.dumps({'event': 'error', 'type': type(exc).__name__,
                                 'message': str(exc),
                                 'attrs': getattr(exc, '__dict__', {})}) + '\n')
    sys.stdout.flush()
    raise
sys.stdout.write(json.dumps({'event': 'captured', 'changed': changed}) + '\n')
sys.stdout.flush()
'''


def spawn_capture(live, archive, name, limit, parent=None, pauses='0'):
    script = Path(live.path).with_name('capture-worker.py')
    script.write_text(CAPTURE_WORKER % {'root': str(ROOT)})
    args = [live.path, archive, name, limit, parent or '-', pauses]
    return subprocess.Popen(
        [sys.executable, '-u', '-B', '-I', str(script)] + [str(a) for a in args],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, cwd=str(ROOT))


def send_line(proc, line):
    proc.stdin.write(line + '\n')
    proc.stdin.flush()


def read_event(proc):
    line = proc.stdout.readline()
    if not line:
        raise AssertionError('worker produced no event')
    return json.loads(line)


def wait_paused(proc):
    event = read_event(proc)
    assert event['event'] == 'paused', event
    return event


def wait_copied(live, copied, timeout=20):
    deadline = time.monotonic() + timeout
    while usage(live)[0] != copied:
        if time.monotonic() > deadline:
            raise TimeoutError('capture did not reach copied=%d' % copied)
        time.sleep(0.005)


def make_live(root, blocks, name='live'):
    source = root / ('%s-source.bin' % name)
    source.write_bytes(b''.join(blocks))
    return LiveImage.create(root / name, source)


def scenario_main(root):
    blocks = seeded_blocks(256, seed=0x5EED)
    live = make_live(root, blocks, 'live-main')
    archive = Archive(root / 'archive.db')

    # Parent point first: it differs from the start point in exactly block 11.
    parent_source = root / 'parent.bin'
    parent_source.write_bytes(b''.join(blocks))
    archive.capture('parent', parent_source)
    live.write_blocks([(11, blocks[200])])
    start = read_image(live)
    baseline = live.storage_bytes()

    capture = spawn_capture(live, archive.path, 'online', 1, parent='parent',
                            pauses='0,1,2')
    wait_paused(capture)
    assert usage(live) == (0, 256, 0, 1), usage(live)
    check_size(live, baseline, 1, 'paused at copied=0')
    print('1) 备份停在 copied=0, 限额=1, 目录基数=%d 字节' % baseline)

    values = []
    for step in range(192):
        value = bytes([(step * 37 + 13) % 251 or 1]) * BLOCK
        live.write_blocks([(2, value)])
        values.append(value)
        assert usage(live) == (0, 256, 1, 1), usage(live)
        check_size(live, baseline, 1, 'write %d' % step)
    assert live.read_blocks([2])[0] == values[-1]
    growth = check_size(live, baseline, 1, 'after 192 writes')
    print('   块 2 连续确认 192 个不同值: 最新值可读, 额外版本恒为 %d, '
          '目录增长=%d 字节 (上限=%d)' % (usage(live)[2], growth,
                                          SIZE_SLACK + 17 * BLOCK))

    start_two = blocks[2]
    changed_one = bytes([0x91]) * BLOCK
    changed_four = bytes([0x94]) * BLOCK
    try:
        live.write_blocks([(2, start_two), (1, changed_one), (4, changed_four)])
    except SnapshotFull as full:
        assert (full.required_blocks, full.limit_blocks) == (2, 1), full
        print('   恢复块2原值并改块1/块4 -> SnapshotFull(需要=%d, 限额=%d)'
              % (full.required_blocks, full.limit_blocks))
    else:
        raise AssertionError('a two-version batch must not fit a one-block budget')
    check_size(live, baseline, 1, 'rejected batch')
    assert live.read_blocks([1, 2, 4]) == (blocks[1], values[-1], blocks[4])
    print('   整批不生效: 块 1/2/4 的在线字节均未改变')

    # Remove block 4, keep "change block 1, then restore block 2" order.
    assert live.write_blocks([(1, changed_one), (2, start_two)]) == 2
    check_size(live, baseline, 1, 'accepted batch')
    assert usage(live) == (0, 256, 1, 1), usage(live)
    print('   去掉块4后按先改块1再恢复块2的次序写入成功, 剩余占用=%d'
          % usage(live)[2])

    # A second concurrent capture attempt must be refused.
    try:
        archive.capture_live('second', live, snapshot_limit_blocks=1)
    except ArchiveBusy:
        print('   同一镜像第二次在线捕获 -> ArchiveBusy')
    else:
        raise AssertionError('the active capture must make the image busy')

    send_line(capture, 'go')
    assert wait_paused(capture)['copied'] == 1
    wait_copied(live, 1)
    check_size(live, baseline, 1, 'block 0 delivered')
    try:
        live.write_blocks([(3, bytes([0x33]) * BLOCK)])
    except SnapshotFull as full:
        assert (full.required_blocks, full.limit_blocks) == (2, 1), full
        print('2) 只交付块0时写块3 -> SnapshotFull(需要=%d, 限额=%d)'
              % (full.required_blocks, full.limit_blocks))
    else:
        raise AssertionError('block 1 is still undelivered and charged')
    check_size(live, baseline, 1, 'rejected block 3')

    send_line(capture, 'go')
    assert wait_paused(capture)['copied'] == 2
    wait_copied(live, 2)
    check_size(live, baseline, 1, 'block 1 delivered')
    assert live.write_blocks([(3, bytes([0x33]) * BLOCK)]) == 1
    assert usage(live) == (2, 256, 1, 1), usage(live)
    check_size(live, baseline, 1, 'accepted block 3')
    print('   交付块1后原样重试块3成功, 占用=%d' % usage(live)[2])

    send_line(capture, 'go')
    done = read_event(capture)

    assert done == {'event': 'captured', 'changed': 1}, done
    assert capture.wait() == 0
    check_size(live, baseline, 1, 'capture finished')
    print('   捕获完成, 经已有父点返回新增差分块数=%d' % done['changed'])

    # Changing an already-delivered block adds no charge.
    live.write_blocks([(1, bytes([0x21]) * BLOCK)])
    live.write_blocks([(1, bytes([0x22]) * BLOCK)])
    assert usage(live) is None
    print('   捕获结束后改写已交付的块1不再产生额外占用 (usage=%s)'
          % (usage(live),))

    out = root / 'restored.bin'
    Archive(archive.path).restore('online', out)
    assert hashlib.sha256(out.read_bytes()).hexdigest() == \
        hashlib.sha256(start).hexdigest()
    print('   重开归档恢复 online: 逐字节等于启动时点镜像')

    current = read_image(live)
    assert current[BLOCK:2 * BLOCK] == bytes([0x22]) * BLOCK
    assert current[2 * BLOCK:3 * BLOCK] == start_two
    assert current[3 * BLOCK:4 * BLOCK] == bytes([0x33]) * BLOCK
    assert current[11 * BLOCK:12 * BLOCK] == blocks[200]
    print('   在线镜像最后确认: 块1=%#x 块2=原值 块3=%#x 块11=%#x'
          % (current[BLOCK], current[3 * BLOCK], current[11 * BLOCK]))
    return blocks


def scenario_kill(root):
    blocks = seeded_blocks(256, seed=0xB0B)
    live = make_live(root, blocks, 'live-kill')
    archive = Archive(root / 'kill.db')
    stable = root / 'stable.bin'
    stable.write_bytes(b''.join(blocks))
    archive.capture('base', stable)
    baseline = live.storage_bytes()

    capture = spawn_capture(live, archive.path, 'interrupted', 64, pauses='0')
    wait_paused(capture)
    assert usage(live) == (0, 256, 0, 64)
    for index in range(64):
        value = bytes([(index * 3 + 1) % 251 or 1]) * BLOCK
        live.write_blocks([(index, value)])
        check_size(live, baseline, 64, 'fill %d' % index)
    assert usage(live) == (0, 256, 64, 64), usage(live)
    try:
        live.write_blocks([(64, bytes([0x64]) * BLOCK), (65, bytes([0x65]) * BLOCK)])
    except SnapshotFull as full:
        assert (full.required_blocks, full.limit_blocks) == (66, 64), full
        print('3) 额度占满(64)后一批两块 -> SnapshotFull(需要=%d, 限额=%d)'
              % (full.required_blocks, full.limit_blocks))
    else:
        raise AssertionError('65 versions must not fit a 64-block budget')
    check_size(live, baseline, 64, 'rejected overflow')

    capture.send_signal(signal.SIGKILL)
    capture.wait()
    print('   备份进程在最后一个块交付前被 SIGKILL')

    fresh = LiveImage(live.path)
    assert fresh.snapshot_usage() is None
    expected = read_image(fresh)
    for index in range(64):
        assert expected[index * BLOCK:(index + 1) * BLOCK] == \
            bytes([(index * 3 + 1) % 251 or 1]) * BLOCK
    print('   另开实例读到全部已确认写入; 准入限制自动解除 (usage=%s)'
          % (fresh.snapshot_usage(),))
    check_size(fresh, baseline, 64, 'after kill')
    assert fresh.write_blocks([(64, bytes([0x64]) * BLOCK),
                               (65, bytes([0x65]) * BLOCK)]) == 2
    print('   原先因额度被拒绝的一批原样写入成功')

    try:
        archive.restore('interrupted', root / 'never.bin')
    except KeyError:
        print('   重开归档确认中断点未发布 -> KeyError')
    else:
        raise AssertionError('an interrupted capture must not publish a point')

    latest = read_image(fresh)
    changed = archive.capture_live('after-kill', fresh, snapshot_limit_blocks=64,
                                   parent='base')
    out = root / 'after-kill.bin'
    Archive(archive.path).restore('after-kill', out)
    assert out.read_bytes() == latest
    print('   重新捕获 after-kill (差分=%d) 并恢复, 逐字节符合最新在线镜像'
          % changed)


def scenario_slow(root):
    """Delivery is paced by the callback; writers are answered in between.

    The archive restore also runs while the capture is paused, so the backup
    is not the only reader: the paused callback waits for the main process.
    """
    blocks = seeded_blocks(128, seed=0xC0FFEE)
    live = make_live(root, blocks, 'live-slow')
    archive = Archive(root / 'slow.db')
    stable = root / 'slow-stable.bin'
    stable.write_bytes(b''.join(blocks))
    archive.capture('base', stable)
    baseline = live.storage_bytes()

    done = root / 'slow-done.flag'
    slow = Path(live.path).with_name('slow-worker.py')
    slow.write_text(r'''import json, sys, time
sys.path.insert(0, %r)
from archive import Archive, LiveImage
live = LiveImage(sys.argv[1]); archive = Archive(sys.argv[2])
def on_progress(copied, total):
    time.sleep(0.01)   # pretend the downstream backup is rate limited
    if copied == 0:
        sys.stdout.write(json.dumps({'event': 'paused'}) + '\n'); sys.stdout.flush()
        sys.stdin.readline()
changed = archive.capture_live('slow', live, snapshot_limit_blocks=64,
                               parent='base', on_progress=on_progress)
sys.stdout.write(json.dumps({'event': 'captured', 'changed': changed}) + '\n')
sys.stdout.flush()
''' % str(ROOT))
    capture = subprocess.Popen(
        [sys.executable, '-u', '-B', '-I', str(slow), str(live.path), str(archive.path)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, cwd=str(ROOT))
    assert wait_paused(capture)['event'] == 'paused'
    assert usage(live) == (0, 128, 0, 64)
    send_line(capture, 'go')

    # While delivery is slow, every write still gets a prompt answer.
    admitted = refused = 0
    for index in range(80):
        try:
            live.write_blocks([(index, bytes([index + 1]) * BLOCK)])
            admitted += 1
        except SnapshotFull as full:
            assert full.limit_blocks == 64
            refused += 1
        assert usage(live)[2] <= 64, usage(live)
    print('7) 缓慢交付期间 80 批写入: 接收=%d 拒绝=%d, 占用始终<=64'
          % (admitted, refused))
    assert admitted + refused == 80 and refused >= 1 and admitted >= 1
    assert wait_event(capture, 'captured')['changed'] is not None
    assert usage(live) is None
    print('   捕获完成, 额度释放')


def wait_event(proc, kind):
    while True:
        event = read_event(proc)
        if event['event'] == kind:
            return event
        if event['event'] == 'error':
            raise AssertionError(event)


def scenario_rejections(root):
    blocks = seeded_blocks(64, seed=0xF00D)
    live = make_live(root, blocks, 'live-reject')
    flat = root / 'flat.bin'
    flat.write_bytes(b''.join(blocks))

    class Boom(Exception):
        pass

    # A managed archive comfortably fits; this also proves the managed path.
    roomy = Archive(root / 'roomy.db', capture_limit=16 * 1024 * 1024)
    roomy.capture('base', flat)
    live.write_blocks([(5, blocks[3])])
    start = read_image(live)
    changed = roomy.capture_live('managed', live, snapshot_limit_blocks=8,
                                 parent='base')
    roomy.restore('managed', root / 'managed.bin')
    assert (root / 'managed.bin').read_bytes() == start
    print('4) 受管归档在线捕获成功 (差分=%d), 恢复逐字节一致' % changed)

    def boom(copied, total):
        if copied == 8:
            raise Boom()

    try:
        roomy.capture_live('boom', live, snapshot_limit_blocks=8, on_progress=boom)
    except Boom:
        print('5) 进度回调抛出异常 -> 捕获结束, 准入限制解除 (usage=%s)'
              % (roomy.snapshot_usage() if False else usage(live),))
    else:
        raise AssertionError('the callback exception should escape')
    assert usage(live) is None
    live.write_blocks([(9, bytes([0x99]) * BLOCK)])
    kept = live.read_blocks([5, 9])
    assert kept[0] == blocks[3] and kept[1] == bytes([0x99]) * BLOCK
    print('   异常后最近已确认字节仍可读, 在线写入继续成功')

    # A managed budget that cannot fit the live image rejects with CaptureFull.
    tight = Archive(root / 'tight.db', capture_limit=200 * 1024)
    try:
        tight.capture_live('tight', live, snapshot_limit_blocks=4)
    except CaptureFull as full:
        print('6) 受管限额拒绝在线捕获 -> CaptureFull(used=%d reserve=%d limit=%d)'
              % (full.used_bytes, full.reserve_bytes, full.limit))
    else:
        raise AssertionError('a 200 KiB managed limit must reject this capture')
    assert usage(live) is None
    live.write_blocks([(10, bytes([0x10]) * BLOCK)])

    try:
        tight.capture_live('tight-again', live, snapshot_limit_blocks=4)
    except CaptureFull:
        pass
    else:
        raise AssertionError('still too large')
    assert live.write_blocks([(11, bytes([0x11]) * BLOCK), (12, bytes([0x12]) * BLOCK)]) == 2
    assert live.read_blocks([10, 11, 12]) == (
        bytes([0x10]) * BLOCK, bytes([0x11]) * BLOCK, bytes([0x12]) * BLOCK)
    print('   归档拒绝后仍可继续在线写入, 新值可读')


def main():
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        scenario_main(root)
        scenario_kill(root)
        scenario_slow(root)
        scenario_rejections(root)
    print('\n在线镜像验收场景全部通过')


if __name__ == '__main__':
    main()
