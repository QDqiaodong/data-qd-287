"""End-to-end acceptance for managed reclamation (scenarios from the spec).

Synchronisation uses stdin/stdout pipes between the parent and two worker
processes. Workers can be stopped with SIGKILL at either reclaim phase.
"""
import hashlib
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from archive import Archive, CaptureFull, reserve_for, BLOCK  # noqa: E402

KIB = 1024
FULL = 128 * KIB


def image(seed, size=FULL):
    return bytes(((seed * 31 + i * 7) % 251 + 1) for i in range(size))


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def build_legacy(root):
    db = root / 'archive.db'
    source = root / 'source.bin'
    pre = Archive(db)
    base = image(1)
    keep = bytearray(base)
    keep[-BLOCK:] = image(9)[-BLOCK:]
    discard = image(2)
    other = image(3)
    spare = image(4)
    late = bytearray(discard)
    late[:BLOCK] = image(5)[:BLOCK]
    next_image = image(6, 512 * KIB)
    images = {'base': base, 'keep': bytes(keep), 'discard': discard,
              'other': other, 'spare': spare, 'late': bytes(late),
              'next': next_image}

    source.write_bytes(base)
    pre.capture('base', source)
    source.write_bytes(bytes(keep))
    pre.capture('keep', source, parent='base')
    source.write_bytes(discard)
    pre.capture('discard', source)
    source.write_bytes(other)
    pre.capture('other', source)
    source.write_bytes(spare)
    pre.capture('spare', source)
    legacy_bytes = db.stat().st_size
    return db, source, pre, images, legacy_bytes


def worker_main():
    """Worker process: drives either a reclaim or a restore under pipe control."""
    command = json.loads(sys.stdin.readline())
    try:
        if command['task'] == 'reclaim':
            archive = Archive(command['archive'])

            def hook(phase):
                sys.stdout.write(json.dumps({'event': 'phase', 'phase': phase}) + '\n')
                sys.stdout.flush()
                if phase == 'prepared':
                    assert sys.stdin.readline().strip() == 'proceed'
                elif phase == 'published':
                    assert sys.stdin.readline().strip() == 'proceed'

            removed = archive.reclaim(command['retain'], phase_hook=hook)
            sys.stdout.write(json.dumps({'event': 'done', 'removed': list(removed)}) + '\n')
            sys.stdout.flush()
        elif command['task'] == 'restore':
            archive = Archive(command['archive'])

            def on_snapshot():
                sys.stdout.write(json.dumps({'event': 'snapshot'}) + '\n')
                sys.stdout.flush()
                assert sys.stdin.readline().strip() == 'proceed'

            archive.restore(command['name'], command['target'], on_snapshot=on_snapshot)
            sys.stdout.write(json.dumps({'event': 'restored'}) + '\n')
            sys.stdout.flush()
        elif command['task'] == 'capture':
            archive = Archive(command['archive'])
            changed = archive.capture(command['name'], command['source'],
                                      parent=command.get('parent'))
            sys.stdout.write(json.dumps({'event': 'captured', 'changed': changed}) + '\n')
            sys.stdout.flush()
    except Exception as exc:  # report any failure back to the parent
        sys.stdout.write(json.dumps({'event': 'error', 'type': type(exc).__name__,
                                     'message': str(exc),
                                     'attrs': getattr(exc, '__dict__', {})}) + '\n')
        sys.stdout.flush()
        sys.exit(1)


def spawn(task, **payload):
    proc = subprocess.Popen([sys.executable, '-u', '-B', '-I', __file__, '--worker'],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            text=True, cwd=str(ROOT))
    proc.stdin.write(json.dumps({'task': task, **payload}) + '\n')
    proc.stdin.flush()
    proc._buffer = ''
    return proc


def _read_event(proc, deadline):
    """Read one JSON event line from the worker before ``deadline``."""
    import selectors
    selector = selectors.DefaultSelector()
    selector.register(proc.stdout, selectors.EVENT_READ)
    try:
        while '\n' not in proc._buffer:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            ready = selector.select(min(remaining, 0.5))
            if ready:
                chunk = os.read(proc.stdout.fileno(), 65536)
                if not chunk:
                    return None
                proc._buffer += chunk.decode()
    finally:
        selector.close()
    line, proc._buffer = proc._buffer.split('\n', 1)
    return json.loads(line)


def wait_event(proc, expected, timeout=20):
    """Wait for a phase ('prepared'/'published') or a named completion event."""
    deadline = time.monotonic() + timeout
    while True:
        event = _read_event(proc, deadline)
        if event is None:
            if proc.poll() is not None:
                raise AssertionError('worker exited waiting for %s' % expected)
            if time.monotonic() >= deadline:
                raise TimeoutError(expected)
            continue
        kind = event['event']
        if kind == 'phase':
            if event['phase'] == expected:
                return event
        elif kind == expected:
            return event
        if kind == 'error':
            raise AssertionError('worker error: %s' % event)


def send(proc, token='proceed'):
    proc.stdin.write(token + '\n')
    proc.stdin.flush()


def restore_check(archive, name, target, expected):
    assert not target.exists()
    archive.restore(name, target)
    assert digest(target) == hashlib.sha256(expected).hexdigest()


def scenario_one_and_two(root):
    db, source, pre_enabled, images, legacy_bytes = build_legacy(root)
    limit = legacy_bytes + 384 * KIB
    print('1) 旧库启用: 原文件 %d 字节, 上限 %d 字节' % (legacy_bytes, limit))
    managed = Archive(db, capture_limit=limit)
    assert managed.storage_bytes() >= legacy_bytes
    assert isinstance(Archive(db)._read_state().limit, int)
    try:
        Archive(db, capture_limit=limit + 1)
    except ValueError:
        print('   上限不一致重开 -> ValueError OK')
    else:
        raise AssertionError('limit change must raise')

    maintenance = spawn('reclaim', archive=str(db), retain=['keep'])
    wait_event(maintenance, 'prepared')
    print('2) 维护停在 prepared, 用启用前实例确认 late')
    source.write_bytes(images['late'])
    changed = pre_enabled.capture('late', source, parent='discard')
    print('   late 提交成功, 变更块=%d' % changed)

    reader = spawn('restore', archive=str(db), name='other',
                   target=str(root / 'other.out'))
    wait_event(reader, 'snapshot')
    print('3) 旧读者已固定目录视图, 暂停在 on_snapshot')

    send(maintenance)
    wait_event(maintenance, 'published')
    print('4) 维护已发布新目录, SIGKILL 维护进程')
    maintenance.send_signal(signal.SIGKILL)
    maintenance.wait()

    fresh = Archive(db)
    restore_check(fresh, 'keep', root / 'keep.out', images['keep'])
    restore_check(fresh, 'late', root / 'late.out', images['late'])
    restore_check(fresh, 'base', root / 'base.out', images['base'])
    restore_check(fresh, 'discard', root / 'discard.out', images['discard'])
    print('5) 新实例恢复 keep/late 及其祖先 base/discard: 逐字节一致')
    for gone in ('other', 'spare'):
        target = root / ('gone-%s.out' % gone)
        try:
            fresh.restore(gone, target)
        except KeyError:
            pass
        else:
            raise AssertionError('%s should be gone' % gone)
        assert not target.exists()
    print('   新恢复 other/spare -> KeyError 且未创建目标文件')

    used_while_reader = fresh.storage_bytes()
    source.write_bytes(images['next'])
    reserve = reserve_for(len(images['next']))
    try:
        pre_enabled.capture('next', source)
    except CaptureFull as exc:
        full = exc
        print('6) 旧读者占用时捕获 next -> CaptureFull:')
        print('   used=%d reserve=%d limit=%d (used+reserve=%d)'
              % (exc.used_bytes, exc.reserve_bytes, exc.limit,
                 exc.used_bytes + exc.reserve_bytes))
        assert (exc.used_bytes, exc.reserve_bytes, exc.limit) == (
            used_while_reader, reserve, limit)
    else:
        raise AssertionError('CaptureFull expected')
    import sqlite3
    rows = [r[0] for r in sqlite3.connect(fresh._read_state().catalog)
            .execute('SELECT name FROM point')]
    assert 'next' not in rows
    print('   库内无 next 点, 独立文件测量占用=%d 字节, 与准入报出 used 一致: %s'
          % (used_while_reader, full.used_bytes == used_while_reader))

    send(reader)
    done = wait_event(reader, 'restored')
    assert reader.wait() == 0 and done['event'] == 'restored'
    print('7) 解除暂停, 旧读者完成 other 发布, 逐字节一致: %s'
          % (digest(root / 'other.out') == hashlib.sha256(images['other']).hexdigest()))

    # Reader exit alone must make the space reclaimable without another reclaim.
    recovered = Archive(db)
    used_after = recovered.storage_bytes()
    drop = used_while_reader - used_after
    print('8) 读者退出后物理占用 %d -> %d, 独立文件测量下降 %d 字节 (>=128KiB: %s)'
          % (used_while_reader, used_after, drop, drop >= 128 * KIB))
    assert drop >= 128 * KIB
    changed = pre_enabled.capture('next', source)
    print('9) 原样重试 next 成功 (变更块=%d), 未再发起维护' % changed)
    reopened = Archive(db)
    restore_check(reopened, 'next', root / 'next.out', images['next'])
    print('   重开后 next 逐字节恢复一致')
    return limit


def scenario_three(root, limit):
    db, source, _pre, images, _legacy_bytes = build_legacy(root)
    Archive(db, capture_limit=limit)
    maintenance = spawn('reclaim', archive=str(db), retain=['keep'])
    wait_event(maintenance, 'prepared')
    source.write_bytes(images['late'])
    Archive(db).capture('late', source, parent='discard')
    print('10) 第二库: prepared 期间确认 late 后 SIGKILL 维护')
    maintenance.send_signal(signal.SIGKILL)
    maintenance.wait()

    reopened = Archive(db)
    for name in ('other', 'spare', 'late'):
        restore_check(reopened, name, root / ('k3-%s.out' % name), images[name])
    print('    重开后 other/spare/late 均可逐字节恢复 (清理未发布)')

    removed = reopened.reclaim(['keep', 'late'])
    print('11) 显式保留 keep,late 再维护, 删除返回=%s' % (removed,))
    assert removed == ('other', 'spare')
    restore_check(reopened, 'keep', root / 'k3-keep.out', images['keep'])
    restore_check(reopened, 'late', root / 'k3-late2.out', images['late'])
    restore_check(reopened, 'base', root / 'k3-base.out', images['base'])
    restore_check(reopened, 'discard', root / 'k3-discard.out', images['discard'])
    print('    两条保留链 keep->base 与 late->discard 均可恢复')


def main():
    with tempfile.TemporaryDirectory() as one, tempfile.TemporaryDirectory() as three:
        limit = scenario_one_and_two(Path(one))
        scenario_three(Path(three), limit)
    print('\n全部验收场景通过')


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == '--worker':
        worker_main()
    else:
        main()
