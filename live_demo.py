"""Runnable walkthrough: online writes, capture admission, SIGKILL recovery."""
import json
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from archive import LiveImage, Archive, SnapshotFull, BLOCK  # noqa: E402

CAPTURE_WORKER = r'''
import json, sys
sys.path.insert(0, %r)
from archive import Archive, LiveImage

live = LiveImage(sys.argv[1])
archive = Archive(sys.argv[2])
limit = int(sys.argv[3])
parent = None if sys.argv[4] == '-' else sys.argv[4]

def on_progress(copied, total):
    if copied == 0:
        sys.stdout.write(json.dumps({'event': 'paused'}) + '\n'); sys.stdout.flush()
        sys.stdin.readline()

changed = archive.capture_live(sys.argv[5], live, snapshot_limit_blocks=limit,
                               parent=parent, on_progress=on_progress)
sys.stdout.write(json.dumps({'event': 'captured', 'changed': changed}) + '\n')
sys.stdout.flush()
'''


def read_image(live):
    out = []
    for start in range(0, live._blocks, 16):
        stop = min(start + 16, live._blocks)
        out.extend(live.read_blocks(list(range(start, stop))))
    return b''.join(out)


def spawn(root, live, archive, limit, parent, name):
    script = root / 'worker.py'
    script.write_text(CAPTURE_WORKER % str(Path(__file__).resolve().parent))
    return subprocess.Popen(
        [sys.executable, '-u', '-B', '-I', str(script), str(live.path),
         str(archive), str(limit), parent or '-', name],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        cwd=str(root))


def pause(capture):
    line = capture.stdout.readline()
    assert json.loads(line)['event'] == 'paused'


def main():
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        blocks = [bytes([i % 251 + 1]) * BLOCK for i in range(64)]
        source = root / 'initial.bin'
        source.write_bytes(b''.join(blocks))
        live = LiveImage.create(root / 'live', source)
        archive = Archive(root / 'archive.db')
        archive.capture('base', source)
        print('1) 镜像 %d 块, 目录初始 %d 字节'
              % (live._blocks, live.storage_bytes()))

        baseline = live.storage_bytes()
        live.write_blocks([(5, b'\x55' * BLOCK)])   # one block differs from base
        start = read_image(live)
        capture = spawn(root, live, archive.path, 1, 'base', 'online')
        pause(capture)
        print('2) 备份停在 copied=0; usage=%s' % (live.snapshot_usage(),))

        for step in range(192):
            live.write_blocks([(2, bytes([step % 251 + 1]) * BLOCK)])
        print('   块2 改写 192 次, 最新首字节=%#x, 额外版本=%d, 目录增长=%d 字节'
              % (live.read_blocks([2])[0][0], live.snapshot_usage()[2],
                 live.storage_bytes() - baseline))

        batch = [(2, blocks[2]), (1, b'\x91' * BLOCK), (4, b'\x94' * BLOCK)]
        try:
            live.write_blocks(batch)
        except SnapshotFull as full:
            print('3) 一批三块(恢复块2原值+改块1/块4) 被拒: 需要=%d 限额=%d, '
                  '三块字节未变=%s'
                  % (full.required_blocks, full.limit_blocks,
                     live.read_blocks([1, 2, 4]) ==
                     (blocks[1], bytes([191 + 1]) * BLOCK, blocks[4])))

        live.write_blocks([(1, b'\x91' * BLOCK), (2, blocks[2])])
        print('   去掉块4, 按先改块1再恢复块2 重试成功, 占用=%d'
              % live.snapshot_usage()[2])

        capture.stdin.write('go\n')
        capture.stdin.flush()
        result = json.loads(capture.stdout.readline())
        capture.wait()
        assert result['event'] == 'captured'
        print('4) 捕获完成, 经父点新增差分=%d; 重启归档恢复:' % result['changed'])
        out = root / 'restored.bin'
        Archive(archive.path).restore('online', out)
        print('   恢复内容与启动时点(块5=%#x)一致:'
              % start[5 * BLOCK], out.read_bytes() == start)
        print('   在线镜像最后已确认块1=%#x (恢复的启动点仍是块1原值)'
              % live.read_blocks([1])[0][0])

        # Second capture: fill the budget, then kill the backup.
        capture = spawn(root, live, archive.path, 8, 'base', 'interrupted')
        pause(capture)
        for index in range(8):
            live.write_blocks([(10 + index, bytes([0x40 + index]) * BLOCK)])
        try:
            live.write_blocks([(20, b'\x20' * BLOCK), (21, b'\x21' * BLOCK)])
        except SnapshotFull as full:
            print('5) 额度占满(8)后一批两块被拒: 需要=%d 限额=%d'
                  % (full.required_blocks, full.limit_blocks))
        capture.send_signal(signal.SIGKILL)
        capture.wait()
        print('   备份进程被 SIGKILL; 另开实例 usage=%s'
              % (LiveImage(live.path).snapshot_usage(),))

        reopened = LiveImage(live.path)
        assert reopened.read_blocks([10])[0][:1] == b'\x40'
        assert reopened.write_blocks([(20, b'\x20' * BLOCK), (21, b'\x21' * BLOCK)]) == 2
        print('6) 已确认写入仍可读, 原先被拒的一批原样写入成功')
        try:
            archive.restore('interrupted', root / 'never.bin')
        except KeyError:
            print('   重开归档确认中断捕获的点不可见 (KeyError)')
        latest = read_image(reopened)
        Archive(archive.path).capture_live('recovered', reopened,
                                            snapshot_limit_blocks=8, parent='base')
        Archive(archive.path).restore('recovered', root / 'recovered.bin')
        print('   重新捕获并恢复, 逐字节符合最新在线镜像:',
              (root / 'recovered.bin').read_bytes() == latest)


if __name__ == '__main__':
    main()
