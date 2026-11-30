"""SIGKILL fault-domain checks at the prepared and published phase boundaries."""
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

from acceptance import (build_legacy, spawn, wait_event, send, restore_check,
                        digest)  # noqa: E402
from archive import Archive  # noqa: E402


def kill_at(phase, root):
    db, source, _pre, images, legacy = build_legacy(root)
    Archive(db, capture_limit=legacy + 384 * 1024)
    maintenance = spawn('reclaim', archive=str(db), retain=['keep'])
    wait_event(maintenance, 'prepared')
    source.write_bytes(images['late'])
    Archive(db).capture('late', source, parent='discard')
    if phase == 'prepared':
        maintenance.send_signal(signal.SIGKILL)
        maintenance.wait()
    else:
        send(maintenance)
        wait_event(maintenance, 'published')
        maintenance.send_signal(signal.SIGKILL)
        maintenance.wait()
    return db, images


def main():
    with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
        # Killed at prepared: nothing was published.
        db, images = kill_at('prepared', Path(a))
        reopened = Archive(db)
        gen_before = reopened._read_state().generation
        for name in ('base', 'keep', 'discard', 'other', 'spare', 'late'):
            restore_check(reopened, name, Path(a) / ('pre-%s.bin' % name), images[name])
        print('SIGKILL@prepared: 目录代次仍为 %d, 全部六个点(含确认的 late)可恢复'
              % gen_before)

        # Killed at published: new directory live, confirmed writes kept.
        db, images = kill_at('published', Path(b))
        reopened = Archive(db)
        gen = reopened._read_state().generation
        assert gen == 1, gen
        for name in ('base', 'keep', 'discard', 'late'):
            restore_check(reopened, name, Path(b) / ('post-%s.bin' % name), images[name])
        for gone in ('other', 'spare'):
            try:
                reopened.restore(gone, Path(b) / 'gone.bin')
            except KeyError:
                pass
            else:
                raise AssertionError('%s should be removed' % gone)
        print('SIGKILL@published: 新目录代次 %d 生效, 保留链可恢复, other/spare 已下线'
              % gen)
    print('故障域检查通过')


if __name__ == '__main__':
    main()
