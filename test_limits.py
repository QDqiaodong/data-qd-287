"""Exercise the 128-point retain cap and the two in-flight restore ceiling."""
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from archive import Archive, ArchiveBusy, BLOCK  # noqa: E402


def image(seed):
    return bytes(((seed * 13 + 5) % 251 + 1) for _ in range(BLOCK))


def main():
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        db = root / 'archive.db'
        source = root / 'src'
        archive = Archive(db, capture_limit=200 * 10 ** 6)
        for index in range(130):
            source.write_bytes(image(index))
            archive.capture('p%03d' % index, source)

        # retain must reject more than 128 distinct names.
        try:
            archive.reclaim(['p%03d' % i for i in range(129)])
        except ValueError:
            print('retain=129 -> ValueError OK')
        else:
            raise AssertionError('129 retain names must be rejected')

        # Exactly 128 is accepted and runs end to end.
        removed = archive.reclaim(['p%03d' % i for i in range(128)])
        print('retain=128 执行成功, 删除 %d 个点, 保留首点可恢复: ' % len(removed), end='')
        archive.restore('p000', root / 'p000.bin')
        print((root / 'p000.bin').read_bytes() == image(0))

        # Two in-flight restore slots: occupy them manually with a live pid,
        # then the next restore must raise ArchiveBusy.
        slots = []
        for index in range(2):
            slot = db / ('restore-%d' % index)
            slot.mkdir()
            (slot / 'pid').write_text(str(1))  # pid 1 always exists on Linux
            slots.append(slot)
        try:
            archive.restore('p000', root / 'blocked.bin')
        except ArchiveBusy:
            print('两个在途恢复槽占满 -> ArchiveBusy OK')
        else:
            raise AssertionError('third concurrent restore must be busy')
        for slot in slots:
            import shutil
            shutil.rmtree(slot)
        archive.restore('p000', root / 'free.bin')
        print('释放槽位后恢复成功:', (root / 'free.bin').read_bytes() == image(0))


if __name__ == '__main__':
    main()
