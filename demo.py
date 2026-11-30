from pathlib import Path
from tempfile import TemporaryDirectory

from archive import Archive, BLOCK


def exercise(root):
    source = root / 'volume.bin'
    archive = Archive(root / 'backup.db')
    source.write_bytes(b'A' * BLOCK + b'B' * BLOCK)
    assert archive.capture('base', source) == 2
    source.write_bytes(b'A' * BLOCK + b'C' * BLOCK)
    changed = archive.capture('daily', source, parent='base')
    archive.capture('discard', source, parent='base')
    archive = Archive(root / 'backup.db')
    try:
        archive.prune(['unknown'])
    except KeyError:
        unknown_rejected = True
    else:
        unknown_rejected = False
    removed = archive.prune(['daily'])
    dest = root / 'restored.bin'
    archive.restore('daily', dest)
    data = dest.read_bytes()
    assert data == b'A' * BLOCK + b'C' * BLOCK
    return changed, removed, unknown_rejected, (len(data), chr(data[0]), chr(data[-1]))


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        result = exercise(Path(temp))
        assert result == (1, ('discard',), True, (8192, 'A', 'C')), result
        print('delta_blocks=%s pruned=%s bad_retention_rejected=%s restored=%s' % result)
