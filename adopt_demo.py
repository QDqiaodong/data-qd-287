"""端到端验收: 从部分损坏的源库接管仍可验明的恢复点。

只用标准库; 以 `python3 -u -B -I adopt_demo.py` 运行。
"""
import hashlib
import shutil
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from archive import (Archive, BLOCK, AdoptionRejected, CorruptBackup)  # noqa: E402

LIMIT = 2 * BLOCK + 83


def named_block(tag):
    """确定性、彼此不同的 4 KiB 块 (按标签派生)。"""
    state = (0x9E3779B97F4A7C15 ^ (sum(tag.encode('ascii')) * 0xD1B54A32D192ED03)) \
        & 0xFFFFFFFFFFFFFFFF
    out = bytearray(BLOCK)
    for pos in range(BLOCK):
        state = (state * 6364136223846793005 + 1442695040888963407) \
            & 0xFFFFFFFFFFFFFFFF
        out[pos] = (state >> 33) & 0xFF
    return bytes(out)


A, B, C, G, X, Y, Z = (named_block(t) for t in 'ABCGXYZ')
assert len({A, B, C, G, X, Y, Z}) == 7


def sha(data):
    return hashlib.sha256(data).hexdigest()


def blob_total(db_path):
    with closing(sqlite3.connect(db_path)) as db:
        return db.execute(
            'SELECT COALESCE(SUM(LENGTH(contents)),0) FROM blocks').fetchone()[0]


def point_names(db_path):
    with closing(sqlite3.connect(db_path)) as db:
        return tuple(r[0] for r in db.execute('SELECT name FROM point ORDER BY name'))


def build_sites(root):
    """建立备用站 (seed=A+B+C) 与损坏前的源库。"""
    dest_dir = root / 'dest'
    src_dir = root / 'src'
    root.mkdir(parents=True, exist_ok=True)
    dest_dir.mkdir()
    src_dir.mkdir()
    dest_db = dest_dir / 'archive.db'
    src_db = src_dir / 'archive.db'

    dest = Archive(dest_db)
    (dest_dir / 'seed.img').write_bytes(A + B + C)
    dest.capture('seed', dest_dir / 'seed.img')

    source = Archive(src_db)
    base_img = src_dir / 'base.img'
    base_img.write_bytes(G + B + C)
    source.capture('base', base_img)

    clean_img = src_dir / 'clean.img'
    clean_img.write_bytes(A + X + C)
    source.capture('clean', clean_img, parent='base')

    cut_img = src_dir / 'cut.img'
    cut_img.write_bytes(G[:83])
    source.capture('cut', cut_img, parent='base')

    dirty_img = src_dir / 'dirty.img'
    dirty_img.write_bytes(G + Z + C)
    source.capture('dirty', dirty_img, parent='base')

    extra_img = src_dir / 'extra.img'
    extra_img.write_bytes(A + X + Y)
    source.capture('extra', extra_img, parent='clean')

    # 模拟坏块: base 的第一个块行只剩原 4 KiB 的前 97 字节。
    with closing(sqlite3.connect(src_db)) as db, db:
        db.execute('UPDATE blocks SET contents=SUBSTR(contents,1,97) '
                   "WHERE name='base' AND idx=0")
    return dest, source, dest_db, src_db


def scenario_success(root):
    print('== 验收 1: 损坏源库的整批接管 ==')
    dest, source, dest_db, src_db = build_sites(root / 'case1')

    # 普通恢复仍按原契约逐层核验: clean 的坏祖先 base 必须被拒绝。
    bad_target = root / 'case1' / 'clean-direct.bin'
    try:
        source.restore('clean', bad_target)
    except CorruptBackup:
        print('   普通恢复 clean: 坏祖先 -> CorruptBackup 拒绝 OK')
    else:
        raise AssertionError('clean restore must fail on corrupt ancestor')
    assert not bad_target.exists()

    before = blob_total(dest_db)
    before_names = point_names(dest_db)
    points, added = dest.adopt_verified(
        source, ['extra', 'cut', 'clean'], payload_limit=LIMIT)
    after = blob_total(dest_db)

    expect = {
        'extra': sha(A + X + Y),
        'cut': sha(G[:83]),
        'clean': sha(A + X + C),
    }
    assert points == (('extra', expect['extra']),
                      ('cut', expect['cut']),
                      ('clean', expect['clean'])), points
    assert added == LIMIT == after - before, (added, after - before)
    print('   本次新增 BLOB 字节 = %d (额度 %d, 实测库内 BLOB 增量一致)'
          % (added, LIMIT))
    print('   返回点名/摘要顺序 = %s' % ([n for n, _ in points],))

    # 接管后不得再读源库: 直接用备用站恢复三个点核对完整字节, 含短尾。
    for name, data in (('extra', A + X + Y), ('clean', A + X + C),
                       ('cut', G[:83])):
        target = root / 'case1' / ('%s.bin' % name)
        dest.restore(name, target)
        got = target.read_bytes()
        assert got == data and len(got) == len(data)
    print('   备用站恢复: extra=%d 字节, clean=%d 字节, cut=%d 字节短尾, 全部逐字节一致'
          % (len(A + X + Y), len(A + X + C), 83))
    assert before_names == ('seed',) and point_names(dest_db) == \
        ('clean', 'cut', 'extra', 'seed')
    return dest_db, src_db


def scenario_rejections(root):
    print('== 验收 2a: 额度少 1 字节 -> payload_limit, 库内无痕迹 ==')
    dest, source, dest_db, _src = build_sites(root / 'case2a')
    before = blob_total(dest_db)
    try:
        dest.adopt_verified(source, ['extra', 'cut', 'clean'],
                            payload_limit=LIMIT - 1)
    except AdoptionRejected as exc:
        assert (exc.reason, exc.name) == ('payload_limit', None)
        print('   拒绝原因 = %s, name = %r' % (exc.reason, exc.name))
    else:
        raise AssertionError('payload_limit rejection expected')
    assert point_names(dest_db) == ('seed',)
    assert blob_total(dest_db) == before
    print('   seed 仍可见, 新增点不可见, BLOB 总量未变 = %d 字节' % before)

    print('== 验收 2b: 同批追加无法验明的 dirty -> unverified_point ==')
    dest, source, dest_db, _src = build_sites(root / 'case2b')
    before = blob_total(dest_db)
    try:
        dest.adopt_verified(
            source, ['extra', 'cut', 'clean', 'dirty'], payload_limit=LIMIT)
    except AdoptionRejected as exc:
        assert (exc.reason, exc.name) == ('unverified_point', 'dirty')
        print('   拒绝原因 = %s, name = %r' % (exc.reason, exc.name))
    else:
        raise AssertionError('unverified_point rejection expected')
    assert point_names(dest_db) == ('seed',)
    assert blob_total(dest_db) == before
    print('   seed 仍可见, 新增点不可见, BLOB 总量未变 = %d 字节' % before)


def scenario_disconnect(root):
    print('== 验收 2c: 拔源介质后重开备用站, 增量捕获与裁剪 ==')
    dest_db, src_db = scenario_success(root / 'case3-root')
    # 模拟源介质拔除: 整个源目录删除, 备用站重新打开。
    shutil.rmtree(src_db.parent)
    assert not src_db.exists()
    dest = Archive(dest_db)

    work = root / 'case3-root' / 'case1'
    carry_img = work / 'carry.img'
    carry_data = A + named_block('W') + Y          # 相对 extra 只改中间一块
    carry_img.write_bytes(carry_data)
    changed = dest.capture('carry', carry_img, parent='extra')
    assert changed == 1
    print('   从 extra 增量捕获 carry: 变更块数 = %d' % changed)

    removed = dest.prune(['carry', 'cut'])
    print('   prune 保留 carry/cut, 删除 = %s' % (removed,))

    for name, data in (('carry', carry_data), ('cut', G[:83])):
        target = work / ('final-%s.bin' % name)
        dest.restore(name, target)
        assert target.read_bytes() == data
    print('   断开源库后恢复: carry=%d 字节、cut=%d 字节短尾, 逐字节一致'
          % (len(carry_data), 83))


def main():
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        scenario_rejections(root)
        scenario_disconnect(root)
    print('\n全部接管验收场景通过')


if __name__ == '__main__':
    main()
