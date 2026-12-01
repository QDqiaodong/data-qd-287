"""端到端验收: 救援包导出与离线站点恢复 (题目验收 1/2 的全部场景)。

只用标准库; 以 `python3 -u -B -I test_rescue.py` 运行。
"""
import hashlib
import os
import random
import shutil
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from archive import (Archive, BLOCK, CorruptBackup, RescueTooLarge,  # noqa: E402
                     RescueUnavailable, restore_rescue)

KIB = 1024
REF_BLOCKS = 384
TARGET_BLOCKS = 128
BUDGET = 32 * KIB


def ref_block(index):
    """确定性 LCG 产生难压缩的 4 KiB 块, 384 块彼此不同。"""
    state = (0x9E3779B97F4A7C15 ^ (index * 0xD1B54A32D192ED03)) & 0xFFFFFFFFFFFFFFFF
    out = bytearray(BLOCK)
    for pos in range(BLOCK):
        state = (state * 6364136223846793005 + 1442695040888963407) & 0xFFFFFFFFFFFFFFFF
        out[pos] = (state >> 33) & 0xFF
    return bytes(out)


def build_reference(path):
    with open(path, 'wb') as handle:
        for index in range(REF_BLOCKS):
            handle.write(ref_block(index))


def build_checkpoint(path):
    """126 个参考块(打乱) + 一块重复 + 一块参考镜像里没有的字节, 共 128 块。"""
    rng = random.Random(20261201)
    chosen = list(range(127, 253))          # 126 个编号
    rng.shuffle(chosen)
    duplicated = chosen[7]                  # 额外重复其中一块
    blocks = [ref_block(i) for i in chosen]
    blocks.append(ref_block(duplicated))    # 第 127 块是重复块
    novel = bytes((i * 37 + 11) % 256 for i in range(BLOCK))
    assert all(novel != ref_block(i) for i in range(REF_BLOCKS))
    blocks.append(novel)                    # 第 128 块参考镜像里没有
    assert len(blocks) == TARGET_BLOCKS
    with open(path, 'wb') as handle:
        handle.writelines(blocks)
    image = b''.join(blocks)
    return image, novel, duplicated, chosen


def make_reader(site_reference, log, *, bad=None, mode=None, fail_all=False):
    def read_reference(index, length):
        log.append((index, length))
        if fail_all:
            raise OSError('medium offline')
        if bad is not None and index == bad:
            if mode == 'wrong':
                return bytes((b ^ 0xFF) for b in _site_read(site_reference, index, length))
            if mode == 'short':
                return _site_read(site_reference, index, length)[: max(1, length // 2)]
            if mode == 'oserror':
                raise OSError('bad block %d' % index)
        return _site_read(site_reference, index, length)
    return read_reference


def _site_read(site_reference, index, length):
    with open(site_reference, 'rb') as handle:
        handle.seek(index * BLOCK)
        data = handle.read(length)
    if len(data) != length:
        raise OSError('short read at %d' % index)
    return data


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def scenario_one(root):
    print('== 验收 1: 受管库增量恢复点导出与四类恢复 ==')
    ref_path = root / 'reference.bin'
    build_reference(ref_path)
    checkpoint_path = root / 'checkpoint.img'
    image, novel, duplicated, chosen = build_checkpoint(checkpoint_path)
    image_digest = hashlib.sha256(image).hexdigest()

    # 受管库: 先以完整参考镜像为基快照, 再捕获增量 checkpoint。
    db = root / 'managed'
    archive = Archive(db, capture_limit=20 * 1024 * 1024)
    archive.capture('base', ref_path)
    changed = archive.capture('checkpoint', checkpoint_path, parent='base')
    print('   增量点 checkpoint 相对 base 变更块数 = %d (重复块与重排块均复用参考)'
          % changed)

    bundle = root / 'rescue1.bin'
    digest, packed = archive.export_rescue(
        'checkpoint', ref_path, bundle, byte_limit=BUDGET)
    assert digest == image_digest
    assert bundle.exists() and bundle.stat().st_size == packed <= BUDGET
    print('   实际救援包长 = %d 字节 (上限 %d), 镜像摘要 = %s'
          % (packed, BUDGET, digest[:16] + '…'))

    # 较小包限必须拒绝, 且不留下目标。
    small = root / 'rescue-small.bin'
    try:
        archive.export_rescue('checkpoint', ref_path, small, byte_limit=packed // 2)
    except RescueTooLarge as exc:
        print('   包限 %d 太小 -> RescueTooLarge: %s' % (packed // 2, exc))
    else:
        raise AssertionError('RescueTooLarge expected')
    assert not small.exists()

    # 已存在目标用 FileExistsError 拒绝。
    occupied = root / 'occupied.bin'
    occupied.write_bytes(b'x')
    try:
        archive.export_rescue('checkpoint', ref_path, occupied, byte_limit=BUDGET)
    except FileExistsError:
        print('   导出目标已存在 -> FileExistsError OK')
    else:
        raise AssertionError('FileExistsError expected')
    assert occupied.read_bytes() == b'x'

    # 不存在的恢复点 -> KeyError。
    try:
        archive.export_rescue('ghost', ref_path, root / 'x.bin', byte_limit=BUDGET)
    except KeyError:
        print('   未知恢复点 -> KeyError OK')
    else:
        raise AssertionError('KeyError expected')

    # 另一个不同镜像导出同名 checkpoint (独立库): 同样由参考块重排而来,
    # 但选取区间、排列与新块均不同, 因此是另一份镜像、另一个摘要。
    other_dir = root / 'other-archive'
    other_dir.mkdir()
    other_db = other_dir / 'archive.db'
    other_img = other_dir / 'checkpoint.img'
    other_rng = random.Random(987654321)
    other_pick = list(range(0, 127))
    other_rng.shuffle(other_pick)
    other_dup = other_pick[40]
    other_blocks = [ref_block(i) for i in other_pick]
    other_blocks.append(ref_block(other_dup))
    other_novel = bytes((i * 61 + 7) % 256 for i in range(BLOCK))
    other_blocks.append(other_novel)
    other_image = b''.join(other_blocks)
    assert other_image != image
    other_img.write_bytes(other_image)
    other_archive = Archive(other_db, capture_limit=20 * 1024 * 1024)
    other_archive.capture('checkpoint', other_img)
    bundle2 = other_dir / 'rescue2.bin'
    digest2, packed2 = other_archive.export_rescue(
        'checkpoint', ref_path, bundle2, byte_limit=BUDGET)
    assert digest2 != image_digest
    print('   第二份同名包导出完成: %d 字节, 不同摘要 = %s'
          % (packed2, digest2[:16] + '…'))

    # 运走后: 源库与源镜像均移除, 站点只留救援包、参考块读取接口与点名/摘要。
    site_ref = root / 'site-reference.bin'
    shutil.copy2(ref_path, site_ref)
    shutil.rmtree(db)
    ref_path.unlink()
    assert not db.exists() and not ref_path.exists()

    read_cap = len(chosen) * BLOCK            # 126 块的字节数
    print('   站点参考读取上限固定为 %d 字节 (= 126 块)' % read_cap)

    # 1a) 健康恢复, 记录一个实际请求过的块编号。
    log = []
    reader = make_reader(site_ref, log)
    target = root / 'restored-healthy.bin'
    published = restore_rescue(
        bundle, target, expected_name='checkpoint',
        expected_sha256=image_digest, read_reference=reader, read_limit=read_cap)
    assert published == len(image)
    assert target.read_bytes() == image
    requested = sorted({idx for idx, _length in log})
    assert sum(length for _idx, length in log) <= read_cap
    assert len(log) == len(requested)         # 同编号多次使用只读取一次
    probe = requested[len(requested) // 2]
    print('   健康恢复: 请求 %d 个不同参考块, 计费 %d 字节, 抽样坏块编号 = %d'
          % (len(requested), sum(length for _idx, length in log), probe))

    # 1b/c/d) 该编号持续 等长错误 / 短读 / OSError, 四次结果逐字节相同。
    for mode, label in (('wrong', '等长错误字节'), ('short', '短读'),
                        ('oserror', '抛 OSError')):
        fail_log = []
        fail_reader = make_reader(site_ref, fail_log, bad=probe, mode=mode)
        fail_target = root / ('restored-%s.bin' % mode)
        size = restore_rescue(
            bundle, fail_target, expected_name='checkpoint',
            expected_sha256=image_digest, read_reference=fail_reader,
            read_limit=read_cap)
        assert size == len(image)
        assert fail_target.read_bytes() == image
        charged = sum(length for _idx, length in fail_log)
        touched = [idx for idx, _length in fail_log]
        assert probe in touched               # 故障场景确实请求过坏块
        assert charged <= read_cap
        print('   故障[%s]: 实际请求坏块 %d, 计费 %d 字节 (限额 %d), 恢复逐字节一致'
              % (label, probe, charged, read_cap))

    # 验收 2 的场景也在同一站点继续。
    scenario_two(root, bundle, bundle2, image_digest, site_ref, read_cap, image)


def scenario_two(root, bundle, bundle2, image_digest, site_ref, read_cap, image):
    print('== 验收 2: 调度摘要、额度、损坏介质与发布保证 ==')

    # 2a) 第二份合法同名包 + 第一份调度摘要 -> wrong_point, 零次参考读取。
    log = []
    target = root / 'wrong-point.bin'
    try:
        restore_rescue(bundle2, target, expected_name='checkpoint',
                       expected_sha256=image_digest,
                       read_reference=make_reader(site_ref, log),
                       read_limit=read_cap)
    except RescueUnavailable as exc:
        assert exc.reason == 'wrong_point'
        print('   同名异库包 + 旧摘要 -> RescueUnavailable(reason=%r)' % exc.reason)
    else:
        raise AssertionError('wrong_point expected')
    assert log == [] and not target.exists()
    print('   零次参考读取 = %s, 无目标文件 = %s' % (log == [], not target.exists()))

    # 2b) 第一份包额度降为 0 -> read_limit, 零次读取, 无新增目标。
    log = []
    target = root / 'zero-limit.bin'
    try:
        restore_rescue(bundle, target, expected_name='checkpoint',
                       expected_sha256=image_digest,
                       read_reference=make_reader(site_ref, log), read_limit=0)
    except RescueUnavailable as exc:
        assert exc.reason == 'read_limit'
        print('   额度 0 -> RescueUnavailable(reason=%r)' % exc.reason)
    else:
        raise AssertionError('read_limit expected')
    assert log == [] and not target.exists()

    # 2c) 明显损坏的包 -> ValueError, 无目标。
    damaged = root / 'damaged.bin'
    raw = bytearray(bundle.read_bytes())
    raw[40] ^= 0xA5
    damaged.write_bytes(raw)
    target = root / 'damaged-out.bin'
    try:
        restore_rescue(damaged, target, expected_name='checkpoint',
                       expected_sha256=image_digest,
                       read_reference=make_reader(site_ref, []),
                       read_limit=read_cap)
    except ValueError as exc:
        print('   损坏包 -> ValueError: %s' % exc)
    else:
        raise AssertionError('ValueError expected')
    assert not target.exists()

    # 2d) 任何参考块都读不到, 额度充足 -> reference_unusable, 无目标。
    log = []
    target = root / 'all-dead.bin'
    try:
        restore_rescue(bundle, target, expected_name='checkpoint',
                       expected_sha256=image_digest,
                       read_reference=make_reader(site_ref, log, fail_all=True),
                       read_limit=read_cap)
    except RescueUnavailable as exc:
        assert exc.reason == 'reference_unusable'
        print('   全部参考块不可读 -> RescueUnavailable(reason=%r), 实读 %d 次'
              % (exc.reason, len(log)))
    else:
        raise AssertionError('reference_unusable expected')
    assert not target.exists()

    # 2e) 已有目标 -> FileExistsError, 原字节保留。
    existing = root / 'existing.bin'
    original = b'keep these bytes untouched'
    existing.write_bytes(original)
    try:
        restore_rescue(bundle, existing, expected_name='checkpoint',
                       expected_sha256=image_digest,
                       read_reference=make_reader(site_ref, []),
                       read_limit=read_cap)
    except FileExistsError:
        print('   目标已存在 -> FileExistsError OK, 原字节保留 = %s'
              % (existing.read_bytes() == original,))
    else:
        raise AssertionError('FileExistsError expected')
    assert existing.read_bytes() == original

    # 2f) 旧格式库: 含短尾块的备份, 脱离库恢复仍保持准确长度与尾字节。
    legacy_dir = root / 'legacy'
    legacy_dir.mkdir()
    legacy_db = legacy_dir / 'old.db'
    tail_size = BLOCK + 123
    tail_image = bytes((i * 17 + 3) % 256 for i in range(tail_size))
    legacy_src = legacy_dir / 'tail.img'
    legacy_src.write_bytes(tail_image)
    legacy = Archive(legacy_db)
    assert legacy._current_state() is None
    legacy.capture('tail-point', legacy_src)
    # 空参考镜像: 全部块内嵌, 同时验证尾块按真实短长度处理。
    empty_ref = legacy_dir / 'empty-ref.bin'
    empty_ref.write_bytes(b'')
    tail_bundle = legacy_dir / 'tail-rescue.bin'
    tail_digest, tail_packed = legacy.export_rescue(
        'tail-point', empty_ref, tail_bundle, byte_limit=BUDGET)
    legacy_db.unlink()
    tail_target = legacy_dir / 'tail-restored.bin'
    got = restore_rescue(
        tail_bundle, tail_target, expected_name='tail-point',
        expected_sha256=hashlib.sha256(tail_image).hexdigest(),
        read_reference=make_reader(empty_ref, []), read_limit=0)
    assert got == tail_size
    assert tail_target.read_bytes() == tail_image
    print('   旧格式库短尾块: 包 %d 字节, 恢复长度 %d, 尾字节 %r 一致'
          % (tail_packed, got, tail_target.read_bytes()[-4:]))

    # 2g) 依赖祖先被改坏: 即使目标点覆盖了坏块, 导出也必须拒绝。
    corrupt_dir = root / 'corrupt-chain'
    corrupt_dir.mkdir()
    cdb = corrupt_dir / 'archive.db'
    c_archive = Archive(cdb)
    base_img = corrupt_dir / 'base.img'
    base_img.write_bytes(bytes((i * 5 + 1) % 256 for i in range(2 * BLOCK)))
    c_archive.capture('base', base_img)
    child_img = corrupt_dir / 'child.img'
    child_data = bytearray(base_img.read_bytes())
    child_data[:BLOCK] = b'Z' * BLOCK          # 子点覆盖第 0 块
    child_img.write_bytes(child_data)
    c_archive.capture('child', child_img, parent='base')
    with closing(sqlite3.connect(cdb)) as dbh, dbh:
        dbh.execute('UPDATE blocks SET contents=? WHERE name=? AND idx=1',
                    (b'Q' * BLOCK, 'base'))   # 改坏祖先未被子点覆盖的块
    bad_bundle = corrupt_dir / 'should-not-exist.bin'
    try:
        c_archive.export_rescue('child', empty_ref, bad_bundle, byte_limit=MAX_RESCUE_LIMIT)
    except CorruptBackup:
        print('   祖先块被改坏 -> CorruptBackup, 导出拒绝')
    else:
        raise AssertionError('CorruptBackup expected')
    assert not bad_bundle.exists()

    # 2h) 参数校验: 布尔拒绝、越界拒绝、摘要格式。
    def expect_value_error(label, call):
        try:
            call()
        except ValueError:
            print('   %s -> ValueError OK' % label)
        else:
            raise AssertionError('%s must raise ValueError' % label)

    expect_value_error('byte_limit 布尔',
                       lambda: Archive(root / 'nv').export_rescue(
                           'checkpoint', site_ref, root / 'nv', byte_limit=True))
    expect_value_error('byte_limit 越界',
                       lambda: Archive(root / 'nv').export_rescue(
                           'checkpoint', site_ref, root / 'nv',
                           byte_limit=MAX_RESCUE_LIMIT + 1))
    expect_value_error('点名过长',
                       lambda: Archive(root / 'nv').export_rescue(
                           'x' * 129, site_ref, root / 'nv', byte_limit=BUDGET))
    expect_value_error('read_limit 布尔',
                       lambda: restore_rescue(
                           bundle, root / 'nv2', expected_name='checkpoint',
                           expected_sha256=image_digest,
                           read_reference=make_reader(site_ref, []),
                           read_limit=False))
    expect_value_error('摘要格式',
                       lambda: restore_rescue(
                           bundle, root / 'nv3', expected_name='checkpoint',
                           expected_sha256='ABC' + '0' * 61,
                           read_reference=make_reader(site_ref, []),
                           read_limit=read_cap))

    # 2i) 超过 32 MiB 的包结构非法 -> ValueError。
    huge = root / 'huge.bin'
    huge.write_bytes(b'RSCB' + b'\0' * (32 * 1024 * 1024))
    try:
        restore_rescue(huge, root / 'huge-out.bin', expected_name='checkpoint',
                       expected_sha256=image_digest,
                       read_reference=make_reader(site_ref, []),
                       read_limit=read_cap)
    except ValueError:
        print('   超 32 MiB 包 -> ValueError OK')
    else:
        raise AssertionError('ValueError expected')
    assert not (root / 'huge-out.bin').exists()


MAX_RESCUE_LIMIT = 32 * 1024 * 1024


def main():
    with tempfile.TemporaryDirectory() as temp:
        scenario_one(Path(temp))
    print('\n全部救援包验收场景通过')


if __name__ == '__main__':
    main()
