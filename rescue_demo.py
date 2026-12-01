"""脱离源库的救援包导/恢复可运行例子。

展示:
  1. 在主站用旧参考镜像导出救援包, 并看到实际包长;
  2. 包预算不足时调用方拿到 RescueTooLarge, 且没有目标文件;
  3. 离线站点在一块参考介质持续故障时仍逐字节恢复;
  4. 调度摘要不符时零次参考读取即被拒绝 (wrong_point)。

运行: python3 -u -B -I rescue_demo.py
"""
import hashlib
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from archive import (Archive, BLOCK, RescueTooLarge, RescueUnavailable,  # noqa: E402
                     restore_rescue)

KIB = 1024


def block(seed):
    state = seed & 0xFFFFFFFFFFFFFFFF
    out = bytearray(BLOCK)
    for pos in range(BLOCK):
        state = (state * 6364136223846793005 + 1442695040888963407) & 0xFFFFFFFFFFFFFFFF
        out[pos] = (state >> 33) & 0xFF
    return bytes(out)


def main():
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        reference = root / 'reference.bin'
        source = root / 'image.bin'
        with open(reference, 'wb') as handle:
            for index in range(64):
                handle.write(block(index + 1))
        # 目标镜像: 重排参考块并追加一块参考里没有的新字节。
        image = b''.join([block(i) for i in range(32, 0, -1)] +
                         [block(7), bytes(range(256)) * 16])
        source.write_bytes(image)
        digest = hashlib.sha256(image).hexdigest()

        archive = Archive(root / 'archive.db', capture_limit=10 * 1024 * 1024)
        archive.capture('checkpoint', source)

        bundle = root / 'rescue.bin'
        _digest, packed = archive.export_rescue(
            'checkpoint', reference, bundle, byte_limit=32 * KIB)
        print('1) 救援包已导出: 实际包长 %d 字节 (上限 32 KiB), 镜像 %d 块'
              % (packed, len(image) // BLOCK))

        tight = root / 'tight.bin'
        try:
            archive.export_rescue('checkpoint', reference, tight,
                                  byte_limit=4 * KIB)
        except RescueTooLarge as exc:
            print('2) 预算不足 -> RescueTooLarge: %s; 目标存在 = %s'
                  % (exc, tight.exists()))

        # 源库与源镜像离场, 站点只有救援包和参考块读取接口。
        shutil.rmtree(archive.path)
        reference.unlink()
        # 重新生成站点参考 (真实站点由只读镜像提供)。
        site_reference = root / 'site-reference.bin'
        with open(site_reference, 'wb') as handle:
            for index in range(64):
                handle.write(block(index + 1))

        calls = []

        def read_reference(index, length):
            calls.append((index, length))
            with open(site_reference, 'rb') as handle:
                handle.seek(index * BLOCK)
                data = handle.read(length)
            if index == 12:                       # 该编号介质持续故障
                raise OSError('block %d unreadable' % index)
            return data

        target = root / 'restored.bin'
        size = restore_rescue(
            bundle, target, expected_name='checkpoint',
            expected_sha256=digest, read_reference=read_reference,
            read_limit=64 * BLOCK)
        print('3) 坏块 12 持续 OSError: 参考读取 %d 次, 恢复 %d 字节, 逐字节一致 = %s'
              % (len(calls), size, target.read_bytes() == image))

        calls.clear()
        try:
            restore_rescue(
                bundle, root / 'wrong.bin', expected_name='checkpoint',
                expected_sha256='0' * 64,
                read_reference=read_reference, read_limit=64 * BLOCK)
        except RescueUnavailable as exc:
            print('4) 调度摘要不符 -> RescueUnavailable(reason=%r), 参考读取 %d 次'
                  % (exc.reason, len(calls)))


if __name__ == '__main__':
    main()
