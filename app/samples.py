"""Deterministic sample segments for the workbench.

Every generated segment obeys the workbench constraints (magic=2, no or
gzip compression, batches <= 8 MiB, non-empty record keys) except for the
single deliberate corruption that gives the bad samples their name.
"""

import os
import struct

from .codec import (build_batch, make_control_record, Record,
                    COMPRESSION_GZIP, COMPRESSION_NONE,
                    CONTROL_ABORT, CONTROL_COMMIT,
                    NO_PRODUCER_ID, NO_PRODUCER_EPOCH, NO_SEQUENCE,
                    expected_crc, HEADER_SIZE)
from .legacy import (build_legacy_plain, build_legacy_wrapper)

TS = 1_700_000_000_000


def rec(offset, key, value, ts=None, headers=()):
    if isinstance(key, str):
        key = key.encode()
    if isinstance(value, str):
        value = value.encode()
    return Record(offset, ts if ts is not None else TS + offset,
                  key, value, headers=headers)


def tomb(offset, key, ts=None):
    if isinstance(key, str):
        key = key.encode()
    return Record(offset, ts if ts is not None else TS + offset, key, None)


def data_batch(records, *, compression=COMPRESSION_NONE,
               producer_id=NO_PRODUCER_ID,
               producer_epoch=NO_PRODUCER_EPOCH,
               base_sequence=NO_SEQUENCE, transactional=False,
               leader_epoch=0):
    return build_batch(
        records, compression=compression,
        producer_id=producer_id, producer_epoch=producer_epoch,
        base_sequence=base_sequence, is_transactional=transactional,
        partition_leader_epoch=leader_epoch)


def marker_batch(offset, pid, epoch, marker, *, compression=COMPRESSION_NONE,
                 leader_epoch=0, ts=None):
    r = make_control_record(marker, coordinator_epoch=10,
                            metadata=b"", offset=offset,
                            timestamp=ts if ts is not None else TS + offset)
    # Kafka control batches set the control flag but NOT the transactional
    # flag; they still carry producer id/epoch for txn correlation.
    return build_batch(
        [r], base_offset=offset, compression=compression,
        producer_id=pid, producer_epoch=epoch, base_sequence=NO_SEQUENCE,
        is_transactional=False, is_control=True,
        partition_leader_epoch=leader_epoch)


# ---------------------------------------------------------------------------
# Good sample: interleaved committed/aborted/pending transactions, tombstones,
# gzip and plain batches, producer epoch supersession.
# ---------------------------------------------------------------------------

def build_good_segment():
    parts = []
    # 0-1 plain non-transactional batch.
    parts.append(data_batch([
        rec(0, "color", "blue"),
        rec(1, "shape", "square"),
    ]))
    # 2-3 gzip batch.
    parts.append(data_batch([
        rec(2, "color", "green"),
        rec(3, "taste", "sour"),
    ], compression=COMPRESSION_GZIP))
    # Producer 100 epoch 0 transaction: committed (4-5 data, 6 marker).
    parts.append(data_batch([
        rec(4, "shape", "circle"),
        rec(5, "temp", "cold"),
    ], producer_id=100, producer_epoch=0, base_sequence=0,
        transactional=True, compression=COMPRESSION_GZIP))
    parts.append(marker_batch(6, 100, 0, CONTROL_COMMIT))
    # Producer 200 epoch 1 transaction: aborted (7 data, 8 marker).
    parts.append(data_batch([
        rec(7, "shape", "triangle"),
    ], producer_id=200, producer_epoch=1, base_sequence=0,
        transactional=True))
    parts.append(marker_batch(8, 200, 1, CONTROL_ABORT))
    # Tombstone for taste (9) plus update of color (10).
    parts.append(data_batch([
        tomb(9, "taste"),
        rec(10, "color", "red"),
    ]))
    # Producer 100 epoch 1 supersedes epoch 0: committed (11,12).
    parts.append(data_batch([
        rec(11, "temp", "hot"),
        rec(12, "shape", "star"),
    ], producer_id=100, producer_epoch=1, base_sequence=0,
        transactional=True))
    parts.append(marker_batch(13, 100, 1, CONTROL_COMMIT))
    # Producer 300 epoch 2 transaction left pending (no marker).
    parts.append(data_batch([
        rec(14, "color", "invisible-pending"),
        rec(15, "order", "pending-only"),
    ], producer_id=300, producer_epoch=2, base_sequence=0,
        transactional=True, compression=COMPRESSION_GZIP))
    # A late non-txn record at 16 so the pending txn is mid-log.
    parts.append(data_batch([rec(16, "shape", "hexagon")]))
    # Producer 100 reappears with its old epoch 0 *after* epoch 1 was
    # already seen: a non-fatal low-epoch warning. The batch parses but is
    # hidden from the committed view (epoch superseded).
    parts.append(data_batch([
        rec(17, "temp", "stale-epoch0"),
    ], producer_id=100, producer_epoch=0, base_sequence=1,
        transactional=True, compression=COMPRESSION_GZIP))
    parts.append(marker_batch(18, 100, 0, CONTROL_COMMIT))
    return b"".join(parts)


def build_empty_txn_segment():
    parts = [
        data_batch([rec(0, "keep", "v1")]),
        # Transaction with data, then a following update makes its only
        # key redundant -> compaction removes data + COMMIT together.
        data_batch([rec(1, "ephemeral", "v1")],
                   producer_id=50, producer_epoch=0, base_sequence=0,
                   transactional=True),
        marker_batch(2, 50, 0, CONTROL_COMMIT),
        data_batch([rec(3, "ephemeral", "v2")]),
    ]
    return b"".join(parts)


# ---------------------------------------------------------------------------
# Mixed magic=1 / magic=2 segments (format upgrade scenario)
# ---------------------------------------------------------------------------

def _legacy_inner_blob(records, start_offset, timestamp_type=0):
    """Serialize plain legacy entries with *relative* offsets 0..n-1."""
    blob = bytearray()
    for idx, r in enumerate(records):
        blob += build_legacy_plain(
            start_offset + idx, r.timestamp, r.key, r.value,
            timestamp_type=timestamp_type)
    # Rewrite the offset fields to relative offsets for inner entries.
    pos = 0
    for idx in range(len(records)):
        struct.pack_into(">q", blob, pos, idx)
        msg_size = struct.unpack_from(">i", blob, pos + 8)[0]
        pos += 12 + msg_size
    return bytes(blob)


def build_mixed_legacy_segment():
    """A legal mixed segment: plain + gzip legacy prefix, then v2 batches.

    Offsets 0..6 are magic=1 (two plain messages, then a gzip wrapper with
    three inner messages); magic=2 batches continue at offset 7.
    """
    parts = []
    # Plain uncompressed magic=1 messages at offsets 0 and 1.
    parts.append(build_legacy_plain(0, TS + 0, b"color", b"old-blue"))
    parts.append(build_legacy_plain(1, TS + 1, b"shape", b"old-square",
                                   timestamp_type=1))
    # Gzip wrapper whose three inner messages take absolute offsets 2..4
    # (outer offset is the last inner entry's absolute offset).
    inner_recs = [
        Record(2, TS + 2, b"color", b"green"),
        Record(3, TS + 3, b"taste", b"sour"),
        Record(4, TS + 4, b"shape", b"circle"),
    ]
    blob = _legacy_inner_blob(inner_recs, 2)
    parts.append(build_legacy_wrapper(blob, outer_offset=4,
                                      outer_timestamp=TS + 4))
    # More plain legacy messages at 5 and 6, then magic=2 from 7 onward.
    parts.append(build_legacy_plain(5, TS + 5, b"order", b"legacy-5"))
    parts.append(build_legacy_plain(6, TS + 6, b"temp", b"legacy-6"))
    # Magic=2 tail: ordinary non-transactional plus a committed transaction.
    parts.append(data_batch([
        rec(7, "color", "red"),
        rec(8, "shape", "star"),
    ]))
    parts.append(data_batch([
        rec(9, "order", "txn-9"),
    ], producer_id=100, producer_epoch=0, base_sequence=0,
        transactional=True, compression=COMPRESSION_GZIP))
    parts.append(marker_batch(10, 100, 0, CONTROL_COMMIT))
    return b"".join(parts)


def build_legacy_only_segment():
    """A pure magic=1 segment (plain + gzip wrapper) for upgrade tests."""
    parts = [
        build_legacy_plain(0, TS + 0, b"a", b"1"),
        build_legacy_plain(1, TS + 1, b"b", b"2"),
    ]
    inner = _legacy_inner_blob([
        Record(2, TS + 2, b"a", b"3"),
        Record(3, TS + 3, b"c", b"4"),
    ], 2)
    parts.append(build_legacy_wrapper(inner, outer_offset=3,
                                      outer_timestamp=TS + 3))
    parts.append(build_legacy_plain(4, TS + 4, b"d", b"5"))
    return b"".join(parts)


# ---------------------------------------------------------------------------
# Corruption builders
# ---------------------------------------------------------------------------

def _flip_crc(segment):
    raw = bytearray(segment)
    raw[17] ^= 0xFF  # byte 17 is inside the CRC field (16..19)
    return bytes(raw)


def build_bad_magic_segment():
    good = build_good_segment()
    # Header layout: baseOffset 0-7, batchLength 8-11,
    # partitionLeaderEpoch 12-15, magic byte 16.  Magic 0 is neither the
    # supported legacy value (1) nor the v2 value (2).
    raw = bytearray(good)
    raw[16] = 0
    return bytes(raw)


def build_bad_crc_segment():
    good = build_good_segment()
    # Corrupt the second batch (the gzip one); first batch stays valid.
    first_len = 12 + struct.unpack_from(">i", good, 8)[0]
    raw = bytearray(good)
    raw[first_len + 17] ^= 0xFF
    return bytes(raw)


def build_out_of_bounds_segment():
    good = build_good_segment()
    first_len = 12 + struct.unpack_from(">i", good, 8)[0]
    raw = bytearray(good[:first_len])
    # Declare a batch length extending well beyond the file.
    raw += struct.pack(">q", 2)                 # baseOffset
    raw += struct.pack(">i", 10 * 1024 * 1024)  # batchLength
    raw += struct.pack(">i", 0)                 # leader epoch
    raw.append(2)                               # magic
    raw += b"\x00" * (HEADER_SIZE - 16)
    return bytes(raw)


def build_offset_regression_segment():
    good = build_good_segment()
    first_len = 12 + struct.unpack_from(">i", good, 8)[0]
    second_len = 12 + struct.unpack_from(">i", good, first_len + 8)[0]
    head = good[:first_len + second_len]
    # New batch whose base offset (0) is below the previous one.
    bad = data_batch([
        rec(0, "color", "rewind"),
        rec(1, "shape", "rewind"),
    ])
    return head + bad


def build_bad_control_segment():
    good = build_good_segment()
    first_len = 12 + struct.unpack_from(">i", good, 8)[0]
    head = good[:first_len]
    # A control-flagged batch containing two ordinary data records and an
    # invalid marker value.
    bad_key = bytes([0])
    bad_value = struct.pack(">h", 10) + b"\x00" + bytes([99])
    r1 = Record(2, TS + 2, bad_key, bad_value)
    r2 = Record(3, TS + 3, b"x", b"y")
    bad = build_batch([r1, r2], base_offset=2,
                      producer_id=9, producer_epoch=0,
                      is_transactional=False, is_control=True)
    return head + bad


def build_truncated_segment():
    good = build_good_segment()
    first_len = 12 + struct.unpack_from(">i", good, 8)[0]
    second_len = 12 + struct.unpack_from(">i", good, first_len + 8)[0]
    # Keep the first two batches and half of the next batch's header.
    return good[:first_len + second_len + 20]


def build_gzip_bad_segment():
    good = data_batch([rec(0, "a", "1"), rec(1, "b", "2")],
                      compression=COMPRESSION_GZIP)
    raw = bytearray(good)
    # Damage the gzip payload well inside the stream (gzip header is
    # 10 bytes, so offset 74 is safely past both batch and gzip headers).
    flip_at = min(len(raw) - 5, HEADER_SIZE + 13)
    raw[flip_at] ^= 0x5A
    # Recompute CRC so the failure is specifically the gzip layer.
    crc = expected_crc(bytes(raw))
    raw[17:21] = struct.pack(">I", crc)
    return bytes(raw)


# ---------------------------------------------------------------------------
# Legacy (magic=1) corruption builders
# ---------------------------------------------------------------------------

def build_legacy_after_v2_segment():
    """A v2 batch followed by a legacy message: the boundary is illegal."""
    head = data_batch([rec(0, "color", "blue")])
    tail = build_legacy_plain(1, TS + 1, b"shape", b"late-legacy")
    return head + tail


def build_legacy_offset_mismatch_segment():
    """A gzip wrapper whose inner relative offsets are not 0..n-1."""
    parts = [build_legacy_plain(0, TS + 0, b"a", b"1")]
    blob = bytearray(_legacy_inner_blob([
        Record(1, TS + 1, b"b", b"2"),
        Record(2, TS + 2, b"c", b"3"),
    ], 1))
    # Corrupt the second inner entry's relative offset (1 -> 5).  CRCs of
    # the inner messages do not cover the offset field, so the failure is
    # specifically the inner/outer offset mismatch.
    first_msg_size = struct.unpack_from(">i", blob, 8)[0]
    struct.pack_into(">q", blob, 12 + first_msg_size, 5)
    parts.append(build_legacy_wrapper(bytes(blob), outer_offset=2,
                                      outer_timestamp=TS + 2))
    return b"".join(parts)


def build_legacy_truncated_segment():
    """A legacy prefix whose trailing magic=1 entry is cut mid-header.

    The truncation happens while only legacy entries have been seen, so
    the failure is a truncated tail rather than an out-of-order legacy
    message.
    """
    good = build_legacy_only_segment()
    # Append 20 of the 30 legacy prefix bytes (a full entry would follow).
    partial = bytearray(build_legacy_plain(5, TS + 5, b"x", b"y"))
    return good + bytes(partial[:20])


def build_legacy_bad_crc_segment():
    """A legacy plain message whose CRC32 does not match its content."""
    raw = bytearray(build_legacy_plain(0, TS + 0, b"a", b"1"))
    raw[12] ^= 0xFF  # byte 12 is the first CRC32 byte
    return bytes(raw)


SAMPLES = [
    ("good-interleaved", "交错事务与墓碑（合法）",
     "提交/中止/未决事务、epoch 顶替、gzip、墓碑全部交错的合法段",
     build_good_segment),
    ("empty-txn", "空事务样本（合法）",
     "压实后事务数据全部作废时，COMMIT 标记须随数据一同删除",
     build_empty_txn_segment),
    ("mixed-legacy-v2", "混合 magic=1/2 段（合法）",
     "段首为旧 magic=1 消息（无压缩+gzip 包装），后半截为 magic=2 批次，"
     "可挂载、可升级导出为纯 v2 段",
     build_mixed_legacy_segment),
    ("legacy-only", "纯 magic=1 旧消息段（合法）",
     "全部为旧格式消息（无压缩与 gzip 包装），升级后得到纯 v2 段",
     build_legacy_only_segment),
    ("bad-magic", "坏魔数",
     "首个批次 magic 被改成 0，工作台仅支持 magic=1（旧消息）与 magic=2",
     build_bad_magic_segment),
    ("bad-crc", "CRC32C 失配",
     "第二个批次内容被篡改但 CRC 未更新",
     build_bad_crc_segment),
    ("out-of-bounds", "批次越界",
     "批次声明长度超出段文件尾部",
     build_out_of_bounds_segment),
    ("offset-regression", "位移倒挂",
     "后续批次的 base offset 小于前一批次",
     build_offset_regression_segment),
    ("bad-control", "坏控制批",
     "控制批含两条记录且 marker 类型非法",
     build_bad_control_segment),
    ("truncated-tail", "断尾",
     "最后一个批次只写入了部分头部字节",
     build_truncated_segment),
    ("bad-gzip", "gzip 载荷损坏",
     "CRC 正确但 gzip 解压失败",
     build_gzip_bad_segment),
    ("legacy-after-v2", "旧消息出现在 v2 批之后",
     "magic=1 消息出现在 magic=2 批次之后，混合段边界非法",
     build_legacy_after_v2_segment),
    ("legacy-offset-mismatch", "旧包装内外位移对不上",
     "gzip 包装内第二条消息的相对位移不是连续序列，内外位移矛盾",
     build_legacy_offset_mismatch_segment),
    ("legacy-truncated", "旧消息断尾",
     "段尾的 magic=1 消息只写入部分头部字节",
     build_legacy_truncated_segment),
    ("legacy-bad-crc", "旧消息 CRC32 失配",
     "magic=1 消息的 CRC32 与内容不符",
     build_legacy_bad_crc_segment),
]


def generate_all(directory):
    os.makedirs(directory, exist_ok=True)
    manifest = []
    for name, title, description, builder in SAMPLES:
        path = os.path.join(directory, name + ".log")
        data = builder()
        with open(path, "wb") as fh:
            fh.write(data)
        manifest.append({
            "name": name,
            "title": title,
            "description": description,
            "file": name + ".log",
            "size": len(data),
        })
    return manifest
