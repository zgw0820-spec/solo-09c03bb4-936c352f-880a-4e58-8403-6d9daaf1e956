"""Streaming upgrade of mixed magic=1/magic=2 segments to pure magic=2.

Upgrade rules (see project requirements):

* Every magic=2 batch is copied **byte-for-byte** -- no re-sealing, no CRC
  recomputation.
* Every magic=1 gzip wrapper becomes exactly one magic=2 batch holding the
  wrapper's inner records (uncompressed on the v2 side), preserving each
  record's original absolute offset, key/value, timestamp and timestamp
  type.
* Consecutive uncompressed magic=1 messages are merged into as few v2
  batches as possible, never exceeding the 8 MiB v2 batch limit.  A
  synthesized batch is flushed early whenever appending the next record
  would make any consumer-group unread offset land strictly *inside* the
  batch, so later compaction can never treat the synthesized batch as a
  cross-boundary batch it must leave behind.
* The output contains only magic=2 batches, keeps strict physical offset
  order and, once mounted, yields the same records and committed key/value
  view as the original partition.

The writer is streaming: at most one synthesized batch payload (bounded by
the 8 MiB batch size) is held in memory, and v2 verbatim copies move in
1 MiB chunks.
"""

import os

from .codec import (build_batch, seal_record_to_stream, encode_record,
                    COMPRESSION_NONE, NO_PRODUCER_ID, NO_PRODUCER_EPOCH,
                    NO_SEQUENCE, MAX_BATCH_BYTES, HEADER_SIZE)
from .segment import SegmentError, REASON_LEGACY_REQUIRES_UPGRADE


class UpgradeStats:
    def __init__(self):
        self.input_bytes = 0
        self.output_bytes = 0
        self.v2_batches_copied = 0
        self.wrappers_converted = 0
        self.plain_legacy_messages = 0
        self.synthesized_batches = 0
        self.boundary_flushes = 0
        self.size_flushes = 0
        # Consumer offsets that forced an early flush (each one may force
        # several, so this is the set of distinct offsets).
        self.group_boundary_offsets = set()

    def to_dict(self):
        return {
            "input_bytes": self.input_bytes,
            "output_bytes": self.output_bytes,
            "v2_batches_copied": self.v2_batches_copied,
            "wrappers_converted": self.wrappers_converted,
            "plain_legacy_messages": self.plain_legacy_messages,
            "synthesized_batches": self.synthesized_batches,
            "boundary_flushes": self.boundary_flushes,
            "size_flushes": self.size_flushes,
            "group_boundary_offsets": sorted(self.group_boundary_offsets),
        }


# A synthesized v2 batch must stay strictly below 8 MiB including header.
_MAX_PAYLOAD = MAX_BATCH_BYTES - HEADER_SIZE


def plan_group_boundaries(view, group_offsets):
    """Sorted distinct, in-range consumer unread offsets."""
    if view.batches:
        first = view.batches[0].base_offset
        last = view.batches[-1].last_offset + 1
    else:
        return []
    out = set()
    for off in group_offsets:
        if off is None:
            continue
        if first < off <= last:
            out.add(int(off))
    return sorted(out)


def upgrade_segment(view, output_path, group_offsets=()):
    """Stream the upgraded pure-v2 segment to *output_path*."""
    if view.fatal is not None:
        raise SegmentError(
            view.fatal["reason"],
            "cannot upgrade a segment with a fatal parse error",
            position=view.fatal.get("position"))
    if not view.has_legacy:
        raise SegmentError(
            REASON_LEGACY_REQUIRES_UPGRADE,
            "segment contains no magic=1 legacy entries; nothing to "
            "upgrade (use compaction for pure magic=2 segments)")

    boundaries = plan_group_boundaries(view, group_offsets)
    stats = UpgradeStats()

    # Pending state for a run of consecutive plain legacy messages.
    pending_payload = bytearray()
    pending_base_offset = None
    pending_base_ts = None
    pending_max_ts = None
    pending_ts_type = None
    pending_count = 0
    pending_last_offset = None

    def flush_pending(out):
        nonlocal pending_payload, pending_base_offset, pending_base_ts
        nonlocal pending_max_ts, pending_ts_type, pending_count
        nonlocal pending_last_offset
        if pending_count == 0:
            return 0
        # Stream the header and the bytearray payload separately so no
        # full header+payload copy (up to 8 MiB) is materialized.
        written = seal_record_to_stream(
            out, pending_payload,
            base_offset=pending_base_offset,
            compression=COMPRESSION_NONE,
            producer_id=NO_PRODUCER_ID,
            producer_epoch=NO_PRODUCER_EPOCH,
            base_sequence=NO_SEQUENCE,
            is_transactional=False, is_control=False,
            partition_leader_epoch=0,
            base_timestamp=pending_base_ts,
            max_timestamp=pending_max_ts,
            timestamp_type=pending_ts_type,
            records_count=pending_count,
            last_offset_delta=pending_last_offset - pending_base_offset)
        stats.output_bytes += written
        stats.synthesized_batches += 1
        pending_payload = bytearray()
        pending_base_offset = None
        pending_base_ts = None
        pending_max_ts = None
        pending_ts_type = None
        pending_count = 0
        pending_last_offset = None
        return written

    def append_legacy_record(rec, out):
        """Append one plain legacy record, flushing as required."""
        nonlocal pending_payload, pending_base_offset, pending_base_ts
        nonlocal pending_max_ts, pending_ts_type, pending_count
        nonlocal pending_last_offset
        if pending_count == 0:
            pending_base_offset = rec.offset
            pending_base_ts = rec.timestamp
            pending_max_ts = rec.timestamp
            pending_ts_type = rec.attributes >> 3
            pending_last_offset = rec.offset
        encoded = encode_record(rec, pending_base_offset, pending_base_ts)
        # Rule 1: keep the synthesized batch under the 8 MiB limit.
        if len(pending_payload) + len(encoded) > _MAX_PAYLOAD:
            flush_pending(out)
            stats.size_flushes += 1
            pending_base_offset = rec.offset
            pending_base_ts = rec.timestamp
            pending_max_ts = rec.timestamp
            pending_ts_type = rec.attributes >> 3
            encoded = encode_record(rec, pending_base_offset,
                                    pending_base_ts)
        # Rule 2: no consumer unread offset may land strictly inside the
        # synthesized batch, i.e. a batch may only span [base, g-1] or
        # [g, ...].  Only a *plain-legacy* synthesized batch is split here;
        # converted wrapper batches and verbatim v2 batches are exempt by
        # construction (they are emitted whole at their own boundaries).
        # A pending batch whose base already sits at or beyond a boundary
        # can never straddle it, so only flush when the pending batch
        # starts strictly before the boundary.
        for boundary in boundaries:
            if pending_count > 0 and \
                    pending_base_offset < boundary and \
                    boundary <= rec.offset:
                flush_pending(out)
                stats.boundary_flushes += 1
                stats.group_boundary_offsets.add(boundary)
                pending_base_offset = rec.offset
                pending_base_ts = rec.timestamp
                pending_max_ts = rec.timestamp
                pending_ts_type = rec.attributes >> 3
                encoded = encode_record(rec, pending_base_offset,
                                        pending_base_ts)
                break
        pending_payload += encoded
        pending_count += 1
        pending_last_offset = rec.offset
        if rec.timestamp > pending_max_ts:
            pending_max_ts = rec.timestamp

    with open(output_path, "wb") as out:
        src_path = view.path
        src = open(src_path, "rb") if src_path is not None else None
        try:
            for batch in view.batches:
                stats.input_bytes += batch.file_end - batch.file_start
                if batch.record_format == "v2":
                    # Any pending legacy run ends where a v2 batch starts.
                    flush_pending(out)
                    stats.v2_batches_copied += 1
                    length = batch.file_end - batch.file_start
                    if src is not None:
                        _copy_range(out, src, batch.file_start, length)
                    else:
                        out.write(view.buf[batch.file_start:
                                           batch.file_end])
                    stats.output_bytes += length
                    continue

                if batch.is_wrapper:
                    flush_pending(out)
                    stats.wrappers_converted += 1
                    # One wrapper -> exactly one v2 batch.  Decode once and
                    # re-seal; the wrapper itself is bounded by 8 MiB so the
                    # transient record list is bounded too.
                    records = batch.records()
                    sealed = build_batch(
                        records,
                        base_offset=batch.base_offset,
                        compression=COMPRESSION_NONE,
                        producer_id=NO_PRODUCER_ID,
                        producer_epoch=NO_PRODUCER_EPOCH,
                        base_sequence=NO_SEQUENCE,
                        is_transactional=False, is_control=False,
                        partition_leader_epoch=0,
                        base_timestamp=batch.base_timestamp,
                        max_timestamp=batch.max_timestamp,
                        timestamp_type=batch.effective_timestamp_type)
                    out.write(sealed)
                    stats.output_bytes += len(sealed)
                    batch.release_records()
                else:
                    stats.plain_legacy_messages += 1
                    for rec in batch.iter_records_streaming():
                        append_legacy_record(rec, out)
            flush_pending(out)
        finally:
            if src is not None:
                src.close()
        out.flush()
        os.fsync(out.fileno())
    return stats.to_dict()


def _copy_range(dst, src, offset, count):
    """Copy *count* bytes from *src* at *offset* via the buffered writer."""
    src.seek(offset, os.SEEK_SET)
    remaining = count
    while remaining:
        chunk = src.read(min(remaining, 1024 * 1024))
        if not chunk:
            raise OSError("unexpected EOF during segment copy")
        dst.write(chunk)
        remaining -= len(chunk)
