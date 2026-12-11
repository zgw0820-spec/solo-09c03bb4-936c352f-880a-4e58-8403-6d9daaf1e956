"""Segment parsing, validation and transaction analysis for magic v2 logs.

The parser is defensive by design: a corrupt batch must never crash the
workbench.  Every structural problem is reported as a :class:`SegmentError`
with a machine-readable reason, the byte position and the batch offset.
Parsing stops at the first fatal error, mirroring Kafka recovery which
would rebuild the log up to that point.
"""

import mmap
import struct

from . import codec
from . import legacy
from .codec import (CodecError, HEADER_SIZE, LENGTH_DELTA,
                    MAX_BATCH_BYTES,
                    SUPPORTED_COMPRESSION, CONTROL_ABORT, CONTROL_COMMIT,
                    control_marker)
from .legacy import (LegacyError, LEGACY_MAGIC_V1,
                     LEGACY_PREFIX_SIZE, LEGACY_MSG_HEADER,
                     MAX_LEGACY_BYTES,
                     SUPPORTED_COMPRESSION as
                     LEGACY_SUPPORTED_COMPRESSION,
                     expected_legacy_crc)

# Fatal error reasons (parsing stops, process stays alive, state untouched).
REASON_TRUNCATED = "TRUNCATED_TAIL"
REASON_BAD_MAGIC = "BAD_MAGIC"
REASON_CRC = "CRC32C_MISMATCH"
REASON_OUT_OF_BOUNDS = "BATCH_OUT_OF_BOUNDS"
REASON_BAD_LENGTH = "BAD_BATCH_LENGTH"
REASON_UNSUPPORTED_COMPRESSION = "UNSUPPORTED_COMPRESSION"
REASON_BATCH_TOO_LARGE = "BATCH_TOO_LARGE"
REASON_OFFSET_REGRESSION = "OFFSET_REGRESSION"
REASON_BAD_RECORD = "MALFORMED_RECORD"
REASON_NULL_KEY = "NULL_KEY_FORBIDDEN"
REASON_BAD_CONTROL = "MALFORMED_CONTROL_BATCH"
REASON_BAD_GZIP = "GZIP_DECOMPRESSION_FAILED"
REASON_EMPTY = "EMPTY_SEGMENT"
# Legacy (magic=1) specific fatal reasons.
REASON_LEGACY_CRC = "CRC32_MISMATCH"
REASON_LEGACY_MALFORMED = "MALFORMED_LEGACY_MESSAGE"
REASON_LEGACY_OFFSET_MISMATCH = "LEGACY_OFFSET_MISMATCH"
REASON_LEGACY_AFTER_V2 = "LEGACY_MESSAGE_AFTER_V2_BATCH"
REASON_LEGACY_REQUIRES_UPGRADE = "LEGACY_FORMAT_REQUIRES_UPGRADE"

# Non-fatal warning reasons (batch is kept but hidden from committed view).
WARN_LOW_EPOCH = "LOW_PRODUCER_EPOCH"
WARN_TXN_ABORTED = "TRANSACTION_ABORTED"
WARN_TXN_PENDING = "TRANSACTION_PENDING"
WARN_TXN_SUPERSEDED = "TRANSACTION_EPOCH_SUPERSEDED"


class SegmentError(Exception):
    def __init__(self, reason, message, *, position=None, offset=None,
                 batch_index=None):
        super().__init__(message)
        self.reason = reason
        self.message = message
        self.position = position
        self.offset = offset
        self.batch_index = batch_index

    def to_dict(self):
        return {
            "reason": self.reason,
            "message": str(self.message),
            "position": self.position,
            "offset": self.offset,
            "batch_index": self.batch_index,
        }


class Transaction:
    """A group of transactional batches plus its control marker."""

    __slots__ = ("producer_id", "producer_epoch", "first_offset",
                 "last_offset", "marker_offset", "marker_type",
                 "batch_indexes", "data_batches", "dangling_marker")

    def __init__(self, producer_id, producer_epoch, first_offset):
        self.producer_id = producer_id
        self.producer_epoch = producer_epoch
        self.first_offset = first_offset
        self.last_offset = first_offset
        self.marker_offset = None
        self.marker_type = None
        self.batch_indexes = []
        self.data_batches = []
        self.dangling_marker = False

    @property
    def state(self):
        if self.marker_type is None:
            return "PENDING"
        if self.marker_type == CONTROL_COMMIT:
            return "COMMITTED"
        return "ABORTED"

    def to_dict(self):
        return {
            "producer_id": self.producer_id,
            "producer_epoch": self.producer_epoch,
            "first_offset": self.first_offset,
            "last_offset": self.last_offset,
            "marker_offset": self.marker_offset,
            "state": self.state,
            "batch_indexes": list(self.batch_indexes),
        }


class SegmentView:
    def __init__(self, path=None, bytes_data=None):
        self.path = path
        self._mm = None
        self._fh = None
        if bytes_data is not None:
            self.buf = bytes_data
            self._owns = False
        else:
            self._fh = open(path, "rb")
            self._mm = mmap.mmap(self._fh.fileno(), 0,
                                 access=mmap.ACCESS_READ)
            self.buf = self._mm
            self._owns = True
        self.batches = []
        self.warnings = []
        self.fatal = None
        self.file_size = len(self.buf)
        self.transactions = {}
        # True when at least one accepted entry is a magic=1 legacy message.
        self.has_legacy = False
        self.legacy_batch_count = 0
        # producer_id -> maximum epoch seen on any data batch
        self.max_epoch = {}
        # (pid, epoch) -> Transaction; a resolved group is removed from the
        # open dict but retained in transactions, so a late re-use of the
        # same epoch starts a *new* group.
        self.open_txns = {}
        # batch index -> transaction id (populated for txn/control batches)
        self.batch_txn = {}
        # Per-batch positions are stored on the batch objects themselves
        # (Batch.index / LegacyBatch.index) to avoid the ~125 bytes per
        # entry cost of an id->index dictionary for large segments.
        self.parsed_bytes = 0
    def close(self):
        if self._mm is not None:
            self._mm.close()
            self._mm = None
        if self._fh is not None:
            self._fh.close()
            self._fh = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    # ------------------------------------------------------------------
    @property
    def next_offset(self):
        if not self.batches:
            return 0
        return self.batches[-1].last_offset + 1

    def _warn(self, reason, message, batch, index):
        self.warnings.append({
            "reason": reason,
            "message": message,
            "position": batch.file_start,
            "offset": batch.base_offset,
            "batch_index": index,
        })

    def _stream_records(self, batch, index):
        """Streaming decode used by recovery validation (low peak memory)."""
        try:
            return batch.iter_records_streaming()
        except CodecError as exc:
            reason = (REASON_BAD_GZIP if "gzip decompression failed"
                      in str(exc) else REASON_BAD_RECORD)
            raise SegmentError(reason, str(exc),
                               position=batch.file_start,
                               offset=batch.base_offset,
                               batch_index=index)

    def _validate_control(self, batch, records, index):
        if batch.records_count != 1 or len(records) != 1:
            raise SegmentError(
                REASON_BAD_CONTROL,
                "control batch must contain exactly one record",
                position=batch.file_start, offset=batch.base_offset,
                batch_index=index)
        rec = records[0]
        try:
            _version, _epoch, marker = control_marker(rec)
        except CodecError as exc:
            raise SegmentError(REASON_BAD_CONTROL, str(exc),
                               position=batch.file_start,
                               offset=batch.base_offset,
                               batch_index=index)
        if marker not in (CONTROL_ABORT, CONTROL_COMMIT):
            raise SegmentError(
                REASON_BAD_CONTROL,
                "unknown control marker type %d" % marker,
                position=batch.file_start, offset=batch.base_offset,
                batch_index=index)
        return marker

    def _track_transaction(self, batch, index):
        pid = batch.producer_id
        epoch = batch.producer_epoch
        prev_max = self.max_epoch.get(pid)
        if prev_max is not None and epoch < prev_max:
            self._warn(WARN_LOW_EPOCH,
                       "producer %d epoch %d is below max epoch %d"
                       % (pid, epoch, prev_max), batch, index)
        else:
            self.max_epoch[pid] = epoch
        key = (pid, epoch)
        txn = self.open_txns.get(key)
        if txn is None:
            txn = Transaction(pid, epoch, batch.base_offset)
            self.open_txns[key] = txn
            self.transactions[id(txn)] = txn
        txn.batch_indexes.append(index)
        txn.data_batches.append(index)
        txn.last_offset = batch.last_offset
        self.batch_txn[index] = id(txn)

    def _track_marker(self, batch, marker, index):
        pid = batch.producer_id
        epoch = batch.producer_epoch
        key = (pid, epoch)
        txn = self.open_txns.pop(key, None)
        if txn is None:
            # Marker without preceding data: a dangling marker, kept as its
            # own (empty) group but never allowed to drive compaction.
            txn = Transaction(pid, epoch, batch.base_offset)
            txn.dangling_marker = True
            self.transactions[id(txn)] = txn
        txn.marker_offset = batch.base_offset
        txn.marker_type = marker
        txn.batch_indexes.append(index)
        self.batch_txn[index] = id(txn)
        if pid not in self.max_epoch or epoch > self.max_epoch[pid]:
            self.max_epoch[pid] = epoch

    def parse(self):
        buf = self.buf
        size = len(buf)
        if size == 0:
            self.fatal = SegmentError(REASON_EMPTY, "segment file is empty",
                                      position=0).to_dict()
            return self
        pos = 0
        index = 0
        seen_v2 = False
        try:
            while pos < size:
                # Both formats share the magic byte at offset 16; read just
                # enough to decide which parser owns this entry.
                if pos + 17 > size:
                    raise SegmentError(
                        REASON_TRUNCATED,
                        "only %d of 17 bytes present at %d"
                        % (size - pos, pos),
                        position=pos, batch_index=index)
                magic = buf[pos + 16]
                if magic == LEGACY_MAGIC_V1:
                    entry = self._parse_legacy_entry(
                        buf, pos, index, seen_v2)
                    self.has_legacy = True
                    self.legacy_batch_count += 1
                    total = entry.file_end - entry.file_start
                else:
                    entry = self._parse_v2_batch(buf, pos, index)
                    seen_v2 = True
                    total = entry.length + LENGTH_DELTA

                # Global offset ordering across both formats.  Legacy
                # entries are non-transactional data and must move forward.
                if self.batches and \
                        entry.base_offset <= self.batches[-1].base_offset:
                    raise SegmentError(
                        REASON_OFFSET_REGRESSION,
                        "entry base offset %d is not greater than previous "
                        "base offset %d"
                        % (entry.base_offset,
                           self.batches[-1].base_offset),
                        position=pos, offset=entry.base_offset,
                        batch_index=index)

                # Transaction tracking only applies to magic=2 batches.
                if entry.record_format == "v2":
                    if entry.is_control:
                        marker = self._validate_control(
                            entry, [entry.records()[0]], index)
                        self._track_marker(entry, marker, index)
                    elif entry.is_transactional:
                        self._track_transaction(entry, index)
                self.batches.append(entry)
                entry.index = index
                pos += total
                index += 1
            self.parsed_bytes = pos
        except SegmentError as exc:
            self.fatal = exc.to_dict()
            self.parsed_bytes = pos
        self._finalize_transactions()
        return self

    def _parse_v2_batch(self, buf, pos, index):
        """Validate one magic=2 RecordBatch; raises SegmentError on failure."""
        size = len(buf)
        if pos + HEADER_SIZE > size:
            raise SegmentError(
                REASON_TRUNCATED,
                "only %d of %d header bytes present at %d"
                % (size - pos, HEADER_SIZE, pos),
                position=pos, batch_index=index)
        try:
            batch = codec.read_batch_header(buf, pos)
        except CodecError as exc:
            raise SegmentError(REASON_TRUNCATED, str(exc),
                               position=pos, batch_index=index)
        total = batch.length + LENGTH_DELTA

        if batch.magic != codec.MAGIC_V2:
            raise SegmentError(
                REASON_BAD_MAGIC,
                "magic byte is %d; supported values are 1 (legacy) and 2"
                % batch.magic,
                position=pos, offset=batch.base_offset,
                batch_index=index)
        if total < HEADER_SIZE:
            raise SegmentError(
                REASON_BAD_LENGTH,
                "declared batch length %d is smaller than header" % total,
                position=pos, offset=batch.base_offset,
                batch_index=index)
        if pos + total > size:
            raise SegmentError(
                REASON_OUT_OF_BOUNDS,
                "batch at %d declares %d bytes but only %d remain"
                % (pos, total, size - pos),
                position=pos, offset=batch.base_offset,
                batch_index=index)
        if total > MAX_BATCH_BYTES:
            raise SegmentError(
                REASON_BATCH_TOO_LARGE,
                "batch is %d bytes, limit is %d"
                % (total, MAX_BATCH_BYTES),
                position=pos, offset=batch.base_offset,
                batch_index=index)
        if batch.compression not in SUPPORTED_COMPRESSION:
            raise SegmentError(
                REASON_UNSUPPORTED_COMPRESSION,
                "compression codec %d is not supported"
                % batch.compression,
                position=pos, offset=batch.base_offset,
                batch_index=index)

        if codec.expected_crc(buf[pos:pos + total]) != batch.crc:
            raise SegmentError(
                REASON_CRC,
                "stored CRC32C 0x%08x does not match computed value"
                % batch.crc,
                position=pos, offset=batch.base_offset,
                batch_index=index)

        if batch.last_offset_delta < 0:
            raise SegmentError(
                REASON_OFFSET_REGRESSION,
                "last offset delta %d is negative"
                % batch.last_offset_delta,
                position=pos, offset=batch.base_offset,
                batch_index=index)

        # Stream records for validation one at a time and never retain
        # them: the only persisted per-batch state is the lightweight
        # header view, keeping peak memory bounded.
        record_iter = self._stream_records(batch, index)
        count = 0
        first_record = None
        for rec in record_iter:
            if first_record is None:
                first_record = rec
            count += 1
            if not batch.is_control:
                if rec.offset < batch.base_offset or \
                        rec.offset > batch.last_offset:
                    raise SegmentError(
                        REASON_OFFSET_REGRESSION,
                        "record offset %d outside batch range [%d, %d]"
                        % (rec.offset, batch.base_offset,
                           batch.last_offset),
                        position=pos, offset=batch.base_offset,
                        batch_index=index)
                if rec.key is None or len(rec.key) == 0:
                    raise SegmentError(
                        REASON_NULL_KEY,
                        "record at offset %d has a null/empty key; the "
                        "workbench requires non-empty keys" % rec.offset,
                        position=pos, offset=rec.offset,
                        batch_index=index)
        if count != batch.records_count:
            raise SegmentError(
                REASON_BAD_RECORD,
                "declared %d records but decoded %d"
                % (batch.records_count, count),
                position=pos, offset=batch.base_offset,
                batch_index=index)
        if batch.is_control and first_record is None:
            raise SegmentError(
                REASON_BAD_CONTROL,
                "control batch contains no record",
                position=pos, offset=batch.base_offset,
                batch_index=index)
        return batch

    def _parse_legacy_entry(self, buf, pos, index, seen_v2):
        """Validate one magic=1 legacy Message entry.

        Legacy data is treated as non-transactional, uncompressed/gzip-only
        data with CRC32 checksums and mandatory non-empty keys.  Inner and
        outer offsets of gzip wrappers are cross-checked against each other.
        """
        size = len(buf)
        if seen_v2:
            outer_offset = struct.unpack_from(">q", buf, pos)[0]
            raise SegmentError(
                REASON_LEGACY_AFTER_V2,
                "legacy magic=1 message at %d appears after a magic=2 "
                "batch; the mixed segment boundary must stay at the front"
                % pos,
                position=pos, offset=outer_offset, batch_index=index)
        if pos + LEGACY_PREFIX_SIZE > size:
            raise SegmentError(
                REASON_TRUNCATED,
                "only %d of %d legacy header bytes present at %d"
                % (size - pos, LEGACY_PREFIX_SIZE, pos),
                position=pos, batch_index=index)
        msg_size = struct.unpack_from(">i", buf, pos + 8)[0]
        if msg_size < LEGACY_MSG_HEADER:
            raise SegmentError(
                REASON_BAD_LENGTH,
                "legacy message size %d is smaller than the %d-byte "
                "message header" % (msg_size, LEGACY_MSG_HEADER),
                position=pos, batch_index=index)
        total = 12 + msg_size
        if pos + total > size:
            raise SegmentError(
                REASON_OUT_OF_BOUNDS,
                "legacy entry at %d declares %d bytes but only %d remain"
                % (pos, total, size - pos),
                position=pos, batch_index=index)
        if total > MAX_LEGACY_BYTES:
            raise SegmentError(
                REASON_BATCH_TOO_LARGE,
                "legacy entry is %d bytes, limit is %d"
                % (total, MAX_LEGACY_BYTES),
                position=pos, batch_index=index)
        try:
            entry = legacy.read_legacy_header(buf, pos)
        except Exception as exc:  # defensive: header unpack failures
            raise SegmentError(REASON_LEGACY_MALFORMED, str(exc),
                               position=pos, batch_index=index)
        if entry.magic != LEGACY_MAGIC_V1:
            raise SegmentError(
                REASON_BAD_MAGIC,
                "legacy magic byte is %d, expected 1" % entry.magic,
                position=pos, offset=entry.outer_offset,
                batch_index=index)
        if entry.compression not in LEGACY_SUPPORTED_COMPRESSION:
            raise SegmentError(
                REASON_UNSUPPORTED_COMPRESSION,
                "legacy compression codec %d is not supported (only "
                "uncompressed and gzip)" % entry.compression,
                position=pos, offset=entry.outer_offset,
                batch_index=index)
        # CRC32 (legacy polynomial) over the Message body, i.e. the bytes
        # after the 16-byte offset/size/CRC prefix.  The messageSize field
        # includes the 4-byte CRC, so the body length is msg_size - 4.
        # A memoryview avoids copying the whole message per entry.
        stored_crc = entry.crc
        body_len = msg_size - 4
        view_region = memoryview(buf)[pos + 16:pos + 16 + body_len]
        if expected_legacy_crc(view_region) != stored_crc:
            raise SegmentError(
                REASON_LEGACY_CRC,
                "stored CRC32 0x%08x does not match computed value"
                % stored_crc,
                position=pos, offset=entry.outer_offset,
                batch_index=index)
        try:
            if entry.is_wrapper:
                # Full inner validation: magic, nested codec, CRC32, keys,
                # and inner/outer offset arithmetic.  Only the small
                # metadata tuple is retained; records are not cached.
                inner_payload = entry._decompress()
                meta, _records = legacy.parse_inner_entries(
                    inner_payload, entry.outer_offset,
                    entry.timestamp_type, entry.outer_timestamp)
                entry._meta = meta
            else:
                # Read the key length straight from the buffer: a null or
                # empty key is fatal for legacy data.  Avoiding
                # LegacyBatch._plain_key_value() here keeps the recovery
                # path allocation-free (no key/value byte copies retained).
                key_len = struct.unpack_from(
                    ">i", buf, pos + legacy.OFF_KEY_LENGTH)[0]
                if key_len <= 0:
                    raise SegmentError(
                        REASON_NULL_KEY,
                        "legacy message at offset %d has a null/empty key"
                        % entry.outer_offset,
                        position=pos, offset=entry.outer_offset,
                        batch_index=index)
                # Plain entries keep no retained metadata: every scalar is
                # read straight from the backing buffer on demand, so the
                # common all-legacy recovery path stays allocation-light.
        except LegacyError as exc:
            reason = exc.reason
            if reason not in (REASON_LEGACY_CRC,
                              REASON_LEGACY_MALFORMED,
                              REASON_LEGACY_OFFSET_MISMATCH,
                              REASON_NULL_KEY,
                              REASON_BAD_GZIP,
                              REASON_UNSUPPORTED_COMPRESSION):
                reason = REASON_LEGACY_MALFORMED
            raise SegmentError(
                reason, exc.message,
                position=pos, offset=entry.outer_offset,
                batch_index=index)
        return entry

    def _finalize_transactions(self):
        # Any still-open group is a pending transaction.
        pass

    # ------------------------------------------------------------------
    def batch_index(self, batch):
        return batch.index

    def batch_state(self, batch):
        """Committed-view state for one parsed batch."""
        if batch.record_format == "v1":
            # Legacy messages are always non-transactional data.
            return "COMMITTED"
        if batch.is_control:
            return "CONTROL"
        if not batch.is_transactional:
            return "COMMITTED"
        index = batch.index
        txn = self.transactions.get(self.batch_txn.get(index))
        if txn is None or txn.state == "PENDING":
            return "PENDING"
        if txn.state == "ABORTED":
            return "ABORTED"
        if self.max_epoch.get(txn.producer_id, txn.producer_epoch) > \
                txn.producer_epoch:
            return "SUPERSEDED"
        return "COMMITTED"

    def is_batch_visible(self, batch):
        return self.batch_state(batch) == "COMMITTED"

    def warning_reasons_for(self, batch):
        index = batch.index
        return [w["reason"] for w in self.warnings
                if w["batch_index"] == index]

    def committed_kv(self):
        """Latest visible record per key (tombstones included)."""
        latest = {}
        for batch in self.batches:
            if not self.is_batch_visible(batch):
                continue
            for rec in batch.records():
                latest[rec.key] = rec
        return sorted(latest.values(), key=lambda r: r.offset)

    def iter_records(self):
        for batch in self.batches:
            for rec in batch.records():
                yield batch, rec

    def transaction_list(self):
        return sorted(self.transactions.values(),
                      key=lambda t: (t.producer_id, t.producer_epoch,
                                     t.first_offset))

    def pending_transactions(self):
        return [t for t in self.transactions.values()
                if t.state == "PENDING"]

    def to_summary(self):
        return {
            "file_size": self.file_size,
            "parsed_bytes": self.parsed_bytes,
            "batch_count": len(self.batches),
            "legacy_batch_count": self.legacy_batch_count,
            "mixed_format": self.has_legacy and any(
                b.record_format == "v2" for b in self.batches),
            "next_offset": self.next_offset,
            "fatal": self.fatal,
            "warnings": self.warnings,
            "transaction_count": len(self.transactions),
        }


def open_segment(path):
    view = SegmentView(path=path)
    return view.parse()


def parse_bytes(data):
    view = SegmentView(bytes_data=bytes(data))
    return view.parse()
