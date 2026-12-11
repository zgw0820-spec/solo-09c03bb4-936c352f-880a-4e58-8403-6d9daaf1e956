"""Kafka magic=1 legacy ``Message`` codec (log format v1).

Before the magic=2 ``RecordBatch`` rollout, log segments stored one framed
message per entry::

    offset        int64   (absolute for plain entries; *relative* inside a
                          compressed wrapper's inner value)
    messageSize   int32   (bytes of the Message that follow these 12 bytes)
    crc           uint32  (CRC32, not CRC32C, covering magic..end of message)
    magic         int8    (always 1 here)
    attributes    int8    (bit 0-2: compression codec; bit 3: timestamp type)
    timestamp     int64
    keyLength     int32   (-1 = null key)
    key           bytes
    valueLength   int32   (-1 = null value / tombstone)
    value         bytes

Only the two codecs the workbench supports are accepted: no compression (0)
and gzip (2).  A gzip entry is a *wrapper* message whose key is null and
whose value is the gziped concatenation of full inner entries; inner entries
carry relative offsets starting at 0 and are themselves always uncompressed.

Absolute offset math (mirrors Kafka's ``AbstractLegacyRecordBatch``):

    absolute_inner_offset = wrapper_offset - (inner_count - 1) + relative

The module is deliberately self-contained (only ``struct``/``zlib``/``gzip``)
and never retains decoded data on its zero-copy :class:`LegacyBatch` view.
"""

import gzip
import io
import struct
import zlib

LEGACY_MAGIC_V1 = 1

# Absolute byte offsets inside a full on-disk entry.
#   offset(8) + size(4) + crc(4) + magic(1) + attributes(1) + timestamp(8)
#   + keyLength(4) + valueLength(4)
OFF_OFFSET = 0
OFF_SIZE = 8
OFF_CRC = 12
OFF_MAGIC = 16
OFF_ATTRIBUTES = 17
OFF_TIMESTAMP = 18
OFF_KEY_LENGTH = 26
# Value length follows the key bytes, so its offset depends on the key
# length.  The fixed prefix ends at the valueLength of a null/empty key.
# Prefix through the keyLength field (before any key/value bytes):
# 8 + 4 + 4 + 1 + 1 + 8 + 4 = 30.
LEGACY_PREFIX_SIZE = 30
# Message-only fixed header (crc..valueLength): 4+1+1+8+4+4 = 22.
LEGACY_MSG_HEADER = 22
# CRC32 starts at the magic byte, i.e. 12 (offset+size) + 4 (crc) = 16.
CRC_REGION_START = 16
MAGIC_OFFSET = OFF_MAGIC

COMPRESSION_NONE = 0
COMPRESSION_GZIP = 2
SUPPORTED_COMPRESSION = (COMPRESSION_NONE, COMPRESSION_GZIP)

ATTR_COMPRESSION_MASK = 0x07
ATTR_TIMESTAMP_TYPE_MASK = 0x08
TIMESTAMP_TYPE_CREATE = 0
TIMESTAMP_TYPE_LOG_APPEND = 1

MAX_LEGACY_BYTES = 8 * 1024 * 1024

# Fatal reason strings for legacy entries.  Kept here so the parser in
# app.segment can map them straight onto SegmentError.
REASON_LEGACY_CRC = "CRC32_MISMATCH"
REASON_LEGACY_MALFORMED = "MALFORMED_LEGACY_MESSAGE"
REASON_LEGACY_OFFSET_MISMATCH = "LEGACY_OFFSET_MISMATCH"
REASON_LEGACY_AFTER_V2 = "LEGACY_MESSAGE_AFTER_V2_BATCH"
REASON_LEGACY_REQUIRES_UPGRADE = "LEGACY_FORMAT_REQUIRES_UPGRADE"


class LegacyError(Exception):
    def __init__(self, reason, message, *, inner_position=None):
        super().__init__(message)
        self.reason = reason
        self.message = message
        # Byte offset *inside the decompressed inner payload*, when the
        # problem was found on an inner message.
        self.inner_position = inner_position


# ---------------------------------------------------------------------------
# Builders (samples and tests)
# ---------------------------------------------------------------------------

def _encode_bytes_field(value):
    if value is None:
        return struct.pack(">i", -1)
    return struct.pack(">i", len(value)) + value


def build_legacy_message(offset, timestamp, key, value, *,
                         attributes=0, magic=LEGACY_MAGIC_V1):
    """Serialize one full legacy entry (offset + size + message)."""
    message = bytearray()
    message.append(magic & 0xFF)
    message.append(attributes & 0xFF)
    message += struct.pack(">q", timestamp)
    message += _encode_bytes_field(key)
    message += _encode_bytes_field(value)
    crc = zlib.crc32(bytes(message)) & 0xFFFFFFFF
    # messageSize covers everything after the 12-byte offset/size prefix:
    # the 4-byte CRC plus the Message body.
    out = struct.pack(">q", offset)
    out += struct.pack(">i", 4 + len(message))
    out += struct.pack(">I", crc)
    out += bytes(message)
    return out


def build_legacy_plain(offset, timestamp, key, value, *, timestamp_type=0):
    attributes = (ATTR_TIMESTAMP_TYPE_MASK if timestamp_type else 0)
    return build_legacy_message(offset, timestamp, key, value,
                                attributes=attributes)


def build_legacy_wrapper(inner_entries, outer_offset, outer_timestamp, *,
                         timestamp_type=0):
    """Build a gzip wrapper around ready-serialized inner entries.

    *inner_entries* is the concatenated bytes of full legacy entries whose
    offset fields hold the relative offsets (0, 1, 2, ...).
    """
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0) as gz:
        gz.write(inner_entries)
    compressed = buf.getvalue()
    attributes = COMPRESSION_GZIP
    if timestamp_type:
        attributes |= ATTR_TIMESTAMP_TYPE_MASK
    return build_legacy_message(outer_offset, outer_timestamp, None,
                                compressed, attributes=attributes)


# ---------------------------------------------------------------------------
# Zero-copy view
# ---------------------------------------------------------------------------

class LegacyBatch:
    """Lightweight view of one magic=1 entry inside a segment buffer.

    For plain entries every scalar comes straight from the backing buffer.
    For gzip wrappers the inner stream is parsed lazily; only a small
    metadata tuple is retained (never the decoded records), so mounting a
    segment with tens of thousands of legacy entries stays cheap.
    """

    # ``index`` doubles as the parser-assigned batch position and keeps
    # the object free of a parallel id->index dictionary.  Plain entries
    # leave ``_meta`` unset and read every scalar straight from the backing
    # buffer; only gzip wrappers carry a metadata tuple.
    __slots__ = ("file_start", "file_end", "_buf", "_records", "index",
                 "_meta")

    def __init__(self, buf, file_start, file_end):
        self._buf = buf
        self.file_start = file_start
        self.file_end = file_end
        self._records = None
        # Position inside the owning SegmentView.batches (parser-assigned).
        self.index = -1
        # Wrapper-only tuple: (base, count, base_ts, max_ts, ts_type).
        # Stays None for plain single-message entries (zero per-entry
        # tuple allocation on the common legacy path).
        self._meta = None

    def _set_meta(self, base, count, base_ts, max_ts, ts_type):
        if self.is_wrapper:
            self._meta = (base, count, base_ts, max_ts, ts_type)

    # -- header scalars ---------------------------------------------------
    @property
    def magic(self):
        return self._buf[self.file_start + MAGIC_OFFSET]

    @property
    def record_format(self):
        return "v1"

    @property
    def outer_offset(self):
        return struct.unpack_from(">q", self._buf, self.file_start)[0]

    @property
    def message_size(self):
        return struct.unpack_from(">i", self._buf,
                                  self.file_start + 8)[0]

    @property
    def crc(self):
        return struct.unpack_from(">I", self._buf,
                                  self.file_start + 12)[0]

    @property
    def attributes(self):
        return self._buf[self.file_start + 17]

    @property
    def compression(self):
        return self.attributes & ATTR_COMPRESSION_MASK

    @property
    def timestamp_type(self):
        return 1 if self.attributes & ATTR_TIMESTAMP_TYPE_MASK else 0

    @property
    def outer_timestamp(self):
        return struct.unpack_from(">q", self._buf,
                                  self.file_start + OFF_TIMESTAMP)[0]

    @property
    def key_length(self):
        return struct.unpack_from(">i", self._buf,
                                  self.file_start + OFF_KEY_LENGTH)[0]

    def _value_length_offset(self):
        # valueLength sits right after the key bytes (null key has none).
        return self.file_start + LEGACY_PREFIX_SIZE + max(0, self.key_length)

    @property
    def value_length(self):
        return struct.unpack_from(">i", self._buf,
                                  self._value_length_offset())[0]

    @property
    def is_wrapper(self):
        return self.compression == COMPRESSION_GZIP

    @property
    def is_control(self):
        return False

    @property
    def is_transactional(self):
        return False

    @property
    def producer_id(self):
        return -1

    @property
    def producer_epoch(self):
        return -1

    @property
    def base_sequence(self):
        return -1

    @property
    def leader_epoch(self):
        return 0

    @property
    def raw_bytes(self):
        return bytes(self._buf[self.file_start:self.file_end])

    # -- lazily parsed wrapper metadata -----------------------------------
    def _ensure_meta(self):
        if self._meta is None:
            if self.is_wrapper:
                payload = self._decompress()
                meta, _records = parse_inner_entries(
                    payload, self.outer_offset, self.timestamp_type,
                    self.outer_timestamp)
                self._meta = meta
                return meta
            # Plain single-message entry: derive everything from the
            # on-buffer header without retaining anything.
            return (self.outer_offset, 1, self.outer_timestamp,
                    self.outer_timestamp, self.timestamp_type)
        return self._meta

    def _decompress(self):
        value = self.payload_value()
        try:
            return gzip.decompress(value)
        except Exception as exc:  # OSError, EOFError, zlib.error
            raise LegacyError(
                "GZIP_DECOMPRESSION_FAILED",
                "legacy gzip wrapper decompression failed: %s" % exc)

    def payload_value(self):
        """The raw value bytes (gzip bytes for a wrapper, null -> b"")."""
        start = self._value_length_offset() + 4
        return bytes(self._buf[start:self.file_end])

    # -- offsets / timestamps ---------------------------------------------
    @property
    def base_offset(self):
        return self.outer_offset if self._meta is None else self._meta[0]

    @property
    def records_count(self):
        return 1 if self._meta is None else self._meta[1]

    @property
    def base_timestamp(self):
        return self.outer_timestamp if self._meta is None \
            else self._meta[2]

    @property
    def max_timestamp(self):
        return self.outer_timestamp if self._meta is None \
            else self._meta[3]

    @property
    def effective_timestamp_type(self):
        return self.timestamp_type if self._meta is None \
            else self._meta[4]

    @property
    def last_offset(self):
        return self.base_offset + self.records_count - 1

    @property
    def last_offset_delta(self):
        return self.records_count - 1

    # -- records -----------------------------------------------------------
    def records(self):
        if self._records is None:
            self._records = list(self.iter_records_streaming())
        return self._records

    def iter_records_streaming(self):
        """Yield :class:`Record` objects without caching them."""
        from .codec import Record
        if not self.is_wrapper:
            key, value = self._plain_key_value()
            yield Record(self.outer_offset, self.outer_timestamp,
                         key, value, headers=[],
                         attributes=self.timestamp_type << 3)
            return
        payload = self._decompress()
        _meta, records = parse_inner_entries(
            payload, self.outer_offset, self.timestamp_type,
            self.outer_timestamp)
        for item in records:
            yield Record(item["offset"], item["timestamp"],
                         item["key"], item["value"], headers=[],
                         attributes=item["attributes"])

    def _plain_key_value(self):
        key_len = self.key_length
        val_len_off = self._value_length_offset()
        val_len = struct.unpack_from(">i", self._buf, val_len_off)[0]
        pos = self.file_start + LEGACY_PREFIX_SIZE
        if key_len == -1:
            key = None
        else:
            key = bytes(self._buf[pos:pos + key_len])
            pos += key_len
        # pos now sits at the valueLength field; skip its 4 bytes.
        pos += 4
        if val_len == -1:
            value = None
        else:
            value = bytes(self._buf[pos:pos + val_len])
        return key, value

    def release_records(self):
        self._records = None


# ---------------------------------------------------------------------------
# Header parsing and validation helpers
# ---------------------------------------------------------------------------

def read_legacy_header(buf, start):
    """Read just the fixed 34-byte entry prefix.

    The declared message size already fixes the entry's end; callers must
    still validate the size against the segment bounds before use.
    """
    msg_size = struct.unpack_from(">i", buf, start + 8)[0]
    return LegacyBatch(buf, start, start + 12 + msg_size)


def expected_legacy_crc(raw_region):
    """CRC32 (zlib/BZIP2 polynomial) of a legacy message's magic..end."""
    return zlib.crc32(bytes(raw_region)) & 0xFFFFFFFF


def parse_inner_entries(payload, outer_offset, wrapper_ts_type,
                        outer_timestamp):
    """Parse a wrapper's decompressed inner entry stream.

    Validates every inner entry (magic, CRC32, no nested compression,
    non-empty key, contiguous relative offsets starting at zero) and
    returns ``(metadata_tuple, record_dicts)``.  Raises
    :class:`LegacyError` with a machine-readable reason otherwise.
    """
    n = len(payload)
    pos = 0
    entries = []
    rels = []
    while pos < n:
        if pos + LEGACY_PREFIX_SIZE > n:
            raise LegacyError(
                REASON_LEGACY_MALFORMED,
                "truncated inner legacy message header at inner byte %d"
                % pos, inner_position=pos)
        rel_offset = struct.unpack_from(">q", payload, pos)[0]
        msg_size = struct.unpack_from(">i", payload, pos + 8)[0]
        entry_total = 12 + msg_size
        if msg_size < LEGACY_MSG_HEADER or pos + entry_total > n:
            raise LegacyError(
                REASON_LEGACY_MALFORMED,
                "inner legacy message at inner byte %d declares %d bytes "
                "but the inner stream has %d"
                % (pos, entry_total, n - pos),
                inner_position=pos)
        # CRC32 covers the Message body (magic..end), which starts 16
        # bytes in and spans (msg_size - 4) bytes because messageSize
        # includes the 4-byte CRC.
        body_len = msg_size - 4
        crc_region = payload[pos + 16:pos + 16 + body_len]
        stored_crc = struct.unpack_from(">I", payload, pos + 12)[0]
        if expected_legacy_crc(crc_region) != stored_crc:
            raise LegacyError(
                REASON_LEGACY_CRC,
                "inner legacy message at inner byte %d has a CRC32 "
                "mismatch" % pos, inner_position=pos)
        magic = payload[pos + MAGIC_OFFSET]
        if magic != LEGACY_MAGIC_V1:
            raise LegacyError(
                REASON_LEGACY_MALFORMED,
                "inner legacy message at inner byte %d has magic %d, "
                "expected 1" % (pos, magic), inner_position=pos)
        attrs = payload[pos + 17]
        codec_id = attrs & ATTR_COMPRESSION_MASK
        if codec_id != COMPRESSION_NONE:
            raise LegacyError(
                "UNSUPPORTED_COMPRESSION",
                "inner legacy message at inner byte %d uses nested "
                "compression codec %d" % (pos, codec_id),
                inner_position=pos)
        ts = struct.unpack_from(">q", payload, pos + OFF_TIMESTAMP)[0]
        key_len = struct.unpack_from(">i", payload,
                                     pos + OFF_KEY_LENGTH)[0]
        if key_len < -1:
            raise LegacyError(
                REASON_LEGACY_MALFORMED,
                "inner legacy message at inner byte %d has a negative "
                "length field" % pos, inner_position=pos)
        kpos = pos + LEGACY_PREFIX_SIZE
        if key_len == -1:
            key = None
        elif kpos + key_len > pos + entry_total:
            raise LegacyError(
                REASON_LEGACY_MALFORMED,
                "inner legacy message key extends past entry",
                inner_position=pos)
        else:
            key = bytes(payload[kpos:kpos + key_len])
        vlen_pos = kpos + max(0, key_len)
        if vlen_pos + 4 > pos + entry_total:
            raise LegacyError(
                REASON_LEGACY_MALFORMED,
                "inner legacy message value length extends past entry",
                inner_position=pos)
        val_len = struct.unpack_from(">i", payload, vlen_pos)[0]
        vpos = vlen_pos + 4
        if val_len < -1:
            raise LegacyError(
                REASON_LEGACY_MALFORMED,
                "inner legacy message at inner byte %d has a negative "
                "value length" % pos, inner_position=pos)
        if val_len == -1:
            value = None
        elif vpos + val_len > pos + entry_total:
            raise LegacyError(
                REASON_LEGACY_MALFORMED,
                "inner legacy message value extends past entry",
                inner_position=pos)
        else:
            value = bytes(payload[vpos:vpos + val_len])
        if key is None or len(key) == 0:
            raise LegacyError(
                "NULL_KEY_FORBIDDEN",
                "inner legacy message at inner byte %d has a null/empty "
                "key" % pos, inner_position=pos)
        entries.append((rel_offset, ts, key, value, attrs))
        rels.append(rel_offset)
        pos += entry_total

    if not entries:
        raise LegacyError(
            REASON_LEGACY_MALFORMED,
            "gzip wrapper contains no inner legacy message")

    # Relative offsets must be 0, 1, ..., count-1.  Any gap or restart is
    # an inner/outer offset mismatch: Kafka requires the wrapper offset to
    # equal the last inner entry's absolute offset.
    for idx, rel in enumerate(rels):
        if rel != idx:
            bad_abs = outer_offset - (len(rels) - 1) + rel
            raise LegacyError(
                REASON_LEGACY_OFFSET_MISMATCH,
                "inner relative offset %d at index %d is out of sequence "
                "(expected %d); wrapper outer offset %d would place it at "
                "absolute offset %d"
                % (rel, idx, idx, outer_offset, bad_abs),
                inner_position=entries[idx][0])

    count = len(entries)
    abs_base = outer_offset - (count - 1)
    effective_type = (wrapper_ts_type << 3)
    records = []
    min_ts = None
    max_ts = None
    for idx, (_rel, ts, key, value, _attrs) in enumerate(entries):
        if wrapper_ts_type == TIMESTAMP_TYPE_LOG_APPEND:
            eff_ts = outer_timestamp
        else:
            eff_ts = ts
        if min_ts is None or eff_ts < min_ts:
            min_ts = eff_ts
        if max_ts is None or eff_ts > max_ts:
            max_ts = eff_ts
        records.append({
            "offset": abs_base + idx,
            "timestamp": eff_ts,
            "key": key,
            "value": value,
            "attributes": effective_type,
        })
    meta = (abs_base, count, min_ts, max_ts, wrapper_ts_type)
    return meta, records
