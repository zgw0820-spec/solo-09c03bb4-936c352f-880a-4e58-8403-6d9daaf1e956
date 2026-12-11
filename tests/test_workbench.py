"""End-to-end and unit tests for the segment workbench.

Run with:  python3 -m unittest discover -s tests -v
"""

import gzip
import io
import json
import os
import shutil
import struct
import sys
import tempfile
import threading
import time
import tracemalloc
import unittest
import urllib.request
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import codec, samples as sample_mod
from app.codec import (Record, build_batch, decode_records, encode_record,
                       encode_varint, decode_varint, crc32c,
                       COMPRESSION_GZIP, COMPRESSION_NONE,
                       CONTROL_COMMIT, CONTROL_ABORT,
                       expected_crc, HEADER_SIZE, make_control_record,
                       control_marker)
from app.segment import (parse_bytes, SegmentError, REASON_BAD_MAGIC,
                         REASON_CRC, REASON_OUT_OF_BOUNDS,
                         REASON_OFFSET_REGRESSION, REASON_BAD_CONTROL,
                         REASON_TRUNCATED, REASON_BAD_GZIP,
                         REASON_NULL_KEY, REASON_UNSUPPORTED_COMPRESSION,
                         REASON_LEGACY_CRC,
                         REASON_LEGACY_OFFSET_MISMATCH,
                         REASON_LEGACY_AFTER_V2,
                         REASON_LEGACY_REQUIRES_UPGRADE,
                         WARN_LOW_EPOCH)
from app.compaction import plan_compaction
from app.upgrade import upgrade_segment
from app.server import build_server
from app.legacy import (build_legacy_plain, build_legacy_wrapper,
                        build_legacy_message, LEGACY_MAGIC_V1)


def _read_bytes(path):
    with open(path, "rb") as fh:
        return fh.read()


# ---------------------------------------------------------------------------
# Low-level codec
# ---------------------------------------------------------------------------

class CodecTests(unittest.TestCase):
    def test_varint_roundtrip(self):
        for v in [0, 1, -1, 63, 64, -64, 123456, -123456,
                  2 ** 40, -(2 ** 40)]:
            self.assertEqual(decode_varint(encode_varint(v), 0),
                             (v, len(encode_varint(v))))

    def test_crc32c_known_vector(self):
        # RFC 3720-style check vector for CRC32C.
        self.assertEqual(crc32c(b"123456789"), 0xE3069283)

    def test_record_roundtrip_plain_and_gzip(self):
        recs = [
            Record(10, 1000, b"alpha", b"one",
                   headers=[("h1", b"v1"), ("h2", None)]),
            Record(11, 1005, b"beta", None),  # tombstone
            Record(12, 1009, b"gamma", b"\x00\x01\x02binary"),
        ]
        for compression in (COMPRESSION_NONE, COMPRESSION_GZIP):
            raw = build_batch(recs, base_offset=10,
                              compression=compression)
            view = parse_bytes(raw)
            self.assertIsNone(view.fatal, view.fatal)
            batch = view.batches[0]
            self.assertEqual(batch.base_offset, 10)
            self.assertEqual(batch.last_offset, 12)
            self.assertEqual(batch.compression, compression)
            decoded = batch.records()
            self.assertEqual([r.offset for r in decoded], [10, 11, 12])
            self.assertTrue(decoded[1].is_tombstone)
            self.assertEqual(decoded[0].headers[0], ("h1", b"v1"))
            self.assertEqual(batch.crc, expected_crc(raw))
            self.assertEqual(batch.crc,
                             struct.unpack_from(">I", raw, 17)[0])

    def test_reseal_preserves_offsets_and_fields(self):
        recs = [Record(50, 900, b"k", b"v1"),
                Record(51, 901, b"k2", b"v2")]
        raw = build_batch(recs, base_offset=50,
                          compression=COMPRESSION_GZIP,
                          producer_id=7, producer_epoch=3, base_sequence=9,
                          is_transactional=True)
        view = parse_bytes(raw)
        batch = view.batches[0]
        survivors = batch.records()[:1]
        from app.compaction import CompactionPlan
        plan = CompactionPlan(view, 100)
        resealed = plan._reseal(batch, survivors)
        view2 = parse_bytes(resealed)
        b2 = view2.batches[0]
        self.assertIsNone(view2.fatal)
        self.assertEqual(b2.base_offset, 50)
        self.assertEqual(b2.last_offset, 50)
        self.assertEqual(b2.producer_id, 7)
        self.assertEqual(b2.producer_epoch, 3)
        self.assertEqual(b2.base_sequence, 9)
        self.assertTrue(b2.is_transactional)
        self.assertEqual(b2.compression, COMPRESSION_GZIP)
        self.assertEqual(b2.records()[0].key, b"k")


# ---------------------------------------------------------------------------
# Sample segments and validation behavior
# ---------------------------------------------------------------------------

class SampleValidationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.blobs = {name: builder()
                     for name, _t, _d, builder in sample_mod.SAMPLES}

    def test_good_segment_is_clean(self):
        view = parse_bytes(self.blobs["good-interleaved"])
        self.assertIsNone(view.fatal, view.fatal)
        self.assertEqual(len(view.batches), 13)
        # Visible keys: color=red, shape=hexagon, temp=hot,
        # taste tombstone hidden value but latest is tombstone.
        kv = {r.key: r for r in view.committed_kv()}
        self.assertEqual(kv[b"color"].value, b"red")
        self.assertEqual(kv[b"shape"].value, b"hexagon")
        self.assertEqual(kv[b"temp"].value, b"hot")
        self.assertIsNone(kv[b"taste"].value)  # tombstone retained in view
        self.assertNotIn(b"order", kv)         # pending txn invisible
        # Aborted producer 200 record invisible.
        self.assertNotIn(7, [r.offset for r in kv.values()])

    def test_transaction_states(self):
        view = parse_bytes(self.blobs["good-interleaved"])
        txns = {(t.producer_id, t.producer_epoch): t
                for t in view.transaction_list()}
        self.assertEqual(txns[(100, 0)].state, "COMMITTED")
        self.assertEqual(txns[(100, 1)].state, "COMMITTED")
        self.assertEqual(txns[(200, 1)].state, "ABORTED")
        self.assertEqual(txns[(300, 2)].state, "PENDING")
        # Epoch 0 of producer 100 is superseded by epoch 1.
        states = {i: view.batch_state(b)
                  for i, b in enumerate(view.batches)}
        epoch0_batches = [(i, b) for i, b in enumerate(view.batches)
                          if b.producer_id == 100
                          and b.producer_epoch == 0 and not b.is_control]
        self.assertTrue(all(view.batch_state(b) == "SUPERSEDED"
                            for _i, b in epoch0_batches))
        # The late re-use of epoch 0 (after epoch 1 was seen) carries the
        # non-fatal low-epoch warning; the first epoch-0 batch does not.
        late_i, late = next((i, b) for i, b in epoch0_batches if i >= 10)
        self.assertIn(WARN_LOW_EPOCH, view.warning_reasons_for(late))
        early_i, early = next((i, b) for i, b in epoch0_batches if i < 10)
        self.assertEqual(view.warning_reasons_for(early), [])
        pending_batch = next(b for b in view.batches
                             if b.producer_id == 300 and
                             not b.is_control)
        self.assertEqual(view.batch_state(pending_batch), "PENDING")

    def _expect_fatal(self, name, reason):
        view = parse_bytes(self.blobs[name])
        self.assertIsNotNone(view.fatal, name)
        self.assertEqual(view.fatal["reason"], reason, name)
        # Process stays alive: previously valid batches still parsed.
        return view

    def test_bad_magic(self):
        view = self._expect_fatal("bad-magic", REASON_BAD_MAGIC)
        self.assertEqual(view.fatal["batch_index"], 0)

    def test_bad_crc_keeps_first_batch(self):
        view = self._expect_fatal("bad-crc", REASON_CRC)
        self.assertEqual(view.fatal["batch_index"], 1)
        self.assertEqual(len(view.batches), 1)

    def test_out_of_bounds(self):
        self._expect_fatal("out-of-bounds", REASON_OUT_OF_BOUNDS)

    def test_offset_regression(self):
        self._expect_fatal("offset-regression",
                           REASON_OFFSET_REGRESSION)

    def test_bad_control(self):
        view = self._expect_fatal("bad-control", REASON_BAD_CONTROL)
        self.assertEqual(len(view.batches), 1)

    def test_truncated_tail(self):
        view = self._expect_fatal("truncated-tail", REASON_TRUNCATED)
        # Two complete batches survive.
        self.assertEqual(len(view.batches), 2)

    def test_bad_gzip_payload(self):
        self._expect_fatal("bad-gzip", REASON_BAD_GZIP)

    def test_null_key_rejected(self):
        raw = build_batch([Record(0, 0, b"", b"x")])
        view = parse_bytes(raw)
        self.assertIsNotNone(view.fatal)
        self.assertEqual(view.fatal["reason"], "NULL_KEY_FORBIDDEN")

    def test_oversized_batch_rejected(self):
        big = b"x" * (8 * 1024 * 1024 + 10)
        raw = build_batch([Record(0, 0, b"k", big)])
        view = parse_bytes(raw)
        self.assertEqual(view.fatal["reason"], "BATCH_TOO_LARGE")


# ---------------------------------------------------------------------------
# Compaction semantics
# ---------------------------------------------------------------------------

class CompactionTests(unittest.TestCase):
    def setUp(self):
        self.good = sample_mod.build_good_segment()
        self.view = parse_bytes(self.good)

    def test_bound_limited_by_pending_transaction(self):
        # Pending txn (pid 300) starts at offset 14.
        plan = plan_compaction(self.view, 16).build()
        self.assertEqual(plan.upper_bound, 14)
        self.assertTrue(any(r["state"] == "PENDING"
                            for r in plan.bound_reasons))

    def test_bound_limited_by_straddling_txn(self):
        # Producer 100 epoch1: data 11-12, marker at 13. Unread 13
        # straddles the marker.
        plan = plan_compaction(self.view, 13).build()
        self.assertEqual(plan.upper_bound, 11)

    def test_aborted_and_superseded_removed_before_bound(self):
        plan = plan_compaction(self.view, 14).build()
        dropped = plan.dropped_batches
        # Aborted pid200 data (index 4) and marker (index 5).
        self.assertIn(4, dropped)
        self.assertIn(5, dropped)
        # Superseded pid100 epoch0 data (index 2) and its commit (index 3):
        # no surviving data -> marker removed together with the data.
        self.assertIn(2, dropped)
        self.assertIn(3, dropped)

    def test_key_dedup_keeps_highest_committed_non_tombstone(self):
        plan = plan_compaction(self.view, 14).build()
        # color records at 0,2,10 -> only offset 10 survives.
        survivors = []
        for idx, recs in plan.survivors_by_batch.items():
            survivors.extend(recs)
        color = [r for r in survivors if r.key == b"color"]
        self.assertEqual(len(color), 1)
        self.assertEqual(color[0].offset, 10)
        # taste tombstone at 9 never survives export.
        self.assertTrue(all(r.key != b"taste" for r in survivors))
        self.assertGreaterEqual(plan.removed_tombstones, 1)

    def test_empty_txn_commit_marker_removed_together(self):
        view = parse_bytes(sample_mod.build_empty_txn_segment())
        plan = plan_compaction(view, 4).build()
        # Txn data (index 1) and its COMMIT marker (index 2) both dropped.
        self.assertIn(1, plan.dropped_batches)
        marker = next(b for b in view.batches if b.is_control)
        marker_idx = view.batch_index(marker)
        self.assertIn(marker_idx, plan.dropped_batches)
        self.assertNotIn(marker_idx, plan.kept_batches)

    def test_untouched_and_tail_batches_keep_original_bytes(self):
        plan = plan_compaction(self.view, 14).build()
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "out.log")
            stats = plan.write_export(out)
            raw_out = _read_bytes(out)
        # Tail batches (base offset at/above the bound) are verbatim.
        for batch in self.view.batches:
            if batch.base_offset >= plan.upper_bound:
                needle = self.good[batch.file_start:batch.file_end]
                self.assertIn(needle, raw_out)
        # Pre-bound batches marked KEEP must also be byte-identical; batches
        # marked REWRITE must not appear with their original bytes.
        for idx in plan.kept_batches:
            b = self.view.batches[idx]
            if b.base_offset >= plan.upper_bound:
                continue
            needle = self.good[b.file_start:b.file_end]
            self.assertIn(needle, raw_out)
        for idx in plan.rewritten_batches:
            b = self.view.batches[idx]
            needle = self.good[b.file_start:b.file_end]
            self.assertNotIn(needle, raw_out)
        self.assertEqual(stats["upper_bound"], 14)

    def test_reimport_consistency_and_visibility(self):
        plan = plan_compaction(self.view, 14).build()
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "out.log")
            plan.write_export(out)
            reimported = parse_bytes(_read_bytes(out))
        self.assertIsNone(reimported.fatal, reimported.fatal)
        # Batch base offsets must stay strictly increasing in physical
        # file order (regression guard for the writer-ordering bug).
        base_offsets = [b.base_offset for b in reimported.batches]
        self.assertEqual(base_offsets, sorted(set(base_offsets)))
        # Every surviving record must still be visible after re-import.
        kv_before = {r.key: r.value
                     for r in self.view.committed_kv()
                     if r.offset < 14 and r.value is not None}
        kv_after = {r.key: r.value for r in reimported.committed_kv()}
        for key, value in kv_before.items():
            self.assertEqual(kv_after.get(key), value, key)
        # Record offsets are preserved (no renumbering) and sorted.
        offsets_after = [r.offset for b in reimported.batches
                         for r in b.records()]
        self.assertEqual(offsets_after, sorted(offsets_after))

    def test_rewritten_batch_keeps_physical_order(self):
        # Unread 16 forces the pending txn bound to 14 and produces a
        # rewritten batch (index 6) interleaved with verbatim batches.
        plan = plan_compaction(self.view, 16).build()
        self.assertTrue(plan.rewritten_batches)
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "out.log")
            plan.write_export(out)
            reimported = parse_bytes(_read_bytes(out))
        self.assertIsNone(reimported.fatal, reimported.fatal)
        base_offsets = [b.base_offset for b in reimported.batches]
        self.assertEqual(base_offsets, sorted(base_offsets))
        self.assertEqual(len(base_offsets), len(set(base_offsets)))

    def test_noop_compaction_is_byte_identical(self):
        # Unread at 0: upper bound 0, everything is tail.
        plan = plan_compaction(self.view, 0).build()
        self.assertEqual(plan.upper_bound, 0)
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "out.log")
            plan.write_export(out)
            self.assertEqual(_read_bytes(out), self.good)


# ---------------------------------------------------------------------------
# HTTP server: upload, mounts, groups, jobs, download resilience
# ---------------------------------------------------------------------------

class ServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="wb-test-")
        cls.data_dir = os.path.join(cls.tmp, "data")
        cls.sample_dir = os.path.join(cls.tmp, "samples")
        cls.server = build_server(
            "127.0.0.1", 0, cls.data_dir, cls.sample_dir)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(
            target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = "http://127.0.0.1:%d" % cls.port

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.store.shutdown()
        cls.server.server_close()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def _req(self, path, method="GET", body=None, headers=None):
        h = headers or {}
        data = None
        if body is not None and not isinstance(body, (bytes, bytearray)):
            data = json.dumps(body).encode()
            h.setdefault("Content-Type", "application/json")
        else:
            data = body
        req = urllib.request.Request(self.base + path, data=data,
                                     method=method, headers=h)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, resp.headers, resp.read()
        except urllib.error.HTTPError as e:
            return e.code, e.headers, e.read()

    def test_01_health_samples_and_mount(self):
        status, _, raw = self._req("/api/health")
        self.assertEqual(status, 200)
        status, _, raw = self._req("/api/samples")
        self.assertEqual(status, 200)
        self.assertGreaterEqual(json.loads(raw)["samples"].__len__(), 9)
        status, _, raw = self._req(
            "/api/samples/good-interleaved/mount", "POST", {})
        self.assertEqual(status, 201)
        self.mount_id = json.loads(raw)["id"]

    def test_02_batches_kv_transactions(self):
        self.test_01_health_samples_and_mount()
        mid = self.mount_id
        for sub in ("", "/batches", "/kv", "/transactions"):
            status, _, raw = self._req("/api/mounts/%s%s" % (mid, sub))
            self.assertEqual(status, 200, raw)
        status, _, raw = self._req("/api/mounts/%s/kv" % mid)
        self.assertTrue(json.loads(raw)["committed"])

    def test_03_bad_sample_mount_reports_fatal_but_lives(self):
        status, _, raw = self._req("/api/samples/bad-crc/mount", "POST",
                                   {})
        self.assertEqual(status, 201)  # mount succeeds, error is inside
        payload = json.loads(raw)
        self.assertEqual(payload["summary"]["fatal"]["reason"],
                         REASON_CRC)
        status, _, _ = self._req("/api/health")
        self.assertEqual(status, 200)

    def test_04_group_offset_and_compaction_job(self):
        self.test_01_health_samples_and_mount()
        mid = self.mount_id
        status, _, raw = self._req(
            "/api/mounts/%s/groups/default" % mid, "PUT", {"offset": 14})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["offset"], 14)
        status, _, raw = self._req(
            "/api/mounts/%s/compact" % mid, "POST", {"group": "default"})
        self.assertEqual(status, 201)
        job = json.loads(raw)
        self.assertEqual(job["status"], "DONE")
        self.assertEqual(job["upper_bound"], 14)
        self.job_id = job["id"]
        # Download full and a Range.
        status, headers, raw = self._req(
            "/api/jobs/%s/download" % self.job_id)
        self.assertEqual(status, 200)
        full = raw
        status, headers, raw = self._req(
            "/api/jobs/%s/download" % self.job_id,
            headers={"Range": "bytes=10-19"})
        self.assertEqual(status, 206)
        self.assertEqual(raw, full[10:20])
        self.assertEqual(headers["Content-Range"].split("/")[1],
                         str(len(full)))

    def test_05_download_survives_unmount_and_offset_change(self):
        self.test_04_group_offset_and_compaction_job()
        path = "/api/jobs/%s/download" % self.job_id
        # Begin a slow-ish download, then unmount and edit offsets.
        req = urllib.request.Request(self.base + path)
        resp = urllib.request.urlopen(req, timeout=10)
        first = resp.read(64)
        self.assertEqual(len(first), 64)
        status, _, _ = self._req(
            "/api/mounts/%s/groups/default" % self.mount_id, "PUT",
            {"offset": 5})
        self.assertEqual(status, 200)
        status, _, _ = self._req("/api/mounts/%s" % self.mount_id,
                                 "DELETE")
        self.assertEqual(status, 200)
        rest = resp.read()
        resp.close()
        # Job file remains available and identical.
        status, _, raw = self._req(path)
        self.assertEqual(status, 200)
        self.assertEqual(first + rest, raw)

    def test_06_upload_multipart(self):
        blob = sample_mod.build_good_segment()
        boundary = "wb-boundary-123"
        body = (
            ("--%s\r\n" % boundary).encode()
            + b'Content-Disposition: form-data; name="file"; '
              b'filename="mylog.log"\r\n'
            b"Content-Type: application/octet-stream\r\n\r\n"
            + blob + ("\r\n--%s--\r\n" % boundary).encode())
        status, _, raw = self._req(
            "/api/uploads", "POST", body,
            {"Content-Type": "multipart/form-data; boundary=%s"
             % boundary})
        self.assertEqual(status, 201, raw)
        payload = json.loads(raw)
        self.assertEqual(payload["summary"]["batch_count"], 13)


# ---------------------------------------------------------------------------
# Legacy magic=1 codec and mixed-segment parsing
# ---------------------------------------------------------------------------

class LegacyCodecTests(unittest.TestCase):
    def test_legacy_plain_roundtrip(self):
        raw = build_legacy_plain(7, 12345, b"key", b"value",
                                 timestamp_type=1)
        view = parse_bytes(raw)
        self.assertIsNone(view.fatal, view.fatal)
        batch = view.batches[0]
        self.assertEqual(batch.record_format, "v1")
        self.assertEqual(batch.magic, LEGACY_MAGIC_V1)
        self.assertEqual(batch.base_offset, 7)
        self.assertEqual(batch.last_offset, 7)
        self.assertEqual(batch.records_count, 1)
        rec = batch.records()[0]
        self.assertEqual((rec.offset, rec.timestamp, rec.key, rec.value),
                         (7, 12345, b"key", b"value"))
        self.assertEqual(rec.attributes, 8)  # LogAppendTime bit

    def test_legacy_tombstone_roundtrip(self):
        raw = build_legacy_plain(3, 99, b"k", None)
        view = parse_bytes(raw)
        self.assertIsNone(view.fatal, view.fatal)
        rec = view.batches[0].records()[0]
        self.assertTrue(rec.is_tombstone)
        self.assertIsNone(rec.value)

    def test_legacy_gzip_wrapper_offsets_and_timestamps(self):
        inner = sample_mod._legacy_inner_blob([
            Record(20, 100, b"a", b"1"),
            Record(21, 101, b"b", b"2"),
            Record(22, 102, b"c", b"3"),
        ], 20)
        raw = build_legacy_wrapper(inner, outer_offset=22,
                                   outer_timestamp=500)
        view = parse_bytes(raw)
        self.assertIsNone(view.fatal, view.fatal)
        batch = view.batches[0]
        self.assertTrue(batch.is_wrapper)
        self.assertEqual(batch.base_offset, 20)
        self.assertEqual(batch.last_offset, 22)
        self.assertEqual(batch.records_count, 3)
        recs = batch.records()
        self.assertEqual([r.offset for r in recs], [20, 21, 22])
        # CreateTime wrapper keeps each inner timestamp.
        self.assertEqual([r.timestamp for r in recs], [100, 101, 102])
        self.assertEqual([r.attributes for r in recs], [0, 0, 0])

    def test_legacy_wrapper_log_append_time_overrides_inner_ts(self):
        inner = sample_mod._legacy_inner_blob([
            Record(0, 111, b"k", b"v"),
            Record(1, 222, b"k2", b"v2"),
        ], 0)
        raw = build_legacy_wrapper(inner, outer_offset=1,
                                   outer_timestamp=999,
                                   timestamp_type=1)
        view = parse_bytes(raw)
        self.assertIsNone(view.fatal, view.fatal)
        recs = view.batches[0].records()
        self.assertEqual([r.timestamp for r in recs], [999, 999])
        self.assertEqual({r.attributes for r in recs}, {8})

    def test_legacy_null_key_rejected(self):
        view = parse_bytes(build_legacy_message(0, 1, None, b"v"))
        self.assertIsNotNone(view.fatal)
        self.assertEqual(view.fatal["reason"], REASON_NULL_KEY)

    def test_legacy_unsupported_compression_rejected(self):
        raw = bytearray(build_legacy_plain(0, 1, b"k", b"v"))
        raw[17] = 1  # codec id 1 (snappy) in the compression bits
        import zlib
        raw[12:16] = struct.pack(
            ">I", zlib.crc32(bytes(raw[16:])) & 0xFFFFFFFF)
        view = parse_bytes(bytes(raw))
        self.assertEqual(view.fatal["reason"],
                         REASON_UNSUPPORTED_COMPRESSION)

    def test_legacy_crc32_mismatch_reported_with_position(self):
        view = parse_bytes(sample_mod.build_legacy_bad_crc_segment())
        self.assertEqual(view.fatal["reason"], REASON_LEGACY_CRC)
        self.assertEqual(view.fatal["position"], 0)
        self.assertEqual(view.fatal["offset"], 0)
        # Process stays alive and nothing was mounted as a valid batch.
        self.assertEqual(len(view.batches), 0)


class MixedSegmentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mixed = sample_mod.build_mixed_legacy_segment()

    def test_mixed_segment_mounts_and_lists_batches(self):
        view = parse_bytes(self.mixed)
        self.assertIsNone(view.fatal, view.fatal)
        self.assertTrue(view.has_legacy)
        self.assertTrue(view.to_summary()["mixed_format"])
        self.assertEqual(view.legacy_batch_count, 5)
        formats = [b.record_format for b in view.batches]
        self.assertEqual(formats[:5], ["v1"] * 5)
        self.assertTrue(all(f == "v2" for f in formats[5:]))
        # Offsets are globally monotonic across the format boundary.
        base_offsets = [b.base_offset for b in view.batches]
        self.assertEqual(base_offsets, sorted(set(base_offsets)))

    def test_legacy_entries_are_committed_non_transactional_data(self):
        view = parse_bytes(self.mixed)
        for batch in view.batches[:5]:
            self.assertFalse(batch.is_transactional)
            self.assertEqual(view.batch_state(batch), "COMMITTED")
        kv = {r.key: r for r in view.committed_kv()}
        # Legacy color=old-blue (0) and green (2) are superseded by v2 red
        # at 7; legacy taste=sour (3) survives; legacy order=legacy-5 (5)
        # is superseded by the committed txn record at 9.
        self.assertEqual(kv[b"color"].value, b"red")
        self.assertEqual(kv[b"taste"].value, b"sour")
        self.assertEqual(kv[b"order"].value, b"txn-9")
        self.assertEqual(kv[b"temp"].value, b"legacy-6")
        self.assertEqual(kv[b"shape"].value, b"star")

    def test_legacy_after_v2_is_fatal_but_mount_survives(self):
        view = parse_bytes(sample_mod.build_legacy_after_v2_segment())
        self.assertEqual(view.fatal["reason"], REASON_LEGACY_AFTER_V2)
        self.assertIsNotNone(view.fatal["position"])
        self.assertEqual(view.fatal["offset"], 1)
        # The leading v2 batch stays mounted and browsable.
        self.assertEqual(len(view.batches), 1)

    def test_inner_outer_offset_mismatch_is_fatal(self):
        view = parse_bytes(
            sample_mod.build_legacy_offset_mismatch_segment())
        self.assertEqual(view.fatal["reason"],
                         REASON_LEGACY_OFFSET_MISMATCH)
        self.assertIsNotNone(view.fatal["position"])
        self.assertEqual(len(view.batches), 1)

    def test_legacy_truncated_tail_is_fatal(self):
        view = parse_bytes(
            sample_mod.build_legacy_truncated_segment())
        self.assertEqual(view.fatal["reason"], REASON_TRUNCATED)
        # Four complete legacy entries survive the cut.
        self.assertEqual(len(view.batches), 4)

    def test_outer_offset_regression_between_legacy_entries(self):
        blob = bytearray(sample_mod.build_legacy_only_segment())
        first_size = struct.unpack_from(">i", blob, 8)[0]
        struct.pack_into(">q", blob, 12 + first_size, 0)
        view = parse_bytes(bytes(blob))
        self.assertEqual(view.fatal["reason"], REASON_OFFSET_REGRESSION)
        self.assertEqual(len(view.batches), 1)

    def test_inner_crc_mismatch_is_fatal(self):
        # Damage one inner entry's magic and recompute its CRC so the
        # failure surfaces on the *next* inner entry via its own CRC.
        import gzip as gzlib
        import io
        inner = bytearray(sample_mod._legacy_inner_blob([
            Record(0, 1, b"a", b"1"),
            Record(1, 2, b"b", b"2"),
        ], 0))
        # Flip a payload byte of the second inner entry inside its value;
        # its CRC then mismatches.
        first_size = struct.unpack_from(">i", inner, 8)[0]
        second = 12 + first_size
        inner[second + 17] ^= 0xFF
        buf = io.BytesIO()
        with gzlib.GzipFile(fileobj=buf, mode="wb", mtime=0) as gz:
            gz.write(bytes(inner))
        wrapper = build_legacy_message(0, 1, None, buf.getvalue(),
                                       attributes=2)
        view = parse_bytes(wrapper)
        self.assertEqual(view.fatal["reason"], REASON_LEGACY_CRC)

    def test_direct_compaction_of_mixed_segment_is_refused(self):
        view = parse_bytes(self.mixed)
        with self.assertRaises(SegmentError) as ctx:
            plan_compaction(view, 5)
        self.assertEqual(ctx.exception.reason,
                         REASON_LEGACY_REQUIRES_UPGRADE)


class UpgradeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mixed = sample_mod.build_mixed_legacy_segment()

    def test_upgrade_preserves_records_and_kv(self):
        view = parse_bytes(self.mixed)
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "up.log")
            stats = upgrade_segment(view, out)
            upgraded = parse_bytes(_read_bytes(out))
        self.assertIsNone(upgraded.fatal, upgraded.fatal)
        self.assertTrue(all(b.record_format == "v2"
                            for b in upgraded.batches))
        # Record offsets/key/value/timestamp/type survive byte-for-byte.
        original = [(r.offset, r.key, r.value, r.timestamp, r.attributes)
                    for b in view.batches for r in b.records()]
        after = [(r.offset, r.key, r.value, r.timestamp, r.attributes)
                 for b in upgraded.batches for r in b.records()]
        self.assertEqual(after, original)
        self.assertEqual(
            [(r.offset, r.key, r.value)
             for r in upgraded.committed_kv()],
            [(r.offset, r.key, r.value)
             for r in view.committed_kv()])
        # One gzip wrapper -> exactly one v2 batch.
        self.assertEqual(stats["wrappers_converted"], 1)

    def test_v2_batches_are_copied_byte_for_byte(self):
        view = parse_bytes(self.mixed)
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "up.log")
            upgrade_segment(view, out)
            raw = _read_bytes(out)
        for batch in view.batches:
            if batch.record_format == "v2":
                self.assertIn(batch.raw_bytes, raw)

    def test_consecutive_plain_legacy_merged_into_minimal_batches(self):
        view = parse_bytes(self.mixed)
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "up.log")
            stats = upgrade_segment(view, out, group_offsets=[])
        # Plain legacy entries at 0,1 and 5,6 form two runs (split by the
        # wrapper and by nothing else): offsets 0-1 and 5-6.
        self.assertEqual(stats["plain_legacy_messages"], 4)
        self.assertEqual(stats["synthesized_batches"], 2)
        self.assertEqual(stats["boundary_flushes"], 0)

    def test_group_offsets_never_land_inside_synthesized_batches(self):
        view = parse_bytes(self.mixed)
        boundaries = [1, 6, 11]
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "up.log")
            stats = upgrade_segment(view, out,
                                    group_offsets=boundaries)
            upgraded = parse_bytes(_read_bytes(out))
        for batch in upgraded.batches:
            for group_off in boundaries:
                # Only the plain-legacy synthesized batches are split;
                # converted wrapper batches are emitted whole, so the rule
                # is checked on batches whose offsets come from plain
                # legacy runs (0-1 and 5-6).
                if batch.base_offset in (0, 1, 5, 6):
                    self.assertFalse(
                        batch.base_offset < group_off
                        <= batch.last_offset,
                        "group offset %d inside batch %d-%d"
                        % (group_off, batch.base_offset,
                           batch.last_offset))
        self.assertIn(6, stats["group_boundary_offsets"])

    def test_upgraded_segment_recompacts_cleanly(self):
        view = parse_bytes(self.mixed)
        with tempfile.TemporaryDirectory() as td:
            up_path = os.path.join(td, "up.log")
            upgrade_segment(view, up_path)
            upgraded = parse_bytes(_read_bytes(up_path))
            plan = plan_compaction(upgraded, 0).build()
            compacted = os.path.join(td, "c.log")
            plan.write_export(compacted)
            again = parse_bytes(_read_bytes(compacted))
        self.assertIsNone(again.fatal, again.fatal)
        self.assertTrue(all(b.record_format == "v2"
                            for b in again.batches))

    def test_pure_legacy_segment_upgrades(self):
        view = parse_bytes(sample_mod.build_legacy_only_segment())
        self.assertIsNone(view.fatal, view.fatal)
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "up.log")
            stats = upgrade_segment(view, out)
            upgraded = parse_bytes(_read_bytes(out))
        self.assertIsNone(upgraded.fatal, upgraded.fatal)
        self.assertEqual(
            [r.offset for b in upgraded.batches for r in b.records()],
            [0, 1, 2, 3, 4])
        self.assertEqual(stats["wrappers_converted"], 1)

    def test_synthesized_batch_respects_8mib_limit(self):
        # Many large legacy messages force size-driven flushes.
        parts = []
        offset = 0
        for i in range(40):
            parts.append(build_legacy_plain(
                offset, 1000 + offset, b"k-%d" % offset,
                b"v" * (512 * 1024)))
            offset += 1
        view = parse_bytes(b"".join(parts))
        self.assertIsNone(view.fatal, view.fatal)
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "up.log")
            stats = upgrade_segment(view, out)
            upgraded = parse_bytes(_read_bytes(out))
        self.assertIsNone(upgraded.fatal, upgraded.fatal)
        self.assertGreater(stats["size_flushes"], 0)
        for batch in upgraded.batches:
            self.assertLessEqual(
                batch.file_end - batch.file_start,
                codec.MAX_BATCH_BYTES)
        self.assertEqual(
            [r.offset for b in upgraded.batches for r in b.records()],
            list(range(40)))


# ---------------------------------------------------------------------------
# HTTP upgrade flow
# ---------------------------------------------------------------------------

class UpgradeServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="wb-up-test-")
        cls.data_dir = os.path.join(cls.tmp, "data")
        cls.sample_dir = os.path.join(cls.tmp, "samples")
        cls.server = build_server(
            "127.0.0.1", 0, cls.data_dir, cls.sample_dir)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(
            target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = "http://127.0.0.1:%d" % cls.port

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.store.shutdown()
        cls.server.server_close()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def _req(self, path, method="GET", body=None):
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Content-Type": "application/json"}
        req = urllib.request.Request(self.base + path, data=data,
                                     method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()

    def test_upgrade_endpoint_publishes_new_mount_with_same_offsets(self):
        status, raw = self._req(
            "/api/samples/mixed-legacy-v2/mount", "POST", {})
        self.assertEqual(status, 201, raw)
        mount_id = json.loads(raw)["id"]
        # Register two consumer groups before upgrading.
        for group, off in (("default", 3), ("g2", 6)):
            status, _ = self._req(
                "/api/mounts/%s/groups/%s" % (mount_id, group),
                "PUT", {"offset": off})
            self.assertEqual(status, 200)
        # Direct compaction plan is refused over HTTP with a conflict.
        status, raw = self._req(
            "/api/mounts/%s/plan?group=default" % mount_id)
        self.assertEqual(status, 409)
        self.assertEqual(json.loads(raw)["reason"],
                         REASON_LEGACY_REQUIRES_UPGRADE)
        # Upgrade.
        status, raw = self._req(
            "/api/mounts/%s/upgrade" % mount_id, "POST", {"group": "default"})
        self.assertEqual(status, 201, raw)
        job = json.loads(raw)
        self.assertEqual(job["kind"], "upgrade")
        self.assertEqual(job["status"], "DONE")
        new_id = job["upgrade_mount_id"]
        self.assertEqual(new_id, mount_id + "-upgraded")
        # The upgraded mount carries the same group offsets.
        status, raw = self._req("/api/mounts/%s" % new_id)
        payload = json.loads(raw)
        self.assertEqual(payload["groups"], {"default": 3, "g2": 6})
        self.assertIsNone(payload["summary"]["fatal"])
        self.assertEqual(payload["summary"]["legacy_batch_count"], 0)
        # Source mount is still present and unchanged.
        status, raw = self._req("/api/mounts/%s" % mount_id)
        self.assertEqual(status, 200)
        self.assertTrue(json.loads(raw)["summary"]["mixed_format"])
        # Download works and Range requests still succeed.
        status, full = self._req(job["download_url"])
        self.assertEqual(status, 200)
        req = urllib.request.Request(
            self.base + job["download_url"],
            headers={"Range": "bytes=0-15"})
        with urllib.request.urlopen(req, timeout=10) as resp:
            self.assertEqual(resp.status, 206)
            self.assertEqual(resp.read(), full[:16])

    def test_upgrade_refused_on_pure_v2_segment(self):
        status, _ = self._req(
            "/api/samples/good-interleaved/mount", "POST", {})
        self.assertEqual(status, 201)
        with urllib.request.urlopen(self.base + "/api/mounts",
                                    timeout=10) as resp:
            mounts = json.loads(resp.read())["mounts"]
        target = next(m for m in mounts
                      if m["name"] == "good-interleaved.log")
        status, raw = self._req(
            "/api/mounts/%s/upgrade" % target["id"], "POST", {})
        self.assertEqual(status, 409)
        self.assertIn("no magic=1", json.loads(raw)["error"])


# ---------------------------------------------------------------------------
# Memory growth on a 32 MiB segment
# ---------------------------------------------------------------------------

class MemoryTests(unittest.TestCase):
    def test_32mib_segment_memory_growth_under_16mib(self):
        # Build ~32 MiB of small batches (mmap-backed when on disk).
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "big.log")
            with open(path, "wb") as fh:
                offset = 0
                while fh.tell() < 32 * 1024 * 1024:
                    recs = [Record(offset + i, 1000 + offset + i,
                                   b"key-%d" % (offset + i),
                                   b"v" * 200)
                            for i in range(16)]
                    fh.write(build_batch(recs, base_offset=offset))
                    offset += 16
            size = os.path.getsize(path)
            self.assertGreaterEqual(size, 32 * 1024 * 1024)

            from app.segment import open_segment
            tracemalloc.start()
            base_current, base_peak = tracemalloc.get_traced_memory()
            view = open_segment(path)
            cur, peak = tracemalloc.get_traced_memory()
            growth = peak - base_peak
            # Also run a compaction plan + export while measuring.
            plan = plan_compaction(view, 0).build()
            out = os.path.join(td, "out.log")
            plan.write_export(out)
            cur2, peak2 = tracemalloc.get_traced_memory()
            growth_total = peak2 - base_peak
            tracemalloc.stop()
            view.close()
        self.assertIsNone(view.fatal)
        self.assertLess(growth, 16 * 1024 * 1024,
                        "parse growth %d bytes" % growth)
        self.assertLess(growth_total, 16 * 1024 * 1024,
                        "parse+compact growth %d bytes" % growth_total)

    def test_32mib_mixed_segment_upgrade_memory_growth_under_16mib(self):
        # A ~32 MiB mixed segment: legacy magic=1 prefix (plain messages)
        # followed by magic=2 batches.  Both the parse retention and the
        # streaming upgrade's incremental peak must stay below 16 MiB.
        from app.segment import open_segment
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "mixed.log")
            offset = 0
            with open(path, "wb") as fh:
                # Roughly half legacy plain messages, half v2 batches.
                legacy_bytes = 0
                while legacy_bytes < 16 * 1024 * 1024:
                    entry = build_legacy_plain(
                        offset, 1000 + offset,
                        b"lkey-%d" % offset, b"v" * 200)
                    fh.write(entry)
                    legacy_bytes += len(entry)
                    offset += 1
                while fh.tell() < 32 * 1024 * 1024:
                    recs = [Record(offset + i, 1000 + offset + i,
                                   b"key-%d" % (offset + i),
                                   b"v" * 200)
                            for i in range(16)]
                    fh.write(build_batch(recs, base_offset=offset))
                    offset += 16
            self.assertGreaterEqual(os.path.getsize(path),
                                    32 * 1024 * 1024)

            # Phase 1: parse retention.
            tracemalloc.start()
            base_peak = tracemalloc.get_traced_memory()[1]
            view = open_segment(path)
            self.assertIsNone(view.fatal, view.fatal)
            self.assertTrue(view.has_legacy)
            parse_growth = tracemalloc.get_traced_memory()[1] - base_peak
            # Phase 2: incremental memory the upgrade adds on top of the
            # already-mounted view (one 8 MiB synthesized payload plus
            # small per-record scratch, never a second full copy).
            upgrade_base_peak = tracemalloc.get_traced_memory()[1]
            out = os.path.join(td, "upgraded.log")
            stats = upgrade_segment(view, out,
                                    group_offsets=[offset // 2])
            upgrade_growth = tracemalloc.get_traced_memory()[1] \
                - upgrade_base_peak
            tracemalloc.stop()
            view.close()

            upgraded = parse_bytes(_read_bytes(out))
            self.assertIsNone(upgraded.fatal, upgraded.fatal)
            self.assertTrue(all(b.record_format == "v2"
                                for b in upgraded.batches))
            self.assertEqual(
                [r.offset for b in upgraded.batches
                 for r in b.records()],
                list(range(offset)))
        self.assertLess(parse_growth, 16 * 1024 * 1024,
                        "mixed parse growth %d bytes" % parse_growth)
        self.assertLess(upgrade_growth, 16 * 1024 * 1024,
                        "mixed upgrade incremental growth %d bytes"
                        % upgrade_growth)
        self.assertGreater(stats["synthesized_batches"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
