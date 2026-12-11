"""In-memory registry of mounted partitions, consumer groups and jobs.

Mounted source segments live under ``data/mounts``; compacted exports under
``data/jobs``.  The registry is process-local and guarded by a lock so the
HTTP threads never observe half-applied state.  Crucially, an unmount or
offset change never touches an export file that a download is already
streaming: jobs keep an open path independent of the mount.
"""

import os
import shutil
import threading
import time
import uuid

from .segment import SegmentView
from .compaction import plan_compaction
from .upgrade import upgrade_segment

MAX_UPLOAD_BYTES = 64 * 1024 * 1024


class Job:
    def __init__(self, job_id, mount_id, group_id, upper_bound,
                 kind="compaction"):
        self.id = job_id
        self.mount_id = mount_id
        self.group_id = group_id
        self.upper_bound = upper_bound
        self.kind = kind
        self.status = "RUNNING"
        self.created_at = time.time()
        self.path = None
        self.size = 0
        self.plan = None
        self.error = None
        # Upgrade jobs publish a new pure-v2 mount that reuses the source
        # group offsets.
        self.upgrade_mount_id = None
        self.upgrade_stats = None

    def to_dict(self):
        return {
            "id": self.id,
            "mount_id": self.mount_id,
            "group_id": self.group_id,
            "upper_bound": self.upper_bound,
            "kind": self.kind,
            "status": self.status,
            "created_at": self.created_at,
            "size": self.size,
            "plan": self.plan,
            "error": self.error,
            "upgrade_mount_id": self.upgrade_mount_id,
            "upgrade_stats": self.upgrade_stats,
            "download_url": "/api/jobs/%s/download" % self.id,
        }


class Mount:
    def __init__(self, mount_id, source_path, original_name, view):
        self.id = mount_id
        self.source_path = source_path
        self.original_name = original_name
        self.view = view
        self.groups = {}          # group_id -> offset
        self.created_at = time.time()

    def default_group(self):
        if "default" not in self.groups:
            # A healthy segment starts reading at the next offset; a
            # damaged one starts after the last fully parsed batch.
            self.groups["default"] = self.view.next_offset
        return self.groups["default"]


class Store:
    def __init__(self, data_dir):
        self.data_dir = data_dir
        self.mount_dir = os.path.join(data_dir, "mounts")
        self.job_dir = os.path.join(data_dir, "jobs")
        self.upload_dir = os.path.join(data_dir, "uploads")
        for d in (self.mount_dir, self.job_dir, self.upload_dir):
            os.makedirs(d, exist_ok=True)
        self._mounts = {}
        self._jobs = {}
        self._lock = threading.RLock()

    # ------------------------------------------------------------------
    def list_samples(self, manifest):
        return manifest

    def stage_bytes(self, data, prefix="upload"):
        """Persist an uploaded/staged segment and return its path."""
        if len(data) > MAX_UPLOAD_BYTES:
            raise ValueError("upload exceeds %d byte limit"
                             % MAX_UPLOAD_BYTES)
        name = "%s-%d-%s.log" % (prefix, time.time_ns(),
                                 uuid.uuid4().hex[:8])
        path = os.path.join(self.upload_dir, name)
        with open(path, "wb") as fh:
            fh.write(data)
        return path

    def mount_from_path(self, path, original_name, mount_id=None):
        """Parse *path* and atomically publish a mount.

        Parsing happens on a detached view first; the registry only changes
        once parsing (fatal or clean) has produced a complete object.
        """
        view = SegmentView(path=path).parse()
        with self._lock:
            mount_id = mount_id or "m-%s" % uuid.uuid4().hex[:10]
            published = os.path.join(self.mount_dir, mount_id + ".log")
            if os.path.abspath(path) != os.path.abspath(published):
                shutil.copyfile(path, published)
            mount = Mount(mount_id, published, original_name, view)
            mount.default_group()
            old = self._mounts.get(mount_id)
            self._mounts[mount_id] = mount
            if old is not None:
                try:
                    old.view.close()
                except OSError:
                    pass
            return mount

    def mount_sample(self, sample_path, sample_name, mount_id=None):
        return self.mount_from_path(sample_path, sample_name + ".log",
                                    mount_id=mount_id)

    def unmount(self, mount_id):
        with self._lock:
            mount = self._mounts.pop(mount_id, None)
            if mount is None:
                return False
            try:
                mount.view.close()
            except OSError:
                pass
            # Jobs already exported keep their files; only the source goes.
            try:
                os.remove(mount.source_path)
            except OSError:
                pass
            return True

    def get_mount(self, mount_id):
        with self._lock:
            return self._mounts.get(mount_id)

    def list_mounts(self):
        with self._lock:
            return list(self._mounts.values())

    # ------------------------------------------------------------------
    def set_group_offset(self, mount_id, group_id, offset):
        with self._lock:
            mount = self._mounts.get(mount_id)
            if mount is None:
                raise KeyError(mount_id)
            if offset < 0:
                raise ValueError("offset must be >= 0")
            mount.groups[group_id] = offset
            return mount.groups[group_id]

    def get_group_offset(self, mount, group_id):
        with self._lock:
            return mount.groups.get(group_id, mount.default_group())

    # ------------------------------------------------------------------
    def create_compaction_job(self, mount_id, group_id):
        with self._lock:
            mount = self._mounts.get(mount_id)
            if mount is None:
                raise KeyError(mount_id)
            if mount.view.fatal is not None:
                raise ValueError(
                    "segment has a fatal parse error (%s); refusing to "
                    "compact" % mount.view.fatal["reason"])
            offset = self.get_group_offset(mount, group_id)
            job_id = "j-%s" % uuid.uuid4().hex[:12]
            job = Job(job_id, mount_id, group_id, offset)
            self._jobs[job_id] = job
            self._run_job(job, mount, offset)
            return job

    def _run_job(self, job, mount, earliest_unread):
        try:
            view = mount.view  # parsing is read-only; state stays unchanged
            plan = plan_compaction(view, earliest_unread)
            job.plan = plan.to_dict()
            out_path = os.path.join(self.job_dir, job.id + ".log")
            stats = plan.write_export(out_path)
            job.path = out_path
            job.size = stats["output_bytes"]
            job.status = "DONE"
        except Exception as exc:  # keep process alive; record failure
            job.status = "FAILED"
            job.error = str(exc)

    # ------------------------------------------------------------------
    def all_group_offsets(self, mount):
        """Every consumer group unread offset registered on *mount*."""
        with self._lock:
            return list(mount.groups.values())

    def create_upgrade_job(self, mount_id, group_id):
        """Upgrade a mixed/legacy segment to pure magic=2.

        Every registered consumer group offset is treated as a boundary
        that synthesized batches must not straddle.  On success the
        exported segment is mounted as a new partition whose group offsets
        are copied from the source; the source mount stays untouched.
        """
        with self._lock:
            mount = self._mounts.get(mount_id)
            if mount is None:
                raise KeyError(mount_id)
            if mount.view.fatal is not None:
                raise ValueError(
                    "segment has a fatal parse error (%s); refusing to "
                    "upgrade" % mount.view.fatal["reason"])
            if not getattr(mount.view, "has_legacy", False):
                raise ValueError(
                    "segment contains no magic=1 legacy entries; nothing "
                    "to upgrade")
            boundaries = self.all_group_offsets(mount)
            job_id = "j-%s" % uuid.uuid4().hex[:12]
            job = Job(job_id, mount_id, group_id,
                      min(boundaries) if boundaries else None,
                      kind="upgrade")
            self._jobs[job_id] = job
            self._run_upgrade_job(job, mount, boundaries)
            return job

    def _run_upgrade_job(self, job, mount, group_offsets):
        try:
            out_path = os.path.join(self.job_dir, job.id + ".log")
            stats = upgrade_segment(mount.view, out_path, group_offsets)
            job.path = out_path
            job.size = stats["output_bytes"]
            job.upgrade_stats = stats
            # Publish the upgraded partition; offsets follow the source.
            new_id = mount.id + "-upgraded"
            upgraded = self.mount_from_path(
                out_path, mount.original_name + ".upgraded.log",
                mount_id=new_id)
            with self._lock:
                upgraded.groups = dict(mount.groups)
            job.upgrade_mount_id = upgraded.id
            job.status = "DONE"
        except Exception as exc:  # keep process alive; record failure
            job.status = "FAILED"
            job.error = str(exc)

    def get_job(self, job_id):
        with self._lock:
            return self._jobs.get(job_id)

    def list_jobs(self):
        with self._lock:
            return sorted(self._jobs.values(),
                          key=lambda j: j.created_at, reverse=True)

    def shutdown(self):
        with self._lock:
            for mount in self._mounts.values():
                try:
                    mount.view.close()
                except OSError:
                    pass
            self._mounts.clear()
