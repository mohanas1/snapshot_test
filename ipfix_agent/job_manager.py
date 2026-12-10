"""Bounded job queue, worker pool, idempotent submit, cancellation."""

from __future__ import annotations

import logging
import queue
import threading
import time
from typing import Dict, Optional, Tuple

from .config import AgentConfig
from .models import Job, JobSpec, JobState, TERMINAL_STATES
from .validate import specs_equivalent
from .workers import execute_job

LOG = logging.getLogger("ipfix_agent.jobs")


class QueueFullError(Exception):
    pass


class JobConflictError(Exception):
    """Same job_id with a different payload."""

    def __init__(self, job: Job):
        super().__init__("job_id already exists with different parameters")
        self.job = job


class JobNotFoundError(Exception):
    pass


class JobManager:
    def __init__(self, config: AgentConfig):
        self.config = config
        self._jobs: Dict[str, Job] = {}
        self._jobs_lock = threading.RLock()
        self._work_q: queue.Queue = queue.Queue(maxsize=config.max_queue_size)
        self._stop = threading.Event()
        self._workers = []
        self._active = 0
        self._active_lock = threading.Lock()
        self._agent_heartbeat_at = time.time()
        self._started_at = time.time()
        self._janitor = threading.Thread(target=self._janitor_loop, name="job-janitor", daemon=True)

    @property
    def started_at(self) -> float:
        return self._started_at

    @property
    def agent_heartbeat_at(self) -> float:
        return self._agent_heartbeat_at

    def start(self) -> None:
        for idx in range(self.config.max_workers):
            t = threading.Thread(
                target=self._worker_loop, name="worker-%d" % idx, daemon=True)
            t.start()
            self._workers.append(t)
        self._janitor.start()
        LOG.info(
            "job manager started max_workers=%s max_queue=%s",
            self.config.max_workers, self.config.max_queue_size)

    def shutdown(self, wait_timeout: float = 10.0) -> None:
        LOG.info("job manager shutting down")
        self._stop.set()
        # Unblock workers
        for _ in self._workers:
            try:
                self._work_q.put_nowait(None)
            except queue.Full:
                break
        deadline = time.time() + wait_timeout
        for t in self._workers:
            remaining = max(0.0, deadline - time.time())
            t.join(timeout=remaining)
        # Cancel non-terminal jobs
        with self._jobs_lock:
            for job in self._jobs.values():
                if not job.state.terminal:
                    job.cancel_requested = True
                    job.set_state(JobState.CANCELLED, error="agent shutdown")

    def active_workers(self) -> int:
        with self._active_lock:
            return self._active

    def queue_depth(self) -> int:
        return self._work_q.qsize()

    def jobs_known(self) -> int:
        with self._jobs_lock:
            return len(self._jobs)

    def submit(self, spec: JobSpec) -> Tuple[Job, bool]:
        """
        Submit a job. Returns (job, created).
        Idempotent: same job_id + same fingerprint returns existing job.
        Conflict: same job_id + different fingerprint raises JobConflictError.
        """
        with self._jobs_lock:
            existing = self._jobs.get(spec.job_id)
            if existing is not None:
                if specs_equivalent(existing.spec, spec):
                    LOG.info("idempotent submit job_id=%s state=%s",
                             spec.job_id, existing.state.value)
                    return existing, False
                raise JobConflictError(existing)

            job = Job(spec=spec, state=JobState.CREATED)
            self._jobs[spec.job_id] = job

        # Enqueue outside lock; may fail if queue full
        try:
            self._work_q.put_nowait(job)
        except queue.Full:
            with self._jobs_lock:
                # Only remove if still CREATED (not picked up — shouldn't be)
                cur = self._jobs.get(spec.job_id)
                if cur is job and cur.state == JobState.CREATED:
                    del self._jobs[spec.job_id]
            raise QueueFullError(
                "execution queue full (max %s)" % self.config.max_queue_size)

        job.set_state(JobState.ACCEPTED)
        LOG.info("accepted job_id=%s role=%s proto=%s port=%s",
                 spec.job_id, spec.role, spec.proto, spec.port)
        return job, True

    def get(self, job_id: str) -> Job:
        with self._jobs_lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise JobNotFoundError(job_id)
            return job

    def cancel(self, job_id: str) -> Job:
        job = self.get(job_id)
        with job._lock:
            if job.state.terminal:
                return job
            job.cancel_requested = True
            if job.state in (JobState.CREATED, JobState.ACCEPTED):
                job.set_state(JobState.CANCELLED, error="cancelled before start")
            # RUNNING workers observe cancel_requested
        LOG.info("cancel requested job_id=%s state=%s", job_id, job.state.value)
        return job

    def _worker_loop(self) -> None:
        while not self._stop.is_set():
            try:
                item = self._work_q.get(timeout=0.5)
            except queue.Empty:
                self._agent_heartbeat_at = time.time()
                continue
            if item is None:
                self._work_q.task_done()
                break
            job: Job = item
            if job.cancel_requested or job.state == JobState.CANCELLED:
                if not job.state.terminal:
                    job.set_state(JobState.CANCELLED, error="cancelled before start")
                self._work_q.task_done()
                continue
            with self._active_lock:
                self._active += 1
            try:
                execute_job(
                    job,
                    self._stop,
                    heartbeat_interval_sec=self.config.heartbeat_interval_sec,
                )
            finally:
                with self._active_lock:
                    self._active -= 1
                self._agent_heartbeat_at = time.time()
                self._work_q.task_done()

    def _janitor_loop(self) -> None:
        while not self._stop.is_set():
            self._agent_heartbeat_at = time.time()
            self._purge_old_jobs()
            self._stop.wait(self.config.heartbeat_interval_sec)

    def _purge_old_jobs(self) -> None:
        retention = self.config.job_retention_sec
        if retention <= 0:
            return
        now = time.time()
        with self._jobs_lock:
            stale = [
                jid for jid, job in self._jobs.items()
                if job.state.terminal
                and job.finished_at is not None
                and (now - job.finished_at) > retention
            ]
            for jid in stale:
                del self._jobs[jid]
        if stale:
            LOG.info("purged %s terminal jobs", len(stale))
