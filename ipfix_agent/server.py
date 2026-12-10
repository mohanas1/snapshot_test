"""HTTP API for the IPFIX guest traffic agent (stdlib only)."""

from __future__ import annotations

import json
import logging
import signal
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Optional, Tuple
from urllib.parse import urlparse

from . import __version__
from .auth import check_auth
from .config import AgentConfig, load_config
from .health import collect_health
from .job_manager import (
    JobConflictError,
    JobManager,
    JobNotFoundError,
    QueueFullError,
)
from .logging_setup import setup_logging
from .validate import ValidationError, validate_job_payload

LOG = logging.getLogger("ipfix_agent.server")


class AgentHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, server_address, RequestHandlerClass, manager: JobManager, config: AgentConfig):
        super().__init__(server_address, RequestHandlerClass)
        self.manager = manager
        self.config = config
        self._shutdown_lock = threading.Lock()


def _json_response(handler: BaseHTTPRequestHandler, status: int, body: Dict[str, Any]) -> None:
    raw = json.dumps(body).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(raw)))
    handler.send_header("Connection", "keep-alive")
    handler.end_headers()
    handler.wfile.write(raw)


class AgentHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: AgentHTTPServer  # type: ignore[assignment]

    def log_message(self, fmt: str, *args) -> None:
        LOG.info("http " + fmt, *args)

    def _auth_ok(self) -> bool:
        ok, err = check_auth(
            self.headers.get("Authorization"),
            self.server.config.auth_token,
            self.server.config.require_auth,
        )
        if not ok:
            _json_response(self, 401, {"error": err})
            return False
        return True

    def _read_json(self) -> Tuple[Optional[Any], Optional[str]]:
        length = int(self.headers.get("Content-Length") or 0)
        if length < 0 or length > 1_000_000:
            return None, "invalid Content-Length"
        raw = self.rfile.read(length) if length else b"{}"
        try:
            return json.loads(raw.decode("utf-8")), None
        except Exception:
            return None, "invalid JSON body"

    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/") or "/"
        if path == "/v1/health":
            # Health may be unauthenticated for local probes if configured,
            # but default still requires auth when require_auth=True.
            if not self._auth_ok():
                return
            mgr = self.server.manager
            body = collect_health(
                version=__version__,
                started_at=mgr.started_at,
                active_workers=mgr.active_workers(),
                queue_depth=mgr.queue_depth(),
                max_workers=self.server.config.max_workers,
                max_queue_size=self.server.config.max_queue_size,
                jobs_known=mgr.jobs_known(),
                last_heartbeat_at=mgr.agent_heartbeat_at,
            )
            _json_response(self, 200, body)
            return

        if path == "/v1/metrics":
            if not self._auth_ok():
                return
            mgr = self.server.manager
            _json_response(self, 200, {
                "active_workers": mgr.active_workers(),
                "queue_depth": mgr.queue_depth(),
                "jobs_known": mgr.jobs_known(),
                "max_workers": self.server.config.max_workers,
                "max_queue_size": self.server.config.max_queue_size,
                "agent_heartbeat_at": mgr.agent_heartbeat_at,
            })
            return

        if path == "/v1/capabilities":
            if not self._auth_ok():
                return
            _json_response(self, 200, {
                "version": __version__,
                "protocols": ["tcp", "udp"],
                "roles": ["listen", "send"],
                "duration_zero": True,
                "max_workers": self.server.config.max_workers,
                "max_queue_size": self.server.config.max_queue_size,
            })
            return

        if path.startswith("/v1/jobs/"):
            if not self._auth_ok():
                return
            job_id = path[len("/v1/jobs/"):]
            if not job_id or "/" in job_id:
                _json_response(self, 404, {"error": "not found"})
                return
            try:
                job = self.server.manager.get(job_id)
            except JobNotFoundError:
                _json_response(self, 404, {"error": "job not found", "job_id": job_id})
                return
            _json_response(self, 200, job.to_dict())
            return

        _json_response(self, 404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/") or "/"
        if not self._auth_ok():
            return

        if path == "/v1/jobs":
            data, err = self._read_json()
            if err:
                _json_response(self, 400, {"error": err})
                return
            try:
                spec = validate_job_payload(
                    data, default_timeout_sec=self.server.config.default_job_timeout_sec)
                if self.server.config.allowed_bind_ips:
                    if spec.bind_ip not in self.server.config.allowed_bind_ips:
                        raise ValidationError(
                            "bind_ip not in allowed_bind_ips")
                job, created = self.server.manager.submit(spec)
            except ValidationError as exc:
                _json_response(self, 400, {"error": str(exc)})
                return
            except JobConflictError as exc:
                _json_response(self, 409, {
                    "error": str(exc),
                    "job": exc.job.to_dict(),
                })
                return
            except QueueFullError as exc:
                _json_response(self, 503, {"error": str(exc)})
                return
            status = 201 if created else 200
            _json_response(self, status, {
                "created": created,
                "job": job.to_dict(),
            })
            return

        if path.startswith("/v1/jobs/") and path.endswith("/cancel"):
            job_id = path[len("/v1/jobs/"):-len("/cancel")]
            if not job_id or "/" in job_id:
                _json_response(self, 404, {"error": "not found"})
                return
            try:
                job = self.server.manager.cancel(job_id)
            except JobNotFoundError:
                _json_response(self, 404, {"error": "job not found", "job_id": job_id})
                return
            _json_response(self, 200, {"job": job.to_dict()})
            return

        _json_response(self, 404, {"error": "not found"})


def create_server(config: AgentConfig, manager: Optional[JobManager] = None) -> AgentHTTPServer:
    mgr = manager or JobManager(config)
    if manager is None:
        mgr.start()
    httpd = AgentHTTPServer(
        (config.bind_host, config.bind_port), AgentHandler, mgr, config)
    return httpd


def serve_forever(config: Optional[AgentConfig] = None, config_path: Optional[str] = None) -> None:
    cfg = config or load_config(config_path)
    setup_logging(cfg.log_level, cfg.log_json, cfg.log_file)
    if cfg.require_auth and not cfg.auth_token:
        LOG.error("require_auth is true but auth_token is empty; refusing to start")
        raise SystemExit(2)

    manager = JobManager(cfg)
    manager.start()
    httpd = create_server(cfg, manager=manager)
    # create_server with manager already started — don't double-start
    LOG.info("listening on %s:%s", cfg.bind_host, cfg.bind_port)

    stopping = threading.Event()

    def _stop(signum, _frame):
        if stopping.is_set():
            return
        stopping.set()
        LOG.info("signal %s received; graceful shutdown", signum)
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    try:
        httpd.serve_forever(poll_interval=0.5)
    finally:
        LOG.info("HTTP server stopped")
        manager.shutdown()
        httpd.server_close()
