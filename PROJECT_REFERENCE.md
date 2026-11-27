# Project Reference

This is a navigation guide for future changes to this repository. It describes the
code and checked-in operational documentation; runtime data, credentials, and
deployment-specific values are intentionally not reproduced here. Verify behavior
against the current source before making a change.

## Project at a glance

This repository is a Python/Flask operations dashboard for Nutanix Prism Central
and related services. The browser UI starts work through Flask routes; `app.py`
validates requests, manages job state, and runs threaded workers or subprocesses.
Feature-specific Python modules perform API, SSH, log-collection, or analysis work.
HTML templates provide the UI, while JSON/JSONL files and log directories hold
runtime state and output.

There is no root `README.md` or Python dependency manifest (`requirements.txt`,
`pyproject.toml`, etc.) in this workspace. The checked-in `bulk-snapshots-ui.service`
points at a separate deployment copy under `mohan_helpers`, so its paths and
settings are not necessarily the settings used by this workspace.

## Architecture and change flow

```text
Browser templates
      │ form / JSON requests
      ▼
app.py — Flask routes, validation, job registry, progress, history, downloads
      ├── Python libraries: Prism APIs, inventory, snapshots, disk/power ops,
      │                    recovery points, IPFIX, SC analysis
      ├── subprocesses: shell collection/loader tools and analyzer scripts
      ├── data/: persistent JSON/JSONL history, config and caches
      └── logs/: per-operation logs and job outputs
```

For a UI-backed feature, the usual path is:

1. Add or update the page in `templates/`.
2. Wire its request and response shape through a route in `app.py`.
3. Keep substantial API/SSH/analysis logic in the relevant runner or analyzer
   module rather than expanding the route handler.
4. Update job progress, cancellation, history, output/download handling, and
   error responses consistently with the existing feature.
5. Update the relevant workflow document and test the changed behavior.

`app.py` is the integration hub and is very large (~11.6k lines). Start with the
route group and helper module below rather than reading it linearly. Job registries,
locks, cancellation events, and progress snapshots in the app are process-local;
JSON/JSONL files persist selected configuration/history, not live Python worker
state. The shared `job.html` page displays the requested Prism Central IP when
available, and disk jobs also retain/display their configured PE CVM IP mapping.

## Feature map

| Feature | UI / entry point | Main implementation | Useful supporting files |
|---|---|---|---|
| VM snapshots and schedules | `/`, `/start`, `/api/start_snapshot_run`, `/api/job/...`; `templates/index.html`, `job.html`, `schedule_job.html` | `snapshot_runner.py`; route and worker wiring in `app.py` | `run_history.py`; `data/run_history.jsonl`, `data/schedules.json`, `data/schedule_job_history.json` |
| VM inventory and guest disk churn | Inventory and disk-operation routes in `app.py`; primarily `templates/index.html` | `vm_inventory.py`, `vm_disk_runner.py` | Inventory cache under `data/inventory_cache/` |
| VM power operations | Power operation route in `app.py` | `vm_power_runner.py` | Power job state and logs in `app.py` / `logs/power/` |
| Recovery-point analysis/deletion | `/recovery_points` and recovery API routes; `templates/recovery_points.html` | `recovery_points_analyzer.py`, `recovery_points_deleter.py`, `recovery_points_cache.py` | Per-PC cache under `data/recovery_points_cache/` |
| Cost Governance (CG) reports, data loader, monitor | `/cg`, `/additional`, `/cg_monitor/...`; `templates/cg.html`, `additional.html`, `cg_monitor_log.html` | Routes/workers in `app.py`; `trigger_data_loader_job.sh` | `data/cg_monitor_configs.json`, `data/cg_monitor_history.jsonl`, `docs/` and `monitor/` |
| Fluentd / microservice log collection | `/fetch_logs`, log-job routes; `templates/fetch_logs.html`, `log_job.html` | Collection subprocess orchestration in `app.py` | `fetch_and_upload_fluentd_logs.sh`, `collect_fluentd_live_logs.sh`, `collect_microservice_live_logs.sh` |
| IPFIX traffic generation | `/ipfix`, `/api/ipfix/...`; `templates/ipfix.html`, `job.html` | `ipfix_live.py` (real TCP/UDP sessions), `ipfix_test.py` (conntrack flows), command/job wiring in `app.py` | `docs/IPFIX_WORKFLOW.md`; `data/ipfix_jobs_history.jsonl`, `data/ipfix_vm_lists/` |
| Security Central (SC) analysis | `/sc`, `/api/sc/...`; `templates/sc.html`, `job.html` | `analyze_network_log_receiver.py`, `analyze_sc_pipeline_logs.py`; job orchestration in `app.py` | `docs/SC_LOG_ANALYZER_WORKFLOW.md`; `data/sc_jobs_history.jsonl` |
| Standalone log utilities | Command line | `log_time_filter.py`, `trim_logs_by_time.py`, `analyze_logs.py` | `README_LOG_TRIMMING.md` |
| Drift-rule maintenance | Command line | `delete_drifts.py` | Destructive external API operation; inspect its confirmation and target selection before use |

## Python module map

### Web app and shared operations

- [`app.py`](./app.py) — Flask/Flask-SocketIO app, route handlers, job workers,
  configuration, logging, history/cache access, downloads, and subprocess setup.
- [`snapshot_runner.py`](./snapshot_runner.py) — snapshot API operations and task
  tracking; exposes `SnapshotConfig`, `RunCancelled`, and `run_snapshots`.
- [`vm_inventory.py`](./vm_inventory.py) — paginated Prism `mh_vm` inventory,
  normalization, and summary calculations.
- [`vm_disk_runner.py`](./vm_disk_runner.py) — guest disk churn operations over
  SSH, target selection, concurrency, and progress/timing.
- [`vm_power_runner.py`](./vm_power_runner.py) — bulk VM power-on/off operations.
- [`pc_api_auth.py`](./pc_api_auth.py) — shared Prism Central cookie bootstrap,
  refresh, and in-process cookie cache. Other Prism modules rely on it.
- [`run_history.py`](./run_history.py) — append-only JSONL history helpers.
- [`recovery_points_analyzer.py`](./recovery_points_analyzer.py) —
  recovery-point queries, analysis, and health details.
- [`recovery_points_deleter.py`](./recovery_points_deleter.py) — recovery-point
  deletion and asynchronous task handling.
- [`recovery_points_cache.py`](./recovery_points_cache.py) — per-Prism-Central
  analysis cache files.

### IPFIX and Security Central analysis

- [`ipfix_live.py`](./ipfix_live.py) — creates real TCP/UDP flows between VMs
  over SSH; supports flow patterns, parallelism, and sustained/recurring runs.
- [`ipfix_test.py`](./ipfix_test.py) — creates or refreshes conntrack entries
  through SSH to a CVM/AHV host for mock flow testing.
- [`analyze_network_log_receiver.py`](./analyze_network_log_receiver.py) —
  collects/parses receiver, NATS, data-processor, and DIIS logs and builds
  end-to-end network pipeline reports.
- [`analyze_sc_pipeline_logs.py`](./analyze_sc_pipeline_logs.py) — collects and
  parses SC service/pipeline pod logs and produces aggregated reports.
- [`analyze_logs.py`](./analyze_logs.py) — separate heuristic analyzer for a
  historical SC log directory; its default input/output paths are local-specific.

### Other scripts and utilities

- [`log_time_filter.py`](./log_time_filter.py) — fast time-window filtering for
  large log trees.
- [`trim_logs_by_time.py`](./trim_logs_by_time.py) — timestamp-aware log trimming;
  see [`README_LOG_TRIMMING.md`](./README_LOG_TRIMMING.md).
- [`delete_drifts.py`](./delete_drifts.py) — list and delete custom drift rules
  through an external Security Central API.
- [`restructure_html.py`](./restructure_html.py) — one-off HTML restructuring
  utility.
- [`analyze_sc_pipeline_logs.py`](./analyze_sc_pipeline_logs.py) and
  [`analyze_network_log_receiver.py`](./analyze_network_log_receiver.py) are
  both CLI tools as well as being invoked by the web app.

## Flask pages and API areas

The route definitions are in `app.py`; this is a feature index, not a complete
OpenAPI contract. Preserve each route's existing request/response shape when
changing its frontend or worker.

| Page / API area | Main routes |
|---|---|
| Snapshot UI, run status, estimate, inventory | `/`, `/start`, `/api/start_snapshot_run`, `/api/job/<run_id>`, `/api/job/<run_id>/cancel`, `/api/estimate`, `/api/pc_reachable`, `/api/vm_inventory`, `/api/vm_inventory_table` |
| Scheduling | `/cancel_schedule`, `/schedule_job/<schedule_job_id>`, `/api/schedule_job/<schedule_job_id>` |
| Disk and power | `/api/disk_targets_preview`, `/api/start_disk_ops`, `/api/active_disk_job`, `/api/start_power_ops` |
| Recovery points | `/recovery_points`, `/api/analyze_recovery_points`, `/api/recovery_health`, `/api/delete_recovery_point`, `/api/bulk_delete_recovery_points`, `/api/vm_snapshot`, `/api/bulk_vm_snapshot` |
| CG / monitoring | `/cg`, `/additional`, `/api/cg/...`, `/cg_monitor/<run_id>`, `/api/cg/monitor/...` |
| Log collection | `/fetch_logs`, `/api/fetch_fluentd_logs`, `/api/abort_log_fetch`, `/log_job/<log_job_id>`, `/api/log_job/<log_job_id>`, `/api/log_jobs/recent` |
| IPFIX | `/ipfix`, `/api/ipfix/vms...`, `/api/ipfix/start`, `/api/ipfix/<run_id>`, `/api/ipfix/<run_id>/cancel`, `/api/ipfix/<run_id>/teardown`, `/api/ipfix/recent` |
| SC analysis | `/sc`, `/api/sc/...`, `/api/sc/pipeline/<run_id>/logs`, `/api/sc/pipeline/parse` |
| Shared monitoring/downloads | `/api/running-jobs`, `/download/...`, `/api/runs_for_pc` |

Pages live in `templates/`. `index_backup*.html` and `index_new.html` are
alternate/backup copies; check which template the route actually renders before
editing them. The primary snapshot page is `index.html`.

## Data, logs, and generated output

These are runtime inputs/outputs, not source-of-truth implementation:

| Location | Role |
|---|---|
| `data/run_history.jsonl` | Snapshot/run history via `run_history.py` |
| `data/log_jobs_history.jsonl` | Log collection job history |
| `data/ipfix_jobs_history.jsonl` | IPFIX job history |
| `data/sc_jobs_history.jsonl` | SC job summaries; full analysis outputs are stored separately |
| `data/schedules.json`, `data/schedule_job_history.json` | Active schedules and schedule-job history |
| `data/cg_monitor_configs.json`, `data/cg_monitor_history.jsonl` | CG monitoring configuration and results |
| `data/recovery_points_cache/`, `data/inventory_cache/`, `data/ipfix_vm_lists/` | Feature caches and saved VM selections |
| `logs/` | Rotating operation logs and per-job files (`runs/`, `fetch/`, `power/`, `ops/`, CG folders) |
| `pc_logs/`, `temp_logbay/`, `temp_microservice/` | Collected/extracted diagnostic material |

The app creates several data/log directories on import/startup. Avoid treating
generated histories or collected logs as source code, and do not overwrite or
clean them as part of ordinary code changes.

## Runtime and operations

- Local app entry point: `python app.py`; `BULK_SNAP_HOST` and
  `BULK_SNAP_PORT` control the bind host/port. The code defaults to host
  `0.0.0.0` and port `8766`.
- The checked-in systemd unit and `service-manager.sh` refer to port `8765` and
  an external deployment path under `/home/mohan.as1/mohan_helpers/bulk_snapshots_ui`.
  Reconcile these with the intended deployment before relying on either startup
  method. The systemd unit also references an external `.env`.
- `setup-service.sh` installs the unit into systemd and starts it; `service-manager.sh`
  manages the installed service. `RESTART_FLASK.sh` is marked deprecated.
- Operations may require host tools beyond Python packages, including SSH tools,
  `sshpass`, `kubectl`, `mspctl`, and (for mock IPFIX) `conntrack`. Analyzer/loader
  scripts have their own remote and cluster prerequisites.
- No single project test suite or Python dependency lock/manifest was found.
  `test_refactor.sh` checks selected `ipfix_live.py` structure; it is not a
  comprehensive regression suite. Use focused syntax checks and feature-specific
  tests/smoke tests for changes.

## Existing workflow documentation

- [`docs/IPFIX_WORKFLOW.md`](./docs/IPFIX_WORKFLOW.md) — IPFIX flow modes,
  command construction, job lifecycle, UI, and history.
- [`docs/SC_LOG_ANALYZER_WORKFLOW.md`](./docs/SC_LOG_ANALYZER_WORKFLOW.md) — SC
  pipeline, collection modes, parsing, report output, and routes.
- [`README_LOG_TRIMMING.md`](./README_LOG_TRIMMING.md) — log trimming utility.
- [`monitor/README.md`](./monitor/README.md) and files under `monitor/` — CG
  operational checklists, alert thresholds, health check, and handoff template.
- Root-level `*_FIX*.md`, `*_SUMMARY.md`, and comparison documents are historical
  change notes. Prefer current source and the workflow docs when they disagree.

## Maintenance notes for future changes

1. **Find the owning layer first.** UI shape belongs in the relevant template;
   API/job lifecycle belongs in `app.py`; feature behavior belongs in a runner or
   analyzer; persistence belongs in its existing JSON/JSONL helper/store.
2. **Preserve lifecycle behavior.** Check queued/running/completed/failed/cancelled
   states, cancellation events, locks, progress polling, history writes, and
   output downloads when modifying background work.
3. **Keep credentials out of docs and source changes.** Local environment files,
   kubeconfigs, logs, and some operational scripts are deployment-sensitive.
   Never copy their contents into this guide or commit live secrets; review
   existing credential handling before adding configuration.
4. **Avoid unrelated generated files.** `data/`, `logs/`, `pc_logs/`, and temp
   collection directories can change during operation; do not remove or rewrite
   unrelated local state.
5. **Update this guide when architecture changes.** Keep the feature map, route
   groups, storage locations, and deployment notes aligned with the implementation.
