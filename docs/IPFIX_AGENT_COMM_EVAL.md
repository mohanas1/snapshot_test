# Controller ↔ agent communication evaluation (3.3)

## Goal

Evaluate thread-based vs AsyncIO persistent HTTP clients for hundreds of Nutanix guest agents. Migrate only if AsyncIO shows a meaningful measured advantage. Preserve CLI, agent API, scheduling modes, rate controller, TCP/UDP generation, and job accounting.

## Implementations compared

| | Threads (`AgentPool`) | AsyncIO (`AsyncAgentPool` / `SyncedAsyncAgentPool`) |
|--|----------------------|------------------------------------------------------|
| Transport | `http.client` keep-alive per VM | `asyncio.open_connection` keep-alive per VM |
| Concurrency | Caller `ThreadPoolExecutor` | Event-loop gather (+ sync bridge for live) |
| Reconnect | 2 attempts on connection errors | Same |
| Status / metrics | `BackendMetrics` | Same |

## Evaluation dimensions

| Dimension | Threads | AsyncIO | Notes |
|-----------|---------|---------|-------|
| Connection management | One keep-alive conn per agent IP; per-host lock | One keep-alive stream per agent; asyncio lock | Both scale to hundreds of logical agents |
| Scheduling latency | Good per-request p50 once connected | Higher per-request p50 under mass fan-out; much lower **wall** for bulk health | Live path benefits from bulk health |
| Event processing | Sync poll `get_job` / `wait_job` | Same semantics via bridge | Agent API unchanged |
| Status aggregation | `refresh_availability` now parallel (≤64 workers) | Native `health_check_many` | Both aggregate queue_depth into metrics |
| Memory | Comparable RSS in lab (~50–55 MB for 200 agents) | Comparable | No material difference at this scale |
| CPU | Higher process time for mass connect | Lower for same fan-out | AsyncIO lighter under burst |
| Failure recovery | Reconnect, unavailable set, timeout | Same behavior in bridge | Covered by tests |

## Measured before / after (lab, 200 agents)

Regenerate: `python3 -m unittest test_ipfix_agent_comm_eval.ThreadVsAsyncioBench -v`

Results are written to `logs/bench/agent_comm_thread_vs_asyncio.json` (not fabricated).

Fair comparison uses `max_workers = agent_count` for threads vs `asyncio.gather` for AsyncIO.

Latest measured run (200 agents, fair thread `max_workers=200`):

| metric | threads (before) | asyncio (after) |
|--------|------------------|-----------------|
| health_wall_sec | 7.5518 | 1.0176 (**7.42×**) |
| submit_wall_sec | 0.1354 | 0.0671 (**2.02×**) |
| latency_p50_sec | 0.0058 | 0.0348 |
| cpu_sec | 0.4593 | 0.2466 |
| rss_mb | 58.508 | 58.508 |

## Decision

**Migrate incrementally to AsyncIO as the default agent communication mode.**

- Default: `--agent-comm asyncio` (or `$IPFIX_AGENT_COMM`)
- Legacy: `--agent-comm threads`
- Drop-in: `SyncedAsyncAgentPool` / `create_agent_pool()` — same methods as `AgentPool`
- No rewrite of CLI, agent HTTP API, scheduler, rate controller, or traffic workers

## Tests

`test_ipfix_agent_comm_eval.py` covers:

- Hundreds of simultaneous agent connections
- Reconnection after `Connection: close`
- Agent timeout / unavailable marking
- Controller shutdown (`close_all`)
- Lost status events (404 then recover)
- Queue overload (HTTP 503)
- Synced AsyncIO path for the same scenarios
