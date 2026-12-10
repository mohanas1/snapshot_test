# IPFIX Guest Traffic Agent

Persistent Python 3 service on Linux guest VMs. Controllers submit authenticated
listen/send jobs over HTTP; the agent generates real guest-to-guest TCP/UDP
traffic without per-flow SSH process startup.

## Controller integration

`ipfix_live.py` supports:

```bash
python3 ipfix_live.py --execution-backend ssh   # legacy Paramiko (default)
python3 ipfix_live.py --execution-backend agent \
  --agent-token "$IPFIX_AGENT_TOKEN" --agent-port 8743
# Default agent HTTP transport is AsyncIO (measured faster for hundreds of agents):
#   --agent-comm asyncio   # default
#   --agent-comm threads   # legacy keep-alive pool
```

Optional `--agent-url-map map.json` maps VM IP → agent base URL (labs/port-forwards).
SSH credentials remain required only for `--execution-backend ssh`.

See [IPFIX_AGENT_COMM_EVAL.md](IPFIX_AGENT_COMM_EVAL.md) for the threads vs AsyncIO evaluation and benchmarks.

Performance matrix (profiles A/B/C, sustainable flow-start rate): see [IPFIX_BENCH.md](IPFIX_BENCH.md) and `python3 ipfix_bench.py --help`.

### Distributed scheduler

The controller runs a central `DistributedScheduler` that:

- Tracks agent availability and per-VM capacity
- Enforces `--global-concurrency` and `--per-vm-concurrency`
- Leases destination `(ip, proto, port)` narrowly (not whole-VM locks)
- Optimizes `fan_out` and `randomized_mesh` packing while preserving mode semantics
- Applies admit backpressure (`--scheduler-admit-timeout`)

Metrics distinguish **scheduled / accepted** vs **actual starts** vs completions/failures.

### Flow-start rate (`--rate`)

`--rate` is the **desired flow-start rate** (flows/sec). When set:

- Starts are paced by a token bucket **independently of batch completion**
- `--rate-burst` sets burst capacity (default `max(1, rate)`)
- Global concurrency + per-agent leases still apply (backpressure)
- Logged separately: requested, scheduled, accepted, actual confirmed start, completion, failure rates
- Acceptance is **not** treated as confirmed start; bottlenecks are reported when the request cannot be met

## Features

- Health / metrics / capabilities endpoints
- Authenticated job submit, status, cancel
- Job states: `CREATED`, `ACCEPTED`, `RUNNING`, `COMPLETED`, `FAILED`, `CANCELLED`, `TIMED_OUT`
- Idempotent submit by `job_id`
- Bounded queue + worker concurrency limits
- Heartbeats on the agent and per running job
- Structured JSON logging
- Graceful SIGTERM/SIGINT shutdown

## Install

```bash
sudo bash deploy/install_agent.sh
```

Artifacts:

| Path | Purpose |
|------|---------|
| `/opt/ipfix-agent/ipfix_agent/` | Python package |
| `/etc/ipfix-agent/config.json` | Config + auth token (0640) |
| `/var/log/ipfix-agent/` | Log directory |
| `/etc/systemd/system/ipfix-agent.service` | systemd unit |

## Configuration

See `config/ipfix-agent.json`. Important keys:

- `auth_token` — Bearer token (required when `require_auth` is true)
- `bind_host` / `bind_port` — management listen address (default `0.0.0.0:8743`)
- `max_workers` / `max_queue_size` — concurrency bounds
- `default_job_timeout_sec` — default hard timeout for jobs

Environment overrides: `IPFIX_AGENT_TOKEN`, `IPFIX_AGENT_BIND_HOST`,
`IPFIX_AGENT_BIND_PORT`, `IPFIX_AGENT_REQUIRE_AUTH`, `IPFIX_AGENT_CONFIG`.

## API (HTTPS-capable reverse proxy optional)

All endpoints require `Authorization: Bearer <token>` when auth is enabled.

| Method | Path | Notes |
|--------|------|-------|
| GET | `/v1/health` | Liveness + load |
| GET | `/v1/metrics` | Queue / workers |
| GET | `/v1/capabilities` | tcp/udp, limits |
| POST | `/v1/jobs` | Create job (idempotent) |
| GET | `/v1/jobs/{id}` | Status + result |
| POST | `/v1/jobs/{id}/cancel` | Cancel |

### Job body

```json
{
  "job_id": "unique-id",
  "role": "listen",
  "proto": "tcp",
  "port": 5201,
  "duration_sec": 0,
  "payload_mode": "fixed",
  "payload_min": 64,
  "payload_max": 64,
  "timeout_sec": 30,
  "bind_ip": "0.0.0.0",
  "sport": 0,
  "peer_ip": "10.0.0.2"
}
```

- `role=send` requires `peer_ip`.
- `duration_sec=0` → one write/datagram then close (send path).
- UDP: successful `sendto` is **not** treated as destination delivery
  (`result.udp_delivery_confirmed` is always `false`).

## Uninstallation

```bash
sudo systemctl stop ipfix-agent.service || true
sudo systemctl disable ipfix-agent.service || true
sudo rm -f /etc/systemd/system/ipfix-agent.service
sudo systemctl daemon-reload
sudo rm -rf /opt/ipfix-agent
# Optional: remove config, logs, and system user
sudo rm -rf /etc/ipfix-agent /var/log/ipfix-agent
sudo userdel ipfix-agent 2>/dev/null || true
```

## Local run (development)

```bash
export IPFIX_AGENT_TOKEN=devtoken
export IPFIX_AGENT_REQUIRE_AUTH=true
python3 -m ipfix_agent --config config/ipfix-agent.json
```

## Security notes

- No remote shell or arbitrary command API
- Strict JSON schema; unknown fields rejected
- Bind the agent port to the management network / firewall to the controller only
- Keep `config.json` mode `0640` and rotate `auth_token` as needed
