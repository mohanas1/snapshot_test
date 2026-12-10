# IPFIX performance benchmarking framework

Identifies the **maximum sustainable real guest-to-guest flow-start rate**.

## Rules

- Job submissions / accepts are **not** successful network flows.
- Metrics are **measured** (`/proc`, agent job results, rate controller). Missing sources are `null`, never fabricated.
- Sustainability: measured `actual_starts_per_sec` ≥ 90% of requested **and** failure fraction ≤ 5%.

## Profiles

| Profile | What it measures |
|---------|------------------|
| **A** (`A_tcp`, `A_udp`, `A_mixed`) | Duration-0 flow starts (TCP / UDP / mixed) |
| **B** (`B_concurrent`) | Configurable duration + concurrency → active-flow capacity |
| **C** (`C_volume`) | Configurable payload → packet/byte rates from real traffic |

Default target rates: **5, 10, 20, 50, 100** flows/sec  
Default walls: **10, 30, 60** minutes (`600,1800,3600` seconds)

## Collected metrics

Requested starts/sec, actual starts/sec, successful TCP connections/writes, UDP sends, destination-observed UDP packets, completed/failed flows, CPU, memory, network packets/bytes per sec (`/proc/net/dev`), conntrack occupancy (`nf_conntrack_*` when present).

## Usage

```bash
# Full matrix against guest agents
python3 ipfix_bench.py \
  --vm-ips 10.1.1.1,10.1.1.2,10.1.1.3 \
  --agent-token "$IPFIX_AGENT_TOKEN" \
  --profiles ALL \
  --rates 5,10,20,50,100 \
  --walls 600,1800,3600 \
  --out-dir logs/bench

# Profile A only, shorter walls
python3 ipfix_bench.py --profiles A --rates 5,10,20 --walls 60,300 \
  --vm-ips ... --agent-token ...

# Lab / CI smoke (in-process agents, ~3s wall, real loopback traffic)
python3 ipfix_bench.py --smoke --local-agents
```

Outputs (under `--out-dir`):

- `ipfix_bench_<timestamp>.json` — full measured runs + summary
- `ipfix_bench_<timestamp>.csv` — flat comparison table
- `ipfix_bench_<timestamp>_summary.md` — human summary
- `ipfix_bench_latest.*` — stable copies of the last run

## Architecture

- `ipfix_bench/profiles.py` — Profile A/B/C + run matrix
- `ipfix_bench/executor.py` — real agent listen/send (same lifecycle as `ipfix_live`)
- `ipfix_bench/runner.py` — sustained rate pacing via `FlowStartRateController`
- `ipfix_bench/host_metrics.py` — `/proc` CPU, RSS, net, conntrack
- `ipfix_bench/flow_metrics.py` — start≠submit accounting
- `ipfix_bench/report.py` — CSV/JSON/markdown
