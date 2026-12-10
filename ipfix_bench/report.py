"""CSV / JSON output and comparative summary (measured data only)."""

from __future__ import annotations

import csv
import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence

from .runner import find_max_sustainable_rate


CSV_COLUMNS = [
    "run_id",
    "profile_id",
    "kind",
    "proto",
    "target_rate",
    "run_duration_sec",
    "flow_duration_sec",
    "concurrency",
    "payload_bytes",
    "requested_starts_per_sec",
    "actual_starts_per_sec",
    "jobs_submitted",
    "jobs_accepted",
    "actual_starts",
    "completed_flows",
    "failed_flows",
    "successful_tcp_connections",
    "successful_tcp_writes",
    "udp_sends_ok",
    "destination_observed_udp_packets",
    "flow_packet_rate_per_sec",
    "flow_byte_rate_per_sec",
    "peak_active_flows",
    "cpu_pct_avg",
    "cpu_pct_max",
    "mem_rss_bytes_max",
    "network_rx_packets_per_sec",
    "network_tx_packets_per_sec",
    "network_rx_bytes_per_sec",
    "network_tx_bytes_per_sec",
    "conntrack_count_max",
    "conntrack_count_avg",
    "sustainable",
    "sustainability_ratio",
    "failure_fraction",
]


def _row_from_report(report: dict) -> dict:
    cfg = report.get("config") or {}
    prof = cfg.get("profile") or {}
    fm = report.get("flow_metrics") or {}
    hm = report.get("host_metrics") or {}
    sust = report.get("sustainability") or {}
    return {
        "run_id": report.get("run_id"),
        "profile_id": prof.get("profile_id"),
        "kind": prof.get("kind"),
        "proto": prof.get("proto"),
        "target_rate": cfg.get("target_rate"),
        "run_duration_sec": cfg.get("run_duration_sec"),
        "flow_duration_sec": cfg.get("flow_duration_sec"),
        "concurrency": cfg.get("concurrency"),
        "payload_bytes": cfg.get("payload_bytes"),
        "requested_starts_per_sec": fm.get("requested_starts_per_sec"),
        "actual_starts_per_sec": fm.get("actual_starts_per_sec"),
        "jobs_submitted": fm.get("jobs_submitted"),
        "jobs_accepted": fm.get("jobs_accepted"),
        "actual_starts": fm.get("actual_starts"),
        "completed_flows": fm.get("completed_flows"),
        "failed_flows": fm.get("failed_flows"),
        "successful_tcp_connections": fm.get("successful_tcp_connections"),
        "successful_tcp_writes": fm.get("successful_tcp_writes"),
        "udp_sends_ok": fm.get("udp_sends_ok"),
        "destination_observed_udp_packets": fm.get("destination_observed_udp_packets"),
        "flow_packet_rate_per_sec": fm.get("flow_packet_rate_per_sec"),
        "flow_byte_rate_per_sec": fm.get("flow_byte_rate_per_sec"),
        "peak_active_flows": fm.get("peak_active_flows"),
        "cpu_pct_avg": hm.get("cpu_pct_avg"),
        "cpu_pct_max": hm.get("cpu_pct_max"),
        "mem_rss_bytes_max": hm.get("mem_rss_bytes_max"),
        "network_rx_packets_per_sec": hm.get("network_rx_packets_per_sec"),
        "network_tx_packets_per_sec": hm.get("network_tx_packets_per_sec"),
        "network_rx_bytes_per_sec": hm.get("network_rx_bytes_per_sec"),
        "network_tx_bytes_per_sec": hm.get("network_tx_bytes_per_sec"),
        "conntrack_count_max": hm.get("conntrack_count_max"),
        "conntrack_count_avg": hm.get("conntrack_count_avg"),
        "sustainable": report.get("sustainable"),
        "sustainability_ratio": sust.get("ratio_actual_over_requested"),
        "failure_fraction": sust.get("failure_fraction"),
    }


def write_json(reports: Sequence[dict], path: str, meta: Optional[dict] = None) -> str:
    payload: Dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "meta": meta or {},
        "runs": list(reports),
        "summary": build_summary(reports),
    }
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2)
        fh.write("\n")
    return path


def write_csv(reports: Sequence[dict], path: str) -> str:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    rows = [_row_from_report(r) for r in reports]
    with open(path, "w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
    return path


def build_summary(reports: Sequence[dict]) -> dict:
    """Compare all configurations using only measured fields."""
    by_profile: Dict[str, List[dict]] = {}
    for r in reports:
        pid = ((r.get("config") or {}).get("profile") or {}).get("profile_id") or "?"
        by_profile.setdefault(pid, []).append(r)

    profile_summaries = {}
    for pid, items in by_profile.items():
        walls = sorted({float((x.get("config") or {}).get("run_duration_sec") or 0) for x in items})
        per_wall = {}
        for wall in walls:
            max_info = find_max_sustainable_rate(items, profile_id=pid, wall_sec=wall)
            cells = []
            for x in items:
                cfg = x.get("config") or {}
                if abs(float(cfg.get("run_duration_sec") or 0) - wall) > 0.5:
                    continue
                fm = x.get("flow_metrics") or {}
                cells.append({
                    "target_rate": cfg.get("target_rate"),
                    "actual_starts_per_sec": fm.get("actual_starts_per_sec"),
                    "actual_starts": fm.get("actual_starts"),
                    "completed_flows": fm.get("completed_flows"),
                    "failed_flows": fm.get("failed_flows"),
                    "sustainable": x.get("sustainable"),
                    "peak_active_flows": fm.get("peak_active_flows"),
                    "flow_byte_rate_per_sec": fm.get("flow_byte_rate_per_sec"),
                    "flow_packet_rate_per_sec": fm.get("flow_packet_rate_per_sec"),
                })
            per_wall[str(int(wall)) if float(wall).is_integer() else str(wall)] = {
                "max_sustainable_rate": max_info.get("max_sustainable_rate"),
                "cells": sorted(cells, key=lambda c: float(c.get("target_rate") or 0)),
            }
        profile_summaries[pid] = {
            "runs": len(items),
            "by_wall_sec": per_wall,
            "overall_max_sustainable_rate": find_max_sustainable_rate(
                items, profile_id=pid).get("max_sustainable_rate"),
        }

    return {
        "run_count": len(reports),
        "profiles": profile_summaries,
        "note": (
            "max_sustainable_rate is null when no measured cell met criteria; "
            "values are never fabricated"
        ),
    }


def write_summary_markdown(reports: Sequence[dict], path: str) -> str:
    summary = build_summary(reports)
    lines = [
        "# IPFIX performance benchmark summary",
        "",
        "Generated from **measured** runs only. Job submissions are not successful flows.",
        "",
        "Runs: **%s**" % summary["run_count"],
        "",
    ]
    for pid, pdata in summary["profiles"].items():
        lines.append("## Profile `%s`" % pid)
        lines.append("")
        lines.append(
            "Overall max sustainable rate: **%s** flows/sec" % (
                pdata["overall_max_sustainable_rate"]
                if pdata["overall_max_sustainable_rate"] is not None else "n/a (none met criteria)"))
        lines.append("")
        for wall, wdata in pdata["by_wall_sec"].items():
            lines.append("### Wall duration %ss" % wall)
            lines.append("")
            lines.append(
                "Max sustainable: **%s**" % (
                    wdata["max_sustainable_rate"]
                    if wdata["max_sustainable_rate"] is not None else "n/a"))
            lines.append("")
            lines.append(
                "| target/s | actual start/s | starts | completed | failed | "
                "peak active | pkt/s | byte/s | sustainable |")
            lines.append(
                "|---------:|---------------:|-------:|----------:|-------:|"
                "-----------:|------:|-------:|:-----------:|")
            for c in wdata["cells"]:
                lines.append(
                    "| %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
                        c.get("target_rate"),
                        c.get("actual_starts_per_sec"),
                        c.get("actual_starts"),
                        c.get("completed_flows"),
                        c.get("failed_flows"),
                        c.get("peak_active_flows"),
                        c.get("flow_packet_rate_per_sec"),
                        c.get("flow_byte_rate_per_sec"),
                        "yes" if c.get("sustainable") else "no",
                    ))
            lines.append("")
    lines.append("## Criteria")
    lines.append("")
    lines.append(
        "- Sustainable when measured `actual_starts_per_sec` ≥ 90% of requested "
        "and failure fraction ≤ 5%.")
    lines.append(
        "- `jobs_submitted` / `jobs_accepted` are collected but excluded from "
        "success definitions.")
    lines.append("")

    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines))
    return path


def write_outputs(
    reports: Sequence[dict],
    out_dir: str,
    prefix: str = "ipfix_bench",
    meta: Optional[dict] = None,
) -> Dict[str, str]:
    os.makedirs(out_dir, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    base = os.path.join(out_dir, "%s_%s" % (prefix, stamp))
    paths = {
        "json": write_json(reports, base + ".json", meta=meta),
        "csv": write_csv(reports, base + ".csv"),
        "summary_md": write_summary_markdown(reports, base + "_summary.md"),
    }
    # Also write a stable "latest" copy for convenience
    latest_json = os.path.join(out_dir, "%s_latest.json" % prefix)
    latest_csv = os.path.join(out_dir, "%s_latest.csv" % prefix)
    latest_md = os.path.join(out_dir, "%s_latest_summary.md" % prefix)
    write_json(reports, latest_json, meta=meta)
    write_csv(reports, latest_csv)
    write_summary_markdown(reports, latest_md)
    paths["latest_json"] = latest_json
    paths["latest_csv"] = latest_csv
    paths["latest_summary_md"] = latest_md
    return paths
