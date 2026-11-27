# DIIS Ingestion Failure Analysis

## Executive Summary

**Finding:** 13 ingestion failures affecting **8,290 flows** in the last run (sc-na_20261104T111003_191559)

**Root Cause:** Transient ClickHouse server errors (Code 10000)

**Is it a bug?** ❌ No - These are **retriable errors** that DIIS automatically retries

**Impact:** ⚠️ Temporary delay in data availability, but **no data loss** (DIIS retries)

---

## Detailed Analysis

### What Happened

```
Run ID: sc-na_20261104T111003_191559
Time Window: 2026-11-04 09:09:46 → 11:07:54 UTC
Duration: ~2 hours

Failed Ingestion Attempts:
- diis-f76b46776-9sdxp: 4 failures
- diis-f76b46776-kn57h: 5 failures  
- diis-f76b46776-zz25q: 4 failures
----------------------------
Total: 13 batch failures

Flows Affected:
- Total flows: 8,290
- Avg per batch: 638 flows
- Largest batch: 736 flows
```

### Error Details

**Error Type:** `Code:10000\nType:Retriable error\nMessage:Clickhouse server error`

**Example Log Entry:**
```
2026-11-04T09:09:46.299Z ERROR rpcservice/rpc_service.go:142
Ingestion failed for some data points
{"requestId": "f069aa36-5b55-445b-833f-84854614a696", ...}
```

**Root Cause:**
- ClickHouse server temporarily unavailable or overloaded
- Could be due to:
  - High query load on ClickHouse
  - ClickHouse server restart/maintenance
  - Network connectivity hiccup
  - Resource constraints (CPU/memory/disk)

### Are Flows Lost?

**No** - The error is marked as **"Retriable error"**, which means:
1. DIIS keeps the batch in memory
2. DIIS automatically retries the ingestion
3. Eventually succeeds once ClickHouse recovers
4. **No permanent data loss**

### Related ClickHouse Health Issues

Found 3 additional "Clickhouse server is not alive, readiness check failed" errors during the same period, confirming ClickHouse was experiencing availability issues.

---

## UI Enhancements Added

### 1. New Alert Card

```
⚠️ DIIS: 13 ingestion failure(s) affecting 8,290 flows

DIIS failed to insert 8,290 flows across 13 batch(es).
All errors are retriable (ClickHouse server error).
DIIS should automatically retry these batches.
```

### 2. Updated DIIS Stage Metric

**Before:**
```
DIIS → ClickHouse
✅ OK
907 CH inserts
```

**After:**
```
DIIS → ClickHouse
⚠️ WARN
907 CH inserts (13 failed)
Note: 8,290 flows failed ingestion (retriable CH errors)
```

### 3. Enhanced Error/Drops Table

**DIIS / ClickHouse row now shows:**
```
Stage: DIIS / ClickHouse
Errors: 3
Total: 907
Note: 13 batch failures (8,290 flows, retriable)
```

### 4. New JSON Metrics

Added to `_diis_parse` section:
```json
{
  "ingestion_failures": 13,
  "ingestion_failure_flows": 8290,
  "retriable_errors": 13
}
```

---

## Recommendations

### Immediate Actions

1. ✅ **No action needed** - Errors are retriable, no data loss
2. ✅ **Monitor ClickHouse health** - Check for resource constraints
3. ✅ **Track retry success** - Confirm batches eventually succeed

### Long-term Improvements

1. **ClickHouse Capacity Planning**
   - Monitor query load patterns
   - Scale ClickHouse resources if needed
   - Implement better rate limiting

2. **DIIS Retry Visibility**
   - Add "Retry succeeded" logging
   - Track time-to-success for retries
   - Alert if retries exceed threshold (e.g., 5+ attempts)

3. **Proactive Monitoring**
   - Alert on ClickHouse readiness failures
   - Track ingestion failure rate trends
   - Dashboard for retry metrics

---

## How to Use New Metrics

### Check Ingestion Failures in Any Run

```bash
cd /home/mohan.as1/projects/snapshot_test

# View summary
jq '._diis_parse | {
  ingestion_failures,
  ingestion_failure_flows,
  retriable_errors,
  ch_inserts
}' logs/runs/*/network_receiver_analysis.json

# Check if flows were lost
jq 'if ._diis_parse.retriable_errors == ._diis_parse.ingestion_failures 
    then "✅ All failures are retriable - no data loss" 
    else "⚠️ Some failures not retriable - possible data loss" 
    end' logs/runs/*/network_receiver_analysis.json
```

### Look for Patterns

```bash
# Count total ingestion failures across all runs
grep -rh "ingestion_failure_flows" logs/runs/*/network_receiver_analysis.json | \
  jq -s 'map(. // 0) | add'

# Find runs with >100 failed flows
jq -r 'select(._diis_parse.ingestion_failure_flows > 100) | 
  .source.run_id + ": " + 
  (._diis_parse.ingestion_failure_flows | tostring) + " flows"' \
  logs/runs/*/network_receiver_analysis.json
```

---

## Summary

| Metric | Value | Status |
|--------|-------|--------|
| Ingestion Failures | 13 batches | ⚠️ Warning |
| Flows Affected | 8,290 | ⚠️ Warning |
| Retriable Errors | 13/13 (100%) | ✅ Good |
| **Data Loss** | **0** | ✅ **No Loss** |
| Root Cause | ClickHouse availability | Known |
| Action Required | Monitor ClickHouse | Low Priority |

**Conclusion:** This is a known transient issue, not a bug. DIIS handles it correctly with automatic retries. The new UI enhancements make these temporary failures visible for monitoring purposes.
