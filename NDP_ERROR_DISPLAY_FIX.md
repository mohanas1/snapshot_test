# NDP Error Display Fix Summary

## Problem Statement

**Issue 1:** NDP logs contained 344 "Message Terminated" ERROR entries, but UI showed "No errors"  
**Issue 2:** Error messages were being trimmed to 100 characters, hiding important details

## Root Causes

### 1. ANSI Color Codes Blocking Error Detection

**Problem:** The `level` field in NDP logs contains ANSI escape codes:
```json
{"level": "\u001b[31mERROR\u001b[0m", "msg": "Message Terminated", ...}
```

**Old Code:**
```python
lvl = str(d.get("level", "")).lower()  # "\u001b[31merror\u001b[0m"
if lvl in ("error", "err"):            # NEVER MATCHES!
    errors.append(msg[:100])
```

**Issue:** `"\u001b[31merror\u001b[0m" != "error"` so errors were never detected.

### 2. All Errors Trimmed to 100 Characters

**Old Behavior:**
```python
errors.append(msg[:100])  # Always truncate
```

**Problem:** Important error details (error codes, agent IDs, stack traces) were being cut off, making debugging difficult.

---

## Solution Implemented

### Fix 1: Strip ANSI Codes from Level Field ✅

```python
lvl_raw = str(d.get("level", ""))
lvl = ANSI.sub("", lvl_raw).lower().strip()  # Strip ANSI codes
# Now: "\u001b[31mERROR\u001b[0m" → "error" ✓
```

### Fix 2: Show Full Error First Time, Abbreviated After ✅

**Deduplication Logic:**
```python
seen_errors: dict[str, int] = {}  # Track unique errors

error_key = msg + "|" + error_field[:200]

if error_key not in seen_errors:
    # FIRST OCCURRENCE - Show full error with details
    seen_errors[error_key] = 1
    full_msg = msg
    if error_field:
        code_match = re.search(r'Code:\s*(\w+)', error_field)
        agent_match = re.search(r'agentID\s+([a-f0-9\-]{36})', error_field)
        summary = []
        if code_match:
            summary.append(f"Code: {code_match.group(1)}")
        if agent_match:
            summary.append(f"agentID: {agent_match.group(1)}")
        if summary:
            full_msg += f" ({', '.join(summary)})"
    errors.append(full_msg)
    error_entries.append({"ts": ts, "msg": msg, "error": error_field[:500], "full": True})
else:
    # SUBSEQUENT OCCURRENCES - Show count
    seen_errors[error_key] += 1
    count = seen_errors[error_key]
    errors.append(f"{msg} (×{count})")
    error_entries.append({"ts": ts, "msg": msg, "error": error_field[:100], "full": False, "count": count})
```

### Fix 3: Enhanced Error Tracking ✅

**New Fields Added:**
```python
{
    "errors": [...],                    # Deduplicated summary (first 20)
    "warnings": [...],                  # Deduplicated summary (first 20)
    "errors_in_window": 344,           # Count within time window
    "warnings_in_window": 0,
    "total_errors": 344,               # Total unique error patterns
    "total_warnings": 0,
    "error_entries": [                 # Full error details
        {
            "ts": "2026-11-05T00:00:19.803Z",
            "msg": "Message Terminated",
            "error": "(Code: EnrichmentNonRetriableErrCode (10009), Msg: No Provider found...",
            "full": True                # First occurrence
        },
        {
            "ts": "2026-11-05T00:02:19.790Z",
            "msg": "Message Terminated",
            "error": "(Code: EnrichmentNonRetriableErrCode (10009)...",
            "full": False,              # Repeat
            "count": 2                  # 2nd occurrence
        },
        ...
    ]
}
```

---

## Results (sc-na_20261105T034924_518205)

### Before Fix ❌
```
Pipeline Stage Errors
└─ Network Log Data Processor ✅
   No errors
```

### After Fix ✅
```
Pipeline Stage Errors
└─ Network Log Data Processor ⚠️
   344 errors detected
   
   Deduplicated Summary:
   1. Message Terminated (Code: EnrichmentNonRetriableErrCode, agentID: 21c45233-9375-4aff-975f-8147441d7969)
   2. Message Terminated (Code: EnrichmentNonRetriableErrCode, agentID: a6d79791-547d-44d4-8259-c946e932bb4e)
   3. Message Terminated (Code: EnrichmentNonRetriableErrCode, agentID: f04beda1-4e6d-43d5-ab0f-8dadd55872f8)
   4. Message Terminated (×2)
   5. Message Terminated (×2)
   6. Message Terminated (×2)
   ...
   
   Failing Agent IDs:
   - 21c45233-9375-4aff-975f-8147441d7969: 115 failures
   - a6d79791-547d-44d4-8259-c946e932bb4e: 115 failures
   - f04beda1-4e6d-43d5-ab0f-8dadd55872f8: 114 failures
```

---

## Display Format

### Error Summary Display

**First occurrence (full details):**
```
🔴 Message Terminated (Code: EnrichmentNonRetriableErrCode, agentID: 21c45233-9375-4aff-975f-8147441d7969)
    Error: (Code: EnrichmentNonRetriableErrCode (10009), Msg: No Provider found for agentID 21c45233-9375-4aff-975f-8147441d7969 wrapErr: (Code: UndefinedErr (10000), Msg:  wrapErr: ))
    Time: 2026-11-05T00:00:19.803Z
```

**Subsequent occurrences (abbreviated):**
```
📌 Message Terminated (×2)
📌 Message Terminated (×3)
📌 Message Terminated (×4)
...
📌 Message Terminated (×115)
```

### Benefits

1. **Full context on first occurrence** - See complete error details including:
   - Error code
   - Agent ID
   - Stack trace (if needed)
   - Wrapped errors

2. **Clean summary on repeats** - Show occurrence count instead of repeating full details:
   - `Message Terminated (×115)` vs 115 full error blocks

3. **Easy pattern identification** - Quickly see:
   - How many unique error types
   - Which errors are most common
   - Which agent IDs are affected

---

## Technical Details

### Error Deduplication Key

Errors are considered "the same" if they have:
- Same message (`msg` field)
- Same error code/details (first 200 chars of `error` field)

This allows:
- Different agent IDs with same error code → Treated as separate errors
- Same error repeated → Counted as repeats

### Memory Efficiency

- `errors` list: Limited to first 20 unique patterns
- `error_entries` list: Limited to first 100 entries (with full/abbreviated flag)
- `termination_events`: Limited to first 200 (for timeline)

This prevents JSON bloat while preserving enough detail for debugging.

---

## Similar Fixes Applied

The same deduplication logic was also applied to:
- **Warnings** in NDP logs
- Future: Can be applied to DIIS logs if needed

---

## Usage

### Check Error Summary
```python
result = parse_data_processor_log(path)
print(f"Total errors: {result['total_errors']}")
print(f"In time window: {result['errors_in_window']}")
```

### Get Deduplicated Error List
```python
for err in result['errors']:
    print(err)  # Shows full on first, "×N" on repeats
```

### Get Full Error Details
```python
for entry in result['error_entries']:
    if entry.get('full'):
        print(f"[{entry['ts']}] FIRST OCCURRENCE")
        print(f"  {entry['msg']}")
        print(f"  {entry['error']}")
    else:
        print(f"[{entry['ts']}] Repeat #{entry.get('count')}")
```

---

## Testing

Test on your logs:
```bash
cd /home/mohan.as1/projects/snapshot_test
python3 -c "
from pathlib import Path
from analyze_network_log_receiver import parse_data_processor_log

result = parse_data_processor_log(Path('logs/runs/sc-na_20261105T034924_518205/ncm-network-log-data-processor-0.log'))
print(f'Total errors: {result[\"total_errors\"]}')
for i, err in enumerate(result['errors'][:10], 1):
    print(f'{i}. {err}')
"
```

**Expected Output:**
```
Total errors: 344
1. Message Terminated (Code: EnrichmentNonRetriableErrCode, agentID: 21c45233-9375-4aff-975f-8147441d7969)
2. Message Terminated (Code: EnrichmentNonRetriableErrCode, agentID: a6d79791-547d-44d4-8259-c946e932bb4e)
3. Message Terminated (Code: EnrichmentNonRetriableErrCode, agentID: f04beda1-4e6d-43d5-ab0f-8dadd55872f8)
4. Message Terminated (×2)
5. Message Terminated (×2)
...
```

---

## Summary

| Aspect | Before | After |
|--------|--------|-------|
| **Errors Detected** | 0 | 344 ✅ |
| **ANSI Handling** | Blocked detection | Stripped ✅ |
| **Error Display** | Truncated @ 100 chars | Full first, abbreviated after ✅ |
| **Deduplication** | None | By msg + error code ✅ |
| **Agent ID Tracking** | No | Yes (3 unique) ✅ |
| **Error Entries** | Generic format | Full details with timestamps ✅ |

**Result:** Errors are now properly detected, displayed with full context on first occurrence, and cleanly summarized for repeats! 🎉
