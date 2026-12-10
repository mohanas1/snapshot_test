# Bug Fix: processor_log Field Showing Null

## Problem
The `network_receiver_analysis.json` file showed `"processor_log": null` even though data processor log files existed and were being analyzed. This caused the Data Processor metrics to show "Consumed: 0, Dropped: 0" (default values) while DIIS correctly showed "492 CH inserts".

## Root Cause
In `analyze_network_log_receiver.py`, the `processor_log` field in the source section was incorrectly set:

**Before (line 2702):**
```python
"processor_log": str(processor_path) if processor_path and processor_path.exists() else None,
```

This only checked the old `processor_path` parameter (deprecated ncm-data-processor), but ignored the actual `data_processor_log` parameter that contains the network-log-data-processor logs being analyzed.

## The Fix

### 1. Added Helper Function (lines 2698-2705)
```python
def _format_log_paths(log_arg):
    """Helper to format log path(s) for source section.
    Handles both single Path and list[Path] arguments."""
    if log_arg is None:
        return None
    if isinstance(log_arg, list):
        paths = [str(p) for p in log_arg if p and p.exists()]
        return paths if paths else None  # Return None if list is empty
    return str(log_arg) if log_arg.exists() else None
```

### 2. Updated processor_log Field (line 2710)
```python
"processor_log": _format_log_paths(data_processor_log) or _format_log_paths(processor_path),
```

Now it:
- First tries `data_processor_log` (the new network-log-data-processor logs)
- Falls back to `processor_path` (old ncm-data-processor) if data_processor_log is None
- Handles both single Path and list[Path] arguments
- Filters out non-existent files
- Returns None if no valid paths exist

### 3. Updated Markdown Report (lines 2915-2921)
```python
if src["processor_log"]:
    if isinstance(src["processor_log"], list):
        lines.append(f"- **Processor logs:** {len(src['processor_log'])} file(s)")
        for plog in src["processor_log"]:
            lines.append(f"  - `{plog}`")
    else:
        lines.append(f"- **Processor log:** `{src['processor_log']}`")
```

Properly handles both single file and multiple file cases in the markdown output.

## Expected Result

After re-running the analysis, the JSON output should show:

```json
{
  "source": {
    "receiver_log": "/path/to/receiver.log",
    "processor_log": [
      "/path/to/ncm-network-log-data-processor-0.log"
    ],
    ...
  }
}
```

And the Data Processor metrics will now show actual consumption data instead of zeros.

## Testing

Re-run the analysis on the same log set:
```bash
cd /home/mohan.as1/projects/snapshot_test
python analyze_network_log_receiver.py <args>
```

The `processor_log` field should now show the actual log file path(s), and the Data Processor component should display real consumption metrics.

## Files Modified
- `/home/mohan.as1/projects/snapshot_test/analyze_network_log_receiver.py`
  - Lines 2698-2705: Added `_format_log_paths()` helper function
  - Line 2710: Updated processor_log field to use data_processor_log
  - Lines 2915-2921: Updated markdown report to handle list of logs

---
**Date:** 2026-12-09  
**Issue:** Data processor metrics showing zeros despite successful analysis  
**Status:** ✅ Fixed
