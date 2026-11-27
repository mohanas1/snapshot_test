# Kubeconfig Fetch Timeout Fix

## Issue

**Error:** `subprocess.TimeoutExpired: Command '['sshpass', ... 'mspctl', 'cls', 'kubeconfig', 'nc']' timed out after 30 seconds`

**Impact:** Analyzer couldn't fetch logs from Prism Central when PC was slow/overloaded

---

## Root Cause

The `fetch_kubeconfig()` function had a **hard-coded 30-second timeout** with:
- ❌ No retry logic
- ❌ No progressive timeout increase
- ❌ No fast-fail for unreachable PC

When Prism Central is slow or overloaded, the `mspctl cls kubeconfig` command can take longer than 30 seconds to respond, causing the entire analysis to fail.

---

## Solution Implemented

### 1. **Added Retry Logic** 🔄
- **2 retry attempts** with progressive timeout
- **Attempt 1:** 30-second timeout
- **Attempt 2:** 60-second timeout
- Total potential wait: up to 90 seconds across 2 attempts

### 2. **Added Fast-Fail for Unreachable PC** ⚡
- Added `ConnectTimeout=10` SSH option
- Fails within 10 seconds if PC is unreachable
- Prevents long waits when PC is down/unreachable

### 3. **Better Error Messages** 💬
```
✅ Success:
   "Kubeconfig saved → /path/to/kubeconfig (1234 bytes)"

⚠️ Retry:
   "Timeout after 30s, retrying with longer timeout..."

❌ Final failure:
   "Failed to fetch kubeconfig from PC 10.122.27.208 after 2 attempts.
    The mspctl command timed out - PC may be slow or overloaded.
    Try again later or manually copy the kubeconfig."
```

### 4. **Progress Visibility** 👁️
```log
13:46:14 INFO Fetching kubeconfig (attempt 1/2, timeout=30s)...
13:46:44 WARN Timeout after 30s, retrying with longer timeout...
13:46:44 INFO Fetching kubeconfig (attempt 2/2, timeout=60s)...
13:47:44 ERROR Kubeconfig fetch timed out after 60s (2 attempts). PC may be slow/overloaded.
```

---

## Code Changes

**Before:**
```python
result = _run(cmd, capture=True, timeout=30)
```

**After:**
```python
# Retry up to 2 times with increasing timeout
for attempt in range(1, 3):
    timeout = 30 * attempt  # 30s, 60s
    try:
        log.info("Fetching kubeconfig (attempt %d/%d, timeout=%ds)...", 
                 attempt, 2, timeout)
        result = _run(cmd, capture=True, timeout=timeout)
        # ... success handling ...
        return
    except subprocess.TimeoutExpired:
        if attempt == 2:
            # Final failure
            raise RuntimeError(...)
        log.warning("Timeout after %ds, retrying...", timeout)
```

---

## Testing

### Test Case 1: Normal PC (Fast Response)
```bash
cd /home/mohan.as1/projects/snapshot_test
python3 analyze_network_log_receiver.py --pc-ip 10.122.27.208 --fetch-live
```
**Expected:** Succeeds on first attempt in <30s

### Test Case 2: Slow PC (30s < response < 60s)
```bash
# PC under load
python3 analyze_network_log_receiver.py --pc-ip 10.122.27.208 --fetch-live
```
**Expected:** 
- First attempt times out after 30s
- Retries with 60s timeout
- Succeeds on second attempt

### Test Case 3: Unreachable PC
```bash
# PC is down or network issue
python3 analyze_network_log_receiver.py --pc-ip 10.122.27.999 --fetch-live
```
**Expected:** Fails within 10s with "Connection timeout"

---

## Workaround (If Still Timing Out)

If PC is extremely slow and even 60s isn't enough:

### Option 1: Manually Fetch Kubeconfig
```bash
# On your workstation
sshpass -p 'nutanix/4u' ssh nutanix@10.122.27.208 \
  /usr/local/nutanix/cluster/bin/mspctl cls kubeconfig nc \
  > /home/mohan.as1/projects/snapshot_test/logs/runs/pc_kube.txt

# Then run without fetch
cd /home/mohan.as1/projects/snapshot_test
python3 analyze_network_log_receiver.py \
  --no-fetch-fresh \
  --kubeconfig logs/runs/pc_kube.txt
```

### Option 2: Increase Timeout in Code (Temporary)
```python
# In analyze_network_log_receiver.py, line ~124:
for attempt in range(1, 3):
    timeout = 60 * attempt  # Change to 60s, 120s
```

---

## Related Improvements

### Future Enhancements (Not Implemented Yet)

1. **Configurable Timeout**
   ```bash
   --kubeconfig-timeout 90  # Custom timeout in seconds
   ```

2. **Background Fetch**
   - Start kubeconfig fetch in background
   - Proceed with local analysis
   - Wait for fetch only when needed

3. **Cached Kubeconfig**
   - Save last successful kubeconfig
   - Use cached version if fresh fetch fails
   - Add `--use-cached-kubeconfig` flag

4. **Health Check First**
   ```bash
   # Quick ping before expensive operation
   ssh nutanix@10.122.27.208 'echo OK'
   ```

---

## Summary

| Aspect | Before | After |
|--------|--------|-------|
| **Max Timeout** | 30s (fixed) | 60s (progressive) |
| **Retries** | 0 | 2 attempts |
| **Fast-fail** | No | Yes (10s) |
| **Error Messages** | Generic | Detailed with hints |
| **Progress Logging** | None | Per-attempt progress |

**Result:** More resilient to PC slowness while still failing fast when PC is unreachable.

---

## When to Use This Fix

✅ **Use when:**
- PC is responding but slow (under load)
- Network has slight latency
- `mspctl` command is slow but eventually succeeds

❌ **Won't help if:**
- PC is completely down (will fail fast in 10s)
- Authentication issues (will fail immediately)
- `mspctl` command is broken (will timeout after both retries)

---

## Monitoring

Look for these log patterns:

### Success Pattern
```
INFO Fetching kubeconfig (attempt 1/2, timeout=30s)...
INFO Kubeconfig saved → .../pc_kube.txt (2847 bytes)
```

### Retry Pattern (PC Slow)
```
INFO Fetching kubeconfig (attempt 1/2, timeout=30s)...
WARN Timeout after 30s, retrying with longer timeout...
INFO Fetching kubeconfig (attempt 2/2, timeout=60s)...
INFO Kubeconfig saved → .../pc_kube.txt (2847 bytes)
```

### Failure Pattern (PC Too Slow)
```
INFO Fetching kubeconfig (attempt 1/2, timeout=30s)...
WARN Timeout after 30s, retrying with longer timeout...
INFO Fetching kubeconfig (attempt 2/2, timeout=60s)...
ERROR Kubeconfig fetch timed out after 60s (2 attempts). PC may be slow/overloaded.
RuntimeError: Failed to fetch kubeconfig from PC 10.122.27.208 after 2 attempts.
```

Track success vs retry rate to identify PC performance issues!
