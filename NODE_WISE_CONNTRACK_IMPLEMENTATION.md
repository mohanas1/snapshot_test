# Node-Wise VM Mapping and Conntrack Execution Implementation

## Summary

Implemented node-aware conntrack processing so that each PE (Provider Edge) node only receives conntrack operations for VMs hosted on that specific node.

## Problem Statement

**Before:** The script would process all flows across all hosts without proper grouping, leading to:
- Inefficient SSH connections
- Potential errors when trying to inject/inspect flows on wrong hosts
- Poor logging visibility of which node was processing which VMs

**After:** Flows are grouped by host, and each node is processed independently with its own SSH session and operations.

---

## Implementation Changes

### File Modified: `ipfix_test.py`

### 1. Injection Phase - Node-Wise Flow Grouping (Lines ~1419-1498)

**What Changed:**
- Added flow grouping by host before injection
- Process each host sequentially
- Each host gets only its VMs' flows

**Key Logic:**
```python
# Group flows by host node
flows_by_host = {}
for wave in waves:
    for flow in wave:
        flow_host = host_for(flow["orig_src"])  # Determine host from source VM
        if flow_host not in flows_by_host:
            flows_by_host[flow_host] = []
        flows_by_host[flow_host].append(flow)

# Process each host separately
for host_index, (host, host_flows) in enumerate(flows_by_host.items(), 1):
    log_and_print("[NODE {}/{}] Processing {} flow(s) on host {}".format(...))
    
    # Rebuild waves for this host's flows only
    host_waves = build_waves(mode, host_flows, thread_count)
    
    # Inject flows for this host
    for batch_index, wave in enumerate(host_waves, 1):
        # ... injection logic (same as before, but scoped to host)
```

**Benefits:**
- Each node processes only its VMs
- Clear logging shows which node is being processed
- Failures on one node don't affect others

### 2. Inspection Phase - Node-Wise Flow Filtering (Lines ~1499-1526)

**What Changed:**
- Group target flows by host before inspection
- SSH to each host separately
- Inspect only flows belonging to that host's VMs

**Key Logic:**
```python
# Group target flows by host for inspection
flows_by_host_inspect = {}
for flow in target_flows:
    host = host_for(flow["orig_src"])
    if host not in flows_by_host_inspect:
        flows_by_host_inspect[host] = []
    flows_by_host_inspect[host].append(flow)

# Inspect each host separately
for inspect_index, (host, host_target_flows) in enumerate(flows_by_host_inspect.items(), 1):
    log_and_print("[NODE {}/{}] ssh root@{} conntrack -L (checking {} flows)".format(...))
    inspect_target_flows(host_target_flows, host, log)
```

**Benefits:**
- Each SSH session only queries relevant flows
- Cleaner output per node
- Proper flow count per node in logs

---

## Execution Flow

### Before (All Nodes Mixed)
```
API Response (100 VMs across 3 nodes)
         |
         v
   Build all waves
         |
         v
   Process all flows
   (SSH to random hosts)
         |
         v
   Inspect all flows
   (SSH to all hosts, check all flows)
```

### After (Node-Wise Processing)
```
API Response (100 VMs)
         |
         v
   VM-to-Node Mapping
   (using existing ip_to_host)
         |
         +------------------+------------------+
         |                  |                  |
         v                  v                  v
      Node 1             Node 2             Node 3
      28 VMs             32 VMs             40 VMs
         |                  |                  |
         v                  v                  v
   SSH to 10.122.45.23  SSH to 10.122.45.24  SSH to 10.122.45.6
         |                  |                  |
         v                  v                  v
   Inject 28 flows      Inject 32 flows    Inject 40 flows
   (conntrack -I)       (conntrack -I)     (conntrack -I)
         |                  |                  |
         v                  v                  v
   Inspect 28 flows     Inspect 32 flows   Inspect 40 flows
   (conntrack -L)       (conntrack -L)     (conntrack -L)
         |                  |                  |
         v                  v                  v
      Complete             Complete           Complete
```

---

## Example Output

### Injection Phase
```
[1/2] Injecting mock flows into conntrack...
Grouped 100 total flows across 3 node(s)

[NODE 1/3] Processing 28 flow(s) for 14 VM(s) on host 10.122.45.23
  Batch 1/3  starting 10 flows  root_shells=1
   -> [SUCCESS] ssh root@10.122.45.23 conntrack TCP 10.10.10.5:443 -> 10.10.10.8:443
   -> [SUCCESS] ssh root@10.122.45.23 conntrack TCP 10.10.10.5:443 -> 10.10.10.9:443
   ...
  Batch 1/3 done
  Batch 2/3  starting 10 flows  root_shells=1
   ...
[NODE 1/3] Completed 28 flows on host 10.122.45.23

[NODE 2/3] Processing 32 flow(s) for 16 VM(s) on host 10.122.45.24
  Batch 1/4  starting 10 flows  root_shells=1
   -> [SUCCESS] ssh root@10.122.45.24 conntrack TCP 10.10.10.15:443 -> 10.10.10.18:443
   ...
[NODE 2/3] Completed 32 flows on host 10.122.45.24

[NODE 3/3] Processing 40 flow(s) for 20 VM(s) on host 10.122.45.6
  Batch 1/4  starting 10 flows  root_shells=1
   -> [SUCCESS] ssh root@10.122.45.6 conntrack TCP 10.10.10.25:443 -> 10.10.10.28:443
   ...
[NODE 3/3] Completed 40 flows on host 10.122.45.6
```

### Inspection Phase
```
[2/2] Inspecting injected flows from active conntrack table...
Inspecting 100 flow(s) across 3 node(s)

[NODE 1/3] ssh root@10.122.45.23 conntrack -L (checking 28 flows)
Proto      Source IP                 Dest IP                   Packets    Bytes      Type
TCP        10.10.10.5:443           10.10.10.8:443            12         1024       injected
TCP        10.10.10.5:443           10.10.10.9:443            8          768        injected
...
Matched 28 conntrack entries.

[NODE 2/3] ssh root@10.122.45.24 conntrack -L (checking 32 flows)
Proto      Source IP                 Dest IP                   Packets    Bytes      Type
TCP        10.10.10.15:443          10.10.10.18:443           15         1280       injected
...
Matched 32 conntrack entries.

[NODE 3/3] ssh root@10.122.45.6 conntrack -L (checking 40 flows)
Proto      Source IP                 Dest IP                   Packets    Bytes      Type
TCP        10.10.10.25:443          10.10.10.28:443           20         1536       injected
...
Matched 40 conntrack entries.
```

---

## Technical Details

### VM-to-Host Mapping Source

The `ip_to_host` dictionary is populated from multiple sources (priority order):

1. **Command-line provided map file** (`--ip_host_map`):
   ```bash
   --ip_host_map /path/to/selected_xxx_hostmap.json
   ```
   Format: `{"10.10.10.5": "10.122.45.23", ...}`

2. **Prism API** (when fetching VM list):
   ```python
   vm_ips, ip_to_host = fetch_all_vm_ips(pc_ip, username, password)
   ```
   Automatically maps each VM IP to its `hypervisorAddress`

3. **Fallback to single host** (`--host_ip`):
   ```bash
   --host_ip 10.122.45.23
   ```

### Host Determination Function

The existing `host_for(ip)` function (line ~1334) determines the host for each VM:

```python
def host_for(ip):
    if args.host_ip:
        return args.host_ip
    if ip in ip_to_host:
        return ip_to_host[ip]
    if len(default_hosts) == 1:
        return default_hosts[0]
    raise RuntimeError("no hypervisor for VM {}".format(ip))
```

### Error Handling

**VM without host mapping:**
```python
try:
    flow_host = host_for(flow["orig_src"])
except Exception as exc:
    log_and_print("ERROR determining host for flow {}->{}: {}".format(
        flow["orig_src"], flow["orig_dst"], exc), log)
    # Flow is skipped, processing continues
```

**SSH connection failure on one node:**
- Error is logged
- Other nodes continue processing normally
- Failures are isolated per-node

---

## Validation and Logging

### Pre-Injection Summary
```
Loaded 100 IPs from /path/to/selected_xxx.txt
Loaded VM→host map for 100 IPs from /path/to/selected_xxx_hostmap.json
conntrack via ssh root@10.122.45.23,10.122.45.24,10.122.45.6
CVM SSH sessions=1; each keeps one root@hypervisor shell
Grouped 100 total flows across 3 node(s)
```

### Per-Node Processing
```
[NODE 1/3] Processing 28 flow(s) for 14 VM(s) on host 10.122.45.23
  Batch 1/3  starting 10 flows  root_shells=1
  Batch 1/3 done
[NODE 1/3] Completed 28 flows on host 10.122.45.23
```

### Per-Node Inspection
```
[NODE 2/3] ssh root@10.122.45.24 conntrack -L (checking 32 flows)
Matched 32 conntrack entries.
```

---

## Compatibility

### Existing Features Preserved

✅ **All parallel modes** (`same_vm`, `fan_out`, `fan_in`, etc.)
- Waves are rebuilt per-host using the same `build_waves()` function

✅ **Rate limiting**
- Applied per-host, so each node respects the `--rate` limit

✅ **Thread count control**
- Each host uses `--thread-count` for its batches

✅ **Recurring mode** (`--loop-count`)
- Loops still work, now with node-wise processing each iteration

✅ **Keep-alive mode** (`--keep-alive`)
- Works with node-aware grouping

✅ **Inspect-only mode** (`--inspect_only`)
- Skips injection but inspects flows node-by-node

### Command-Line Arguments Unchanged

All existing arguments work as before:
- `--pc_ip`, `--username`, `--password`
- `--pattern`, `--proto`, `--dports`
- `--parallel-mode`, `--thread-count`, `--rate`
- `--host_ip`, `--ip_host_map`
- `--loop-count`, `--loop-interval`
- `--keep-alive`, `--inspect_only`

---

## Testing

### Test Case 1: 3-Node Environment
```bash
python3 ipfix_test.py \
  --pc_ip 10.122.45.28 \
  --username admin \
  --password Nutanix.123 \
  --proto tcp \
  --dports 443 \
  --pattern 1:1 \
  --thread-count 5 \
  --ips_file data/ipfix_vm_lists/selected_xxx.txt \
  --ip_host_map data/ipfix_vm_lists/selected_xxx_hostmap.json
```

**Expected:**
- Logs show "Grouped X flows across 3 node(s)"
- Each node processed separately with [NODE X/3] markers
- Flow counts match VM distribution

### Test Case 2: Single Host Override
```bash
python3 ipfix_test.py \
  --host_ip 10.122.45.23 \
  ...
```

**Expected:**
- All flows processed on single host (backward compatible)

### Test Case 3: Inspect Only
```bash
python3 ipfix_test.py \
  --inspect_only \
  --ip_host_map data/ipfix_vm_lists/selected_xxx_hostmap.json \
  ...
```

**Expected:**
- Skips injection
- Inspection groups flows by host
- Each node inspected separately

---

## Benefits

### Performance
- ✅ Reduced SSH overhead (fewer connections to wrong hosts)
- ✅ Parallel processing within each node
- ✅ Rate limiting applied per-node

### Reliability
- ✅ Failures isolated per-node
- ✅ Clearer error messages (shows which node failed)
- ✅ One node failure doesn't block others

### Visibility
- ✅ Clear logging: "Grouped X flows across N nodes"
- ✅ Per-node progress: "[NODE 2/3] Processing..."
- ✅ Per-node completion: "Completed X flows on host Y"
- ✅ Per-node inspection: "checking X flows"

### Correctness
- ✅ Conntrack operations only on correct hypervisor
- ✅ VM IP → Host IP mapping enforced
- ✅ No cross-node operation errors

---

## Summary

**Changes Made:**
1. Added flow grouping by host before injection
2. Process each host sequentially with only its VMs
3. Added per-node logging and progress tracking
4. Filter inspection flows by host before querying conntrack

**Lines Changed:** ~80 lines modified in `ipfix_test.py`

**Backward Compatibility:** ✅ All existing features and arguments work as before

**Impact:** Node-aware processing ensures correctness, improves visibility, and isolates failures per-node

The implementation leverages existing VM-to-host mapping (`ip_to_host`) and doesn't require API changes or new data fetching. It simply reorganizes execution flow to be node-aware. 🎯
