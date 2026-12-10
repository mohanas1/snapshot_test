# Data Platform Log Analysis - Quick Start

## 📁 Files Created

### 1. **Main Documentation**
- `DATA_PLATFORM_LOG_ANALYSIS.md` - Comprehensive analysis framework guide

### 2. **Analysis Scripts**
All scripts are located in `/home/mohan.as1/projects/snapshot_test/`

#### `analyze_pipeline_flow.sh`
Complete pipeline metrics analysis with JSON output.
```bash
./analyze_pipeline_flow.sh [log_dir]

# Example:
./analyze_pipeline_flow.sh /home/mohan.as1/projects/snapshot_test/del
```

**Output**: JSON report with:
- Success rates
- Entity counts
- Performance metrics
- Error analysis
- Health status

#### `track_request.sh`
Track a specific request UUID through all log files.
```bash
./track_request.sh <REQUEST_UUID> [log_dir]

# Example:
./track_request.sh 97bb7dd3-5abf-4397-774d-d0cf0ef57ba8
```

**Output**: Detailed flow showing:
- Which logs contain the request
- Timestamp progression
- Stage transitions
- Metrics per stage
- Final status

#### `hourly_throughput.sh`
Generate hourly throughput reports.
```bash
./hourly_throughput.sh [dcis_log_file]

# Example:
./hourly_throughput.sh /home/mohan.as1/projects/snapshot_test/del/dcis.log
```

**Output**: Table showing:
- Requests per hour
- Entities processed per hour
- Avg/Min/Max durations
- Peak hours
- Summary statistics

---

## 🚀 Quick Start

### 1. **Run Complete Analysis**
```bash
cd /home/mohan.as1/projects/snapshot_test
./analyze_pipeline_flow.sh > analysis_report.json
cat analysis_report.json | jq '.'
```

### 2. **Find and Track a Request**
```bash
# Find a recent request UUID
grep -m1 "requestuuid" del/ncm-data-processor.log | grep -oP 'requestuuid":"[^"]*"' | cut -d'"' -f3

# Track it
./track_request.sh <UUID>
```

### 3. **Generate Throughput Report**
```bash
./hourly_throughput.sh | tee throughput_report.txt
```

---

## 📊 Sample Outputs

### Pipeline Flow Analysis
```json
{
  "analysis_timestamp": "2026-12-07T14:50:00Z",
  "metrics": {
    "data_processor": {
      "total_requests": 1245,
      "successful_ingestions": 1238,
      "success_rate_percent": 99.44
    },
    "entities": {
      "total_processed": 18675
    },
    "arcade_db": {
      "operations": 1238,
      "root_nodes": 10234,
      "child_nodes": 5120,
      "edges": 20468
    }
  },
  "health_status": {
    "overall": "healthy"
  }
}
```

### Request Tracking
```
========================================================
  Request Tracking Report
========================================================
Request UUID: 97bb7dd3-5abf-4397-774d-d0cf0ef57ba8

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
📄 ncm-data-processor.log (3 matches)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

[INFO] 2026-12-06T20:15:05.900Z - Processing request
  Pipeline: pc-config-snapshot-pipeline
  Worker: PCConfigDS-rec-worker-0
  Entities: 15

[INFO] 2026-12-06T20:15:06.000Z - Graph processing started

[INFO] 2026-12-06T20:15:06.119Z - Entity ingested successfully
  Duration: 0.219s

📊 Summary:
  - Logs with matches: 2
  - Total matches: 5
  - Entities processed: 15
  - Processing duration: 0.219s
  - Final status: INFO
```

### Hourly Throughput
```
Hour                | Requests | Entities | Avg Duration (s)
--------------------+----------+----------+-----------------
2026-12-06T19:00    |      142 |     2130 |        0.245123
2026-12-06T20:00    |      158 |     2370 |        0.238456
2026-12-06T21:00    |      145 |     2175 |        0.252789

📊 Summary Statistics
Total Requests:      445
Total Entities:      6675
Avg Requests/Hour:   148.33
Avg Entities/Hour:   2225.00
Avg Duration:        0.245s
🔥 Peak Hour:        2026-12-06T20:00 (158 requests)
```

---

## 🎯 Key Metrics Explained

| Metric | What It Means | Good Value |
|--------|---------------|------------|
| **Success Rate** | % of requests that completed successfully | >99% |
| **Avg Duration** | Average time to process a request | <1s |
| **Requests/Hour** | Throughput rate | >100 |
| **Entities Processed** | Total data items handled | Varies |
| **Error Rate** | % of failed requests | <1% |

---

## 🔍 Common Use Cases

### 1. **Daily Health Check**
```bash
./analyze_pipeline_flow.sh > daily_$(date +%Y%m%d).json
# Check if success_rate_percent > 99
```

### 2. **Investigate Slow Performance**
```bash
# Find slow requests (>1s)
grep "duration in seconds" del/dcis.log | \
  awk -F'"' '$4=="duration in seconds" && $6>1 {print}' | \
  grep -oP 'request_id":"[^"]*"' | cut -d'"' -f3 | \
  while read uuid; do ./track_request.sh "$uuid"; done
```

### 3. **Debug Failed Request**
```bash
# Find failed requests
grep '"level":"ERROR"' del/ncm-data-processor.log | \
  grep -oP 'requestuuid":"[^"]*"' | cut -d'"' -f3 | head -1

# Track the failure
./track_request.sh <UUID>
```

### 4. **Capacity Planning**
```bash
# Generate weekly throughput trends
for i in {1..7}; do
  DATE=$(date -d "$i days ago" +%Y%m%d)
  echo "=== $DATE ==="
  ./hourly_throughput.sh logs_archive/$DATE/dcis.log | \
    grep "Avg Requests/Hour"
done
```

---

## 🚧 Future: Job Page Implementation

### Planned UI (similar to Network Log Analyzer)

1. **Upload/Fetch Logs**
   - Fetch from PC via kubectl
   - Upload local log directory
   - Time range selection

2. **Analysis Dashboard**
   - Pipeline flow diagram
   - Success rate gauges
   - Throughput charts
   - Error breakdown
   - Performance metrics

3. **Interactive Features**
   - Request UUID search
   - Filter by component/pipeline
   - Drill-down into errors
   - Export reports

4. **API Endpoint**
   ```python
   @app.route("/api/data_platform/analyze", methods=["POST"])
   def api_data_platform_analyze():
       # Runs analyze_pipeline_flow.sh in background
       # Returns job_id for tracking
       pass
   ```

---

## 📋 Analysis Workflow

```
┌─────────────────────────────────────────────────────────┐
│ 1. Run Complete Analysis                                │
│    ./analyze_pipeline_flow.sh > report.json            │
└─────────────────────────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────┐
│ 2. Check Health Status                                  │
│    cat report.json | jq '.health_status.overall'       │
└─────────────────────────────────────────────────────────┘
                           │
                           ▼
         ┌─────────────────┴─────────────────┐
         │                                     │
         ▼ Healthy                            ▼ Issues Found
┌─────────────────┐              ┌─────────────────────────┐
│ Generate        │              │ 3. Investigate Errors   │
│ Throughput      │              │    Check error types     │
│ Report          │              │    Track failed UUIDs    │
└─────────────────┘              └─────────────────────────┘
                                              │
                                              ▼
                                 ┌─────────────────────────┐
                                 │ 4. Deep Dive            │
                                 │    ./track_request.sh   │
                                 │    Find root cause      │
                                 └─────────────────────────┘
```

---

## ⚠️ Troubleshooting

### Script Not Found
```bash
cd /home/mohan.as1/projects/snapshot_test
ls -la *.sh
# Should show: analyze_pipeline_flow.sh, track_request.sh, hourly_throughput.sh
```

### Permission Denied
```bash
chmod +x *.sh
```

### No Logs Found
```bash
# Check log directory
ls -lh /home/mohan.as1/projects/snapshot_test/del/
```

### JSON Parse Error
```bash
# Install jq if not available
sudo yum install jq  # or: sudo apt-get install jq
```

---

## 📚 Additional Resources

- **Full Documentation**: `DATA_PLATFORM_LOG_ANALYSIS.md`
- **Network Analyzer**: `/network_log_analyzer` page (reference implementation)
- **Log Samples**: `/home/mohan.as1/projects/snapshot_test/del/`

---

**Last Updated**: 2026-12-07  
**Version**: 1.0
