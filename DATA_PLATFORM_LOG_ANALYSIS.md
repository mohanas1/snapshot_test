# Data Platform Log Analysis Framework

## Overview
Comprehensive framework for analyzing data platform component logs to track service-to-service communication, data flow metrics, and system health.

**Log Location**: `/home/mohan.as1/projects/snapshot_test/del/`

---

## 📊 Data Flow Architecture

```
Infra Receiver → NATS → Data Processor → DCIS → Storage (IDF, ClickHouse, ArcadeDB)
                   ↓
            Network Receiver
```

### Component Logs Available
| Component | Log File | Purpose |
|-----------|----------|---------|
| **NATS** | `nats-{0,1,2}.log` | Message broker, stream management |
| **Data Processor** | `ncm-data-processor.log` | Config data processing, enrichment, validation |
| **Network Receiver** | `ncm-network-log-receiver.log` | Network flow data ingestion |
| **DCIS** | `dcis.log` | Config ingestion service, graph operations |
| **IDF** | `idf.log`, `dm_idf.log`, `ss_idf.log` | Data store operations |
| **ClickHouse** | `chi-clickhouse-chcluster1-0-0-0.log` | Analytics database |
| **ArcadeDB** | `ncm-platform-arcadedb-0.log` | Graph database |

---

## 🔍 Analysis Methodology

### 1. **Request Tracking**

#### Key Metrics to Track:
- **Request UUID**: Unique identifier for end-to-end tracking
- **Pipeline Name**: Which pipeline processed the request
- **Worker Name**: Which worker thread handled it
- **Subject**: NATS subject/stream name

#### Example Log Pattern:
```json
{
  "level":"INFO",
  "ts":"2026-12-06T20:15:06.119Z",
  "caller":"graph/exporter.go:433",
  "msg":"Entity ingested successfully into graph",
  "pipeline-name":"pc-config-snapshot-pipeline",
  "worker-name":"PCConfigDS-rec-worker-0",
  "subject":"PCConfigSnapshot.0",
  "requestuuid":"97bb7dd3-5abf-4397-774d-d0cf0ef57ba8"
}
```

### 2. **Service-to-Service Communication Analysis**

#### Track Data Flow:
1. **Data Processor → DCIS**
   - Look for: `"msg":"Batch Update Request is successful"`
   - UUID: `request_id`
   - Metric: Batch size (`entity_count`)

2. **DCIS → ArcadeDB (Graph)**
   - Look for: `"msg":"arcade upsert completed"`
   - Metrics: `rootNodes`, `childNodes`, `edges`, `duration`

3. **DCIS → ClickHouse (Config History)**
   - Look for: `"msg":"Successfully ingested config history payload"`
   - Metric: Processing time

#### Analysis Queries:

**Count Requests by Pipeline:**
```bash
grep -o '"pipeline-name":"[^"]*"' ncm-data-processor.log | sort | uniq -c
```

**Track Request Flow:**
```bash
REQUEST_ID="97bb7dd3-5abf-4397-774d-d0cf0ef57ba8"
grep "$REQUEST_ID" *.log | sort -k1
```

### 3. **Data Points Tracking**

#### Received → Processed → Transferred → Failed

##### A. **Received Count**
```bash
# NATS stream ingestion
grep "Filestore.*stream state write" nats-0.log | \
  grep -oP 'Msgs:\d+' | awk -F: '{sum+=$2} END {print "Total Messages:", sum}'

# Data processor received
grep "Processing config ingestion payload" dcis.log | \
  grep -oP '"entity_count":\d+' | awk -F: '{sum+=$2} END {print "Entities Received:", sum}'
```

##### B. **Processed Count**
```bash
# Successfully processed
grep "Successfully ingested config history payload" dcis.log | wc -l

# Graph operations completed
grep "Entity ingested successfully into graph" ncm-data-processor.log | wc -l
```

##### C. **Transferred to Next Service**
```bash
# Transferred to ArcadeDB
grep "arcade upsert completed" dcis.log | \
  grep -oP '"rootNodes":\d+' | awk -F: '{sum+=$2} END {print "Nodes Transferred:", sum}'

# Transferred to ClickHouse
grep "Successfully ingested config history payload" dcis.log | wc -l
```

##### D. **Failed Count**
```bash
# Processing failures
grep -E '"level":"ERROR"' ncm-data-processor.log | wc -l

# Validation failures
grep "Failed to get domain_id" ncm-data-processor.log | wc -l

# Invalid timestamp failures
grep "Invalid timestamp failure for some entities" dcis.log | wc -l
```

### 4. **Performance Metrics**

#### Duration Analysis:
```bash
# DCIS operation durations
grep "Time duration" dcis.log | \
  grep -oP '"duration in seconds":[0-9.]+' | \
  awk -F: '{print $2}' | \
  awk '{sum+=$1; count++} END {print "Avg Duration:", sum/count, "s"}'

# ArcadeDB operation durations
grep "arcade upsert completed" dcis.log | \
  grep -oP '"duration":[0-9.]+' | \
  awk -F: '{print $2}' | \
  awk '{sum+=$1; count++} END {print "Avg ArcadeDB Duration:", sum/count, "s"}'
```

#### Throughput Analysis:
```bash
# Requests per hour
grep "Successfully ingested" dcis.log | \
  awk -F'T|:' '{print $1"T"$2":00"}' | \
  uniq -c | \
  awk '{print $2, "=>", $1, "requests/hour"}'
```

---

## 📈 Key Patterns to Analyze

### 1. **Request Success Rate**
```bash
#!/bin/bash
# Calculate success rate for data processor

TOTAL=$(grep -c "Processing config ingestion payload" dcis.log)
SUCCESS=$(grep -c "Successfully ingested config history payload" dcis.log)
FAILED=$((TOTAL - SUCCESS))

echo "Total Requests: $TOTAL"
echo "Successful: $SUCCESS"
echo "Failed: $FAILED"
echo "Success Rate: $(awk "BEGIN {print ($SUCCESS/$TOTAL)*100}")%"
```

### 2. **Pipeline Stage Analysis**

Track data through each stage:

**Stage 1: Ingestion**
- Entry point: `"msg":"Processing config ingestion payload"`
- Metric: `entity_count`

**Stage 2: Enrichment**
- Look for: `"enrichment":"PCConfigDS-AttributeValidator"`
- Failures: `"msg":"Failed to get domain_id"`

**Stage 3: Graph Processing**
- Entry: `"msg":"Starting to process graph entities request"`
- Success: `"msg":"Entity ingested successfully into graph"`
- Metrics: `rootNodes`, `childNodes`, `edges`

**Stage 4: Storage**
- ClickHouse: `"msg":"Successfully ingested config history payload"`
- ArcadeDB: `"msg":"arcade upsert completed"`

### 3. **Error Pattern Analysis**

#### Common Errors:
1. **Attribute Validation Errors**
   ```bash
   grep "Failed to get domain_id" ncm-data-processor.log | \
     grep -oP 'acs_entity_id":"[^"]*"' | \
     sort | uniq -c | sort -rn | head -10
   ```

2. **Invalid Timestamp Errors**
   ```bash
   grep "Invalid timestamp failure" dcis.log | \
     grep -oP '"entities":\[[^\]]*\]' | \
     sed 's/,/\n/g' | sort | uniq -c
   ```

3. **Validation Errors**
   ```bash
   grep "validation_errors" dcis.log | \
     grep -oP '"Message":"[^"]*"' | \
     sort | uniq -c
   ```

### 4. **NATS Stream Health**

```bash
# Check stream states
grep "stream state write" nats-0.log | \
  grep -oP 'Filestore \[[^\]]*\]' | \
  sort | uniq -c | \
  awk '{print $2, $3, "=>", $1, "state writes"}'

# Check for stream skips (no changes)
grep "Skipping flush" nats-0.log | \
  grep -oP 'Filestore \[[^\]]*\]' | \
  sort | uniq -c | \
  sort -rn | head -10
```

---

## 🔧 Analysis Scripts

### Complete Pipeline Flow Analysis

```bash
#!/bin/bash
# analyze_pipeline_flow.sh

LOG_DIR="/home/mohan.as1/projects/snapshot_test/del"
OUTPUT_FILE="pipeline_analysis_$(date +%Y%m%d_%H%M%S).json"

cd "$LOG_DIR"

echo "{"
echo "  \"analysis_timestamp\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\","
echo "  \"metrics\": {"

# 1. Data Processor Stats
echo "    \"data_processor\": {"
echo "      \"total_requests\": $(grep -c "Processing config ingestion payload" dcis.log),"
echo "      \"successful_ingestions\": $(grep -c "Successfully ingested config history payload" dcis.log),"
echo "      \"graph_ingestions\": $(grep -c "Entity ingested successfully into graph" ncm-data-processor.log),"
echo "      \"errors\": $(grep -c '"level":"ERROR"' ncm-data-processor.log),"
echo "      \"validation_failures\": $(grep -c "Failed to get domain_id" ncm-data-processor.log)"
echo "    },"

# 2. Entity Counts
ENTITY_COUNT=$(grep "entity_count" dcis.log | grep -oP '"entity_count":\d+' | awk -F: '{sum+=$2} END {print sum}')
echo "    \"entities\": {"
echo "      \"total_processed\": ${ENTITY_COUNT:-0}"
echo "    },"

# 3. Graph Operations
ARCADE_OPS=$(grep -c "arcade upsert completed" dcis.log)
ROOT_NODES=$(grep "rootNodes" dcis.log | grep -oP '"rootNodes":\d+' | awk -F: '{sum+=$2} END {print sum}')
CHILD_NODES=$(grep "childNodes" dcis.log | grep -oP '"childNodes":\d+' | awk -F: '{sum+=$2} END {print sum}')
EDGES=$(grep "edges" dcis.log | grep -oP '"edges":\d+' | awk -F: '{sum+=$2} END {print sum}')

echo "    \"arcade_db\": {"
echo "      \"operations\": ${ARCADE_OPS:-0},"
echo "      \"root_nodes\": ${ROOT_NODES:-0},"
echo "      \"child_nodes\": ${CHILD_NODES:-0},"
echo "      \"edges\": ${EDGES:-0}"
echo "    },"

# 4. Performance
AVG_DURATION=$(grep "duration in seconds" dcis.log | grep -oP '"duration in seconds":[0-9.]+' | awk -F: '{sum+=$2; count++} END {if(count>0) print sum/count; else print 0}')
AVG_ARCADE_DURATION=$(grep "arcade upsert completed" dcis.log | grep -oP '"duration":[0-9.]+' | awk -F: '{sum+=$2; count++} END {if(count>0) print sum/count; else print 0}')

echo "    \"performance\": {"
echo "      \"avg_dcis_duration_seconds\": ${AVG_DURATION:-0},"
echo "      \"avg_arcade_duration_seconds\": ${AVG_ARCADE_DURATION:-0}"
echo "    },"

# 5. NATS Health
NATS_STREAMS=$(grep -o "Filestore \[[^\]]*\]" nats-0.log 2>/dev/null | sort -u | wc -l)
echo "    \"nats\": {"
echo "      \"unique_streams\": ${NATS_STREAMS:-0}"
echo "    }"

echo "  }"
echo "}"
```

### Request UUID Tracker

```bash
#!/bin/bash
# track_request.sh <REQUEST_UUID>

REQUEST_UUID="$1"
LOG_DIR="/home/mohan.as1/projects/snapshot_test/del"

if [ -z "$REQUEST_UUID" ]; then
    echo "Usage: $0 <REQUEST_UUID>"
    exit 1
fi

echo "=== Tracking Request: $REQUEST_UUID ==="
echo ""

cd "$LOG_DIR"

# Find in all logs with timestamps
for log in *.log; do
    echo "--- $log ---"
    grep "$REQUEST_UUID" "$log" | \
      sed 's/\\u001b\[[0-9;]*m//g' | \
      jq -r 'if type == "object" then "\(.ts) [\(.level)] \(.msg)" else . end' 2>/dev/null || \
      grep "$REQUEST_UUID" "$log"
    echo ""
done
```

### Hourly Throughput Report

```bash
#!/bin/bash
# hourly_throughput.sh

LOG_FILE="/home/mohan.as1/projects/snapshot_test/del/dcis.log"

echo "=== Hourly Throughput Report ==="
echo ""
echo "Hour                | Requests | Entities | Avg Duration (s)"
echo "--------------------+----------+----------+-----------------"

grep "Successfully ingested" "$LOG_FILE" | \
  while read line; do
    TIMESTAMP=$(echo "$line" | grep -oP '"timestamp":"[^"]*"' | cut -d'"' -f4)
    HOUR=$(echo "$TIMESTAMP" | cut -d'T' -f1-2 | cut -d':' -f1-2)
    REQUEST_ID=$(echo "$line" | grep -oP '"request_id":"[^"]*"' | cut -d'"' -f4)
    
    # Get entity count for this request
    ENTITY_COUNT=$(grep "$REQUEST_ID" "$LOG_FILE" | \
      grep "entity_count" | head -1 | \
      grep -oP '"entity_count":\d+' | cut -d':' -f2)
    
    # Get duration
    DURATION=$(grep "$REQUEST_ID" "$LOG_FILE" | \
      grep "duration in seconds" | head -1 | \
      grep -oP '"duration in seconds":[0-9.]+' | cut -d':' -f2)
    
    echo "$HOUR|${ENTITY_COUNT:-0}|${DURATION:-0}"
  done | \
  awk -F'|' '{
    hour[$1]++; 
    entities[$1]+=$2; 
    duration[$1]+=$3
  } 
  END {
    for (h in hour) {
      avg_dur = (hour[h] > 0) ? duration[h]/hour[h] : 0
      printf "%-20s| %-9d| %-9d| %.6f\n", h":00", hour[h], entities[h], avg_dur
    }
  }' | sort
```

---

## 📋 Analysis Checklist

### Daily Health Check

- [ ] **Data Received**: Check NATS stream message counts
- [ ] **Processing Rate**: Calculate requests/hour from DCIS logs
- [ ] **Success Rate**: Percentage of successful vs failed requests
- [ ] **Error Patterns**: Top 10 error types and frequencies
- [ ] **Performance**: Average processing duration per stage
- [ ] **Storage Health**: ArcadeDB and ClickHouse operation counts
- [ ] **Pipeline Bottlenecks**: Identify slow stages

### Investigation Workflow

1. **Identify Issue**: User report or monitoring alert
2. **Find Request UUID**: Search for related entity or timestamp
3. **Track Full Flow**: Use `track_request.sh` script
4. **Analyze Stage**: Identify which stage failed/slowed
5. **Check Related Requests**: Look for patterns in similar timeframe
6. **Root Cause**: Examine error messages and stack traces
7. **Document**: Add to known issues or create bug report

---

## 🚀 Future Implementation: Job Page

### Planned Features (like Network Log Analyzer)

#### 1. **Data Platform Log Analyzer Page**
   - Upload logs or fetch from PC
   - Time range selection
   - Component selection (NATS, Processor, DCIS, IDF)

#### 2. **Analysis Output**
   - **Pipeline Flow Diagram**: Visual representation of data flow
   - **Throughput Charts**: Requests/hour by pipeline
   - **Success Rate Dashboard**: Per-component success rates
   - **Error Summary**: Top errors with counts and examples
   - **Performance Metrics**: Duration histograms per stage
   - **Entity Flow**: Received → Processed → Stored counts

#### 3. **Interactive Features**
   - Request UUID search and tracking
   - Filter by pipeline, worker, subject
   - Compare time periods
   - Export analysis as JSON/CSV/MD
   - Downloadable charts and reports

#### 4. **API Endpoint Structure**
```python
@app.route("/api/data_platform/analyze", methods=["POST"])
def api_data_platform_analyze():
    """
    Analyze data platform logs
    
    Payload:
    {
      "fetch_fresh": bool,
      "pc_ip": str,
      "log_dir": str,  # if not fetch_fresh
      "components": ["nats", "processor", "dcis", "idf"],
      "time_range": "all|1h|6h|24h|custom",
      "time_from": "ISO timestamp",
      "time_to": "ISO timestamp"
    }
    
    Returns:
    {
      "ok": true,
      "run_id": "dp_20261207...",
      "job_url": "/job/dp_20261207..."
    }
    """
```

#### 5. **Analysis Script Template**
```python
#!/usr/bin/env python3
# analyze_data_platform.py

import json
import re
from collections import defaultdict
from datetime import datetime

def analyze_logs(log_dir, components, time_range):
    """
    Main analysis function
    
    Returns:
    {
      "summary": {...},
      "pipeline_metrics": {...},
      "service_communication": {...},
      "errors": {...},
      "performance": {...},
      "recommendations": [...]
    }
    """
    pass

# Parse logs
# Track requests
# Calculate metrics
# Generate report
```

---

## 📊 Sample Analysis Output

### Request Flow Example

```
Request: 97bb7dd3-5abf-4397-774d-d0cf0ef57ba8

Stage 1: Data Processor Received
  Time: 2026-12-06T20:15:05.900Z
  Pipeline: pc-config-snapshot-pipeline
  Worker: PCConfigDS-rec-worker-0
  Entities: 15

Stage 2: Enrichment
  Time: 2026-12-06T20:15:05.950Z
  Status: Success
  Duration: 0.050s

Stage 3: Graph Processing
  Time: 2026-12-06T20:15:06.000Z
  Root Nodes: 10
  Child Nodes: 5
  Edges: 20
  Duration: 0.050s

Stage 4: ArcadeDB Storage
  Time: 2026-12-06T20:15:06.119Z
  Status: Success
  Duration: 0.119s

Total Duration: 0.219s
Status: ✓ SUCCESS
```

---

## 🎯 Key Metrics to Track

| Metric | Formula | Target | Critical Threshold |
|--------|---------|--------|-------------------|
| **Success Rate** | (Successful / Total) * 100 | >99% | <95% |
| **Avg Processing Time** | Sum(durations) / Count | <1s | >5s |
| **Error Rate** | (Errors / Total) * 100 | <1% | >5% |
| **Throughput** | Requests / Hour | >1000 | <100 |
| **Entity Processing Rate** | Entities / Second | >100 | <10 |
| **Graph Operation Success** | (Successful Upserts / Total) * 100 | >99% | <95% |

---

## 📚 Reference

### Log Formats

**Data Processor (JSON)**:
```json
{
  "level": "INFO|ERROR|WARN",
  "ts": "2026-12-06T20:15:06.119Z",
  "caller": "file:line",
  "msg": "message",
  "pipeline-name": "pipeline-name",
  "worker-name": "worker-name",
  "subject": "NATS.Subject",
  "requestuuid": "uuid",
  "entity_count": 10,
  "duration": 0.123
}
```

**DCIS (JSON)**:
```json
{
  "level": "INFO",
  "timestamp": "2026-12-07T07:09:20.406Z",
  "caller": "file.go:line",
  "msg": "message",
  "request_id": "uuid"
}
```

**NATS (Plain Text)**:
```
[7] 2026/12/06 00:36:22.196584 [INF] Filestore [StreamName] message
```

### Useful Commands

```bash
# Quick Stats
./analyze_pipeline_flow.sh > stats.json

# Track Specific Request
./track_request.sh "97bb7dd3-5abf-4397-774d-d0cf0ef57ba8"

# Hourly Report
./hourly_throughput.sh

# Find Slow Requests
grep "duration in seconds" dcis.log | \
  awk -F'"' '$4=="duration in seconds" && $6>1 {print}' | \
  wc -l

# Top Error Messages
grep '"level":"ERROR"' ncm-data-processor.log | \
  jq -r '.msg' | \
  sort | uniq -c | sort -rn | head -10
```

---

## ✅ Next Steps

1. **Implement Analysis Scripts**: Create the shell/Python scripts outlined above
2. **Build Job Page**: Add `/data_platform_analyzer` route in Flask app
3. **Create Analysis Backend**: Implement log parsing and metric calculation
4. **Design Report Template**: Create HTML/JSON output format
5. **Add Visualization**: Charts for throughput, errors, performance
6. **Testing**: Validate with sample logs from `/del` directory
7. **Documentation**: API docs and user guide
8. **Integration**: Link from Data Platform page sidebar

---

**Last Updated**: 2026-12-07  
**Author**: Mohan  
**Version**: 1.0
