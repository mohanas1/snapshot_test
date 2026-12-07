# Data Platform Analyzer

## Overview
The Data Platform Analyzer is a web-based tool for analyzing the config data processor flow and monitoring logs from various data platform components in the Nutanix Cloud Manager (NCM) infrastructure.

## Architecture

### Data Flow
The config data follows this flow through the system:

```
Infra Receiver → NATS → Data Processor → Services → Storage
```

#### Detailed Flow Paths

**DCIS Path:**
1. `nutanix-infra-data-receiver` → `cpaas-nats` → `ncm-data-processor` → `dcis` → `idf-statefulset`
2. `nutanix-infra-data-receiver` → `cpaas-nats` → `ncm-data-processor` → `dcis` → ClickHouse
3. `nutanix-infra-data-receiver` → `cpaas-nats` → `ncm-data-processor` → `dcis` → `ncm-platform-arcadedb`

**DMIS Path:**
1. `nutanix-infra-data-receiver` → `cpaas-nats` → `ncm-data-processor` → `dmis` → `idf-statefulset`
2. `nutanix-infra-data-receiver` → `cpaas-nats` → `ncm-data-processor` → `dmis` → ClickHouse

## Components

### 1. **Infra Receiver** (`nutanix-infra-data-receiver`)
- **Namespace:** `ntnx-ncm-common`
- **Purpose:** Receives infrastructure configuration data from various sources
- **Role:** Entry point for config data into the platform

### 2. **NATS** (`cpaas-nats`)
- **Namespaces:** `nc-system`, `ntnx-ncm-datastore`
- **Purpose:** Message queue/streaming platform
- **Role:** Buffers and routes messages between components

### 3. **Data Processor** (`ncm-data-processor`)
- **Namespace:** `ntnx-ncm-common`
- **Purpose:** Processes and transforms config data
- **Role:** Central processing unit that routes data to appropriate services

### 4. **DCIS** (Data Config Ingestion Service)
- **Namespace:** `ntnx-ncm-common`
- **Purpose:** Handles configuration data ingestion
- **Role:** Processes config data and stores it in multiple backends

### 5. **DMIS** (Data Metrics Ingestion Service)
- **Namespace:** `ntnx-ncm-common`
- **Purpose:** Handles metrics data ingestion
- **Role:** Processes metrics data and stores it

### 6. **IDF** (Infrastructure Data Framework)
- **Namespaces:** `domain-manager`, `ntnx-ncm-datastore`
- **Purpose:** Data framework for storing and querying infrastructure data
- **Role:** Primary storage for time-series and configuration data

### 7. **ArcadeDB** (`ncm-platform-arcadedb`)
- **Namespace:** `ntnx-ncm-datastore`
- **Purpose:** Graph database for relationships
- **Role:** Stores entity relationships and topology

## Features

### 1. Visual Data Flow Diagram
- Interactive visualization of the entire data platform architecture
- Color-coded components:
  - 🟢 Green: Receiver
  - 🟣 Purple: NATS
  - 🟠 Orange: Processor
  - 🔵 Blue: Services (DCIS/DMIS)
  - 🔴 Red: Storage (IDF/ClickHouse/ArcadeDB)

### 2. Pod Selection
- Select one or more components to analyze
- Pre-configured pod prefixes for easy selection:
  - Infra Receiver
  - Data Processor (selected by default)
  - DCIS
  - DMIS
  - IDF
  - ArcadeDB

### 3. Time Range Selection
- Last 5 minutes
- Last 15 minutes (default)
- Last 30 minutes
- Last 1 hour
- Last 3 hours

### 4. Log Fetching
- Fetches logs from selected pods using kubectl
- Supports custom kubeconfig for remote clusters
- Namespace selection (ntnx-ncm-common, ntnx-ncm-datastore, etc.)
- Automatically finds matching pods by prefix

### 5. Log Analysis
- **Statistics Display:**
  - Total line count
  - Error count
  - Warning count
  - Pod count

- **Filtering:**
  - Filter by log level (ERROR, WARN, INFO, DEBUG)
  - Search by text
  - Real-time filtering on fetched logs

- **Export:**
  - Download logs as text file
  - Timestamped filename

## Usage

### Basic Workflow

1. **Navigate to Data Platform page** from the sidebar

2. **Configure Analysis:**
   - Enter PC IP if analyzing remote cluster (optional)
   - Select namespace (default: `ntnx-ncm-common`)
   - Select components to analyze (click pod chips)
   - Choose time range

3. **Fetch Logs:**
   - Click "Fetch Logs" button
   - Wait for logs to be retrieved
   - View statistics and logs

4. **Analyze:**
   - Use log level filter to focus on errors/warnings
   - Search for specific text patterns
   - Review data flow issues

5. **Export:**
   - Download logs for offline analysis
   - Share with team members

### Common Use Cases

#### Use Case 1: Debug Data Processing Issues
**Scenario:** Config data not appearing in IDF

**Steps:**
1. Select: Data Processor + DCIS + IDF
2. Time range: Last 30 minutes
3. Fetch logs
4. Filter by: ERROR
5. Look for processing errors or connection issues

#### Use Case 2: Monitor Data Flow Health
**Scenario:** Regular health check of data platform

**Steps:**
1. Select: All components
2. Time range: Last 1 hour
3. Fetch logs
4. Review statistics for error/warning counts
5. Investigate any anomalies

#### Use Case 3: Trace Specific Data
**Scenario:** Track specific entity through the pipeline

**Steps:**
1. Select: Infra Receiver + Data Processor + DCIS
2. Time range: Last 15 minutes
3. Fetch logs
4. Search for: Entity UUID or name
5. Follow the data flow through logs

## API Endpoints

### POST `/api/data_platform/logs`
Fetch logs from data platform components.

**Request Body:**
```json
{
  "pc_ip": "10.x.x.x",          // Optional - PC IP for kubeconfig
  "namespace": "ntnx-ncm-common", // Kubernetes namespace
  "pods": ["ncm-data-processor", "dcis"], // Pod prefixes to fetch
  "minutes": 15                   // Time range in minutes
}
```

**Response:**
```json
{
  "ok": true,
  "logs": "...",                  // Combined logs from all pods
  "line_count": 1234,             // Total lines
  "stats": {
    "total_lines": 1234,
    "errors": 5,
    "warnings": 12,
    "pods": ["ncm-data-processor-0", "dcis-xxx"]
  }
}
```

## Troubleshooting

### "No pods found matching '...'"
- **Cause:** Pod doesn't exist or different naming
- **Solution:** Check pod names with `kubectl get pods -n <namespace>`

### "Failed to list pods in namespace"
- **Cause:** Kubeconfig not valid or namespace doesn't exist
- **Solution:** Verify kubeconfig and namespace name

### "Timeout while fetching logs"
- **Cause:** Too many logs or slow cluster
- **Solution:** Reduce time range or select fewer pods

### Empty Logs
- **Cause:** Pods haven't logged in the selected time window
- **Solution:** Increase time range or verify pods are active

## Technical Details

### Backend Implementation
- **Route:** `/data_platform` - Main page
- **API:** `/api/data_platform/logs` - Log fetching
- **Technology:** Flask, subprocess (kubectl)
- **Timeout:** 60 seconds per pod

### Frontend Features
- **Framework:** Vanilla JavaScript
- **Styling:** Custom CSS with consistent theme
- **Responsiveness:** Works on desktop and tablets

### Log Fetching Process
1. Validate input parameters
2. Determine kubeconfig (custom or default)
3. List pods matching prefix in namespace
4. Fetch logs from each pod (last N minutes, tail 1000 lines)
5. Combine logs with separators
6. Count errors and warnings
7. Return aggregated data

## Integration

### With Other Pages
- **SC Page:** Similar analysis for network components
- **NATS Stream Monitor:** Monitor NATS stream health
- **CG Page:** Cost governance monitoring

### With External Tools
- Logs can be downloaded and imported to log analysis tools
- Compatible with standard kubectl output format
- Can be integrated with alerting systems

## Future Enhancements

1. **Real-time Streaming:** Live log updates without refresh
2. **Log Parsing:** Structured parsing of JSON logs
3. **Correlation:** Link related log entries across components
4. **Metrics:** Add performance metrics alongside logs
5. **Alerting:** Configure alerts for specific error patterns
6. **Historical Analysis:** Store and compare logs over time
7. **Graph View:** Visual representation of data flow with metrics

## Support

For issues or questions:
1. Check pod status: `kubectl get pods -A | grep <component>`
2. Verify namespace: `kubectl get namespaces`
3. Review application logs: `tail -f logs/ops/app.log`
4. Contact your Nutanix operations team

## Related Documentation
- `NATS_STREAM_MONITOR_README.md` - NATS stream monitoring
- `NATS_TROUBLESHOOTING.md` - NATS troubleshooting guide
- SC Network Analyzer documentation

## License
Internal tool for Nutanix operations team.
