# NATS Stream Monitor (mini NMT)

## Overview
The NATS Stream Monitor is a web-based tool for monitoring NATS streams across multiple Prism Central (PC) clusters. It provides real-time visibility into stream metrics including message counts, sizes, and last activity timestamps.

## Features

### 1. Multi-PC Management
- Add multiple Prism Central clusters for monitoring
- Each PC configuration includes:
  - PC IP address
  - Description (optional)
  - Username (default: `nutanix`)
  - Password (default: `nutanix/4u`, visible for quick access)
  - Refresh frequency in minutes

### 2. Automatic Kubeconfig Management
- Automatically creates kubeconfig files for each PC if not found
- Stores kubeconfig files in `kubeconfigs/` directory
- Format: `kubeconfig_<pc_ip_with_underscores>`

### 3. NATS Box Pod Management
- Automatically ensures `cpaas-nats-box` pod exists and is running
- Scales deployment to 1 replica if needed
- Waits for pod to be ready before fetching streams
- Namespace: `ntnx-ncm-datastore`

### 4. Stream Monitoring
- Fetches NATS stream list using `nats stream ls` command
- Parses and displays stream information:
  - Stream name
  - Message count
  - Size
  - Last message time
  - Creation timestamp
  - Description (if available)

### 5. Time-Based Filtering
- Filter streams by activity time:
  - Last 1 hour
  - Last 6 hours (default)
  - Last 24 hours
  - Last week
  - All time
- Shows only streams with recent activity in the main view

### 6. Data Storage
- Stores stream data in JSON format
- Location: `data/nats_streams/<pc_ip>_streams.json`
- Includes timestamp, pod name, and raw output
- Historical data for trend analysis

### 7. Interactive UI
- View detailed stream information in modal dialog
- Hover tooltips show stream metrics
- Refresh individual PCs or all at once
- Delete PC configurations with one click

## Implementation Details

### Backend Routes

#### Pages
- `GET /nats_streams` - Main NATS Stream Monitor page

#### API Endpoints
- `GET /api/nats/pcs` - Get all configured PCs
- `POST /api/nats/pc` - Add new PC configuration
- `DELETE /api/nats/pc/<pc_ip>` - Delete PC configuration
- `GET /api/nats/streams/<pc_ip>` - Fetch streams for a specific PC
  - Query param: `hours` (default: 6) - Filter streams by activity time
- `GET /api/nats/streams/<pc_ip>/history` - Get historical data for a stream
  - Query param: `stream_name` (required)

### Data Files

#### PC Configuration
File: `data/nats_streams/pc_configs.json`
```json
[
  {
    "pc_ip": "10.x.x.x",
    "description": "Dev PC Cluster",
    "username": "nutanix",
    "password": "nutanix/4u",
    "frequency": 5,
    "added_at": "2026-12-01T12:00:00",
    "last_fetch": "2026-12-01T12:30:00",
    "status": "active"
  }
]
```

#### Stream Data
File: `data/nats_streams/<pc_ip>_streams.json`
```json
{
  "pc_ip": "10.x.x.x",
  "timestamp": "2026-12-01T12:30:00",
  "pod_name": "cpaas-nats-box-xxx",
  "streams": [
    {
      "name": "PCMetrics_0",
      "description": "",
      "created": "2026-10-09 02:21:53",
      "messages": "0",
      "size": "0 B",
      "last_message": "19.85s"
    }
  ],
  "raw_output": "..."
}
```

## Usage

### Adding a Prism Central

1. Navigate to the NATS Stream Monitor page
2. Fill in the PC configuration:
   - **PC IP**: The IP address of Prism Central
   - **Description**: Optional description for identification
   - **Username**: Default is `nutanix`
   - **Password**: Default is `nutanix/4u` (visible)
   - **Frequency**: Refresh interval in minutes
3. Click "Add PC"
4. The system will:
   - Create a kubeconfig file
   - Store the PC configuration
   - Display the PC in the list

### Fetching Streams

1. Click "Fetch Streams" button for any configured PC
2. The system will:
   - Verify/create kubeconfig
   - Ensure NATS box pod is running
   - Execute `nats stream ls` command
   - Parse and display the results
3. Use the time filter to show streams with recent activity

### Viewing Stream Details

1. Click the "📊 View" button for any stream
2. Modal dialog shows:
   - Message count (large display)
   - Size (large display)
   - Last message time
   - Creation timestamp
   - Description (if available)
   - Associated PC and pod information
   - Fetch timestamp

### Deleting a PC

1. Click "Delete" button for any configured PC
2. Confirm the deletion
3. The system will:
   - Remove PC configuration
   - Optionally delete kubeconfig file

## Requirements

### System Dependencies
- `kubectl` - Kubernetes command-line tool
- Network access to Prism Central clusters
- SSH access if remote execution is needed

### Python Dependencies
- Flask
- Flask-SocketIO
- subprocess (standard library)
- json (standard library)
- datetime (standard library)

## File Structure

```
project_root/
├── app.py                      # Main Flask application
├── templates/
│   └── nats_streams.html       # NATS Stream Monitor UI
├── data/
│   └── nats_streams/           # Stream data storage
│       ├── pc_configs.json     # PC configurations
│       └── *_streams.json      # Stream data files
├── kubeconfigs/                # Kubeconfig files
│   └── kubeconfig_*            # Per-PC kubeconfig files
└── NATS_STREAM_MONITOR_README.md  # This file
```

## Future Enhancements

1. **Time-Series Graphs**: Display message count vs time charts for each stream
2. **Auto-Refresh**: Automatic periodic refresh based on frequency setting
3. **Alerts**: Configure alerts for stream thresholds
4. **Stream Comparison**: Compare streams across multiple PCs
5. **Export Data**: Export stream data to CSV/Excel
6. **Search/Filter**: Search streams by name or description
7. **Historical Trends**: Show historical data and trends
8. **Batch Operations**: Select multiple streams for bulk operations

## Troubleshooting

### Kubeconfig Creation Fails
- Verify network connectivity to PC
- Check username/password credentials
- Ensure kubectl is installed and in PATH

### NATS Box Pod Not Found
- The deployment `cpaas-nats-box` must exist in namespace `ntnx-ncm-datastore`
- Check if the deployment exists: `kubectl get deploy cpaas-nats-box -n ntnx-ncm-datastore`

### Stream Fetch Timeout
- Increase timeout values in `_fetch_nats_streams()` function
- Check pod health: `kubectl get pods -n ntnx-ncm-datastore`

### No Streams Displayed
- Verify the time filter setting
- Check if any streams have recent activity
- Click "View All Streams" to see all available streams

## Security Considerations

1. **Passwords in Plain Text**: Passwords are stored and displayed in plain text for quick access. Consider implementing encryption if security is a concern.
2. **Kubeconfig Files**: Store kubeconfigs securely with appropriate file permissions.
3. **Network Access**: Ensure proper network segmentation and firewall rules.
4. **Authentication**: Consider adding authentication to the web UI for production use.

## License
Internal tool for Nutanix operations team.
