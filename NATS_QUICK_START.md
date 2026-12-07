# NATS Stream Monitor - Quick Start Guide

## 🚀 Getting Started in 3 Steps

### Step 1: Access the NATS Stream Monitor
1. Open your browser and navigate to the Nutanix Operations web UI
2. Look for **"NATS Stream Monitor"** in the left sidebar menu
3. Click on it to open the monitoring page

### Step 2: Add Your First Prism Central
Fill in the form at the top of the page:

```
PC IP Address: 10.x.x.x           [Required]
Description:   Dev Environment    [Optional]
Username:      nutanix             [Default]
Password:      nutanix/4u          [Default, visible]
Frequency:     5                   [Minutes]
```

Click **"Add PC"** button

### Step 3: Fetch NATS Streams
1. Find your PC in the list below
2. Click **"Fetch Streams"** button
3. Wait for the data to load (usually 10-30 seconds)
4. View your NATS streams in the table!

## 📊 Understanding the Stream Table

Each stream row shows:
- **Name**: The stream identifier (e.g., `PCMetrics_0`, `EpsilonJobStream`)
- **Messages**: Number of messages in the stream
- **Size**: Total size (e.g., `0 B`, `100 MiB`)
- **Last Message**: Time since last activity (e.g., `19.85s`, `1h47m12s`, `never`)
- **Created**: When the stream was created
- **Actions**: View button (📊) to see details

## ⏰ Time Filtering

By default, only streams active in the **last 6 hours** are shown.

To change this, use the dropdown:
```
Show streams active within:
  ○ 1 hour
  ● 6 hours        ← Default
  ○ 24 hours
  ○ 1 week
  ○ All time
```

## 🔍 Viewing Stream Details

1. Hover over any stream row to see a tooltip with key metrics
2. Click the **"📊 View"** button to open detailed view
3. See large displays of:
   - Message count
   - Stream size
   - Last message time
   - Full metadata

## 🔄 Refreshing Data

**Single PC Refresh:**
- Click **"Fetch Streams"** button on any PC card

**Refresh All:**
- Click **"🔄 Refresh All"** button at the top of the PC list

## 🗑️ Removing a PC

1. Click **"Delete"** button on the PC card
2. Confirm the deletion
3. The PC and its configuration will be removed

## 💡 Tips & Tricks

### Understanding Last Message Times
- `19.85s` = 19.85 seconds ago
- `1m7s` = 1 minute 7 seconds ago
- `1h47m12s` = 1 hour 47 minutes 12 seconds ago
- `19d16h23m8s` = 19 days 16 hours 23 minutes 8 seconds ago
- `never` = No messages received yet

### Identifying Active Streams
Streams with:
- **High message counts** = Actively used
- **Large sizes** = Storing significant data
- **Recent last messages** = Currently active
- **"never"** = Not yet in use or waiting for data

### Common Stream Names
- `PCMetrics_0`, `PCConfig_0` = Prism Central metrics and config
- `K8sMetrics_0`, `K8sConfig_0` = Kubernetes monitoring
- `EpsilonJobStream` = Job processing
- `ENSSendMail_0` = Email notifications
- `IPFIX-COLLECTOR-*` = Network traffic data
- `custom_metrics_job_*` = Custom metrics processing

## 🔧 Troubleshooting

### "Failed to create kubeconfig"
- **Solution**: Check PC IP address, username, and password
- Verify network connectivity to PC
- Ensure kubectl is installed on the server

### "cpaas-nats-box deployment not found"
- **Solution**: The NATS box deployment doesn't exist on this PC
- Contact your Prism Central administrator
- Check if the namespace `ntnx-ncm-datastore` exists

### "Timeout fetching streams"
- **Solution**: The pod may be starting up or unresponsive
- Wait a minute and try again
- Check pod status manually: `kubectl get pods -n ntnx-ncm-datastore`

### "No streams with activity in the last 6 hours"
- **Solution**: This is normal if streams are idle
- Change time filter to "All time" to see all streams
- Click **"View All X Streams"** button

## 📈 Monitoring Best Practices

1. **Set Appropriate Frequency**
   - For production: 5-10 minutes
   - For development: 1-2 minutes
   - For debugging: Manual refresh as needed

2. **Watch These Metrics**
   - Sudden drops in message counts (possible issue)
   - Streams stuck on old "last message" times (processing halted)
   - Rapidly growing sizes (potential memory issue)
   - Streams with "never" that should have data (configuration issue)

3. **Regular Checks**
   - Check daily for critical production PCs
   - Monitor after deployments or updates
   - Review weekly for trends and patterns

## 🎯 Common Use Cases

### Use Case 1: Health Check
**Goal**: Verify all streams are processing normally

1. Add PC to monitor
2. Fetch streams with "6 hours" filter
3. Check that expected streams are active
4. Look for any streams stuck on old timestamps

### Use Case 2: Debugging Stream Issues
**Goal**: Investigate why a stream isn't processing

1. Fetch streams with "All time" filter
2. Find the problematic stream
3. Click "📊 View" to see details
4. Check message count and last message time
5. Compare with other similar streams

### Use Case 3: Capacity Planning
**Goal**: Monitor stream growth over time

1. Set up multiple PCs
2. Fetch streams regularly
3. Track size increases
4. Identify streams growing rapidly
5. Plan for scaling if needed

### Use Case 4: Multi-Environment Comparison
**Goal**: Compare streams across Dev, QA, Prod

1. Add all environment PCs
2. Fetch streams from all
3. Compare stream counts and sizes
4. Identify differences or anomalies

## 📞 Support

For issues or questions:
1. Check the full README: `NATS_STREAM_MONITOR_README.md`
2. Review implementation details: `NATS_IMPLEMENTATION_SUMMARY.md`
3. Contact your Nutanix operations team

## 🎉 You're Ready!

You now know how to:
- ✅ Add Prism Central clusters
- ✅ Fetch and view NATS streams
- ✅ Filter streams by time
- ✅ View detailed stream information
- ✅ Troubleshoot common issues

Happy monitoring! 🚀
