# NATS Stream Monitor - Troubleshooting Guide

## Common Issues and Solutions

### 1. ❌ "cpaas-nats-box deployment not found"

**Problem:** The NATS box deployment doesn't exist in the `ntnx-ncm-datastore` namespace on the target Prism Central.

**Root Causes:**
- NATS is not installed on this PC cluster
- The namespace `ntnx-ncm-datastore` doesn't exist
- The deployment was removed or never created
- This PC doesn't have NCM (Nutanix Cloud Manager) installed

**Solution Steps:**

#### Step 1: Verify the namespace exists
```bash
kubectl get namespace ntnx-ncm-datastore --kubeconfig=/path/to/kubeconfig
```

If the namespace doesn't exist, this PC likely doesn't have NCM installed.

#### Step 2: Check for NATS-related deployments
```bash
kubectl get deploy -n ntnx-ncm-datastore --kubeconfig=/path/to/kubeconfig
```

Look for `cpaas-nats-box` in the list. If it's missing but other deployments exist, NATS may need to be installed.

#### Step 3: Check for existing NATS pods
```bash
kubectl get pods -n ntnx-ncm-datastore --kubeconfig=/path/to/kubeconfig | grep -i nats
```

If you see NATS-related pods but not the deployment, there may be a configuration issue.

#### Step 4: Verify PC version and NCM installation
- Check if this PC has NCM services enabled
- Verify the PC version supports NATS monitoring
- Contact Nutanix support if NATS should be present but isn't

#### Step 5: Alternative - Use a different PC
If NATS is not available on this PC, try adding a different Prism Central cluster that has NCM fully configured.

---

### 2. ⏱️ "Timeout waiting for pod"

**Problem:** The pod is taking too long to start or become ready.

**Root Causes:**
- Cluster is under heavy load
- Pod is pulling large container images
- Resource constraints (CPU/memory)
- Network issues preventing image pull

**Solution Steps:**

#### Step 1: Check pod status manually
```bash
kubectl get pods -n ntnx-ncm-datastore --kubeconfig=/path/to/kubeconfig
```

Look for the `cpaas-nats-box-*` pod and check its status (Pending, Running, Error, etc.)

#### Step 2: Describe the pod for details
```bash
kubectl describe pod <pod-name> -n ntnx-ncm-datastore --kubeconfig=/path/to/kubeconfig
```

Check the Events section for error messages.

#### Step 3: Check pod logs
```bash
kubectl logs <pod-name> -n ntnx-ncm-datastore --kubeconfig=/path/to/kubeconfig
```

#### Step 4: Wait and retry
Sometimes the pod just needs more time. Wait 1-2 minutes and try fetching streams again.

---

### 3. 🔑 "Failed to create kubeconfig"

**Problem:** Cannot create or access the kubeconfig file for the PC.

**Root Causes:**
- Incorrect PC IP address
- Wrong username or password
- Network connectivity issues
- kubectl not installed or not in PATH

**Solution Steps:**

#### Step 1: Verify credentials
- Double-check the PC IP address
- Verify username (default: `nutanix`)
- Verify password (default: `nutanix/4u`)

#### Step 2: Test network connectivity
```bash
ping <pc-ip>
curl -k https://<pc-ip>:9440
```

#### Step 3: Verify kubectl is installed
```bash
kubectl version --client
```

If not installed, install kubectl:
```bash
# On Ubuntu/Debian
sudo apt-get install kubectl

# On RHEL/CentOS
sudo yum install kubectl
```

#### Step 4: Try manual kubeconfig creation
```bash
kubectl config set-cluster pc-test \
  --server=https://<pc-ip>:9440 \
  --insecure-skip-tls-verify=true

kubectl config set-credentials nutanix \
  --username=nutanix \
  --password=nutanix/4u

kubectl config set-context pc-test \
  --cluster=pc-test \
  --user=nutanix

kubectl config use-context pc-test
```

---

### 4. 🚫 "No pod found after scaling"

**Problem:** The deployment scaled successfully but no pod was found.

**Root Causes:**
- Pod label selector is incorrect
- Pod is using different labels than expected
- Deployment has no replicas configured

**Solution Steps:**

#### Step 1: List all pods in the namespace
```bash
kubectl get pods -n ntnx-ncm-datastore --kubeconfig=/path/to/kubeconfig
```

#### Step 2: Check deployment details
```bash
kubectl get deploy cpaas-nats-box -n ntnx-ncm-datastore -o yaml --kubeconfig=/path/to/kubeconfig
```

Look at the `selector.matchLabels` section to see what labels the pods should have.

#### Step 3: Try accessing by pod name directly
If you see a pod with "nats-box" or "cpaas-nats" in its name, note the full pod name and manually test:
```bash
kubectl exec -ti -n ntnx-ncm-datastore <pod-name> --kubeconfig=/path/to/kubeconfig -- nats stream ls
```

---

### 5. 🔌 "Command failed: connection refused"

**Problem:** kubectl cannot connect to the Kubernetes API server.

**Root Causes:**
- PC API server is down
- Firewall blocking port 9440
- Invalid kubeconfig
- PC is not responding

**Solution Steps:**

#### Step 1: Test PC availability
```bash
curl -k https://<pc-ip>:9440/api/nutanix/v3/users/me
```

#### Step 2: Check firewall rules
Ensure port 9440 (HTTPS) is open between your server and the PC.

#### Step 3: Verify PC health
- Log in to PC UI at `https://<pc-ip>:9440`
- Check PC health status
- Verify API services are running

#### Step 4: Regenerate kubeconfig
Delete the PC from the NATS Stream Monitor and add it again to regenerate the kubeconfig.

---

### 6. 📊 "No streams with activity in the last 6 hours"

**Problem:** No streams are shown in the filtered view.

**Root Causes:**
- Streams are genuinely idle (no recent activity)
- System is not generating any metrics
- Time filter is too restrictive

**Solution Steps:**

#### Step 1: Change the time filter
Use the dropdown to select "All time" to see all streams regardless of activity.

#### Step 2: Click "View All Streams"
This button appears when streams are filtered out - click it to see the complete list.

#### Step 3: Check for stream activity
Look at the "Last Message" column. If all streams show "never" or very old timestamps, the system may not be generating data.

#### Step 4: Verify NATS is functioning
Check PC logs or NATS status to ensure the messaging system is working properly.

---

## Diagnostic Information

### Useful kubectl Commands

**List all namespaces:**
```bash
kubectl get namespaces --kubeconfig=/path/to/kubeconfig
```

**List all deployments in namespace:**
```bash
kubectl get deploy -n ntnx-ncm-datastore --kubeconfig=/path/to/kubeconfig
```

**List all pods with details:**
```bash
kubectl get pods -n ntnx-ncm-datastore -o wide --kubeconfig=/path/to/kubeconfig
```

**Get pod events:**
```bash
kubectl get events -n ntnx-ncm-datastore --sort-by='.lastTimestamp' --kubeconfig=/path/to/kubeconfig
```

**Execute command in pod:**
```bash
kubectl exec -ti -n ntnx-ncm-datastore <pod-name> --kubeconfig=/path/to/kubeconfig -- <command>
```

**Test NATS stream command:**
```bash
kubectl exec -ti -n ntnx-ncm-datastore <pod-name> --kubeconfig=/path/to/kubeconfig -- nats stream ls
```

---

## Enhanced Error Messages

As of the latest update, the NATS Stream Monitor provides enhanced error messages that include:

1. **Primary Error**: The main issue (e.g., "deployment not found")
2. **Diagnostics**: Additional information discovered during troubleshooting:
   - Namespace existence check
   - List of available deployments
   - NATS-related pods found
3. **Troubleshooting Tips**: Inline suggestions for resolving the issue

**Example Enhanced Error:**
```
❌ cpaas-nats-box deployment not found in namespace ntnx-ncm-datastore

📊 Diagnostics:
• Available deployments: ncm-api-server, ncm-controller, ncm-scheduler
• Found NATS-related pods: pod/nats-operator-7d8f6b5c9d-xkj2m

💡 Troubleshooting Tips:
• Verify this PC has NATS installed in the ntnx-ncm-datastore namespace
• Check if the deployment exists: kubectl get deploy -n ntnx-ncm-datastore
• Contact your Prism Central administrator if NATS is not installed
```

---

## Getting Help

### Check Application Logs
The Flask application logs contain detailed information about API calls and errors:

```bash
tail -f /home/mohan.as1/projects/snapshot_test/logs/ops/app.log
```

### View Specific PC Data
Stream data is stored in JSON files:

```bash
cat /home/mohan.as1/projects/snapshot_test/data/nats_streams/<pc_ip>_streams.json
```

### PC Configuration
View all configured PCs:

```bash
cat /home/mohan.as1/projects/snapshot_test/data/nats_streams/pc_configs.json
```

### Kubeconfig Files
Kubeconfig files are stored here:

```bash
ls -la /home/mohan.as1/projects/snapshot_test/kubeconfigs/
```

---

## Prevention Tips

1. **Verify Before Adding**: Test PC connectivity and credentials before adding to the monitor
2. **Check Requirements**: Ensure the PC has NCM installed and NATS deployed
3. **Network Access**: Confirm network connectivity to PC on port 9440
4. **Regular Updates**: Keep kubectl and other dependencies up to date
5. **Monitor Logs**: Regularly check application logs for issues

---

## Contact Support

If you encounter issues not covered in this guide:

1. Collect diagnostic information using the commands above
2. Check the application logs for detailed error messages
3. Review the PC health status in the PC UI
4. Contact your Nutanix administrator or support team

For questions about the NATS Stream Monitor application:
- Review `NATS_STREAM_MONITOR_README.md` for feature documentation
- Check `NATS_QUICK_START.md` for usage guide
- Review `NATS_IMPLEMENTATION_SUMMARY.md` for technical details
