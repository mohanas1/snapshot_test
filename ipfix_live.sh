#!/bin/bash -u
#
# ipfix_live.sh - Shell-based live traffic generator between VMs
# 
# Creates real TCP and UDP sessions between VMs using native shell tools
# (nc, ncat, socat) instead of Python paramiko.
#
# Usage:
#   ./ipfix_live.sh --vm-ips "10.37.53.39,10.37.49.190" --duration 30
#   ./ipfix_live.sh --vm-ips "10.37.53.39,10.37.49.190" --proto tcp --ports "80,443" --mode unique_vms
#

# Debug mode - DISABLED (issue fixed)
# export PS4='+(${BASH_SOURCE}:${LINENO}): ${FUNCNAME[0]:+${FUNCNAME[0]}(): }'
# set -x  # Uncomment to debug execution

set -euo pipefail

# ============================================================================
# DEFAULT CONFIGURATION
# ============================================================================

DEFAULT_PORTS="80,443,8080,22,3389,5201"
DEFAULT_PROTO="both"
DEFAULT_DURATION=10
DEFAULT_MODE="unique_vms"
DEFAULT_PAYLOAD_SIZE=1400
DEFAULT_USERNAME="nutanix"
DEFAULT_PASSWORD="nutanix/4u"
DEFAULT_CVM_USERNAME="nutanix"
DEFAULT_CVM_PASSWORD="nutanix/4u"

# Thread control
MAX_PARALLEL=10

# Rate limiting (flows per second, 0 = unlimited)
RATE_LIMIT=0

# Keep-alive mode
KEEP_ALIVE=false
KEEPALIVE_INTERVAL=60

# Loop mode
LOOP_COUNT=1
LOOP_INTERVAL=10

# Output
LOG_FILE=""
VERBOSE=false

# VM credentials
VM_USERNAME="$DEFAULT_USERNAME"
VM_PASSWORD="$DEFAULT_PASSWORD"
CVM_USERNAME="$DEFAULT_CVM_USERNAME"
CVM_PASSWORD="$DEFAULT_CVM_PASSWORD"

# ============================================================================
# COLOR OUTPUT
# ============================================================================

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

log() {
    local timestamp
    timestamp=$(date '+%Y-%m-%d %H:%M:%S')
    echo -e "${BLUE}[$timestamp]${NC} $*"
    [[ -n "$LOG_FILE" ]] && echo "[$timestamp] $*" >> "$LOG_FILE" || true
}

log_success() {
    local timestamp
    timestamp=$(date '+%Y-%m-%d %H:%M:%S')
    echo -e "${GREEN}[$timestamp] ✓${NC} $*"
    [[ -n "$LOG_FILE" ]] && echo "[$timestamp] ✓ $*" >> "$LOG_FILE" || true
}

log_error() {
    local timestamp
    timestamp=$(date '+%Y-%m-%d %H:%M:%S')
    echo -e "${RED}[$timestamp] ✗${NC} $*" >&2
    [[ -n "$LOG_FILE" ]] && echo "[$timestamp] ✗ $*" >> "$LOG_FILE" || true
}

log_warn() {
    local timestamp
    timestamp=$(date '+%Y-%m-%d %H:%M:%S')
    echo -e "${YELLOW}[$timestamp] ⚠${NC} $*"
    [[ -n "$LOG_FILE" ]] && echo "[$timestamp] ⚠ $*" >> "$LOG_FILE" || true
}

# ============================================================================
# USAGE
# ============================================================================

usage() {
    cat << EOF
Usage: $0 [OPTIONS]

Create live TCP/UDP traffic between VMs for IPFIX flow testing.

Required:
  --vm-ips IPS          Comma-separated list of VM IPs (e.g., "10.1.2.3,10.1.2.4")

Optional:
  --ports PORTS         Destination ports (default: $DEFAULT_PORTS)
  --proto PROTO         Protocol: tcp, udp, or both (default: $DEFAULT_PROTO)
  --duration SEC        Duration of each flow in seconds (default: $DEFAULT_DURATION)
  --mode MODE           Traffic pattern mode (default: $DEFAULT_MODE)
                        Options: sequential, unique_vms, fan_out, fan_in, spread,
                                 first_to_all, all_to_first, nn
  --parallel N          Max concurrent flows (default: $MAX_PARALLEL)
  --rate N              Rate limit in flows/sec (0=unlimited, default: $RATE_LIMIT)
  
  --keep-alive          Keep flows alive and refresh periodically
  --keepalive-interval  Seconds between refreshes (default: $KEEPALIVE_INTERVAL)
  --loop-count N        Repeat injection N times (default: $LOOP_COUNT)
  --loop-interval SEC   Seconds between loops (default: $LOOP_INTERVAL)
  
  --vm-user USER        VM SSH username (default: $DEFAULT_USERNAME)
  --vm-pass PASS        VM SSH password (default: $DEFAULT_PASSWORD)
  --cvm-user USER       CVM SSH username (default: $DEFAULT_CVM_USERNAME)
  --cvm-pass PASS       CVM SSH password (default: $DEFAULT_CVM_PASSWORD)
  
  --log FILE            Log to file
  --verbose             Verbose output
  -h, --help            Show this help

Examples:
  # Basic traffic between two VMs
  $0 --vm-ips "10.37.53.39,10.37.49.190" --duration 30
  
  # TCP traffic on specific ports with keep-alive
  $0 --vm-ips "10.37.53.39,10.37.49.190" --proto tcp --ports "80,443" --keep-alive
  
  # Fan-out pattern with rate limiting
  $0 --vm-ips "10.1.2.3,10.1.2.4,10.1.2.5" --mode fan_out --rate 5
  
  # Loop mode: 5 cycles with 20s gap
  $0 --vm-ips "10.37.53.39,10.37.49.190" --loop-count 5 --loop-interval 20

EOF
    exit 0
}

# ============================================================================
# ARGUMENT PARSING
# ============================================================================

VM_IPS=""
PORTS="$DEFAULT_PORTS"
PROTO="$DEFAULT_PROTO"
DURATION="$DEFAULT_DURATION"
MODE="$DEFAULT_MODE"
PARALLEL="$MAX_PARALLEL"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --vm-ips)
            VM_IPS="$2"
            shift 2
            ;;
        --ports)
            PORTS="$2"
            shift 2
            ;;
        --proto)
            PROTO="$2"
            shift 2
            ;;
        --duration)
            DURATION="$2"
            shift 2
            ;;
        --mode)
            MODE="$2"
            shift 2
            ;;
        --parallel)
            PARALLEL="$2"
            shift 2
            ;;
        --rate)
            RATE_LIMIT="$2"
            shift 2
            ;;
        --keep-alive)
            KEEP_ALIVE=true
            shift
            ;;
        --keepalive-interval)
            KEEPALIVE_INTERVAL="$2"
            shift 2
            ;;
        --loop-count)
            LOOP_COUNT="$2"
            shift 2
            ;;
        --loop-interval)
            LOOP_INTERVAL="$2"
            shift 2
            ;;
        --vm-user)
            VM_USERNAME="$2"
            shift 2
            ;;
        --vm-pass)
            VM_PASSWORD="$2"
            shift 2
            ;;
        --cvm-user)
            CVM_USERNAME="$2"
            shift 2
            ;;
        --cvm-pass)
            CVM_PASSWORD="$2"
            shift 2
            ;;
        --log)
            LOG_FILE="$2"
            shift 2
            ;;
        --verbose)
            VERBOSE=true
            shift
            ;;
        -h|--help)
            usage
            ;;
        *)
            log_error "Unknown option: $1"
            usage
            ;;
    esac
done

# ============================================================================
# VALIDATION
# ============================================================================

if [[ -z "$VM_IPS" ]]; then
    log_error "Missing required --vm-ips argument"
    usage
fi

# Convert comma-separated to array
IFS=',' read -ra VM_IP_ARRAY <<< "$VM_IPS"
IFS=',' read -ra PORT_ARRAY <<< "$PORTS"

VM_COUNT=${#VM_IP_ARRAY[@]}
PORT_COUNT=${#PORT_ARRAY[@]}

if [[ $VM_COUNT -lt 2 ]]; then
    log_error "Need at least 2 VMs for traffic generation"
    exit 1
fi

log "Configuration:"
log "  VMs: $VM_COUNT (${VM_IP_ARRAY[*]})"
log "  Ports: $PORT_COUNT (${PORT_ARRAY[*]})"
log "  Protocol: $PROTO"
log "  Duration: ${DURATION}s per flow"
log "  Mode: $MODE"
log "  Parallel: $PARALLEL concurrent flows"
log "  Rate limit: $([[ $RATE_LIMIT -eq 0 ]] && echo "unlimited" || echo "$RATE_LIMIT flows/sec")"
log "  Keep-alive: $KEEP_ALIVE"
[[ "$KEEP_ALIVE" == "true" ]] && log "  Keep-alive interval: ${KEEPALIVE_INTERVAL}s"
[[ $LOOP_COUNT -gt 1 ]] && log "  Loop count: $LOOP_COUNT (${LOOP_INTERVAL}s interval)"
log "  VM Username: $VM_USERNAME"
echo

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

# Check if sshpass is available
check_sshpass() {
    if ! command -v sshpass &> /dev/null; then
        log_error "sshpass not found. Install with: sudo yum install -y sshpass"
        exit 1
    fi
}

# SSH command wrapper with password
ssh_exec() {
    local host="$1"
    local user="$2"
    local pass="$3"
    local cmd="$4"
    local timeout="${5:-10}"
    
    sshpass -p "$pass" ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
        -o LogLevel=ERROR -o ConnectTimeout="$timeout" \
        "$user@$host" "$cmd" 2>/dev/null
}

# Check VM connectivity
check_vm() {
    local vm_ip="$1"
    echo "DEBUG: check_vm() entered for $vm_ip" >&2
    
    # Quick ping check first (1 second timeout)
    echo "DEBUG: Starting ping test for $vm_ip" >&2
    if ! timeout 2 ping -c 1 -W 1 "$vm_ip" &>/dev/null; then
        echo "DEBUG: Ping failed for $vm_ip" >&2
        [[ "$VERBOSE" == "true" ]] && log_warn "VM $vm_ip: not pingable"
        return 1
    fi
    echo "DEBUG: Ping succeeded for $vm_ip" >&2
    
    # Then try SSH with short timeout (3 seconds)
    echo "DEBUG: Starting SSH test for $vm_ip as $VM_USERNAME" >&2
    if ! ssh_exec "$vm_ip" "$VM_USERNAME" "$VM_PASSWORD" "echo 'OK'" 3 &>/dev/null; then
        echo "DEBUG: SSH failed for $vm_ip" >&2
        [[ "$VERBOSE" == "true" ]] && log_warn "VM $vm_ip: SSH failed"
        return 1
    fi
    echo "DEBUG: SSH succeeded for $vm_ip" >&2
    return 0
}

# Generate random payload
generate_payload() {
    local size="$1"
    head -c "$size" /dev/urandom | base64 | head -c "$size"
}

# ============================================================================
# TRAFFIC GENERATION FUNCTIONS
# ============================================================================

# Start TCP server on destination VM
start_tcp_server() {
    local dst_ip="$1"
    local port="$2"
    local duration="$3"
    
    local cmd="timeout ${duration} nc -l -p $port > /dev/null 2>&1 &"
    ssh_exec "$dst_ip" "$VM_USERNAME" "$VM_PASSWORD" "$cmd" 5
}

# Start UDP server on destination VM
start_udp_server() {
    local dst_ip="$1"
    local port="$2"
    local duration="$3"
    
    local cmd="timeout ${duration} nc -u -l -p $port > /dev/null 2>&1 &"
    ssh_exec "$dst_ip" "$VM_USERNAME" "$VM_PASSWORD" "$cmd" 5
}

# Send TCP traffic from source to destination
send_tcp_traffic() {
    local src_ip="$1"
    local dst_ip="$2"
    local port="$3"
    local duration="$4"
    local payload_size="${5:-$DEFAULT_PAYLOAD_SIZE}"
    
    local payload
    payload=$(generate_payload "$payload_size")
    
    # Use timeout with nc to send data
    local cmd="timeout ${duration} bash -c 'while true; do echo \"$payload\" | nc -w 1 $dst_ip $port 2>/dev/null || break; sleep 0.1; done' &"
    ssh_exec "$src_ip" "$VM_USERNAME" "$VM_PASSWORD" "$cmd" 5
}

# Send UDP traffic from source to destination
send_udp_traffic() {
    local src_ip="$1"
    local dst_ip="$2"
    local port="$3"
    local duration="$4"
    local payload_size="${5:-$DEFAULT_PAYLOAD_SIZE}"
    
    local payload
    payload=$(generate_payload "$payload_size")
    
    # Use timeout with nc to send UDP data
    local cmd="timeout ${duration} bash -c 'while true; do echo \"$payload\" | nc -u -w 1 $dst_ip $port 2>/dev/null || break; sleep 0.1; done' &"
    ssh_exec "$src_ip" "$VM_USERNAME" "$VM_PASSWORD" "$cmd" 5
}

# Execute a single flow
execute_flow() {
    local src_ip="$1"
    local dst_ip="$2"
    local proto="$3"
    local port="$4"
    local duration="$5"
    
    local flow_id="${src_ip}:${dst_ip}:${proto}:${port}"
    
    $VERBOSE && log "Starting flow: $flow_id (${duration}s)"
    
    # Start server on destination
    if [[ "$proto" == "tcp" ]]; then
        start_tcp_server "$dst_ip" "$port" "$duration"
        sleep 0.5  # Give server time to start
        send_tcp_traffic "$src_ip" "$dst_ip" "$port" "$duration"
    elif [[ "$proto" == "udp" ]]; then
        start_udp_server "$dst_ip" "$port" "$duration"
        sleep 0.5
        send_udp_traffic "$src_ip" "$dst_ip" "$port" "$duration"
    else
        log_error "Unknown protocol: $proto"
        return 1
    fi
    
    $VERBOSE && log_success "Flow started: $flow_id"
    return 0
}

# ============================================================================
# TRAFFIC PATTERNS / MODES
# ============================================================================

# Generate job list based on mode
generate_jobs() {
    local mode="$1"
    local -a jobs=()
    
    case "$mode" in
        sequential|unique_vms)
            # Pair VMs sequentially
            local idx=0
            for src_ip in "${VM_IP_ARRAY[@]}"; do
                for dst_ip in "${VM_IP_ARRAY[@]}"; do
                    [[ "$src_ip" == "$dst_ip" ]] && continue
                    
                    for port in "${PORT_ARRAY[@]}"; do
                        if [[ "$PROTO" == "both" ]] || [[ "$PROTO" == "tcp" ]]; then
                            jobs+=("$src_ip:$dst_ip:tcp:$port")
                        fi
                        if [[ "$PROTO" == "both" ]] || [[ "$PROTO" == "udp" ]]; then
                            jobs+=("$src_ip:$dst_ip:udp:$port")
                        fi
                    done
                    
                    # In unique_vms, pair once and move to next pair
                    [[ "$mode" == "unique_vms" ]] && break
                done
            done
            ;;
            
        fan_out)
            # First VM sends to all others
            local src_ip="${VM_IP_ARRAY[0]}"
            for dst_ip in "${VM_IP_ARRAY[@]:1}"; do
                for port in "${PORT_ARRAY[@]}"; do
                    if [[ "$PROTO" == "both" ]] || [[ "$PROTO" == "tcp" ]]; then
                        jobs+=("$src_ip:$dst_ip:tcp:$port")
                    fi
                    if [[ "$PROTO" == "both" ]] || [[ "$PROTO" == "udp" ]]; then
                        jobs+=("$src_ip:$dst_ip:udp:$port")
                    fi
                done
            done
            ;;
            
        fan_in)
            # All VMs send to first VM
            local dst_ip="${VM_IP_ARRAY[0]}"
            for src_ip in "${VM_IP_ARRAY[@]:1}"; do
                for port in "${PORT_ARRAY[@]}"; do
                    if [[ "$PROTO" == "both" ]] || [[ "$PROTO" == "tcp" ]]; then
                        jobs+=("$src_ip:$dst_ip:tcp:$port")
                    fi
                    if [[ "$PROTO" == "both" ]] || [[ "$PROTO" == "udp" ]]; then
                        jobs+=("$src_ip:$dst_ip:udp:$port")
                    fi
                done
            done
            ;;
            
        first_to_all)
            # First IP sends to all others on all ports
            local src_ip="${VM_IP_ARRAY[0]}"
            for dst_ip in "${VM_IP_ARRAY[@]:1}"; do
                for port in "${PORT_ARRAY[@]}"; do
                    if [[ "$PROTO" == "both" ]] || [[ "$PROTO" == "tcp" ]]; then
                        jobs+=("$src_ip:$dst_ip:tcp:$port")
                    fi
                    if [[ "$PROTO" == "both" ]] || [[ "$PROTO" == "udp" ]]; then
                        jobs+=("$src_ip:$dst_ip:udp:$port")
                    fi
                done
            done
            ;;
            
        all_to_first)
            # All IPs send to first on all ports
            local dst_ip="${VM_IP_ARRAY[0]}"
            for src_ip in "${VM_IP_ARRAY[@]:1}"; do
                for port in "${PORT_ARRAY[@]}"; do
                    if [[ "$PROTO" == "both" ]] || [[ "$PROTO" == "tcp" ]]; then
                        jobs+=("$src_ip:$dst_ip:tcp:$port")
                    fi
                    if [[ "$PROTO" == "both" ]] || [[ "$PROTO" == "udp" ]]; then
                        jobs+=("$src_ip:$dst_ip:udp:$port")
                    fi
                done
            done
            ;;
            
        nn)
            # N×N: all sources to all destinations, all ports
            for src_ip in "${VM_IP_ARRAY[@]}"; do
                for dst_ip in "${VM_IP_ARRAY[@]}"; do
                    [[ "$src_ip" == "$dst_ip" ]] && continue
                    
                    for port in "${PORT_ARRAY[@]}"; do
                        if [[ "$PROTO" == "both" ]] || [[ "$PROTO" == "tcp" ]]; then
                            jobs+=("$src_ip:$dst_ip:tcp:$port")
                        fi
                        if [[ "$PROTO" == "both" ]] || [[ "$PROTO" == "udp" ]]; then
                            jobs+=("$src_ip:$dst_ip:udp:$port")
                        fi
                    done
                done
            done
            ;;
            
        spread|*)
            # Default: all combinations
            for src_ip in "${VM_IP_ARRAY[@]}"; do
                for dst_ip in "${VM_IP_ARRAY[@]}"; do
                    [[ "$src_ip" == "$dst_ip" ]] && continue
                    
                    for port in "${PORT_ARRAY[@]}"; do
                        if [[ "$PROTO" == "both" ]] || [[ "$PROTO" == "tcp" ]]; then
                            jobs+=("$src_ip:$dst_ip:tcp:$port")
                        fi
                        if [[ "$PROTO" == "both" ]] || [[ "$PROTO" == "udp" ]]; then
                            jobs+=("$src_ip:$dst_ip:udp:$port")
                        fi
                    done
                done
            done
            ;;
    esac
    
    printf '%s\n' "${jobs[@]}"
}

# ============================================================================
# MAIN EXECUTION
# ============================================================================

main() {
    local start_time
    start_time=$(date +%s)
    
    # Pre-flight checks
    log "Checking if sshpass is installed..."
    check_sshpass
    log_success "sshpass found"
    
    echo
    log "Pre-flight: Checking VM connectivity (${#VM_IP_ARRAY[@]} VMs)..."
    log "This may take a few seconds per VM..."
    echo
    
    local reachable_vms=()
    local vm_num=0
    
    for vm_ip in "${VM_IP_ARRAY[@]}"; do
        vm_num=$((vm_num + 1))
        
        log "[$vm_num/${#VM_IP_ARRAY[@]}] Testing VM $vm_ip..."
        
        if check_vm "$vm_ip"; then
            log_success "VM $vm_ip: reachable ✓"
            reachable_vms+=("$vm_ip")
        else
            log_warn "VM $vm_ip: unreachable, skipping ✗"
        fi
    done
    echo
    
    if [[ ${#reachable_vms[@]} -lt 2 ]]; then
        log_error "Need at least 2 reachable VMs, found ${#reachable_vms[@]}"
        exit 1
    fi
    
    # Update VM array to only reachable VMs
    VM_IP_ARRAY=("${reachable_vms[@]}")
    VM_COUNT=${#VM_IP_ARRAY[@]}
    
    log "Using $VM_COUNT reachable VMs"
    echo
    
    # Generate jobs based on mode
    log "Generating flow jobs (mode: $MODE)..."
    local -a jobs
    mapfile -t jobs < <(generate_jobs "$MODE")
    local job_count=${#jobs[@]}
    
    log "Generated $job_count flow job(s)"
    echo
    
    # Execute flows
    log "Starting flow execution (parallel: $PARALLEL)..."
    local completed=0
    local failed=0
    local active=0
    
    for job in "${jobs[@]}"; do
        # Parse job
        IFS=':' read -r src_ip dst_ip proto port <<< "$job"
        
        # Rate limiting
        if [[ $RATE_LIMIT -gt 0 ]]; then
            # Simple rate limiting: sleep between flows
            local delay
            delay=$(awk "BEGIN {print 1.0 / $RATE_LIMIT}")
            sleep "$delay"
        fi
        
        # Parallel control
        while [[ $active -ge $PARALLEL ]]; do
            # Wait for a slot
            sleep 0.1
            # Count background jobs
            active=$(jobs -r | wc -l)
        done
        
        # Execute flow in background
        (
            if execute_flow "$src_ip" "$dst_ip" "$proto" "$port" "$DURATION"; then
                exit 0
            else
                exit 1
            fi
        ) &
        
        active=$((active + 1))
        completed=$((completed + 1))
        
        # Progress
        if [[ $((completed % 10)) -eq 0 ]]; then
            log "Progress: $completed/$job_count flows started"
        fi
    done
    
    # Wait for all flows to complete
    log "Waiting for all flows to complete..."
    wait
    
    local end_time
    end_time=$(date +%s)
    local elapsed=$((end_time - start_time))
    
    echo
    log_success "All flows completed"
    log "Summary:"
    log "  Total jobs: $job_count"
    log "  Duration: ${elapsed}s"
    log "  Average rate: $(awk "BEGIN {print $job_count / $elapsed}")  flows/sec"
    echo
    
    # Loop mode
    if [[ $LOOP_COUNT -gt 1 ]]; then
        for ((loop=2; loop<=LOOP_COUNT; loop++)); do
            log "Loop $loop/$LOOP_COUNT - Waiting ${LOOP_INTERVAL}s..."
            sleep "$LOOP_INTERVAL"
            
            log "Loop $loop/$LOOP_COUNT - Starting flows..."
            completed=0
            for job in "${jobs[@]}"; do
                IFS=':' read -r src_ip dst_ip proto port <<< "$job"
                
                while [[ $active -ge $PARALLEL ]]; do
                    sleep 0.1
                    active=$(jobs -r | wc -l)
                done
                
                execute_flow "$src_ip" "$dst_ip" "$proto" "$port" "$DURATION" &
                active=$((active + 1))
                completed=$((completed + 1))
            done
            
            wait
            log_success "Loop $loop/$LOOP_COUNT completed"
        done
    fi
    
    log_success "ipfix_live.sh execution completed successfully"
}

# ============================================================================
# ENTRY POINT
# ============================================================================

trap 'log_warn "Interrupted, cleaning up..."; exit 130' INT TERM

main "$@"
