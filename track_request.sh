#!/bin/bash
# track_request.sh - Track a request UUID through all logs
#
# Usage: ./track_request.sh <REQUEST_UUID> [log_dir]

REQUEST_UUID="$1"
LOG_DIR="${2:-/home/mohan.as1/projects/snapshot_test/del}"

if [ -z "$REQUEST_UUID" ]; then
    echo "Usage: $0 <REQUEST_UUID> [log_dir]"
    echo ""
    echo "Example:"
    echo "  $0 97bb7dd3-5abf-4397-774d-d0cf0ef57ba8"
    exit 1
fi

if [ ! -d "$LOG_DIR" ]; then
    echo "Error: Log directory not found: $LOG_DIR"
    exit 1
fi

echo "========================================================"
echo "  Request Tracking Report"
echo "========================================================"
echo "Request UUID: $REQUEST_UUID"
echo "Log Directory: $LOG_DIR"
echo "Timestamp: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "========================================================"
echo ""

cd "$LOG_DIR"

# Track across all logs with enriched output
FOUND=0

for log in *.log; do
    if ! [ -f "$log" ]; then
        continue
    fi
    
    MATCHES=$(grep -c "$REQUEST_UUID" "$log" 2>/dev/null || echo "0")
    
    if [ "$MATCHES" -gt 0 ]; then
        FOUND=1
        echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
        echo "📄 $log ($MATCHES matches)"
        echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
        echo ""
        
        # Extract and format matches
        grep "$REQUEST_UUID" "$log" | while IFS= read -r line; do
            # Try to parse as JSON
            PARSED=$(echo "$line" | sed 's/\\u001b\[[0-9;]*m//g' | jq -r '
              if type == "object" then
                "[\(.level // "LOG")] \(.ts // .timestamp // "UNKNOWN-TIME") - \(.msg // "no message")\n" +
                "  Pipeline: \(.["pipeline-name"] // "N/A")\n" +
                "  Worker: \(.["worker-name"] // "N/A")\n" +
                "  Subject: \(.subject // "N/A")\n" +
                (if .entity_count then "  Entities: \(.entity_count)\n" else "" end) +
                (if .duration then "  Duration: \(.duration)s\n" else "" end) +
                (if .["duration in seconds"] then "  Duration: \(.["duration in seconds"])s\n" else "" end) +
                (if .rootNodes then "  Graph: \(.rootNodes) roots, \(.childNodes) children, \(.edges) edges\n" else "" end) +
                (if .error then "  ⚠️  Error: \(.error)\n" else "" end)
              else
                .
              end
            ' 2>/dev/null)
            
            if [ $? -eq 0 ] && [ -n "$PARSED" ]; then
                echo "$PARSED"
            else
                # Fallback: show raw line
                echo "$line"
            fi
            echo ""
        done
        
        echo ""
    fi
done

echo "========================================================"
if [ "$FOUND" -eq 0 ]; then
    echo "⚠️  No matches found for Request UUID: $REQUEST_UUID"
    echo ""
    echo "Tips:"
    echo "  - Verify the UUID is correct"
    echo "  - Check if logs are from the correct time period"
    echo "  - Try searching for partial UUID (first 8 chars)"
else
    echo "✓ Request tracking complete"
    echo ""
    
    # Summary
    echo "📊 Summary:"
    echo "  - Logs with matches: $(find . -maxdepth 1 -name "*.log" -exec grep -l "$REQUEST_UUID" {} \; 2>/dev/null | wc -l)"
    echo "  - Total matches: $(grep -h "$REQUEST_UUID" *.log 2>/dev/null | wc -l)"
    
    # Extract key metrics
    ENTITY_COUNT=$(grep "$REQUEST_UUID" *.log 2>/dev/null | grep -oP '"entity_count":\d+' | head -1 | cut -d':' -f2)
    DURATION=$(grep "$REQUEST_UUID" *.log 2>/dev/null | grep -oP '"duration in seconds":[0-9.]+' | head -1 | cut -d':' -f2)
    STATUS=$(grep "$REQUEST_UUID" *.log 2>/dev/null | grep -oP '"level":"[A-Z]+"' | tail -1 | cut -d'"' -f4)
    
    if [ -n "$ENTITY_COUNT" ]; then
        echo "  - Entities processed: $ENTITY_COUNT"
    fi
    if [ -n "$DURATION" ]; then
        echo "  - Processing duration: ${DURATION}s"
    fi
    if [ -n "$STATUS" ]; then
        echo "  - Final status: $STATUS"
    fi
fi
echo "========================================================"
