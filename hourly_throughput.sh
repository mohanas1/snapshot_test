#!/bin/bash
# hourly_throughput.sh - Generate hourly throughput report
#
# Usage: ./hourly_throughput.sh [log_file]

LOG_FILE="${1:-/home/mohan.as1/projects/snapshot_test/del/dcis.log}"

if [ ! -f "$LOG_FILE" ]; then
    echo "Error: Log file not found: $LOG_FILE"
    exit 1
fi

echo "========================================================"
echo "  Hourly Throughput Report"
echo "========================================================"
echo "Log File: $LOG_FILE"
echo "Generated: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "========================================================"
echo ""

# Create temporary file for processing
TEMP_FILE=$(mktemp)

# Extract successful ingestion logs with timestamps
grep "Successfully ingested" "$LOG_FILE" | while read line; do
    TIMESTAMP=$(echo "$line" | grep -oP '"timestamp":"[^"]*"' | cut -d'"' -f4)
    REQUEST_ID=$(echo "$line" | grep -oP '"request_id":"[^"]*"' | cut -d'"' -f4)
    
    if [ -n "$TIMESTAMP" ] && [ -n "$REQUEST_ID" ]; then
        # Extract hour (YYYY-MM-DDTHH:00)
        HOUR=$(echo "$TIMESTAMP" | cut -d'T' -f1-2 | cut -d':' -f1-2)
        
        # Get entity count for this request (from earlier in log)
        ENTITY_COUNT=$(grep "$REQUEST_ID" "$LOG_FILE" | \
          grep "entity_count" | head -1 | \
          grep -oP '"entity_count":\d+' | cut -d':' -f2)
        
        # Get duration
        DURATION=$(grep "$REQUEST_ID" "$LOG_FILE" | \
          grep "duration in seconds" | head -1 | \
          grep -oP '"duration in seconds":[0-9.]+' | cut -d':' -f2)
        
        echo "$HOUR|${ENTITY_COUNT:-0}|${DURATION:-0}"
    fi
done > "$TEMP_FILE"

# Process and aggregate by hour
echo "Hour                | Requests | Entities | Avg Duration (s) | Min (s) | Max (s)"
echo "--------------------+----------+----------+------------------+---------+--------"

cat "$TEMP_FILE" | \
  awk -F'|' '{
    hour[$1]++; 
    entities[$1]+=$2;
    if ($3 > 0) {
      duration[$1]+=$3;
      if (!min[$1] || $3 < min[$1]) min[$1]=$3;
      if ($3 > max[$1]) max[$1]=$3;
    }
  } 
  END {
    for (h in hour) {
      avg_dur = (hour[h] > 0) ? duration[h]/hour[h] : 0;
      min_dur = min[h] ? min[h] : 0;
      max_dur = max[h] ? max[h] : 0;
      printf "%-20s| %-9d| %-9d| %-17.6f| %-8.6f| %.6f\n", 
             h":00", hour[h], entities[h], avg_dur, min_dur, max_dur
    }
  }' | sort

# Summary statistics
echo ""
echo "========================================================"
echo "📊 Summary Statistics"
echo "========================================================"

TOTAL_REQUESTS=$(cat "$TEMP_FILE" | wc -l)
TOTAL_ENTITIES=$(cat "$TEMP_FILE" | awk -F'|' '{sum+=$2} END {print sum}')
AVG_DURATION=$(cat "$TEMP_FILE" | awk -F'|' '{if($3>0){sum+=$3; count++}} END {if(count>0) printf "%.6f", sum/count; else print "0"}')
MIN_DURATION=$(cat "$TEMP_FILE" | awk -F'|' '{if($3>0 && (!min || $3<min)) min=$3} END {printf "%.6f", min}')
MAX_DURATION=$(cat "$TEMP_FILE" | awk -F'|' '{if($3>max) max=$3} END {printf "%.6f", max}')

# Calculate unique hours
HOURS=$(cat "$TEMP_FILE" | awk -F'|' '{print $1}' | sort -u | wc -l)

if [ "$HOURS" -gt 0 ]; then
    REQ_PER_HOUR=$(awk "BEGIN {printf \"%.2f\", $TOTAL_REQUESTS/$HOURS}")
    ENT_PER_HOUR=$(awk "BEGIN {printf \"%.2f\", $TOTAL_ENTITIES/$HOURS}")
else
    REQ_PER_HOUR="0.00"
    ENT_PER_HOUR="0.00"
fi

echo "Total Requests:      $TOTAL_REQUESTS"
echo "Total Entities:      $TOTAL_ENTITIES"
echo "Time Span:           $HOURS hours"
echo "Avg Requests/Hour:   $REQ_PER_HOUR"
echo "Avg Entities/Hour:   $ENT_PER_HOUR"
echo ""
echo "Performance:"
echo "  Avg Duration:      ${AVG_DURATION}s"
echo "  Min Duration:      ${MIN_DURATION}s"
echo "  Max Duration:      ${MAX_DURATION}s"

# Peak hour
echo ""
PEAK_HOUR=$(cat "$TEMP_FILE" | awk -F'|' '{hour[$1]++} END {for(h in hour) print hour[h], h}' | sort -rn | head -1)
if [ -n "$PEAK_HOUR" ]; then
    PEAK_COUNT=$(echo "$PEAK_HOUR" | awk '{print $1}')
    PEAK_TIME=$(echo "$PEAK_HOUR" | awk '{print $2}')
    echo "🔥 Peak Hour:         $PEAK_TIME:00 ($PEAK_COUNT requests)"
fi

# Cleanup
rm -f "$TEMP_FILE"

echo "========================================================"
