#!/bin/bash
# analyze_pipeline_flow.sh - Complete Pipeline Flow Analysis
# 
# Usage: ./analyze_pipeline_flow.sh [log_dir]
# Output: JSON format analysis report

LOG_DIR="${1:-/home/mohan.as1/projects/snapshot_test/del}"
OUTPUT_FILE="pipeline_analysis_$(date +%Y%m%d_%H%M%S).json"

if [ ! -d "$LOG_DIR" ]; then
    echo "Error: Log directory not found: $LOG_DIR"
    exit 1
fi

cd "$LOG_DIR"

echo "{"
echo "  \"analysis_timestamp\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\","
echo "  \"log_directory\": \"$LOG_DIR\","
echo "  \"metrics\": {"

# 1. Data Processor Stats
echo "    \"data_processor\": {"
TOTAL_PROC=$(grep -c "Processing config ingestion payload" dcis.log 2>/dev/null || true)
[ -z "$TOTAL_PROC" ] && TOTAL_PROC=0
SUCCESS_INGEST=$(grep -c "Successfully ingested config history payload" dcis.log 2>/dev/null || true)
[ -z "$SUCCESS_INGEST" ] && SUCCESS_INGEST=0
GRAPH_INGEST=$(grep -c "Entity ingested successfully into graph" ncm-data-processor.log 2>/dev/null || true)
[ -z "$GRAPH_INGEST" ] && GRAPH_INGEST=0
PROC_ERRORS=$(grep -c '"level":"ERROR"' ncm-data-processor.log 2>/dev/null || true)
[ -z "$PROC_ERRORS" ] && PROC_ERRORS=0
VALIDATION_FAIL=$(grep -c "Failed to get domain_id" ncm-data-processor.log 2>/dev/null || true)
[ -z "$VALIDATION_FAIL" ] && VALIDATION_FAIL=0

echo "      \"total_requests\": $TOTAL_PROC,"
echo "      \"successful_ingestions\": $SUCCESS_INGEST,"
echo "      \"graph_ingestions\": $GRAPH_INGEST,"
echo "      \"errors\": $PROC_ERRORS,"
echo "      \"validation_failures\": $VALIDATION_FAIL,"

if [ "$TOTAL_PROC" -gt 0 ]; then
    SUCCESS_RATE=$(awk "BEGIN {printf \"%.2f\", ($SUCCESS_INGEST/$TOTAL_PROC)*100}")
else
    SUCCESS_RATE="0.00"
fi
echo "      \"success_rate_percent\": $SUCCESS_RATE"
echo "    },"

# 2. Entity Counts
ENTITY_COUNT=$(grep "entity_count" dcis.log 2>/dev/null | grep -oP '"entity_count":\d+' | awk -F: '{sum+=$2} END {print sum}')
echo "    \"entities\": {"
echo "      \"total_processed\": ${ENTITY_COUNT:-0}"
echo "    },"

# 3. Graph Operations
ARCADE_OPS=$(grep -c "arcade upsert completed" dcis.log 2>/dev/null || true)
[ -z "$ARCADE_OPS" ] && ARCADE_OPS=0
ROOT_NODES=$(grep "rootNodes" dcis.log 2>/dev/null | grep -oP '"rootNodes":\d+' | awk -F: '{sum+=$2} END {print sum}')
CHILD_NODES=$(grep "childNodes" dcis.log 2>/dev/null | grep -oP '"childNodes":\d+' | awk -F: '{sum+=$2} END {print sum}')
EDGES=$(grep "edges" dcis.log 2>/dev/null | grep -oP '"edges":\d+' | awk -F: '{sum+=$2} END {print sum}')

echo "    \"arcade_db\": {"
echo "      \"operations\": ${ARCADE_OPS:-0},"
echo "      \"root_nodes\": ${ROOT_NODES:-0},"
echo "      \"child_nodes\": ${CHILD_NODES:-0},"
echo "      \"edges\": ${EDGES:-0}"
echo "    },"

# 4. Performance
AVG_DURATION=$(grep "duration in seconds" dcis.log 2>/dev/null | grep -oP '"duration in seconds":[0-9.]+' | awk -F: '{sum+=$2; count++} END {if(count>0) printf "%.6f", sum/count; else print "0"}')
AVG_ARCADE_DURATION=$(grep "arcade upsert completed" dcis.log 2>/dev/null | grep -oP '"duration":[0-9.]+' | awk -F: '{sum+=$2; count++} END {if(count>0) printf "%.6f", sum/count; else print "0"}')
MIN_DURATION=$(grep "duration in seconds" dcis.log 2>/dev/null | grep -oP '"duration in seconds":[0-9.]+' | awk -F: '{if(NR==1){min=$2}else{if($2<min)min=$2}} END {printf "%.6f", min}')
MAX_DURATION=$(grep "duration in seconds" dcis.log 2>/dev/null | grep -oP '"duration in seconds":[0-9.]+' | awk -F: '{if(NR==1){max=$2}else{if($2>max)max=$2}} END {printf "%.6f", max}')

echo "    \"performance\": {"
echo "      \"avg_dcis_duration_seconds\": ${AVG_DURATION:-0},"
echo "      \"min_dcis_duration_seconds\": ${MIN_DURATION:-0},"
echo "      \"max_dcis_duration_seconds\": ${MAX_DURATION:-0},"
echo "      \"avg_arcade_duration_seconds\": ${AVG_ARCADE_DURATION:-0}"
echo "    },"

# 5. NATS Health
if [ -f "nats-0.log" ]; then
    NATS_STREAMS=$(grep -o "Filestore \[[^\]]*\]" nats-0.log 2>/dev/null | sort -u | wc -l)
    NATS_STATE_WRITES=$(grep -c "stream state write" nats-0.log 2>/dev/null || true)
    [ -z "$NATS_STATE_WRITES" ] && NATS_STATE_WRITES=0
    NATS_SKIPS=$(grep -c "Skipping flush" nats-0.log 2>/dev/null || true)
    [ -z "$NATS_SKIPS" ] && NATS_SKIPS=0
else
    NATS_STREAMS=0
    NATS_STATE_WRITES=0
    NATS_SKIPS=0
fi

echo "    \"nats\": {"
echo "      \"unique_streams\": ${NATS_STREAMS:-0},"
echo "      \"state_writes\": ${NATS_STATE_WRITES:-0},"
echo "      \"flush_skips\": ${NATS_SKIPS:-0}"
echo "    },"

# 6. Error Analysis
echo "    \"errors\": {"
echo "      \"by_type\": {"

# Top error messages
TOP_ERRORS=$(grep '"level":"ERROR"' ncm-data-processor.log 2>/dev/null | \
  sed 's/\\u001b\[[0-9;]*m//g' | \
  jq -r '.msg' 2>/dev/null | \
  sort | uniq -c | sort -rn | head -5)

if [ -n "$TOP_ERRORS" ]; then
    echo "$TOP_ERRORS" | awk '{
      msg="";
      for(i=2;i<=NF;i++) msg=msg" "$i;
      gsub(/^[ \t]+/, "", msg);
      gsub(/"/, "\\\"", msg);
      printf "        \"error_%d\": {\"count\": %d, \"message\": \"%s\"},\n", NR, $1, msg
    }' | sed '$ s/,$//'
else
    echo "        \"none\": {\"count\": 0, \"message\": \"No errors found\"}"
fi

echo "      }"
echo "    },"

# 7. Time Range
FIRST_TS=$(grep -m1 "timestamp" dcis.log 2>/dev/null | grep -oP '"timestamp":"[^"]*"' | cut -d'"' -f4)
LAST_TS=$(grep "timestamp" dcis.log 2>/dev/null | tail -1 | grep -oP '"timestamp":"[^"]*"' | cut -d'"' -f4)

echo "    \"time_range\": {"
echo "      \"first_log_entry\": \"${FIRST_TS:-unknown}\","
echo "      \"last_log_entry\": \"${LAST_TS:-unknown}\""
echo "    }"

echo "  },"

# 8. Health Status
echo "  \"health_status\": {"
if [ "$TOTAL_PROC" -gt 0 ]; then
    if (( $(echo "$SUCCESS_RATE >= 99" | bc -l) )); then
        STATUS="healthy"
    elif (( $(echo "$SUCCESS_RATE >= 95" | bc -l) )); then
        STATUS="warning"
    else
        STATUS="critical"
    fi
else
    STATUS="no_data"
fi

echo "    \"overall\": \"$STATUS\","
echo "    \"success_rate_threshold\": {"
echo "      \"healthy\": \">=99%\","
echo "      \"warning\": \">=95%\","
echo "      \"critical\": \"<95%\""
echo "    }"
echo "  }"

echo "}"

# Save to file
echo ""
echo "Analysis complete! Summary:"
echo "  - Total Requests: $TOTAL_PROC"
echo "  - Success Rate: $SUCCESS_RATE%"
echo "  - Entities Processed: ${ENTITY_COUNT:-0}"
echo "  - Errors: $PROC_ERRORS"
echo "  - Health Status: $STATUS"
