#!/bin/bash

# FinServe Analytics - Integration Test Suite
# Tests the complete pipeline end-to-end

set -e

echo "=============================================="
echo "FINSERVE ANALYTICS - INTEGRATION TESTS"
echo "=============================================="
echo ""

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

TESTS_PASSED=0
TESTS_FAILED=0

# Test 1: Docker Services
echo -e "${YELLOW}Test 1: Checking Docker Services...${NC}"
if docker-compose ps | grep -q "Up"; then
    echo -e "${GREEN}✓ Docker services are running${NC}"
    ((TESTS_PASSED++))
else
    echo -e "${RED}✗ Docker services not running${NC}"
    ((TESTS_FAILED++))
fi
echo ""

# Test 2: Kafka Topics
echo -e "${YELLOW}Test 2: Verifying Kafka Topics...${NC}"
EXPECTED_TOPICS=("logs.raw" "events.parsed" "events.enriched" "alerts" "store.canonical" "topic.logs.dlq")
TOPIC_COUNT=0

for topic in "${EXPECTED_TOPICS[@]}"; do
    if docker exec finserve-kafka kafka-topics --bootstrap-server localhost:9092 --list | grep -q "^${topic}$"; then
        echo -e "${GREEN}✓ Topic exists: ${topic}${NC}"
        ((TOPIC_COUNT++))
    else
        echo -e "${RED}✗ Topic missing: ${topic}${NC}"
    fi
done

if [ $TOPIC_COUNT -eq 6 ]; then
    echo -e "${GREEN}✓ All 6 topics verified${NC}"
    ((TESTS_PASSED++))
else
    echo -e "${RED}✗ Only $TOPIC_COUNT/6 topics found${NC}"
    ((TESTS_FAILED++))
fi
echo ""

# Test 3: Database Tables
echo -e "${YELLOW}Test 3: Checking Database Schema...${NC}"
EXPECTED_TABLES=("events_enriched" "alerts_log" "dlq_store" "store_canonical")
TABLE_COUNT=0

for table in "${EXPECTED_TABLES[@]}"; do
    if sqlite3 database/finserve_analytics.db "SELECT name FROM sqlite_master WHERE type='table' AND name='${table}';" | grep -q "${table}"; then
        echo -e "${GREEN}✓ Table exists: ${table}${NC}"
        ((TABLE_COUNT++))
    else
        echo -e "${RED}✗ Table missing: ${table}${NC}"
    fi
done

if [ $TABLE_COUNT -eq 4 ]; then
    echo -e "${GREEN}✓ All 4 tables verified${NC}"
    ((TESTS_PASSED++))
else
    echo -e "${RED}✗ Only $TABLE_COUNT/4 tables found${NC}"
    ((TESTS_FAILED++))
fi
echo ""

# Test 4: CSV Files Generated
echo -e "${YELLOW}Test 4: Checking CSV Data Files...${NC}"
CSV_COUNT=$(ls -1 data/csv_sources/*.csv 2>/dev/null | wc -l)
if [ $CSV_COUNT -ge 3 ]; then
    echo -e "${GREEN}✓ Found $CSV_COUNT CSV files${NC}"
    ((TESTS_PASSED++))
else
    echo -e "${RED}✗ Only $CSV_COUNT CSV files found (expected >= 3)${NC}"
    ((TESTS_FAILED++))
fi
echo ""

# Test 5: Kafka Messages
echo -e "${YELLOW}Test 5: Checking Kafka Message Flow...${NC}"
LOGS_RAW_COUNT=$(docker exec finserve-kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic logs.raw 2>/dev/null | awk -F':' '{sum+=$3} END {print sum}')
if [ -z "$LOGS_RAW_COUNT" ]; then
    LOGS_RAW_COUNT=0
fi

if [ $LOGS_RAW_COUNT -gt 0 ]; then
    echo -e "${GREEN}✓ Messages in logs.raw: $LOGS_RAW_COUNT${NC}"
    ((TESTS_PASSED++))
else
    echo -e "${YELLOW}⚠ No messages in logs.raw (run producer first)${NC}"
    ((TESTS_FAILED++))
fi
echo ""

# Test 6: Database Records
echo -e "${YELLOW}Test 6: Checking Database Records...${NC}"
ENRICHED_COUNT=$(sqlite3 database/finserve_analytics.db "SELECT COUNT(*) FROM events_enriched;")
if [ $ENRICHED_COUNT -gt 0 ]; then
    echo -e "${GREEN}✓ Events enriched: $ENRICHED_COUNT records${NC}"
    ((TESTS_PASSED++))
else
    echo -e "${YELLOW}⚠ No records in events_enriched (run pipeline first)${NC}"
    ((TESTS_FAILED++))
fi
echo ""

# Test 7: Idempotency Check
echo -e "${YELLOW}Test 7: Testing Idempotency...${NC}"
DUPLICATE_COUNT=$(sqlite3 database/finserve_analytics.db "SELECT event_id, COUNT(*) as cnt FROM events_enriched GROUP BY event_id HAVING cnt > 1;" | wc -l)
if [ $DUPLICATE_COUNT -eq 0 ]; then
    echo -e "${GREEN}✓ No duplicate events found (idempotency working)${NC}"
    ((TESTS_PASSED++))
else
    echo -e "${RED}✗ Found $DUPLICATE_COUNT duplicate events${NC}"
    ((TESTS_FAILED++))
fi
echo ""

# Test 8: Alert Generation
echo -e "${YELLOW}Test 8: Checking Alert Generation...${NC}"
ALERT_COUNT=$(sqlite3 database/finserve_analytics.db "SELECT COUNT(*) FROM alerts_log;")
if [ $ALERT_COUNT -gt 0 ]; then
    echo -e "${GREEN}✓ Alerts generated: $ALERT_COUNT${NC}"
    ((TESTS_PASSED++))
else
    echo -e "${YELLOW}⚠ No alerts generated yet${NC}"
    ((TESTS_FAILED++))
fi
echo ""

# Test 9: DLQ Messages
echo -e "${YELLOW}Test 9: Checking DLQ Functionality...${NC}"
DLQ_COUNT=$(sqlite3 database/finserve_analytics.db "SELECT COUNT(*) FROM dlq_store;")
if [ $DLQ_COUNT -ge 0 ]; then
    echo -e "${GREEN}✓ DLQ table accessible: $DLQ_COUNT records${NC}"
    ((TESTS_PASSED++))
else
    echo -e "${RED}✗ Cannot access DLQ table${NC}"
    ((TESTS_FAILED++))
fi
echo ""

# Test 10: Service Statistics
echo -e "${YELLOW}Test 10: Service Statistics...${NC}"
echo ""
sqlite3 -header -column database/finserve_analytics.db "
SELECT 
    service,
    COUNT(*) as total_events,
    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) as failed_events,
    ROUND(AVG(risk_score), 2) as avg_risk_score
FROM events_enriched
GROUP BY service
ORDER BY total_events DESC;
"
echo ""

SERVICE_COUNT=$(sqlite3 database/finserve_analytics.db "SELECT COUNT(DISTINCT service) FROM events_enriched;")
if [ $SERVICE_COUNT -gt 0 ]; then
    echo -e "${GREEN}✓ Found $SERVICE_COUNT service(s) with data${NC}"
    ((TESTS_PASSED++))
else
    echo -e "${YELLOW}⚠ No service data found${NC}"
    ((TESTS_FAILED++))
fi
echo ""

# Test Summary
echo "=============================================="
echo "TEST SUMMARY"
echo "=============================================="
echo ""
echo -e "Tests Passed: ${GREEN}$TESTS_PASSED${NC}"
echo -e "Tests Failed: ${RED}$TESTS_FAILED${NC}"
echo ""

if [ $TESTS_FAILED -eq 0 ]; then
    echo -e "${GREEN}✓ ALL TESTS PASSED!${NC}"
    echo ""
    echo "The pipeline is working correctly!"
    exit 0
else
    echo -e "${YELLOW}⚠ SOME TESTS FAILED${NC}"
    echo ""
    echo "Recommendations:"
    if [ $LOGS_RAW_COUNT -eq 0 ]; then
        echo "  - Run ./run_producer.sh to generate data"
    fi
    if [ $ENRICHED_COUNT -eq 0 ]; then
        echo "  - Run ./run_pipeline.sh to start consumers"
    fi
    echo "  - Check logs in logs/ directory"
    echo "  - Run ./monitor.sh to see pipeline status"
    exit 1
fi
