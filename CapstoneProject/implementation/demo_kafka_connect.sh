#!/bin/bash
#
# Kafka Connect Demo Script
# Demonstrates the complete pipeline in action
#

echo "============================================================"
echo "FINSERVE ANALYTICS - KAFKA CONNECT DEMO"
echo "============================================================"
echo ""

# Colors
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Step 1: Check Infrastructure
echo -e "${BLUE}Step 1: Checking Infrastructure${NC}"
echo "------------------------------------------------------------"
echo ""

echo "Docker Services:"
docker-compose ps --format "table {{.Service}}\t{{.Status}}\t{{.Ports}}"
echo ""

# Step 2: Check Kafka Connect
echo -e "${BLUE}Step 2: Checking Kafka Connect${NC}"
echo "------------------------------------------------------------"
echo ""

echo "Kafka Connect Status:"
curl -s http://localhost:8083 | jq '.version, .kafka_cluster_id' || echo "Kafka Connect not ready"
echo ""

echo "Registered Connectors:"
curl -s http://localhost:8083/connectors | jq -r '.[]' | while read connector; do
    status=$(curl -s http://localhost:8083/connectors/$connector/status | jq -r '.connector.state')
    echo "  • $connector: $status"
done
echo ""

# Step 3: Check Kafka Topics
echo -e "${BLUE}Step 3: Checking Kafka Topics${NC}"
echo "------------------------------------------------------------"
echo ""

echo "Available Topics:"
docker exec finserve-kafka kafka-topics \
    --bootstrap-server localhost:9092 \
    --list | grep -E "(logs\.raw|events\.|alerts|store\.|dlq)" | while read topic; do
    count=$(docker exec finserve-kafka kafka-run-class kafka.tools.GetOffsetShell \
        --broker-list localhost:9092 \
        --topic $topic 2>/dev/null | awk -F ":" '{sum += $3} END {print sum}')
    echo "  • $topic: $count messages"
done
echo ""

# Step 4: Peek at Raw Data
echo -e "${BLUE}Step 4: Sample Data from logs.raw Topic${NC}"
echo "------------------------------------------------------------"
echo ""

docker exec finserve-kafka kafka-console-consumer \
    --bootstrap-server localhost:9092 \
    --topic logs.raw \
    --from-beginning \
    --max-messages 3 2>/dev/null | head -3
echo ""

# Step 5: Check Python Consumers
echo -e "${BLUE}Step 5: Checking Python Consumers${NC}"
echo "------------------------------------------------------------"
echo ""

if [ -f "logs/consumer_pids.txt" ]; then
    echo "Running Consumers:"
    cat logs/consumer_pids.txt | while read line; do
        pid=$(echo $line | awk '{print $2}')
        name=$(echo $line | awk '{print $1}' | tr -d ':')
        if ps -p $pid > /dev/null 2>&1; then
            echo "  ✓ $name (PID: $pid) - RUNNING"
        else
            echo "  ✗ $name (PID: $pid) - STOPPED"
        fi
    done
else
    echo "  No consumers running. Start with: ./run_pipeline.sh"
fi
echo ""

# Step 6: Check Database
echo -e "${BLUE}Step 6: Checking Database${NC}"
echo "------------------------------------------------------------"
echo ""

if [ -f "database/finserve_analytics.db" ]; then
    echo "Database Tables:"
    python3 << 'EOF'
import sqlite3
import os

db_path = "database/finserve_analytics.db"
conn = sqlite3.connect(db_path)
cursor = conn.cursor()

tables = ['events_enriched', 'store_canonical', 'alerts_log', 'dlq_store']
for table in tables:
    cursor.execute(f"SELECT COUNT(*) FROM {table}")
    count = cursor.fetchone()[0]
    print(f"  • {table}: {count} records")

conn.close()
EOF
else
    echo "  Database not found. Initialize with: python3 database/init_db.py"
fi
echo ""

# Step 7: API Endpoints
echo -e "${BLUE}Step 7: Available Endpoints${NC}"
echo "------------------------------------------------------------"
echo ""

echo "Web Interfaces:"
echo "  • Kafka UI:        http://localhost:8080"
echo "  • Kafka Connect:   http://localhost:8083"
echo ""

echo "Kafka Connect API:"
echo "  • List connectors:      curl http://localhost:8083/connectors"
echo "  • Connector status:     curl http://localhost:8083/connectors/<name>/status"
echo "  • Connector config:     curl http://localhost:8083/connectors/<name>"
echo ""

# Step 8: Quick Commands
echo -e "${BLUE}Step 8: Quick Commands${NC}"
echo "------------------------------------------------------------"
echo ""

echo "Management:"
echo "  • Start consumers:      ./run_pipeline.sh"
echo "  • Stop consumers:       ./stop_consumers.sh"
echo "  • Register connectors:  ./register_connectors.sh"
echo "  • Monitor dashboard:    python3 monitoring/dashboard.py"
echo "  • Generate CSV data:    python3 data/csv_generator.py"
echo ""

# Summary
echo "============================================================"
echo -e "${GREEN}✓ KAFKA CONNECT DEMO COMPLETE${NC}"
echo "============================================================"
echo ""

echo "Next Steps:"
echo "  1. Open Kafka UI:       open http://localhost:8080"
echo "  2. Generate more data:  python3 data/csv_generator.py"
echo "  3. Monitor pipeline:    python3 monitoring/dashboard.py"
echo "  4. View documentation:  cat KAFKA_CONNECT_SUMMARY.md"
echo ""
