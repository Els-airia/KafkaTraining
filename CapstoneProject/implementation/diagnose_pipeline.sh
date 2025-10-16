#!/bin/bash

echo "╔════════════════════════════════════════════════════════╗"
echo "║   PIPELINE DIAGNOSTIC CHECK                            ║"
echo "╚════════════════════════════════════════════════════════╝"
echo ""

echo "1. DOCKER SERVICES"
echo "==================="
docker-compose ps 2>/dev/null | grep -E "NAME|finserve" || echo "❌ Docker services not running"
echo ""

echo "2. KAFKA CONNECT CONNECTORS"
echo "============================"
curl -s http://localhost:8083/connectors 2>/dev/null | python3 -m json.tool || echo "❌ Kafka Connect not accessible"
echo ""

echo "3. KAFKA TOPICS & MESSAGES"
echo "==========================="
for topic in logs.raw events.parsed events.enriched; do
    count=$(docker exec finserve-kafka kafka-run-class kafka.tools.GetOffsetShell \
        --broker-list localhost:9092 \
        --topic $topic 2>/dev/null | awk -F':' '{sum+=$3} END {print sum}')
    if [ -z "$count" ]; then count=0; fi
    printf "%-20s %10s messages\n" "$topic:" "$count"
done
echo ""

echo "4. CONSUMER PROCESSES"
echo "====================="
ps_count=$(ps aux | grep "python3.*consumer" | grep -v grep | wc -l | tr -d ' ')
if [ "$ps_count" -gt 0 ]; then
    echo "✅ $ps_count consumer(s) running:"
    ps aux | grep "python3.*consumer" | grep -v grep | awk '{print "   " $11}'
else
    echo "❌ No consumers running"
fi
echo ""

echo "5. DATABASE"
echo "==========="
python3 -c "
import sqlite3
conn = sqlite3.connect('database/finserve_analytics.db')
cursor = conn.cursor()
tables = ['events_enriched', 'alerts_log', 'dlq_store', 'store_canonical']
for table in tables:
    cursor.execute(f'SELECT COUNT(*) FROM {table}')
    count = cursor.fetchone()[0]
    print(f'   {table:20} {count:>6} records')
conn.close()
"
echo ""

echo "6. DIAGNOSIS"
echo "============"
if [ "$ps_count" -eq 0 ]; then
    echo "⚠️  ISSUE FOUND: Consumers are not running!"
    echo ""
    echo "   The pipeline flow is:"
    echo "   CSV Files → Kafka Connect → logs.raw → [CONSUMERS] → Database"
    echo "                                              ↑"
    echo "                                           MISSING"
    echo ""
    echo "   ✅ Solution: Start the consumers"
    echo "      bash run_pipeline.sh"
else
    echo "✅ All components operational"
fi
echo ""
echo "════════════════════════════════════════════════════════"
