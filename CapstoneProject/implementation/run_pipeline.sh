#!/bin/bash

# FinServe Analytics - Run All Consumers

echo "=============================================="
echo "STARTING ALL KAFKA CONSUMERS"
echo "=============================================="
echo ""

# Start all consumers in background
echo "Starting Parser Consumer..."
python3 consumers/parser_consumer.py > logs/parser_output.log 2>&1 &
PARSER_PID=$!
echo "  ✓ Parser Consumer started (PID: $PARSER_PID)"

echo "Starting Enricher Consumer..."
python3 consumers/enricher_consumer.py > logs/enricher_output.log 2>&1 &
ENRICHER_PID=$!
echo "  ✓ Enricher Consumer started (PID: $ENRICHER_PID)"

echo "Starting Canonical Storage Consumer..."
python3 consumers/canonical_storage_consumer.py > logs/canonical_output.log 2>&1 &
CANONICAL_PID=$!
echo "  ✓ Canonical Storage Consumer started (PID: $CANONICAL_PID)"

echo "Starting Alerts Consumer..."
python3 consumers/alerts_consumer.py > logs/alerts_output.log 2>&1 &
ALERTS_PID=$!
echo "  ✓ Alerts Consumer started (PID: $ALERTS_PID)"

echo "Starting DLQ Monitor Consumer..."
python3 consumers/dlq_consumer.py > logs/dlq_output.log 2>&1 &
DLQ_PID=$!
echo "  ✓ DLQ Monitor Consumer started (PID: $DLQ_PID)"

echo ""
echo "=============================================="
echo "✓ ALL CONSUMERS STARTED"
echo "=============================================="
echo ""
echo "Process IDs:"
echo "  Parser:     $PARSER_PID"
echo "  Enricher:   $ENRICHER_PID"
echo "  Canonical:  $CANONICAL_PID"
echo "  Alerts:     $ALERTS_PID"
echo "  DLQ:        $DLQ_PID"
echo ""
echo "To stop all consumers, run: ./stop_consumers.sh"
echo ""

# Save PIDs to file for later cleanup
echo "$PARSER_PID" > logs/consumer_pids.txt
echo "$ENRICHER_PID" >> logs/consumer_pids.txt
echo "$CANONICAL_PID" >> logs/consumer_pids.txt
echo "$ALERTS_PID" >> logs/consumer_pids.txt
echo "$DLQ_PID" >> logs/consumer_pids.txt
