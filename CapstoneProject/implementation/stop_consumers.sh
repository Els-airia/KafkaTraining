#!/bin/bash

# FinServe Analytics - Stop All Consumers

echo "=============================================="
echo "STOPPING ALL CONSUMERS"
echo "=============================================="
echo ""

if [ -f logs/consumer_pids.txt ]; then
    while read pid; do
        if ps -p $pid > /dev/null 2>&1; then
            echo "Stopping process $pid..."
            kill $pid
        fi
    done < logs/consumer_pids.txt
    
    rm logs/consumer_pids.txt
    echo ""
    echo "✓ All consumers stopped"
else
    echo "No consumer PIDs file found. Killing by process name..."
    pkill -f "parser_consumer.py"
    pkill -f "enricher_consumer.py"
    pkill -f "canonical_storage_consumer.py"
    pkill -f "alerts_consumer.py"
    pkill -f "dlq_consumer.py"
    echo "✓ Attempted to stop all consumers"
fi

echo ""
