#!/bin/bash

# FinServe Analytics - Monitoring Dashboard

echo "=============================================="
echo "STARTING MONITORING DASHBOARD"
echo "=============================================="
echo ""

INTERVAL=${1:-5}

echo "Refresh interval: $INTERVAL seconds"
echo "Press Ctrl+C to exit"
echo ""

sleep 2

python3 monitoring/dashboard.py $INTERVAL
