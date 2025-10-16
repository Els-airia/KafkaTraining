#!/bin/bash

# FinServe Analytics - Stop All Services

echo "=============================================="
echo "STOPPING ALL SERVICES"
echo "=============================================="
echo ""

# Stop consumers
echo "Stopping consumers..."
./stop_consumers.sh

# Stop Docker containers
echo "Stopping Docker containers..."
docker-compose down

echo ""
echo "=============================================="
echo "✓ ALL SERVICES STOPPED"
echo "=============================================="
echo ""
