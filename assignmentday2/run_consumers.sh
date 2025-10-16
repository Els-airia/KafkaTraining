#!/bin/bash

# Kafka E-commerce Consumer Orchestrator
# This script runs all consumers in the correct order

echo "Starting Kafka E-commerce Consumer Pipeline..."
echo "=============================================="

# Step 1: Start Inventory Consumers
echo ""
echo "Step 1: Starting Inventory Consumers..."
python3 inventory/inventory_consumer1.py &
INVENTORY1_PID=$!
echo "  - inventory_consumer1.py started (PID: $INVENTORY1_PID)"

python3 inventory/inventory_consumer2.py &
INVENTORY2_PID=$!
echo "  - inventory_consumer2.py started (PID: $INVENTORY2_PID)"

python3 inventory/inventory_consumer3.py &
INVENTORY3_PID=$!
echo "  - inventory_consumer3.py started (PID: $INVENTORY3_PID)"

sleep 2

# Step 2: Start Payment Consumers
echo ""
echo "Step 2: Starting Payment Consumers..."
python3 payment/payment_consumer1.py &
PAYMENT1_PID=$!
echo "  - payment_consumer1.py started (PID: $PAYMENT1_PID)"

python3 payment/payment_consumer2.py &
PAYMENT2_PID=$!
echo "  - payment_consumer2.py started (PID: $PAYMENT2_PID)"

sleep 2

# Step 3: Start Fulfilment Consumers
echo ""
echo "Step 3: Starting Fulfilment Consumers..."
python3 fulfilment/fulfilment_consumer1.py &
FULFILMENT1_PID=$!
echo "  - fulfilment_consumer1.py started (PID: $FULFILMENT1_PID)"

python3 fulfilment/fulfilment_consumer2.py &
FULFILMENT2_PID=$!
echo "  - fulfilment_consumer2.py started (PID: $FULFILMENT2_PID)"

sleep 2

# Step 4: Start Notification Consumers
echo ""
echo "Step 4: Starting Notification Consumers..."
python3 notification/notification_consumer1.py &
NOTIFICATION1_PID=$!
echo "  - notification_consumer1.py started (PID: $NOTIFICATION1_PID)"

python3 notification/notification_consumer2.py &
NOTIFICATION2_PID=$!
echo "  - notification_consumer2.py started (PID: $NOTIFICATION2_PID)"

python3 notification/notification_consumer3.py &
NOTIFICATION3_PID=$!
echo "  - notification_consumer3.py started (PID: $NOTIFICATION3_PID)"

python3 notification/notification_consumer4.py &
NOTIFICATION4_PID=$!
echo "  - notification_consumer4.py started (PID: $NOTIFICATION4_PID)"

echo ""
echo "=============================================="
echo "All consumers started successfully!"
echo ""
echo "Process IDs:"
echo "  Inventory: $INVENTORY1_PID, $INVENTORY2_PID, $INVENTORY3_PID"
echo "  Payment: $PAYMENT1_PID, $PAYMENT2_PID"
echo "  Fulfilment: $FULFILMENT1_PID, $FULFILMENT2_PID"
echo "  Notification: $NOTIFICATION1_PID, $NOTIFICATION2_PID, $NOTIFICATION3_PID, $NOTIFICATION4_PID"
echo ""
echo "To stop all consumers, run:"
echo "  kill $INVENTORY1_PID $INVENTORY2_PID $INVENTORY3_PID $PAYMENT1_PID $PAYMENT2_PID $FULFILMENT1_PID $FULFILMENT2_PID $NOTIFICATION1_PID $NOTIFICATION2_PID $NOTIFICATION3_PID $NOTIFICATION4_PID"
echo ""
echo "Press Ctrl+C to exit this script (consumers will continue running in background)"
echo "=============================================="

# Keep script running to show it's active
wait
