#!/bin/bash

# FinServe Analytics - System Setup and Start Script
# This script sets up and starts the entire Kafka pipeline

set -e

echo "=============================================="
echo "FINSERVE ANALYTICS - PIPELINE SETUP"
echo "=============================================="
echo ""

# Color codes
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

# Step 1: Start Docker Compose
echo -e "${CYAN}Step 1: Starting Kafka cluster with Docker Compose...${NC}"
docker-compose up -d

echo -e "${GREEN}✓ Waiting for Kafka to be ready (30 seconds)...${NC}"
sleep 30

# Step 2: Install Python dependencies
echo -e "${CYAN}Step 2: Installing Python dependencies...${NC}"
pip3 install -r requirements.txt -q

echo -e "${GREEN}✓ Dependencies installed${NC}"
echo ""

# Step 3: Initialize Database
echo -e "${CYAN}Step 3: Initializing SQLite database...${NC}"
python3 database/init_db.py

echo ""

# Step 4: Create Kafka Topics
echo -e "${CYAN}Step 4: Creating Kafka topics...${NC}"
python3 create_topics.py

echo ""

# Step 5: Generate CSV Data
echo -e "${CYAN}Step 5: Generating sample CSV data...${NC}"
python3 data/csv_generator.py

echo ""

# Step 6: Create log directories
echo -e "${CYAN}Step 6: Creating log directories...${NC}"
mkdir -p logs
touch logs/parser.log
touch logs/enricher.log
touch logs/canonical_storage.log
touch logs/alerts.log
touch logs/dlq_monitor.log

echo -e "${GREEN}✓ Log directories created${NC}"
echo ""

echo "=============================================="
echo -e "${GREEN}✓ SETUP COMPLETE!${NC}"
echo "=============================================="
echo ""
echo "The Kafka pipeline is ready to use."
echo ""
echo -e "${YELLOW}Available Commands:${NC}"
echo ""
echo "  ./run_pipeline.sh           - Start all consumers"
echo "  ./run_producer.sh           - Start CSV producer"
echo "  ./monitor.sh                - View monitoring dashboard"
echo "  ./stop_all.sh               - Stop all services"
echo ""
echo -e "${CYAN}Kafka UI: http://localhost:8080${NC}"
echo ""
