#!/bin/bash
#
# FinServe Analytics - Kafka Connect Registration Script
# Registers all Source and Sink Connectors
#

echo "=============================================="
echo "KAFKA CONNECT - CONNECTOR REGISTRATION"
echo "=============================================="
echo ""

CONNECT_URL="http://localhost:8083"
CONNECTOR_DIR="./connectors"

# Function to check if Kafka Connect is ready
wait_for_connect() {
    echo "⏳ Waiting for Kafka Connect to be ready..."
    
    max_attempts=30
    attempt=0
    
    while [ $attempt -lt $max_attempts ]; do
        if curl -s "${CONNECT_URL}" > /dev/null 2>&1; then
            echo "✓ Kafka Connect is ready!"
            echo ""
            return 0
        fi
        
        attempt=$((attempt + 1))
        echo "  Attempt $attempt/$max_attempts - Waiting..."
        sleep 5
    done
    
    echo "✗ Kafka Connect failed to start within expected time"
    exit 1
}

# Function to register a connector
register_connector() {
    local connector_file=$1
    local connector_name=$(basename "$connector_file" .json)
    
    echo "📌 Registering: $connector_name"
    
    response=$(curl -s -X POST \
        -H "Content-Type: application/json" \
        --data @"$connector_file" \
        "${CONNECT_URL}/connectors")
    
    if echo "$response" | grep -q '"name"'; then
        echo "  ✓ Successfully registered: $connector_name"
    else
        echo "  ✗ Failed to register: $connector_name"
        echo "  Response: $response"
    fi
    echo ""
}

# Function to delete existing connectors
delete_connectors() {
    echo "🗑️  Deleting existing connectors..."
    
    connectors=$(curl -s "${CONNECT_URL}/connectors")
    
    if [ "$connectors" != "[]" ]; then
        echo "$connectors" | jq -r '.[]' | while read connector; do
            echo "  Deleting: $connector"
            curl -s -X DELETE "${CONNECT_URL}/connectors/$connector" > /dev/null
        done
        echo "  ✓ All existing connectors deleted"
    else
        echo "  No existing connectors found"
    fi
    echo ""
}

# Function to list connectors
list_connectors() {
    echo "=============================================="
    echo "REGISTERED CONNECTORS"
    echo "=============================================="
    
    connectors=$(curl -s "${CONNECT_URL}/connectors")
    
    if [ "$connectors" != "[]" ]; then
        echo "$connectors" | jq -r '.[]' | while read connector; do
            status=$(curl -s "${CONNECT_URL}/connectors/$connector/status" | jq -r '.connector.state')
            echo "  • $connector - Status: $status"
        done
    else
        echo "  No connectors registered"
    fi
    echo ""
}

# Main execution
main() {
    # Wait for Kafka Connect
    wait_for_connect
    
    # Optionally delete existing connectors
    if [ "$1" == "--reset" ]; then
        delete_connectors
    fi
    
    echo "=============================================="
    echo "SOURCE CONNECTORS (CSV → Kafka)"
    echo "=============================================="
    echo ""
    
    # Register CSV Source Connectors
    for connector in "$CONNECTOR_DIR"/csv-source-*.json; do
        if [ -f "$connector" ]; then
            register_connector "$connector"
        fi
    done
    
    echo "=============================================="
    echo "SINK CONNECTORS (Kafka → SQLite)"
    echo "=============================================="
    echo ""
    
    # Register JDBC Sink Connectors
    for connector in "$CONNECTOR_DIR"/jdbc-sink-*.json; do
        if [ -f "$connector" ]; then
            register_connector "$connector"
        fi
    done
    
    # List all connectors
    sleep 2
    list_connectors
    
    echo "=============================================="
    echo "✓ CONNECTOR REGISTRATION COMPLETE"
    echo "=============================================="
    echo ""
    echo "Check connector status:"
    echo "  curl http://localhost:8083/connectors"
    echo ""
    echo "View connector details:"
    echo "  curl http://localhost:8083/connectors/<connector-name>/status"
    echo ""
}

# Run main function
main "$@"
