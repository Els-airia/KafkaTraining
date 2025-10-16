# Kafka Connect Guide
 
This guide explains how we use Kafka Connect to implement a CSV-based producer and consumer system.
 
## Overview
 
Our setup uses two main components:
 
1. **Source Connector (Producer)**
   - Reads from CSV file (`orders.csv`)
   - Acts as a producer
   - Sends data to Kafka topic
 
2. **Sink Connector (Consumer)**
   - Subscribes to Kafka topic
   - Acts as a consumer
   - Writes to output CSV file
 
## How It Works
 
### 1. Source Connector (Producer)
```json
{
    "name": "csv-source-connector",
    "config": {
        "connector.class": "org.apache.kafka.connect.file.FileStreamSourceConnector",
        "tasks.max": "1",
        "file": "/data/input/orders.csv",
        "topic": "orders-topic",
        "key.converter": "org.apache.kafka.connect.storage.StringConverter",
        "value.converter": "org.apache.kafka.connect.storage.StringConverter"
    }
}
```
 
The source connector:
- Monitors the input CSV file
- When new data is added, it reads the new lines
- Converts each line to a Kafka message
- Sends messages to the specified topic
- Runs continuously, watching for changes
 
### 2. Sink Connector (Consumer)
```json
{
    "name": "csv-sink-connector",
    "config": {
        "connector.class": "org.apache.kafka.connect.file.FileStreamSinkConnector",
        "tasks.max": "1",
        "file": "/data/output/orders_output.csv",
        "topics": "orders-topic",
        "key.converter": "org.apache.kafka.connect.storage.StringConverter",
        "value.converter": "org.apache.kafka.connect.storage.StringConverter"
    }
}
```
 
The sink connector:
- Subscribes to the Kafka topic
- Receives messages as they arrive
- Writes each message as a new line in the output CSV
- Maintains message ordering
- Runs continuously
 
## Key Benefits
 
1. **No Custom Code Required**
   - No need to write producer/consumer code
   - Configuration-based setup
   - Built-in error handling
 
2. **Real-time Processing**
   - Data flows automatically
   - No manual intervention needed
   - Immediate updates
 
3. **Reliability**
   - Automatic error recovery
   - Message ordering preserved
   - No data loss
 
## Testing the Setup
 
1. Add data to input file (`data/input/orders.csv`):
   ```csv
   order_id,product_name,quantity,price,customer_id
   ORD006,Speakers,2,149.99,CUST104
   ```
 
2. The system will automatically:
   - Detect the new data
   - Send it through Kafka
   - Write it to the output file
 
3. Check output file (`data/output/orders_output.csv`)

## Quick Start (Automation Script)

From the `KafkaConnect` directory after `docker compose up -d`:

```bash
chmod +x register_connectors.sh
./register_connectors.sh
```

Then append lines to `data/input/orders.csv` and tail the sink output:

```bash
echo "ORD100,Mouse,1,19.99,CUST999" >> data/input/orders.csv
tail -f data/output/orders_output.csv
```

If you need to re-deploy connectors, just re-run the script; it deletes and recreates them.
 
## Managing the Connectors
 
### Check Status
```powershell
# Source connector status
Invoke-RestMethod -Method Get -Uri "http://localhost:8083/connectors/csv-source-connector/status"
 
# Sink connector status
Invoke-RestMethod -Method Get -Uri "http://localhost:8083/connectors/csv-sink-connector/status"
```
 
### Restart Connectors
```powershell
# Delete old connectors
Invoke-RestMethod -Method DELETE -Uri "http://localhost:8083/connectors/csv-source-connector"
Invoke-RestMethod -Method DELETE -Uri "http://localhost:8083/connectors/csv-sink-connector"
 
# Deploy new connectors
Invoke-RestMethod -Method POST -Uri "http://localhost:8083/connectors" -Body (Get-Content connect-source.json -Raw) -ContentType "application/json"
Invoke-RestMethod -Method POST -Uri "http://localhost:8083/connectors" -Body (Get-Content connect-sink.json -Raw) -ContentType "application/json"
```
 
## Troubleshooting
 
1. **Connector Shows FAILED State**
   - Check if directories exist
   - Verify file permissions
   - Review connector configuration paths
 
2. **Data Not Flowing**
   - Ensure both connectors are RUNNING
   - Check topic exists
   - Verify file permissions
 
3. **Invalid Data Format**
   - Check CSV format matches expectations
   - Review converter configurations