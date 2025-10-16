# 🚀 FinServe Analytics - Quick Start Guide

## Complete Real-Time Kafka Pipeline in 5 Minutes

---

## Prerequisites ✅

Make sure you have:
- ✅ Docker & Docker Compose installed
- ✅ Python 3.8+ installed
- ✅ pip3 available
- ✅ At least 4GB RAM available

---

## Step 1: Setup (2 minutes)

```bash
cd /Users/airia/VS_Code/KafkaPhase1/CapstoneProject/implementation

# Run the complete setup
./setup.sh
```

**What this does:**
- 🐳 Starts Kafka, Zookeeper, and Kafka UI in Docker
- 📦 Installs Python dependencies
- 🗄️ Creates SQLite database with tables
- 📊 Creates all Kafka topics with proper configuration
- 📝 Generates sample CSV data files

**Wait for:** "✓ SETUP COMPLETE!" message

---

## Step 2: Start the Pipeline (30 seconds)

### Terminal 1: Start All Consumers

```bash
./run_pipeline.sh
```

**This starts 5 consumers:**
1. **Parser** - Validates and normalizes events
2. **Enricher** - Adds risk scores and metadata
3. **Canonical Storage** - Stores in SQLite
4. **Alerts** - Processes critical alerts
5. **DLQ Monitor** - Tracks failed messages

You should see output like:
```
✓ Parser Consumer started (PID: 12345)
✓ Enricher Consumer started (PID: 12346)
...
```

---

## Step 3: Send Data (10 seconds)

### Terminal 2: Run the Producer

```bash
./register_connectors.sh  # Kafka Connect auto-ingests
```

**Watch the magic happen!**
- CSV files are read and converted to JSON
- Events stream through Kafka topics
- Data flows through the pipeline
- Events are enriched and stored

You'll see:
```
Processing: auth.csv
  ✓ Sent 200 messages from auth.csv
Processing: payment.csv
  ✓ Sent 200 messages from payment.csv
...
```

---

## Step 4: Monitor Everything (Real-time Dashboard)

### Terminal 3: Open Monitoring Dashboard

```bash
./monitor.sh
```

**The dashboard shows:**
- 📊 Kafka Topics (message counts)
- ⏱️ Consumer Lag
- 💾 Database Statistics
- 🔧 Service Metrics (failure rates, risk scores)
- 🚨 Recent Alerts
- ⚠️ DLQ Errors

**Refresh:** Every 5 seconds (auto)

---

## Step 5: Explore the Results

### View Kafka UI (Browser)

Open in your browser:
```
http://localhost:8080
```

**Explore:**
- Topics → See all 6 topics
- Messages → View actual events
- Consumer Groups → Check lag
- Brokers → Kafka cluster health

### Query the Database

```bash
python3 << 'EOF'
import sqlite3
conn = sqlite3.connect('database/finserve_analytics.db')
cursor = conn.cursor()

print("\n📊 EVENT STATISTICS\n" + "="*60)
cursor.execute('''
    SELECT service, 
           COUNT(*) as total,
           SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) as failures,
           AVG(risk_score) as avg_risk
    FROM events_enriched
    GROUP BY service
''')

for row in cursor.fetchall():
    service, total, failures, risk = row
    print(f"{service:10s} | Events: {total:4d} | Failures: {failures:3d} | Avg Risk: {risk:.1f}")

print("\n🚨 RECENT ALERTS\n" + "="*60)
cursor.execute('''
    SELECT service, alert_type, severity, created_at
    FROM alerts_log
    ORDER BY created_at DESC
    LIMIT 5
''')

for row in cursor.fetchall():
    print(f"{row[0]:10s} | {row[1]:20s} | {row[2]:10s} | {row[3]}")

print("\n⚠️  DLQ ERRORS\n" + "="*60)
cursor.execute('SELECT COUNT(*) FROM dlq_store WHERE resolved=0')
print(f"Unresolved DLQ messages: {cursor.fetchone()[0]}")

conn.close()
EOF
```

---

## Understanding the Data Flow

### Visual Pipeline

```
CSV Files
    ↓
[Producer] → logs.raw
    ↓
[Parser] → events.parsed (+ DLQ for errors)
    ↓
[Enricher] → events.enriched (+ alerts)
    ↓
[Storage] → SQLite Database + store.canonical
```

### Sample Event Journey

1. **Raw CSV** (auth.csv):
   ```
   2025-10-14 10:30:00,USER0001,login,failed,192.168.1.1,mobile
   ```

2. **After Producer** (logs.raw):
   ```json
   {
     "event_id": "abc-123",
     "service": "auth",
     "entity_id": "USER0001",
     "raw_data": {"timestamp": "...", "status": "failed", ...}
   }
   ```

3. **After Parser** (events.parsed):
   ```json
   {
     "event_id": "abc-123",
     "service": "auth",
     "event_type": "login",
     "status": "failed",
     "metadata": {"ip_address": "192.168.1.1"}
   }
   ```

4. **After Enricher** (events.enriched):
   ```json
   {
     "event_id": "abc-123",
     "risk_score": 90,
     "flags": ["high_risk"],
     ...
   }
   ```

5. **Alert Generated** (alerts):
   ```json
   {
     "alert_type": "failure_detected",
     "severity": "critical",
     "service": "auth"
   }
   ```

6. **Stored in SQLite**:
   - `events_enriched` table
   - `alerts_log` table
   - `store_canonical` table (latest state)

---

## Testing Features

### 1. Idempotency Test

Run producer again:
```bash
./register_connectors.sh  # Kafka Connect auto-ingests
```

Check database - no duplicates!
```bash
python3 -c "
import sqlite3
conn = sqlite3.connect('database/finserve_analytics.db')
cursor = conn.cursor()
cursor.execute('SELECT event_id, COUNT(*) as cnt FROM events_enriched GROUP BY event_id HAVING cnt > 1')
duplicates = cursor.fetchall()
print(f'Duplicate events: {len(duplicates)}')
"
```
Expected: **0 duplicates** ✅

### 2. DLQ Test

Malformed records are automatically included in the sample data.

View DLQ:
```bash
python3 -c "
import sqlite3, json
conn = sqlite3.connect('database/finserve_analytics.db')
cursor = conn.cursor()
cursor.execute('SELECT error_reason, handler_stage, timestamp FROM dlq_store LIMIT 5')
for row in cursor.fetchall():
    print(f'Error: {row[0][:50]}... | Stage: {row[1]} | Time: {row[2]}')
"
```

### 3. Alert Generation

Check critical alerts:
```bash
python3 -c "
import sqlite3
conn = sqlite3.connect('database/finserve_analytics.db')
cursor = conn.cursor()
cursor.execute('SELECT COUNT(*) FROM alerts_log WHERE severity=\"critical\"')
print(f'Critical alerts: {cursor.fetchone()[0]}')
"
```

### 4. Continuous Streaming

Generate data continuously:
```bash
# In Terminal 2
./register_connectors.sh  # Kafka Connect auto-ingests --continuous
```

Watch the monitoring dashboard update in real-time!

---

## Stopping Everything

### Stop Consumers Only
```bash
./stop_consumers.sh
```

### Stop Everything (Including Kafka)
```bash
./stop_all.sh
```

---

## Troubleshooting

### Issue: Kafka not starting

**Solution:**
```bash
docker-compose down
docker volume prune -f
./setup.sh
```

### Issue: Port already in use

**Check what's using the port:**
```bash
lsof -i :29092  # Kafka
lsof -i :8080   # Kafka UI
```

**Solution:** Stop conflicting services or change ports in `docker-compose.yaml`

### Issue: Consumer not processing

**Check logs:**
```bash
tail -f logs/parser.log
tail -f logs/enricher.log
```

**Check consumer lag:**
```bash
./monitor.sh
```

### Issue: Database locked

**Solution:** Stop all consumers:
```bash
./stop_consumers.sh
```

---

## Next Steps

### 1. Explore the Code

- **Producers**: `connectors/  # Kafka Connect source configs`
- **Consumers**: `consumers/*.py`
- **Database**: `database/init_db.py`
- **Monitoring**: `monitoring/dashboard.py`

### 2. Modify and Experiment

- Change risk score algorithm in `consumers/enricher_consumer.py`
- Add new alert types
- Create custom queries on the database
- Add new services (e.g., "fraud", "analytics")

### 3. Scale the Pipeline

```bash
# Add more partitions (requires topic recreation)
# Run multiple consumer instances
python3 consumers/parser_consumer.py &
python3 consumers/parser_consumer.py &
# Kafka automatically balances load
```

### 4. Review Architecture

Read the detailed docs:
- `README.md` - Complete project documentation
- `ARCHITECTURE.md` - Design decisions and patterns

---

## Key Concepts Demonstrated

✅ **Multi-Topic Architecture** - Data flows through 6 topics  
✅ **Dead Letter Queue** - Failed messages isolated safely  
✅ **Idempotent Processing** - Safe message replay  
✅ **Manual Offset Commit** - Transactional consistency  
✅ **Log Compaction** - Latest state in `store.canonical`  
✅ **Batch Processing** - Optimized throughput  
✅ **Alert Generation** - Real-time failure detection  
✅ **Risk Scoring** - Event enrichment  
✅ **Real-time Monitoring** - Dashboard and Kafka UI  

---

## Summary

You now have a production-ready Kafka pipeline running:

- 🎯 **3 Services** streaming events
- 🔄 **6 Kafka Topics** with proper configuration
- 🤖 **5 Consumers** processing in parallel
- 💾 **SQLite Database** with 4 tables
- 📊 **Real-time Dashboard** for monitoring
- 🌐 **Kafka UI** for exploration

**Total Setup Time:** ~5 minutes  
**Data Processing:** Real-time  
**Architecture:** Production-ready patterns  

---

## Questions?

Check these resources:
1. **Monitoring Dashboard**: `./monitor.sh`
2. **Kafka UI**: http://localhost:8080
3. **Logs**: `logs/*.log` files
4. **Documentation**: `README.md` and `ARCHITECTURE.md`

---

**🎉 Congratulations! You've built a complete real-time event-driven pipeline with Apache Kafka!**
