# FinServe Analytics - Real-Time Transactional Event Pipeline

## � Documentation

- **[Quick Start Guide](docs/QUICKSTART.md)** - Get started in 5 minutes
- **[Getting Started](docs/START_HERE.md)** - First-time setup walkthrough
- **[Architecture Guide](docs/ARCHITECTURE.md)** - Technical deep dive
- **[Project Summary](docs/PROJECT_SUMMARY.md)** - Executive overview
- **[Kafka Connect Guide](docs/KAFKA_CONNECT.md)** - Kafka Connect documentation
- **[Documentation Index](docs/INDEX.md)** - Complete documentation navigation

---

## �📋 Overview

This project implements a complete **Real-Time Transactional Event Pipeline** using Apache Kafka, designed for FinServe Analytics Pvt. Ltd. The system processes logs from three microservices (Auth, Payment, and UX/Analytics) through a multi-stage Kafka architecture with data enrichment, alerting, and idempotent storage.

### Business Problem
FinServe operates three key microservices that produce local CSV log files. The current system faces:
- Delays in identifying login failures or payment errors
- Gaps in real-time reporting
- Repetitive manual aggregation for audits

### Solution
A Kafka-based real-time event pipeline that:
- ✅ Streams CSV logs in real-time
- ✅ Normalizes and enriches data across multiple Kafka topics
- ✅ Detects failures and triggers alerts
- ✅ Stores canonical records in SQLite for analytics
- ✅ Handles errors safely via a Dead Letter Queue (DLQ)

---

## 🏗️ Architecture

### System Components

```
CSV Log Files
   ↓
Kafka Connect Source Connectors (logs.raw)
   ↓
Parser Consumer (events.parsed)
   ↓
Enricher Consumer (events.enriched) → Alerts Topic
   ↓
Canonical Storage → SQLite Database
   ↓
Monitoring Dashboard
```

### Kafka Topics

| Topic | Description | Partitions | Retention | Cleanup Policy |
|-------|-------------|------------|-----------|----------------|
| `logs.raw` | Raw, unfiltered CSV logs | 3 | 24 hours | delete |
| `events.parsed` | Cleaned & validated events | 3 | 48 hours | delete |
| `events.enriched` | Enriched data post-processing | 3 | 72 hours | delete |
| `alerts` | Critical alerts for failures | 1 | 7 days | delete |
| `store.canonical` | Golden record of latest entity state | 1 | N/A | compact |
| `topic.logs.dlq` | Dead Letter Queue for failed messages | 1 | 14 days | delete |

### Data Flow

1. **CSV Generation** → CSV files generate log entries continuously
2. **Producer Streaming** → Producers stream events to `logs.raw`
3. **Parser Processing** → Parser validates & normalizes → `events.parsed`
4. **Data Enrichment** → Enricher adds metadata/risk scores → `events.enriched`
5. **Alert Generation** → Alerts triggered for failures → `alerts`
6. **Canonical Storage** → Enriched data stored in SQLite
7. **Error Handling** → Bad messages diverted → `topic.logs.dlq`
8. **DLQ Monitoring** → DLQ consumer logs failure patterns

---

## 📊 Database Schema

### SQLite Tables

#### 1. `events_enriched`
- **Purpose**: Final clean data store
- **Key**: `event_id` (PRIMARY)
- **Idempotent**: UPSERT on event_id

#### 2. `alerts_log`
- **Purpose**: Alerts triggered by failures
- **Key**: `alert_id` (AUTO INCREMENT)

#### 3. `dlq_store`
- **Purpose**: Failed messages for re-inspection
- **Key**: `dlq_id` (AUTO INCREMENT)
- **Contains**: error_reason + payload

#### 4. `store_canonical`
- **Purpose**: Latest entity state
- **Key**: `entity_id` (PRIMARY)
- **Mirrors**: Compacted topic

---

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.8+
- pip3

### Installation

1. **Clone and navigate to implementation directory**
```bash
cd /Users/airia/VS_Code/KafkaPhase1/CapstoneProject/implementation
```

2. **Run setup script**
```bash
chmod +x setup.sh
./setup.sh
```

This will:
- Start Kafka cluster (Docker)
- Install Python dependencies
- Initialize SQLite database
- Create Kafka topics
- Generate sample CSV data

### Running the Pipeline

#### 1. Start All Consumers
```bash
chmod +x run_pipeline.sh
./run_pipeline.sh
```

Starts:
- Parser Consumer
- Enricher Consumer
- Canonical Storage Consumer
- Alerts Consumer
- DLQ Monitor Consumer

#### 2. Run Kafka Connect Source Connectors
```bash
# Data auto-ingested by Kafka Connect - no manual step needed
./register_connectors.sh  # Kafka Connect auto-ingests
```

Or for continuous streaming:
```bash
./register_connectors.sh  # Kafka Connect auto-ingests --continuous
```

#### 3. Monitor the Pipeline
```bash
chmod +x monitor.sh
./monitor.sh
```

Opens real-time dashboard showing:
- Topic statistics
- Consumer lag
- Database stats
- Service metrics
- Recent alerts
- DLQ errors

#### 4. Stop Everything
```bash
chmod +x stop_all.sh
./stop_all.sh
```

---

## 📁 Project Structure

```
implementation/
├── docker-compose.yaml          # Kafka cluster setup
├── requirements.txt             # Python dependencies
├── create_topics.py            # Topic creation script
├── setup.sh                    # Complete setup script
├── run_pipeline.sh             # Start all consumers
├── run_producer.sh             # Register Kafka Connect connectors
├── monitor.sh                  # Monitoring dashboard
├── stop_consumers.sh           # Stop consumers
├── stop_all.sh                 # Stop everything
│
├── data/
│   ├── csv_generator.py        # Generate sample CSV files
│   └── csv_sources/            # Generated CSV files
│
├── database/
│   ├── init_db.py              # Database initialization
│   └── finserve_analytics.db   # SQLite database
│
├── producers/
│   └── Kafka Connect Source Connectors  # Auto CSV ingestion
│
├── consumers/
│   ├── parser_consumer.py      # Parsing & validation
│   ├── enricher_consumer.py    # Data enrichment
│   ├── canonical_storage_consumer.py  # SQLite storage
│   ├── alerts_consumer.py      # Alerts processing
│   └── dlq_consumer.py         # DLQ monitoring
│
├── monitoring/
│   └── dashboard.py            # Real-time dashboard
│
└── logs/                       # Application logs
```

---

## 🔄 Data Processing Pipeline

### Stage 1: Kafka Connect Source Connectors
- Reads CSV files from `data/csv_sources/`
- Converts to JSON with event_id and metadata
- Publishes to `logs.raw` topic
- Partitioned by service (auth, payment, ux)

### Stage 2: Parser Consumer
- Validates event structure
- Normalizes data schema
- Extracts service-specific fields
- Publishes to `events.parsed`
- Invalid messages → DLQ

### Stage 3: Enricher Consumer
- Calculates risk scores
- Adds enrichment metadata
- Generates alerts for failures
- Publishes to `events.enriched` and `alerts`

### Stage 4: Canonical Storage
- **Idempotent writes** using UPSERT
- Stores in SQLite tables
- Updates canonical state
- Publishes to `store.canonical` (compacted)
- **Transaction flow**: Process → Commit DB → Commit Offset

### Stage 5: Alerts & DLQ
- Alerts consumer stores critical events
- DLQ consumer logs and monitors failures
- Both stored in SQLite for analysis

---

## 🛡️ Reliability & Correctness

### Idempotent Writes
- Each message has unique `event_id`
- Database uses UPSERT to prevent duplicates
- Safe replay of messages

### Manual Offset Commit
- Offsets committed AFTER successful DB transaction
- Ensures durability and consistency
- Prevents data loss

### Batch Processing
- Commits in batches of 50-100 records
- Boosts throughput
- Maintains transactional integrity

### DLQ Strategy
- Isolates unprocessable records
- Keeps pipeline stable
- Enables error analysis and replay

### Compacted Topics
- `store.canonical` keeps latest entity state
- Enables fast rebuilds
- Reduces storage requirements

---

## 📈 Monitoring & Metrics

### Key Metrics Tracked

1. **Consumer Lag**
   - Time delay between producer & consumer offset
   - Action: Scale consumers / tune batch size

2. **DLQ Rate**
   - % of messages sent to DLQ
   - Action: Inspect input quality

3. **DB Commit Latency**
   - Time to persist batch
   - Action: Optimize transactions

4. **Throughput**
   - Events processed per second
   - Action: Monitor bottlenecks

5. **Alert Volume**
   - Alerts per service
   - Action: Identify high-error modules

### Accessing Kafka UI
```
http://localhost:8080
```

View topics, messages, consumer groups, and more.

---

## 🧪 Testing & Validation

### Failure Scenarios

1. **Producer Crash**
   - Effect: Temporary ingestion halt
   - Recovery: Kafka buffers ensure no loss

2. **Parser Failure**
   - Effect: Message stuck
   - Recovery: Redirect to DLQ

3. **Consumer Crash Mid-Batch**
   - Effect: Partial DB writes
   - Recovery: Reprocess due to idempotent design

4. **Offset Miscommit**
   - Effect: Potential replay
   - Recovery: Handled by UPSERT deduplication

5. **Schema Drift**
   - Effect: Parser validation fails
   - Recovery: DLQ + schema versioning

### Test Commands

Generate malformed data:
```bash
python3 data/csv_generator.py
```
(Automatically includes malformed records)

View DLQ messages:
```bash
python3 -c "
import sqlite3
conn = sqlite3.connect('database/finserve_analytics.db')
cursor = conn.cursor()
cursor.execute('SELECT * FROM dlq_store LIMIT 10')
for row in cursor.fetchall():
    print(row)
"
```

---

## 📚 Key Learnings

1. **Kafka's multi-topic architecture** models real-world transactional systems elegantly
2. **DLQs aren't optional** – they're your safety net
3. **Offset management + idempotent writes** = reliable, replayable pipelines
4. **Compacted topics** transform Kafka from a log broker into a lightweight data store
5. **SQLite** provides a clear window into transactional sinks

---

## 🎯 Extension Challenges

### 1. Alert Aggregator
Create a separate stream for hourly alert summaries

### 2. Service Segmentation
Introduce per-service partitions for scaling

### 3. Error Classification
Add metadata tags for DLQ error types

### 4. Metrics Export
Design output flow from Kafka to SQLite → CSV dashboards

### 5. Multi-Environment Simulation
Deploy same design in dev/staging with different retention

---

## 📝 Assessment Criteria

| Area | Weight | Focus |
|------|--------|-------|
| Architecture & Design | 25% | Topic design, partitioning strategy |
| Data Integrity | 20% | Offset commit, idempotency |
| DLQ & Error Handling | 15% | DLQ schema, reprocessing |
| Operational Resilience | 15% | Failure handling, recovery |
| Analytical Clarity | 10% | Documentation, diagrams |
| Reflection & Insight | 15% | Trade-offs, design choices |

---

## 🔧 Troubleshooting

### Kafka not starting
```bash
docker-compose down
docker-compose up -d
sleep 30
```

### Consumer not processing
Check consumer lag:
```bash
python3 monitoring/dashboard.py
```

### Database locked
Stop all consumers:
```bash
./stop_consumers.sh
```

### Port conflicts
Change ports in `docker-compose.yaml`:
- Kafka: 29092
- Kafka UI: 8080
- Zookeeper: 2181

---

## 📞 Support

For issues or questions:
1. Check logs in `logs/` directory
2. View Kafka UI at http://localhost:8080
3. Run monitoring dashboard: `./monitor.sh`
4. Check DLQ for error patterns

---

## 📄 License

This project is part of the FinServe Analytics Case Study for educational purposes.

---

## 🙏 Acknowledgments

- Based on the "Real-Time Transactional Event Pipeline using Apache Kafka" case study
- Implements best practices for Kafka stream processing
- Demonstrates production-ready patterns for data reliability
