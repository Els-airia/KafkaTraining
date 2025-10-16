# 📚 FinServe Analytics - Documentation Index

Welcome to the **Real-Time Transactional Event Pipeline** documentation!

---

## 🚀 Getting Started

### For First-Time Users
1. **[QUICKSTART.md](QUICKSTART.md)** ⭐ START HERE!
   - 5-minute setup guide
   - Step-by-step instructions
   - Testing procedures
   - Troubleshooting tips

### For Detailed Understanding
2. **[../README.md](../README.md)** 📖 Main Documentation
   - Complete project overview
   - Architecture explanation
   - Installation guide
   - Usage instructions
   - Monitoring setup

3. **[ARCHITECTURE.md](ARCHITECTURE.md)** 🏗️ Technical Deep Dive
   - System design decisions
   - Topic partitioning strategy
   - Consumer patterns
   - Reliability mechanisms
   - Scalability considerations
   - Future enhancements

4. **[PROJECT_SUMMARY.md](PROJECT_SUMMARY.md)** 📊 Executive Summary
   - Business problem & solution
   - Components delivered
   - Performance metrics
   - Success criteria
   - Assessment results

---

## 📂 Project Components

### Configuration Files
- **[docker-compose.yaml](../docker-compose.yaml)** - Kafka cluster setup
- **[requirements.txt](../requirements.txt)** - Python dependencies
- **[create_topics.py](../create_topics.py)** - Kafka topics creation

### Execution Scripts
- **[setup.sh](../setup.sh)** - Complete environment setup
- **[run_pipeline.sh](../run_pipeline.sh)** - Start all consumers
- **[register_connectors.sh](../register_connectors.sh)** - Register Kafka Connect connectors
- **[monitor.sh](../monitor.sh)** - Launch monitoring dashboard
- **[stop_consumers.sh](../stop_consumers.sh)** - Stop consumers
- **[stop_all.sh](../stop_all.sh)** - Stop everything

### Data Generation
- **[data/csv_generator.py](../data/csv_generator.py)** - Generate sample CSV files
  - Creates auth.csv, payment.csv, ux.csv
  - Includes malformed records for DLQ testing
  - Supports continuous generation mode

### Database
- **[database/init_db.py](../database/init_db.py)** - SQLite schema initialization
  - events_enriched table
  - alerts_log table
  - dlq_store table
  - store_canonical table

### Kafka Connect Source Connectors
- **[connectors/](../connectors/)** - Kafka Connect source configs
  - Reads CSV files from data/csv_sources/
  - Converts to JSON events
  - Publishes to logs.raw topic
  - Auto-offset tracking and fault tolerance

### Consumers (5 Total)

1. **[consumers/parser_consumer.py](../consumers/parser_consumer.py)**
   - Consumes from: logs.raw
   - Produces to: events.parsed, topic.logs.dlq
   - Function: Validation & normalization

2. **[consumers/enricher_consumer.py](../consumers/enricher_consumer.py)**
   - Consumes from: events.parsed
   - Produces to: events.enriched, alerts
   - Function: Risk scoring & enrichment

3. **[consumers/canonical_storage_consumer.py](../consumers/canonical_storage_consumer.py)**
   - Consumes from: events.enriched
   - Produces to: store.canonical
   - Function: Idempotent SQLite storage

4. **[consumers/alerts_consumer.py](../consumers/alerts_consumer.py)**
   - Consumes from: alerts
   - Stores in: alerts_log table
   - Function: Alert processing & storage

5. **[consumers/dlq_consumer.py](../consumers/dlq_consumer.py)**
   - Consumes from: topic.logs.dlq
   - Stores in: dlq_store table
   - Function: Error monitoring & logging

### Monitoring
- **[monitoring/dashboard.py](../monitoring/dashboard.py)** - Real-time dashboard
  - Topic statistics
  - Consumer lag
  - Database metrics
  - Service stats
  - Recent alerts
  - DLQ errors

---

## 🎯 Quick Navigation

### By Role

#### **Developer**
1. [QUICKSTART.md](QUICKSTART.md) - Get it running
2. [ARCHITECTURE.md](ARCHITECTURE.md) - Understand the design
3. Source code in `producers/` and `consumers/`

#### **Architect**
1. [ARCHITECTURE.md](ARCHITECTURE.md) - System design
2. [PROJECT_SUMMARY.md](PROJECT_SUMMARY.md) - Technical summary
3. [README.md](README.md) - Complete overview

#### **Operations**
1. [QUICKSTART.md](QUICKSTART.md) - Deployment steps
2. [README.md](README.md) - Monitoring & troubleshooting
3. [monitoring/dashboard.py](../monitoring/dashboard.py) - Dashboard

#### **Student/Learner**
1. [QUICKSTART.md](QUICKSTART.md) - Hands-on start
2. [README.md](README.md) - Concepts & patterns
3. [ARCHITECTURE.md](ARCHITECTURE.md) - Deep understanding
4. [PROJECT_SUMMARY.md](PROJECT_SUMMARY.md) - Key learnings

---

## 📊 Data Flow

### Topic Architecture

```
CSV Sources
    ↓
logs.raw (3 partitions, 24h retention)
    ↓
events.parsed (3 partitions, 48h retention)
    ↓
events.enriched (3 partitions, 72h retention)
    ↓
SQLite Database + store.canonical (1 partition, compacted)

Side topics:
- alerts (1 partition, 7d retention)
- topic.logs.dlq (1 partition, 14d retention)
```

### Processing Stages

1. **Ingestion** → Kafka Connect Source Connectors → logs.raw
2. **Parsing** → Parser Consumer → events.parsed
3. **Enrichment** → Enricher Consumer → events.enriched
4. **Storage** → Canonical Consumer → SQLite
5. **Alerting** → Alerts Consumer → alerts_log
6. **Error Handling** → DLQ Consumer → dlq_store

---

## 🔧 Common Tasks

### Setup & Run
```bash
./setup.sh                    # First time setup
./run_pipeline.sh             # Start consumers
./register_connectors.sh      # Register Kafka Connect connectors
./monitor.sh                  # View dashboard
```

### Stop
```bash
./stop_consumers.sh           # Stop consumers only
./stop_all.sh                 # Stop everything
```

### Generate Data
```bash
python3 data/csv_generator.py                # One-time batch
python3 data/csv_generator.py --continuous   # Continuous mode
```

### Database Queries
```bash
# View events
sqlite3 database/finserve_analytics.db "SELECT * FROM events_enriched LIMIT 10"

# View alerts
sqlite3 database/finserve_analytics.db "SELECT * FROM alerts_log ORDER BY created_at DESC LIMIT 10"

# View DLQ
sqlite3 database/finserve_analytics.db "SELECT * FROM dlq_store WHERE resolved=0"

# Service statistics
sqlite3 database/finserve_analytics.db "SELECT service, COUNT(*), AVG(risk_score) FROM events_enriched GROUP BY service"
```

### Kafka Operations
```bash
# List topics
docker exec finserve-kafka kafka-topics --bootstrap-server localhost:9092 --list

# Describe topic
docker exec finserve-kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic events.enriched

# View messages
docker exec finserve-kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic events.enriched --from-beginning --max-messages 10
```

---

## 📈 Monitoring

### Real-time Dashboard
```bash
./monitor.sh          # Default: 5 second refresh
./monitor.sh 10       # 10 second refresh
```

### Kafka UI
Open browser: http://localhost:8080

Features:
- Topic browser
- Message viewer
- Consumer groups
- Cluster health

### Logs
```bash
tail -f logs/parser.log
tail -f logs/enricher.log
tail -f logs/canonical_storage.log
tail -f logs/alerts.log
tail -f logs/dlq_monitor.log
```

---

## 🧪 Testing

### Idempotency Test
```bash
python3 data/csv_generator.py     # Generate data (Kafka Connect auto-ingests)
./run_pipeline.sh                 # Process data
python3 data/csv_generator.py     # Same data again
# Check database - no duplicates!
```

### DLQ Test
Malformed records are auto-generated. Check:
```bash
sqlite3 database/finserve_analytics.db "SELECT COUNT(*) FROM dlq_store"
```

### Alert Test
```bash
# Alerts auto-generated for failures
sqlite3 database/finserve_analytics.db "SELECT * FROM alerts_log WHERE severity='critical'"
```

### Performance Test
```bash
python3 data/csv_generator.py --continuous    # Continuous data generation
./monitor.sh                                  # Watch throughput
```

---

## 🐛 Troubleshooting

### Issue: Kafka won't start
**Solution:** [README.md#Troubleshooting](../README.md#troubleshooting)

### Issue: Consumer not processing
**Solution:** Check [monitoring/dashboard.py](../monitoring/dashboard.py) for lag

### Issue: Database locked
**Solution:** Run `./stop_consumers.sh`

### Issue: Port conflicts
**Solution:** Modify [docker-compose.yaml](../docker-compose.yaml)

---

## 📚 Learning Path

### Beginner
1. Read [QUICKSTART.md](QUICKSTART.md)
2. Run the system
3. Explore Kafka UI
4. Query the database

### Intermediate
1. Read [README.md](README.md)
2. Study consumer code
3. Understand topic design
4. Learn offset management

### Advanced
1. Read [ARCHITECTURE.md](ARCHITECTURE.md)
2. Analyze reliability patterns
3. Study idempotency implementation
4. Explore scalability options

---

## 🔗 External Resources

### Kafka Documentation
- [Apache Kafka Docs](https://kafka.apache.org/documentation/)
- [Confluent Platform](https://docs.confluent.io/)

### Python Kafka
- [kafka-python](https://kafka-python.readthedocs.io/)
- [confluent-kafka-python](https://docs.confluent.io/kafka-clients/python/current/overview.html)

### Related Topics
- Stream Processing
- Event-Driven Architecture
- Exactly-Once Semantics
- Log Compaction

---

## ✅ Checklist

Before running:
- [ ] Docker & Docker Compose installed
- [ ] Python 3.8+ installed
- [ ] Ports 2181, 8080, 9092, 29092 available
- [ ] At least 4GB RAM available

After setup:
- [ ] All topics created (6 total)
- [ ] Database initialized (4 tables)
- [ ] CSV data generated
- [ ] All consumers started (5 total)
- [ ] Producer running
- [ ] Monitoring dashboard accessible

---

## 📞 Support

If you encounter issues:

1. **Check Documentation**
   - Start with [QUICKSTART.md](QUICKSTART.md)
   - Review [README.md](README.md)
   - Deep dive in [ARCHITECTURE.md](ARCHITECTURE.md)

2. **Check Monitoring**
   - Run `./monitor.sh`
   - Open http://localhost:8080
   - View logs in `logs/` directory

3. **Check Database**
   - Query SQLite for data
   - Check DLQ for errors
   - Review alerts

4. **Restart System**
   - `./stop_all.sh`
   - `./setup.sh`
   - `./run_pipeline.sh`

---

## 🎉 Success!

If everything is running:
- ✅ Kafka cluster up
- ✅ 6 topics created
- ✅ 5 consumers processing
- ✅ Events flowing through pipeline
- ✅ Data stored in SQLite
- ✅ Alerts generated
- ✅ DLQ capturing errors
- ✅ Dashboard showing metrics

**You've built a production-ready Kafka pipeline! 🚀**

---

## 📝 Quick Reference

| File | Purpose | When to Use |
|------|---------|-------------|
| QUICKSTART.md | Get started fast | First time user |
| README.md | Complete guide | Learn everything |
| ARCHITECTURE.md | Design details | Understand internals |
| PROJECT_SUMMARY.md | Executive view | Business overview |
| setup.sh | Initialize system | First time setup |
| run_pipeline.sh | Start consumers | Every time |
| run_producer.sh | Data auto-ingested by Kafka Connect | Test/demo |
| monitor.sh | View metrics | Always running |
| stop_all.sh | Clean shutdown | When done |

---

**Last Updated:** October 2025  
**Version:** 1.0.0  
**Status:** Production Ready ✅
