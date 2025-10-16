# FinServe Analytics - Architecture Design Document

## 1. System Architecture Overview

### 1.1 High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        CSV Data Sources                         │
│                  (Auth, Payment, UX Services)                   │
└────────────────────────────┬────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│                       Kafka Connect Source Connectors                              │
│              (Convert CSV → JSON + Metadata)                    │
└────────────────────────────┬────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│                   Kafka Topic: logs.raw                         │
│            (Raw CSV events, Partitioned by service)             │
└────────────────────────────┬────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Parser Consumer                              │
│         (Validate, Normalize, Schema Transformation)            │
└────────────┬───────────────────────────────────┬────────────────┘
             │                                   │
             ▼                                   ▼
┌──────────────────────┐              ┌─────────────────────────┐
│ events.parsed Topic  │              │   DLQ Topic             │
│  (Normalized Events) │              │  (Failed Messages)      │
└──────────┬───────────┘              └───────────┬─────────────┘
           │                                      │
           ▼                                      ▼
┌─────────────────────────────────────┐  ┌────────────────────┐
│      Enricher Consumer              │  │  DLQ Consumer      │
│  (Risk Scoring, Metadata Addition)  │  │  (Error Logging)   │
└────────────┬────────────────────────┘  └────────────────────┘
             │
             ▼
┌─────────────────────────────────────────────────────────────────┐
│                 events.enriched Topic                           │
│            (Enriched with Risk Scores & Metadata)               │
└──────────────────┬──────────────────────────┬───────────────────┘
                   │                          │
                   ▼                          ▼
        ┌──────────────────────┐    ┌─────────────────────┐
        │  Canonical Storage   │    │   Alerts Topic      │
        │     Consumer         │    │  (Critical Events)  │
        └──────────┬───────────┘    └──────────┬──────────┘
                   │                           │
                   ▼                           ▼
        ┌──────────────────────┐    ┌─────────────────────┐
        │   SQLite Database    │    │  Alerts Consumer    │
        │  - events_enriched   │    │  (Alert Storage)    │
        │  - store_canonical   │    └─────────────────────┘
        │  - alerts_log        │
        │  - dlq_store         │
        └──────────────────────┘
```

---

## 2. Topic Design Strategy

### 2.1 Partitioning Strategy

#### logs.raw (3 partitions)
- **Key**: service name (auth, payment, ux)
- **Rationale**: Ensures all events from same service go to same partition
- **Ordering**: Maintains event order per service
- **Parallelism**: Allows 3 concurrent consumers

#### events.parsed (3 partitions)
- **Key**: entity_id (user_id)
- **Rationale**: Groups events by user for session tracking
- **Ordering**: Maintains user action sequence
- **Parallelism**: Load balanced across consumers

#### events.enriched (3 partitions)
- **Key**: entity_id
- **Rationale**: Consistent with parsed events
- **Ordering**: Preserves user event timeline
- **Use case**: Enables user behavior analysis

#### alerts (1 partition)
- **Key**: None (round-robin)
- **Rationale**: Low volume, order not critical
- **Processing**: Single consumer for simplicity

#### store.canonical (1 partition, COMPACTED)
- **Key**: entity_id
- **Rationale**: Latest state per entity
- **Cleanup**: Log compaction keeps only latest value per key
- **Recovery**: Fast state rebuild from compacted log

#### topic.logs.dlq (1 partition)
- **Key**: None
- **Rationale**: Error isolation, sequential processing
- **Retention**: 14 days for error analysis

---

## 3. Data Schema Evolution

### 3.1 Raw Event Schema (logs.raw)

```json
{
  "event_id": "uuid-v4",
  "service": "auth|payment|ux",
  "entity_id": "USER0001",
  "raw_data": {
    "timestamp": "2025-10-14 10:30:00",
    "user_id": "USER0001",
    "event_type": "login",
    "status": "success",
    "...": "service-specific fields"
  },
  "ingestion_timestamp": "2025-10-14T10:30:05.123Z"
}
```

### 3.2 Parsed Event Schema (events.parsed)

```json
{
  "event_id": "uuid-v4",
  "entity_id": "USER0001",
  "service": "auth",
  "event_type": "login",
  "status": "success",
  "amount": null,
  "metadata": {
    "ip_address": "192.168.1.1",
    "device": "mobile"
  },
  "original_timestamp": "2025-10-14 10:30:00",
  "parsed_timestamp": "2025-10-14T10:30:06.456Z"
}
```

### 3.3 Enriched Event Schema (events.enriched)

```json
{
  "event_id": "uuid-v4",
  "entity_id": "USER0001",
  "service": "auth",
  "event_type": "login",
  "status": "failed",
  "amount": null,
  "risk_score": 75,
  "metadata": {
    "ip_address": "192.168.1.1",
    "device": "mobile",
    "geo_location": "US-East"
  },
  "flags": ["medium_risk"],
  "original_timestamp": "2025-10-14 10:30:00",
  "parsed_timestamp": "2025-10-14T10:30:06.456Z",
  "enriched_at": "2025-10-14T10:30:07.789Z"
}
```

### 3.4 Alert Schema (alerts)

```json
{
  "alert_id": "ALERT-abc123",
  "event_id": "uuid-v4",
  "service": "auth",
  "alert_type": "failure_detected",
  "severity": "warning|critical",
  "message": "Failure Detected for auth",
  "event_data": {
    "event_type": "login",
    "status": "failed",
    "risk_score": 75
  },
  "created_at": "2025-10-14T10:30:08.000Z"
}
```

### 3.5 DLQ Message Schema (topic.logs.dlq)

```json
{
  "original_topic": "logs.raw",
  "partition": 1,
  "offset": 12345,
  "error_reason": "JSON parse error: Expecting value",
  "payload": "{malformed json}",
  "handler_stage": "parser",
  "timestamp": "2025-10-14T10:30:09.000Z"
}
```

---

## 4. Consumer Design Patterns

### 4.1 Parser Consumer

**Pattern**: Transform + Validate + Route

```python
def process():
    messages = consumer.poll()
    for message in messages:
        try:
            validated = validate(message)
            normalized = normalize(validated)
            producer.send('events.parsed', normalized)
        except ValidationError as e:
            send_to_dlq(message, error=str(e))
    
    producer.flush()
    consumer.commit()  # After successful processing
```

**Guarantees**:
- At-least-once delivery
- Invalid messages → DLQ
- Manual offset commit after successful processing

### 4.2 Enricher Consumer

**Pattern**: Enrich + Alert Generation

```python
def process():
    messages = consumer.poll()
    for message in messages:
        enriched = enrich(message)
        producer.send('events.enriched', enriched)
        
        if should_alert(enriched):
            alert = create_alert(enriched)
            producer.send('alerts', alert)
    
    producer.flush()
    consumer.commit()
```

**Features**:
- Risk score calculation
- Conditional alert generation
- Metadata enrichment

### 4.3 Canonical Storage Consumer

**Pattern**: Idempotent DB Write + Compacted Topic Update

```python
def process():
    messages = consumer.poll()
    
    conn.begin_transaction()
    try:
        for message in messages:
            # Idempotent UPSERT
            upsert_enriched_event(conn, message)
            
            # Update canonical state
            canonical = update_canonical_state(conn, message)
            
            # Send to compacted topic
            producer.send('store.canonical', key=entity_id, value=canonical)
        
        conn.commit()  # DB transaction
        producer.flush()
        consumer.commit()  # Kafka offset
        
    except Exception:
        conn.rollback()
        raise
```

**Guarantees**:
- Exactly-once-like semantics via idempotency
- Transactional consistency (DB + Kafka)
- State recovery from compacted topic

---

## 5. Reliability Mechanisms

### 5.1 Idempotent Writes

**Database Level**:
```sql
INSERT INTO events_enriched (event_id, ...) VALUES (?, ...)
ON CONFLICT(event_id) DO UPDATE SET ...
```

**Benefits**:
- Safe message replay
- Handles duplicates from retries
- Crash recovery without data corruption

### 5.2 Offset Commit Strategy

**Process Flow**:
1. Poll messages from Kafka
2. Process batch
3. **Commit to database** (transaction)
4. Flush Kafka producer
5. **Commit Kafka offset** (only after DB commit)

**Failure Scenarios**:
- DB commit fails → No offset commit → Reprocess (idempotent)
- Kafka commit fails → Reprocess (idempotent)
- Crash after DB commit → May reprocess (idempotent)

### 5.3 Dead Letter Queue (DLQ)

**Triggers**:
- JSON parse errors
- Schema validation failures
- Missing required fields
- Type conversion errors

**Recovery Process**:
1. DLQ consumer logs error
2. Operator inspects payload
3. Fix data or schema
4. Manual/automated replay

**Storage**:
- Kafka topic: `topic.logs.dlq`
- SQLite table: `dlq_store`

---

## 6. Performance Optimization

### 6.1 Batch Processing

- **Batch size**: 50-100 messages
- **Benefits**: Reduces DB round-trips, improves throughput
- **Trade-off**: Slight increase in latency

### 6.2 Parallel Processing

- **Parser**: 3 consumer instances (one per partition)
- **Enricher**: 3 consumer instances
- **Storage**: 3 consumer instances
- **Scaling**: Add more consumers up to partition count

### 6.3 Compaction

- **store.canonical** uses log compaction
- Keeps only latest value per entity_id
- Reduces storage footprint
- Enables fast state recovery

---

## 7. Monitoring Strategy

### 7.1 Metrics Collection

**Kafka Metrics**:
- Topic lag (messages behind)
- Partition offsets
- Consumer group state

**Application Metrics**:
- Messages processed per second
- DLQ message count
- Alert volume per service
- Database commit latency

**Database Metrics**:
- Record counts per table
- Duplicate detection rate
- Query performance

### 7.2 Alerting Rules

1. **Consumer Lag > 1000**: Scale consumers
2. **DLQ Rate > 5%**: Investigate data quality
3. **DB Latency > 500ms**: Optimize queries
4. **Alert Volume Spike**: Check service health

---

## 8. Failure Recovery Plans

### 8.1 Producer Failure
- **Impact**: Temporary ingestion pause
- **Recovery**: Restart producer, Kafka buffers retained
- **Data Loss**: None (buffered in Kafka)

### 8.2 Consumer Failure
- **Impact**: Processing pause, lag increases
- **Recovery**: Restart consumer, reprocess from last offset
- **Data Loss**: None (idempotent processing)

### 8.3 Database Failure
- **Impact**: Storage unavailable
- **Recovery**: Fix DB, replay from Kafka (within retention)
- **State Recovery**: Use `store.canonical` compacted topic

### 8.4 Network Partition
- **Impact**: Temporary unavailability
- **Recovery**: Automatic retry with exponential backoff
- **Guarantees**: At-least-once delivery maintained

---

## 9. Scalability Considerations

### 9.1 Horizontal Scaling

**Current**:
- 3 partitions → max 3 consumers per stage

**Scaling Up**:
1. Increase partitions (requires topic recreation or partition expansion)
2. Add consumer instances (up to partition count)
3. Scale database (SQLite → PostgreSQL/MySQL)

### 9.2 Vertical Scaling

- Increase batch size (50 → 500)
- Optimize DB indexes
- Use connection pooling
- Increase Kafka retention

---

## 10. Security Considerations

### 10.1 Current Implementation
- No authentication (development only)
- Plaintext communication
- Local SQLite database

### 10.2 Production Recommendations
1. **Kafka Security**:
   - SSL/TLS encryption
   - SASL authentication
   - ACLs for topic access

2. **Database Security**:
   - Encrypted connections
   - Access control
   - Audit logging

3. **Application Security**:
   - Input validation
   - Sanitize error messages
   - Secrets management

---

## 11. Deployment Architecture

### 11.1 Development
- Docker Compose (single machine)
- SQLite database
- Local file system

### 11.2 Production (Recommended)
- **Kafka**: Managed service (Confluent Cloud, AWS MSK)
- **Database**: PostgreSQL/MySQL with replication
- **Orchestration**: Kubernetes
- **Monitoring**: Prometheus + Grafana
- **Logging**: ELK Stack

---

## 12. Cost Optimization

### 12.1 Storage
- Retention policies per topic
- Log compaction for canonical state
- Archive old data to S3/cold storage

### 12.2 Compute
- Right-size consumer instances
- Auto-scaling based on lag
- Batch processing to reduce overhead

### 12.3 Network
- Minimize cross-AZ traffic
- Use compression (Kafka producer/consumer)
- Optimize message size

---

## 13. Testing Strategy

### 13.1 Unit Tests
- Schema validation
- Data transformation logic
- Risk score calculation

### 13.2 Integration Tests
- End-to-end pipeline
- Failure injection
- DLQ behavior
- Idempotency verification

### 13.3 Performance Tests
- Throughput benchmarks
- Latency measurements
- Scale testing (1K, 10K, 100K msgs/sec)

### 13.4 Chaos Testing
- Random consumer kills
- Network failures
- Database unavailability
- Message corruption

---

## 14. Future Enhancements

1. **Stream Processing**: Use Kafka Streams or Flink
2. **Real-time Dashboards**: Grafana with Kafka metrics
3. **Machine Learning**: Anomaly detection on events
4. **Multi-Region**: Geographic replication
5. **Schema Registry**: Centralized schema management
6. **CDC**: Change Data Capture from operational DBs

---

## 15. Conclusion

This architecture provides:
- ✅ **Reliability**: Idempotent processing, DLQ, offset management
- ✅ **Scalability**: Horizontal scaling via partitions
- ✅ **Observability**: Monitoring, alerting, DLQ analysis
- ✅ **Maintainability**: Clear separation of concerns
- ✅ **Recovery**: State rebuilding from compacted topics

The design balances simplicity (for learning) with production-ready patterns, making it an excellent foundation for real-world event-driven systems.
