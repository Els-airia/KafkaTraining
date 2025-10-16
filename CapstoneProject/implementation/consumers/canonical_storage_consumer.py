#!/usr/bin/env python3
""    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(os.path.join(os.path.dirname(__file__), '../logs/canonical.log')),
        logging.StreamHandler()
    ]
)rve Analytics - Canonical Storage Consumer
Consumes from events.enriched, stores in SQLite with idempotent writes
Also produces to store.canonical (compacted topic)
"""

import json
import sqlite3
import time
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer
from colorama import Fore, Style, init
import logging
import os

init(autoreset=True)

KAFKA_BOOTSTRAP_SERVERS = ['localhost:29092']
INPUT_TOPIC = 'events.enriched'
CANONICAL_TOPIC = 'store.canonical'
CONSUMER_GROUP = 'canonical-storage-group'
DB_PATH = os.path.join(os.path.dirname(__file__), '..', 'database', 'finserve_analytics.db')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('../logs/canonical_storage.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class CanonicalStorageConsumer:
    def __init__(self):
        self.consumer = KafkaConsumer(
            INPUT_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=CONSUMER_GROUP,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda k: k.decode('utf-8') if k else None,
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            max_poll_records=100
        )
        
        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all'
        )
        
        self.db_path = DB_PATH
        self.stored_count = 0
        self.duplicate_count = 0
    
    def get_db_connection(self):
        """Get database connection"""
        return sqlite3.connect(self.db_path)
    
    def store_enriched_event(self, conn, event):
        """Store enriched event in database (idempotent upsert)"""
        cursor = conn.cursor()
        
        # UPSERT into events_enriched table
        cursor.execute('''
            INSERT INTO events_enriched (
                event_id, entity_id, service, event_type, status,
                amount, risk_score, metadata, enriched_at, original_timestamp
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(event_id) DO UPDATE SET
                entity_id = excluded.entity_id,
                service = excluded.service,
                event_type = excluded.event_type,
                status = excluded.status,
                amount = excluded.amount,
                risk_score = excluded.risk_score,
                metadata = excluded.metadata,
                enriched_at = excluded.enriched_at,
                original_timestamp = excluded.original_timestamp
        ''', (
            event['event_id'],
            event['entity_id'],
            event['service'],
            event.get('event_type'),
            event.get('status'),
            event.get('amount'),
            event.get('risk_score'),
            json.dumps(event.get('metadata', {})),
            event.get('enriched_at'),
            event.get('original_timestamp')
        ))
        
        rows_affected = cursor.rowcount
        return rows_affected
    
    def update_canonical_state(self, conn, event):
        """Update canonical state table with latest entity state"""
        cursor = conn.cursor()
        
        # Check if entity exists
        cursor.execute(
            'SELECT event_count, first_seen FROM store_canonical WHERE entity_id = ?',
            (event['entity_id'],)
        )
        result = cursor.fetchone()
        
        if result:
            event_count, first_seen = result
            event_count += 1
        else:
            event_count = 1
            first_seen = event.get('original_timestamp', datetime.now().isoformat())
        
        # UPSERT canonical state
        cursor.execute('''
            INSERT INTO store_canonical (
                entity_id, service, last_event_id, last_event_type,
                last_status, last_amount, last_risk_score,
                event_count, first_seen
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(entity_id) DO UPDATE SET
                service = excluded.service,
                last_event_id = excluded.last_event_id,
                last_event_type = excluded.last_event_type,
                last_status = excluded.last_status,
                last_amount = excluded.last_amount,
                last_risk_score = excluded.last_risk_score,
                event_count = excluded.event_count,
                last_updated = CURRENT_TIMESTAMP
        ''', (
            event['entity_id'],
            event['service'],
            event['event_id'],
            event.get('event_type'),
            event.get('status'),
            event.get('amount'),
            event.get('risk_score'),
            event_count,
            first_seen
        ))
        
        # Create canonical snapshot for compacted topic
        canonical_snapshot = {
            'entity_id': event['entity_id'],
            'service': event['service'],
            'last_event_id': event['event_id'],
            'last_event_type': event.get('event_type'),
            'last_status': event.get('status'),
            'last_amount': event.get('amount'),
            'last_risk_score': event.get('risk_score'),
            'event_count': event_count,
            'updated_at': datetime.now().isoformat()
        }
        
        return canonical_snapshot
    
    def process_batch(self):
        """Process a batch of messages with transactional DB writes"""
        messages = self.consumer.poll(timeout_ms=1000)
        
        if not messages:
            return
        
        batch_start = time.time()
        batch_count = 0
        
        # Get database connection
        conn = self.get_db_connection()
        
        try:
            # Start transaction
            conn.execute('BEGIN TRANSACTION')
            
            for topic_partition, records in messages.items():
                for message in records:
                    try:
                        event = message.value
                        
                        # Store enriched event (idempotent)
                        rows_affected = self.store_enriched_event(conn, event)
                        
                        if rows_affected == 0:
                            self.duplicate_count += 1
                            logger.debug(f"Duplicate event: {event['event_id']}")
                        
                        # Update canonical state
                        canonical_snapshot = self.update_canonical_state(conn, event)
                        
                        # Send to compacted topic
                        self.producer.send(
                            CANONICAL_TOPIC,
                            key=event['entity_id'],
                            value=canonical_snapshot
                        )
                        
                        self.stored_count += 1
                        batch_count += 1
                        
                    except Exception as e:
                        logger.error(f"Error storing event: {e}")
                        conn.rollback()
                        raise
            
            # Commit database transaction
            conn.commit()
            
            # Flush Kafka producer
            self.producer.flush()
            
            # Commit Kafka offsets AFTER successful DB commit
            self.consumer.commit()
            
            batch_duration = time.time() - batch_start
            
            if batch_count > 0:
                logger.info(
                    f"{Fore.GREEN}Stored batch: {batch_count} events "
                    f"in {batch_duration:.2f}s{Style.RESET_ALL}"
                )
        
        except Exception as e:
            logger.error(f"Batch processing failed: {e}")
            conn.rollback()
        
        finally:
            conn.close()
    
    def run(self):
        """Run the canonical storage consumer"""
        print(f"\n{'='*80}")
        print(f"{Fore.CYAN}CANONICAL STORAGE CONSUMER STARTED{Style.RESET_ALL}")
        print(f"{'='*80}")
        print(f"Input Topic: {INPUT_TOPIC}")
        print(f"Canonical Topic: {CANONICAL_TOPIC}")
        print(f"Database: {self.db_path}")
        print(f"Consumer Group: {CONSUMER_GROUP}\n")
        
        try:
            while True:
                self.process_batch()
                
                if self.stored_count % 100 == 0 and self.stored_count > 0:
                    print(f"\n{Fore.YELLOW}Statistics:{Style.RESET_ALL}")
                    print(f"  Stored: {self.stored_count}")
                    print(f"  Duplicates: {self.duplicate_count}\n")
                
        except KeyboardInterrupt:
            print(f"\n{Fore.YELLOW}✓ Canonical storage consumer stopped{Style.RESET_ALL}")
        finally:
            self.close()
    
    def close(self):
        """Close connections"""
        self.producer.close()
        self.consumer.close()
        
        print(f"\n{Fore.GREEN}Final Statistics:{Style.RESET_ALL}")
        print(f"  Total Stored: {self.stored_count}")
        print(f"  Total Duplicates: {self.duplicate_count}")

if __name__ == "__main__":
    consumer = CanonicalStorageConsumer()
    consumer.run()
