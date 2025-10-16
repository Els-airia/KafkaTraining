#!/usr/bin/env python3
"""
Kafka to SQLite Consumer
Listens to 'orders' topic and stores data in SQLite database with manual commit mode
"""

import json
import sqlite3
import logging
import os
from kafka import KafkaConsumer, errors as kafka_errors
from datetime import datetime

# Kafka configuration with multiple bootstrap candidates
BOOTSTRAP_CANDIDATES = [
    os.getenv("KAFKA_BOOTSTRAP", ""),
    "localhost:29092",
    "localhost:9092",
    "kafka:9092"
]
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "orders")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", 'orders-sqlite-consumer-group')

# SQLite configuration
DB_FILE = 'orders.db'
BATCH_SIZE = 10  # Number of messages to process before commit

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def create_database():
    """Create SQLite database and orders table if not exists"""
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS orders (
            order_id INTEGER PRIMARY KEY,
            user_id TEXT NOT NULL,
            order_amount REAL NOT NULL,
            order_status TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    
    conn.commit()
    conn.close()
    print(f"✅ Database '{DB_FILE}' initialized successfully")

def _expand_bootstrap_list():
    servers = []
    for raw in BOOTSTRAP_CANDIDATES:
        if not raw:
            continue
        for part in raw.split(','):
            part = part.strip()
            if part and part not in servers:
                servers.append(part)
    return servers

def create_consumer():
    """Create and return a Kafka consumer instance with manual commit, trying fallbacks."""
    last_error = None
    tried = []
    for server in _expand_bootstrap_list():
        try:
            consumer = KafkaConsumer(
                TOPIC_NAME,
                bootstrap_servers=[server],
                group_id=GROUP_ID,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                auto_offset_reset='earliest',
                enable_auto_commit=False,
                max_poll_records=BATCH_SIZE,
                request_timeout_ms=15000,
                api_version_auto_timeout_ms=10000
            )
            # Trigger metadata fetch
            consumer.partitions_for_topic(TOPIC_NAME)
            print(f"✅ Connected to Kafka broker at {server}")
            if server != _expand_bootstrap_list()[0]:
                print(f"ℹ️ Using fallback bootstrap server (tried {tried + [server]})")
            print(f"✅ Subscribed to topic '{TOPIC_NAME}' with group '{GROUP_ID}'")
            print(f"✅ Manual commit mode enabled (batch size: {BATCH_SIZE})")
            return consumer
        except Exception as e:
            print(f"⚠️  Failed to connect using {server}: {e}")
            last_error = e
            tried.append(server)
    print("❌ Could not connect to any Kafka bootstrap servers. Tried: " + ", ".join(tried))
    raise last_error

def is_duplicate(cursor, order_id):
    """Check if order already exists in database"""
    cursor.execute('SELECT order_id FROM orders WHERE order_id = ?', (order_id,))
    return cursor.fetchone() is not None

def insert_order(cursor, order):
    """Insert order into SQLite database"""
    cursor.execute('''
        INSERT INTO orders (order_id, user_id, order_amount, order_status, timestamp)
        VALUES (?, ?, ?, ?, ?)
    ''', (
        order['order_id'],
        order['user_id'],
        order['order_amount'],
        order['order_status'],
        order['timestamp']
    ))

def process_messages(consumer):
    """Process messages from Kafka and store in SQLite"""
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    
    message_count = 0
    duplicate_count = 0
    batch_count = 0
    
    print("\n" + "="*80)
    print("🚀 Starting to consume messages from Kafka...")
    print("="*80 + "\n")
    
    try:
        for message in consumer:
            try:
                order = message.value
                message_count += 1
                
                # Check for duplicates
                if is_duplicate(cursor, order['order_id']):
                    duplicate_count += 1
                    print(f"⚠️  Duplicate detected - Order ID: {order['order_id']} | "
                          f"User: {order['user_id']} | Skipped")
                    logger.warning(f"Duplicate order skipped: {order['order_id']}")
                    continue
                
                # Insert order
                insert_order(cursor, order)
                
                # Beautiful console output
                print(f"📦 Message {message_count:3d} | "
                      f"Order ID: {order['order_id']:3d} | "
                      f"User: {order['user_id']:7s} | "
                      f"Amount: ${order['order_amount']:6.2f} | "
                      f"Status: {order['order_status']:10s} | "
                      f"Partition: {message.partition} | "
                      f"Offset: {message.offset}")
                
                logger.info(f"Order {order['order_id']} inserted successfully")
                
                # Batch commit
                if message_count % BATCH_SIZE == 0:
                    conn.commit()
                    consumer.commit()
                    batch_count += 1
                    print(f"\n✅ Batch {batch_count} committed ({BATCH_SIZE} messages) - "
                          f"Total: {message_count}, Duplicates: {duplicate_count}\n")
                    logger.info(f"Batch {batch_count} committed to database and Kafka")
                    
            except Exception as e:
                print(f"❌ Error processing message: {e}")
                logger.error(f"Error processing message: {e}")
                conn.rollback()
    
    except KeyboardInterrupt:
        print("\n\n⚠️  Consumer interrupted by user")
        
    finally:
        # Commit any remaining messages
        if message_count % BATCH_SIZE != 0:
            conn.commit()
            consumer.commit()
            print(f"\n✅ Final batch committed ({message_count % BATCH_SIZE} messages)")
        
        # Close connections
        cursor.close()
        conn.close()
        consumer.close()
        
        # Summary
        print("\n" + "="*80)
        print("📊 Consumer Summary:")
        print(f"   Total messages processed: {message_count}")
        print(f"   Duplicates skipped: {duplicate_count}")
        print(f"   Orders inserted: {message_count - duplicate_count}")
        print(f"   Batches committed: {batch_count + (1 if message_count % BATCH_SIZE != 0 else 0)}")
        print("="*80 + "\n")
        print("🔚 Consumer closed successfully")

def main():
    """Main function"""
    try:
        # Create database
        create_database()
        
        # Create consumer
        consumer = create_consumer()
        
        # Process messages
        process_messages(consumer)
        
    except Exception as e:
        print(f"❌ Error in main: {e}")
        logger.error(f"Fatal error: {e}")

if __name__ == "__main__":
    main()
