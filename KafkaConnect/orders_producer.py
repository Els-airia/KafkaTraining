#!/usr/bin/env python3
"""
Kafka Producer for Order Data
Reads order data from orders.csv and sends it to Kafka topic 'orders'
"""

import json
import csv
import time
import os
from kafka import KafkaProducer, errors as kafka_errors
from datetime import datetime

# Kafka / Topic configuration
# We provide multiple candidate bootstrap servers to improve resilience across
# host vs container execution contexts.
BOOTSTRAP_CANDIDATES = [
    os.getenv("KAFKA_BOOTSTRAP", ""),  # explicit env override (can be comma separated)
    "localhost:29092",  # matches EXTERNAL listener in your docker-compose
    "localhost:9092",   # in case you expose single-listener setup
    "kafka:9092"        # when running code inside a container on the same docker network
]
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "orders")

# CSV file configuration
CSV_FILE = 'data/input/orders.csv'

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

def create_producer():
    """Create and return a Kafka producer instance, trying candidates in order."""
    last_error = None
    servers_tried = []
    for server in _expand_bootstrap_list():
        try:
            producer = KafkaProducer(
                bootstrap_servers=[server],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: str(k).encode('utf-8') if k else None,
                request_timeout_ms=15000,
                api_version_auto_timeout_ms=10000,
                retries=3
            )
            # Force a metadata fetch to validate the connection early
            producer.partitions_for(TOPIC_NAME)  # may be None if topic missing, but validates broker
            print(f"✅ Connected to Kafka broker at {server}")
            if server != _expand_bootstrap_list()[0]:
                print(f"ℹ️ Selected fallback bootstrap server from candidates {servers_tried + [server]}")
            return producer
        except Exception as e:  # broad on purpose to iterate fallbacks
            last_error = e
            servers_tried.append(server)
            print(f"⚠️  Failed to connect using {server}: {e}")
    print("❌ Could not connect to any Kafka bootstrap servers. Tried: " + ", ".join(servers_tried))
    raise last_error

def read_orders_from_csv(csv_file):
    """Read orders from CSV file"""
    orders = []
    if not os.path.exists(csv_file):
        raise FileNotFoundError(f"CSV file not found: {csv_file}")
    
    with open(csv_file, 'r') as file:
        csv_reader = csv.DictReader(file)
        for row in csv_reader:
            order = {
                'order_id': int(row['order_id']),
                'user_id': row['user_id'],
                'order_amount': float(row['order_amount']),
                'order_status': row['order_status'],
                'timestamp': datetime.now().isoformat()
            }
            orders.append(order)
    
    return orders

def send_orders(producer, orders, delay=1):
    """
    Send orders from CSV to Kafka topic
    
    Args:
        producer: KafkaProducer instance
        orders: List of order dictionaries from CSV
        delay: Delay between messages in seconds
    """
    num_orders = len(orders)
    print(f"\n🚀 Starting to send {num_orders} orders from CSV to topic '{TOPIC_NAME}'")
    print("-" * 70)
    
    for i, order in enumerate(orders, 1):
        try:
            # Send to Kafka
            future = producer.send(TOPIC_NAME,
                                   key=str(order['order_id']),
                                   value=order)
            # Shorter timeout; if metadata issue persists we report quickly
            record_metadata = future.get(timeout=15)
            
            # Print confirmation
            print(f"📦 Order {i:3d} | ID: {order['order_id']:3d} | "
                  f"User: {order['user_id']:7s} | "
                  f"Amount: ${order['order_amount']:6.2f} | "
                  f"Status: {order['order_status']:10s} | "
                  f"Partition: {record_metadata.partition}")
            
            # Delay before next message
            if i < num_orders:
                time.sleep(delay)
                
        except kafka_errors.KafkaTimeoutError as e:
            print(f"❌ Timeout sending order {i} (order_id={order['order_id']}). This usually means the broker is unreachable or topic '{TOPIC_NAME}' does not exist.")
            print("   Troubleshooting steps:\n"
                  "   1. Ensure docker-compose is up: docker compose up -d\n"
                  "   2. Check exposed port matches advertised listeners (localhost:29092).\n"
                  "   3. Create topic if missing: kafka-topics.sh --bootstrap-server localhost:29092 --create --topic orders --partitions 1 --replication-factor 1\n"
                  "   4. If running inside a container, set KAFKA_BOOTSTRAP=kafka:9092")
        except kafka_errors.NoBrokersAvailable as e:
            print(f"❌ No brokers available for order {i}. Tried candidates: {_expand_bootstrap_list()} - {e}")
        except Exception as e:
            print(f"❌ Error sending order {i}: {type(e).__name__}: {e}")
    
    print("-" * 70)
    print(f"✅ Successfully sent {num_orders} orders!\n")

def main():
    """Main function"""
    try:
        # Create producer (tries multiple bootstrap servers)
        producer = create_producer()
        
        # Read orders from CSV
        print(f"📖 Reading orders from {CSV_FILE}...")
        orders = read_orders_from_csv(CSV_FILE)
        print(f"✅ Loaded {len(orders)} orders from CSV\n")
        
        # Send orders (customize delay as needed)
        delay = 0.5      # Delay between messages in seconds
        
        send_orders(producer, orders=orders, delay=delay)
        
        # Close producer
        producer.flush()
        producer.close()
        print("🔚 Producer closed successfully")
        
    except FileNotFoundError as e:
        print(f"❌ {e}")
    except KeyboardInterrupt:
        print("\n⚠️  Producer interrupted by user")
    except Exception as e:
        print(f"❌ Error in main: {e}")

if __name__ == "__main__":
    main()
