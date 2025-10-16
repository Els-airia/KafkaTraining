#!/usr/bin/env python3
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(os.path.join(os.path.dirname(__file__), '../logs/dlq.log')),
        logging.StreamHandler()
    ]
)Serve Analytics - DLQ Consumer
Monitors Dead Letter Queue and logs failed messages to database
"""

import json
import sqlite3
import time
from datetime import datetime
from kafka import KafkaConsumer
from colorama import Fore, Style, init
import logging
import os

init(autoreset=True)

KAFKA_BOOTSTRAP_SERVERS = ['localhost:29092']
DLQ_TOPIC = 'topic.logs.dlq'
CONSUMER_GROUP = 'dlq-monitor-group'
DB_PATH = os.path.join(os.path.dirname(__file__), '..', 'database', 'finserve_analytics.db')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('../logs/dlq_monitor.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class DLQConsumer:
    def __init__(self):
        self.consumer = KafkaConsumer(
            DLQ_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=CONSUMER_GROUP,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            max_poll_records=50
        )
        
        self.db_path = DB_PATH
        self.dlq_count = 0
    
    def get_db_connection(self):
        """Get database connection"""
        return sqlite3.connect(self.db_path)
    
    def store_dlq_message(self, conn, dlq_message):
        """Store DLQ message in database"""
        cursor = conn.cursor()
        
        cursor.execute('''
            INSERT INTO dlq_store (
                original_topic, partition, offset, error_reason,
                payload, handler_stage, timestamp
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
        ''', (
            dlq_message['original_topic'],
            dlq_message.get('partition'),
            dlq_message.get('offset'),
            dlq_message['error_reason'],
            json.dumps(dlq_message['payload']),
            dlq_message.get('handler_stage', 'unknown'),
            dlq_message.get('timestamp', datetime.now().isoformat())
        ))
        
        return cursor.lastrowid
    
    def process_batch(self):
        """Process DLQ messages"""
        messages = self.consumer.poll(timeout_ms=1000)
        
        if not messages:
            return
        
        conn = self.get_db_connection()
        batch_count = 0
        
        try:
            conn.execute('BEGIN TRANSACTION')
            
            for topic_partition, records in messages.items():
                for message in records:
                    try:
                        dlq_message = message.value
                        
                        # Store in database
                        dlq_id = self.store_dlq_message(conn, dlq_message)
                        
                        # Log the error
                        logger.error(
                            f"{Fore.RED}DLQ Message #{dlq_id}: "
                            f"Stage={dlq_message.get('handler_stage')} "
                            f"Reason={dlq_message['error_reason']}{Style.RESET_ALL}"
                        )
                        
                        self.dlq_count += 1
                        batch_count += 1
                        
                    except Exception as e:
                        logger.error(f"Error processing DLQ message: {e}")
            
            conn.commit()
            self.consumer.commit()
            
            if batch_count > 0:
                print(f"{Fore.YELLOW}⚠ Processed {batch_count} DLQ messages{Style.RESET_ALL}")
        
        except Exception as e:
            logger.error(f"DLQ batch processing failed: {e}")
            conn.rollback()
        
        finally:
            conn.close()
    
    def run(self):
        """Run the DLQ consumer"""
        print(f"\n{'='*80}")
        print(f"{Fore.RED}DLQ MONITOR CONSUMER STARTED{Style.RESET_ALL}")
        print(f"{'='*80}")
        print(f"DLQ Topic: {DLQ_TOPIC}")
        print(f"Database: {self.db_path}")
        print(f"Consumer Group: {CONSUMER_GROUP}\n")
        print(f"{Fore.YELLOW}Monitoring for failed messages...{Style.RESET_ALL}\n")
        
        try:
            while True:
                self.process_batch()
                time.sleep(1)
                
        except KeyboardInterrupt:
            print(f"\n{Fore.YELLOW}✓ DLQ consumer stopped{Style.RESET_ALL}")
        finally:
            self.close()
    
    def close(self):
        """Close consumer"""
        self.consumer.close()
        
        print(f"\n{Fore.GREEN}Total DLQ Messages: {self.dlq_count}{Style.RESET_ALL}")

if __name__ == "__main__":
    consumer = DLQConsumer()
    consumer.run()
