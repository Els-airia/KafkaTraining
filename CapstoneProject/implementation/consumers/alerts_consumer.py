#!/usr/bin/env python3
"""
FinServe Analytics - Alerts Consumer
Consumes from alerts topic and stores in database
"""

import json
import sqlite3
import time
from kafka import KafkaConsumer
from colorama import Fore, Style, init
import logging
import os

init(autoreset=True)

KAFKA_BOOTSTRAP_SERVERS = ['localhost:29092']
ALERTS_TOPIC = 'alerts'
CONSUMER_GROUP = 'alerts-storage-group'
DB_PATH = os.path.join(os.path.dirname(__file__), '..', 'database', 'finserve_analytics.db')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(os.path.join(os.path.dirname(__file__), '../logs/alerts.log')),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class AlertsConsumer:
    def __init__(self):
        self.consumer = KafkaConsumer(
            ALERTS_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=CONSUMER_GROUP,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            max_poll_records=50
        )
        
        self.db_path = DB_PATH
        self.alert_count = 0
    
    def get_db_connection(self):
        """Get database connection"""
        return sqlite3.connect(self.db_path)
    
    def store_alert(self, conn, alert):
        """Store alert in database"""
        cursor = conn.cursor()
        
        cursor.execute('''
            INSERT INTO alerts_log (
                event_id, service, alert_type, severity,
                message, event_data
            ) VALUES (?, ?, ?, ?, ?, ?)
        ''', (
            alert.get('event_id'),
            alert['service'],
            alert['alert_type'],
            alert['severity'],
            alert.get('message'),
            json.dumps(alert.get('event_data', {}))
        ))
        
        return cursor.lastrowid
    
    def process_batch(self):
        """Process alert messages"""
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
                        alert = message.value
                        
                        # Store alert
                        alert_id = self.store_alert(conn, alert)
                        
                        # Log based on severity
                        severity_color = Fore.RED if alert['severity'] == 'critical' else Fore.YELLOW
                        
                        logger.warning(
                            f"{severity_color}🚨 ALERT #{alert_id}: "
                            f"[{alert['severity'].upper()}] {alert['message']} "
                            f"(Service: {alert['service']}){Style.RESET_ALL}"
                        )
                        
                        self.alert_count += 1
                        batch_count += 1
                        
                    except Exception as e:
                        logger.error(f"Error processing alert: {e}")
            
            conn.commit()
            self.consumer.commit()
            
        except Exception as e:
            logger.error(f"Alert batch processing failed: {e}")
            conn.rollback()
        
        finally:
            conn.close()
    
    def run(self):
        """Run the alerts consumer"""
        print(f"\n{'='*80}")
        print(f"{Fore.YELLOW}ALERTS CONSUMER STARTED{Style.RESET_ALL}")
        print(f"{'='*80}")
        print(f"Alerts Topic: {ALERTS_TOPIC}")
        print(f"Database: {self.db_path}")
        print(f"Consumer Group: {CONSUMER_GROUP}\n")
        print(f"{Fore.YELLOW}Monitoring for alerts...{Style.RESET_ALL}\n")
        
        try:
            while True:
                self.process_batch()
                
                if self.alert_count % 20 == 0 and self.alert_count > 0:
                    print(f"\n{Fore.CYAN}Total Alerts Processed: {self.alert_count}{Style.RESET_ALL}\n")
                
        except KeyboardInterrupt:
            print(f"\n{Fore.YELLOW}✓ Alerts consumer stopped{Style.RESET_ALL}")
        finally:
            self.close()
    
    def close(self):
        """Close consumer"""
        self.consumer.close()
        
        print(f"\n{Fore.GREEN}Total Alerts: {self.alert_count}{Style.RESET_ALL}")

if __name__ == "__main__":
    consumer = AlertsConsumer()
    consumer.run()
