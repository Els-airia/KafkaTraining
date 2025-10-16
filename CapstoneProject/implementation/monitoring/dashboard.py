#!/usr/bin/env python3
"""
FinServe Analytics - Monitoring Dashboard
Provides real-time monitoring of the Kafka pipeline
"""

import sqlite3
import json
from datetime import datetime, timedelta
from kafka.admin import KafkaAdminClient
from kafka import KafkaConsumer
from colorama import Fore, Style, init
from tabulate import tabulate
import time
import os

init(autoreset=True)

KAFKA_BOOTSTRAP_SERVERS = ['localhost:29092']
DB_PATH = os.path.join(os.path.dirname(__file__), '..', 'database', 'finserve_analytics.db')

class PipelineMonitor:
    def __init__(self):
        self.admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
        self.db_path = DB_PATH
    
    def get_db_connection(self):
        """Get database connection"""
        return sqlite3.connect(self.db_path)
    
    def get_topic_stats(self):
        """Get Kafka topic statistics"""
        topics = [
            'logs.raw', 'events.parsed', 'events.enriched',
            'alerts', 'store.canonical', 'topic.logs.dlq'
        ]
        
        stats = []
        
        for topic in topics:
            try:
                consumer = KafkaConsumer(
                    topic,
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    auto_offset_reset='latest',
                    enable_auto_commit=False,
                    consumer_timeout_ms=1000
                )
                
                # Get partition info
                partitions = consumer.partitions_for_topic(topic)
                if partitions:
                    partition_count = len(partitions)
                    
                    # Get end offsets
                    end_offsets = consumer.end_offsets([
                        (topic, p) for p in partitions
                    ])
                    total_messages = sum(end_offsets.values())
                else:
                    partition_count = 0
                    total_messages = 0
                
                consumer.close()
                
                stats.append([topic, partition_count, total_messages])
            
            except Exception as e:
                stats.append([topic, 'N/A', f'Error: {str(e)[:30]}'])
        
        return stats
    
    def get_consumer_lag(self):
        """Get consumer group lag"""
        groups = [
            'parser-group', 'enricher-group',
            'canonical-storage-group', 'alerts-storage-group', 'dlq-monitor-group'
        ]
        
        lag_stats = []
        
        for group in groups:
            try:
                offsets = self.admin_client.list_consumer_group_offsets(group)
                if offsets:
                    total_lag = sum([offset.offset for offset in offsets.values()])
                    lag_stats.append([group, total_lag])
                else:
                    lag_stats.append([group, 'No data'])
            except Exception as e:
                lag_stats.append([group, 'N/A'])
        
        return lag_stats
    
    def get_db_stats(self):
        """Get database statistics"""
        conn = self.get_db_connection()
        cursor = conn.cursor()
        
        stats = []
        
        # Events enriched
        cursor.execute('SELECT COUNT(*) FROM events_enriched')
        stats.append(['events_enriched', cursor.fetchone()[0]])
        
        # Alerts
        cursor.execute('SELECT COUNT(*) FROM alerts_log')
        stats.append(['alerts_log', cursor.fetchone()[0]])
        
        # DLQ
        cursor.execute('SELECT COUNT(*) FROM dlq_store WHERE resolved = 0')
        unresolved_dlq = cursor.fetchone()[0]
        stats.append(['dlq_store (unresolved)', unresolved_dlq])
        
        # Canonical
        cursor.execute('SELECT COUNT(*) FROM store_canonical')
        stats.append(['store_canonical', cursor.fetchone()[0]])
        
        conn.close()
        
        return stats
    
    def get_service_stats(self):
        """Get per-service statistics"""
        conn = self.get_db_connection()
        cursor = conn.cursor()
        
        cursor.execute('''
            SELECT 
                service,
                COUNT(*) as total_events,
                SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) as failed_events,
                AVG(risk_score) as avg_risk_score
            FROM events_enriched
            GROUP BY service
        ''')
        
        stats = []
        for row in cursor.fetchall():
            service, total, failed, avg_risk = row
            failure_rate = (failed / total * 100) if total > 0 else 0
            stats.append([
                service,
                total,
                failed,
                f"{failure_rate:.1f}%",
                f"{avg_risk:.1f}" if avg_risk else 'N/A'
            ])
        
        conn.close()
        
        return stats
    
    def get_recent_alerts(self, limit=10):
        """Get recent alerts"""
        conn = self.get_db_connection()
        cursor = conn.cursor()
        
        cursor.execute('''
            SELECT service, alert_type, severity, message, created_at
            FROM alerts_log
            ORDER BY created_at DESC
            LIMIT ?
        ''', (limit,))
        
        alerts = cursor.fetchall()
        conn.close()
        
        return alerts
    
    def get_dlq_errors(self, limit=10):
        """Get recent DLQ errors"""
        conn = self.get_db_connection()
        cursor = conn.cursor()
        
        cursor.execute('''
            SELECT original_topic, error_reason, handler_stage, timestamp
            FROM dlq_store
            WHERE resolved = 0
            ORDER BY timestamp DESC
            LIMIT ?
        ''', (limit,))
        
        errors = cursor.fetchall()
        conn.close()
        
        return errors
    
    def display_dashboard(self):
        """Display monitoring dashboard"""
        print("\033[2J\033[H")  # Clear screen
        
        print(f"{Fore.CYAN}{'='*100}{Style.RESET_ALL}")
        print(f"{Fore.CYAN}FINSERVE ANALYTICS - REAL-TIME PIPELINE MONITORING DASHBOARD{Style.RESET_ALL}")
        print(f"{Fore.CYAN}{'='*100}{Style.RESET_ALL}")
        print(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        
        # Kafka Topics
        print(f"{Fore.YELLOW}📊 KAFKA TOPICS{Style.RESET_ALL}")
        topic_stats = self.get_topic_stats()
        print(tabulate(topic_stats, headers=['Topic', 'Partitions', 'Total Messages'], tablefmt='grid'))
        print()
        
        # Consumer Lag
        print(f"{Fore.YELLOW}⏱️  CONSUMER LAG{Style.RESET_ALL}")
        lag_stats = self.get_consumer_lag()
        print(tabulate(lag_stats, headers=['Consumer Group', 'Lag'], tablefmt='grid'))
        print()
        
        # Database Stats
        print(f"{Fore.YELLOW}💾 DATABASE STATISTICS{Style.RESET_ALL}")
        db_stats = self.get_db_stats()
        print(tabulate(db_stats, headers=['Table', 'Record Count'], tablefmt='grid'))
        print()
        
        # Service Stats
        print(f"{Fore.YELLOW}🔧 SERVICE STATISTICS{Style.RESET_ALL}")
        service_stats = self.get_service_stats()
        if service_stats:
            print(tabulate(
                service_stats,
                headers=['Service', 'Total Events', 'Failed', 'Failure Rate', 'Avg Risk Score'],
                tablefmt='grid'
            ))
        else:
            print("  No data available yet")
        print()
        
        # Recent Alerts
        print(f"{Fore.RED}🚨 RECENT ALERTS (Last 5){Style.RESET_ALL}")
        alerts = self.get_recent_alerts(5)
        if alerts:
            print(tabulate(
                alerts,
                headers=['Service', 'Type', 'Severity', 'Message', 'Time'],
                tablefmt='grid'
            ))
        else:
            print("  No alerts")
        print()
        
        # DLQ Errors
        print(f"{Fore.RED}⚠️  DLQ ERRORS (Last 5){Style.RESET_ALL}")
        dlq_errors = self.get_dlq_errors(5)
        if dlq_errors:
            print(tabulate(
                dlq_errors,
                headers=['Topic', 'Error Reason', 'Handler Stage', 'Time'],
                tablefmt='grid'
            ))
        else:
            print("  No DLQ errors")
        print()
        
        print(f"{Fore.GREEN}Press Ctrl+C to exit{Style.RESET_ALL}")
    
    def run(self, refresh_interval=5):
        """Run the monitoring dashboard"""
        try:
            while True:
                self.display_dashboard()
                time.sleep(refresh_interval)
        except KeyboardInterrupt:
            print(f"\n{Fore.YELLOW}✓ Monitoring stopped{Style.RESET_ALL}")
        finally:
            self.admin_client.close()

if __name__ == "__main__":
    import sys
    
    interval = int(sys.argv[1]) if len(sys.argv) > 1 else 5
    
    monitor = PipelineMonitor()
    monitor.run(refresh_interval=interval)
