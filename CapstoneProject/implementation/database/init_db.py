#!/usr/bin/env python3
"""
FinServe Analytics - Database Initialization
Creates SQLite database schema for the Kafka pipeline
"""

import sqlite3
import os
from datetime import datetime

DB_PATH = os.path.join(os.path.dirname(__file__), 'finserve_analytics.db')

def init_database():
    """Initialize the SQLite database with all required tables"""
    
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    
    # Drop existing tables (for clean start)
    tables = ['events_enriched', 'alerts_log', 'dlq_store', 'store_canonical']
    for table in tables:
        cursor.execute(f"DROP TABLE IF EXISTS {table}")
    
    # Table 1: events_enriched - Final clean data store
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS events_enriched (
            event_id TEXT PRIMARY KEY,
            entity_id TEXT NOT NULL,
            service TEXT NOT NULL,
            event_type TEXT NOT NULL,
            status TEXT,
            amount REAL,
            risk_score INTEGER,
            metadata TEXT,
            enriched_at TIMESTAMP,
            original_timestamp TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    
    # Table 2: alerts_log - Alerts triggered by failures
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS alerts_log (
            alert_id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT,
            service TEXT NOT NULL,
            alert_type TEXT NOT NULL,
            severity TEXT NOT NULL,
            message TEXT,
            event_data TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    
    # Table 3: dlq_store - Failed messages for re-inspection
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS dlq_store (
            dlq_id INTEGER PRIMARY KEY AUTOINCREMENT,
            original_topic TEXT NOT NULL,
            partition INTEGER,
            offset INTEGER,
            error_reason TEXT NOT NULL,
            payload TEXT NOT NULL,
            handler_stage TEXT,
            timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            retry_count INTEGER DEFAULT 0,
            resolved BOOLEAN DEFAULT 0
        )
    ''')
    
    # Table 4: store_canonical - Maintains latest entity state
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS store_canonical (
            entity_id TEXT PRIMARY KEY,
            service TEXT NOT NULL,
            last_event_id TEXT,
            last_event_type TEXT,
            last_status TEXT,
            last_amount REAL,
            last_risk_score INTEGER,
            event_count INTEGER DEFAULT 1,
            first_seen TIMESTAMP,
            last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    
    # Create indexes for better query performance
    cursor.execute('CREATE INDEX IF NOT EXISTS idx_events_service ON events_enriched(service)')
    cursor.execute('CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events_enriched(original_timestamp)')
    cursor.execute('CREATE INDEX IF NOT EXISTS idx_alerts_service ON alerts_log(service)')
    cursor.execute('CREATE INDEX IF NOT EXISTS idx_alerts_created ON alerts_log(created_at)')
    cursor.execute('CREATE INDEX IF NOT EXISTS idx_dlq_topic ON dlq_store(original_topic)')
    cursor.execute('CREATE INDEX IF NOT EXISTS idx_dlq_resolved ON dlq_store(resolved)')
    cursor.execute('CREATE INDEX IF NOT EXISTS idx_canonical_service ON store_canonical(service)')
    
    conn.commit()
    conn.close()
    
    print(f"✓ Database initialized successfully at: {DB_PATH}")
    print("✓ Created tables:")
    print("  - events_enriched: Final clean data store")
    print("  - alerts_log: Alerts triggered by failures")
    print("  - dlq_store: Failed messages for re-inspection")
    print("  - store_canonical: Latest entity state")

def get_db_stats():
    """Get statistics about the database"""
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    
    print("\n" + "="*60)
    print("DATABASE STATISTICS")
    print("="*60)
    
    tables = ['events_enriched', 'alerts_log', 'dlq_store', 'store_canonical']
    for table in tables:
        cursor.execute(f"SELECT COUNT(*) FROM {table}")
        count = cursor.fetchone()[0]
        print(f"{table:20s}: {count:6d} records")
    
    conn.close()

if __name__ == "__main__":
    init_database()
    get_db_stats()
