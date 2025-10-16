#!/usr/bin/env python3
"""
FinServe Analytics - CSV Data Generator
Generates realistic log files for Auth, Payment, and UX services
"""

import csv
import random
import time
from datetime import datetime, timedelta
from faker import Faker
import os

fake = Faker()

# Configuration
DATA_DIR = os.path.join(os.path.dirname(__file__), 'csv_sources')
os.makedirs(DATA_DIR, exist_ok=True)

# Data generation parameters
USERS = [f"USER{i:04d}" for i in range(1, 101)]
SERVICES = ['auth', 'payment', 'ux']
AUTH_EVENTS = ['login', 'logout', 'password_reset', 'mfa_verify']
PAYMENT_EVENTS = ['transaction', 'refund', 'chargeback', 'dispute']
UX_EVENTS = ['page_view', 'click', 'scroll', 'session_start', 'session_end']

def generate_auth_logs(filename, num_records=100):
    """Generate authentication service logs"""
    filepath = os.path.join(DATA_DIR, filename)
    
    with open(filepath, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['timestamp', 'user_id', 'event_type', 'status', 'ip_address', 'device'])
        
        for _ in range(num_records):
            timestamp = datetime.now() - timedelta(seconds=random.randint(0, 86400))
            user_id = random.choice(USERS)
            event_type = random.choice(AUTH_EVENTS)
            
            # Introduce some failures (10% failure rate)
            status = 'failed' if random.random() < 0.1 else 'success'
            ip_address = fake.ipv4()
            device = random.choice(['mobile', 'desktop', 'tablet'])
            
            writer.writerow([
                timestamp.strftime('%Y-%m-%d %H:%M:%S'),
                user_id,
                event_type,
                status,
                ip_address,
                device
            ])
    
    print(f"✓ Generated {num_records} auth logs: {filepath}")
    return filepath

def generate_payment_logs(filename, num_records=100):
    """Generate payment service logs"""
    filepath = os.path.join(DATA_DIR, filename)
    
    with open(filepath, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['timestamp', 'user_id', 'event_type', 'amount', 'currency', 'status', 'payment_method'])
        
        for _ in range(num_records):
            timestamp = datetime.now() - timedelta(seconds=random.randint(0, 86400))
            user_id = random.choice(USERS)
            event_type = random.choice(PAYMENT_EVENTS)
            amount = round(random.uniform(10, 5000), 2)
            currency = random.choice(['USD', 'EUR', 'GBP', 'INR'])
            
            # Introduce some failures (15% failure rate for payments)
            status = 'failed' if random.random() < 0.15 else 'success'
            payment_method = random.choice(['credit_card', 'debit_card', 'paypal', 'bank_transfer'])
            
            writer.writerow([
                timestamp.strftime('%Y-%m-%d %H:%M:%S'),
                user_id,
                event_type,
                amount,
                currency,
                status,
                payment_method
            ])
    
    print(f"✓ Generated {num_records} payment logs: {filepath}")
    return filepath

def generate_ux_logs(filename, num_records=100):
    """Generate UX/Analytics service logs"""
    filepath = os.path.join(DATA_DIR, filename)
    
    with open(filepath, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['timestamp', 'user_id', 'event_type', 'page_url', 'duration_ms', 'browser'])
        
        for _ in range(num_records):
            timestamp = datetime.now() - timedelta(seconds=random.randint(0, 86400))
            user_id = random.choice(USERS)
            event_type = random.choice(UX_EVENTS)
            page_url = fake.uri_path()
            duration_ms = random.randint(100, 30000)
            browser = random.choice(['Chrome', 'Firefox', 'Safari', 'Edge'])
            
            writer.writerow([
                timestamp.strftime('%Y-%m-%d %H:%M:%S'),
                user_id,
                event_type,
                f"/app/{page_url}",
                duration_ms,
                browser
            ])
    
    print(f"✓ Generated {num_records} UX logs: {filepath}")
    return filepath

def generate_malformed_records(filepath, num_malformed=5):
    """Add some malformed records to test DLQ"""
    with open(filepath, 'a', newline='') as f:
        writer = csv.writer(f)
        
        for _ in range(num_malformed):
            # Missing fields, wrong types, etc.
            writer.writerow(['MALFORMED', 'DATA', 'INVALID'])
    
    print(f"  Added {num_malformed} malformed records for DLQ testing")

def continuous_generation(interval=10):
    """Continuously generate logs at specified interval (seconds)"""
    print(f"\n{'='*60}")
    print("CONTINUOUS LOG GENERATION")
    print(f"{'='*60}")
    print(f"Generating logs every {interval} seconds. Press Ctrl+C to stop.\n")
    
    try:
        while True:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            
            # Generate small batches
            generate_auth_logs(f'auth_{timestamp}.csv', num_records=10)
            generate_payment_logs(f'payment_{timestamp}.csv', num_records=10)
            generate_ux_logs(f'ux_{timestamp}.csv', num_records=10)
            
            print(f"  Next generation in {interval} seconds...\n")
            time.sleep(interval)
            
    except KeyboardInterrupt:
        print("\n✓ Stopped continuous generation")

if __name__ == "__main__":
    import sys
    
    print(f"\n{'='*60}")
    print("FINSERVE ANALYTICS - CSV LOG GENERATOR")
    print(f"{'='*60}\n")
    
    if len(sys.argv) > 1 and sys.argv[1] == '--continuous':
        continuous_generation(interval=10)
    else:
        # Generate initial batch
        auth_file = generate_auth_logs('auth.csv', num_records=200)
        payment_file = generate_payment_logs('payment.csv', num_records=200)
        ux_file = generate_ux_logs('ux.csv', num_records=200)
        
        # Add malformed records for DLQ testing
        print("\nAdding malformed records for DLQ testing:")
        generate_malformed_records(auth_file, num_malformed=3)
        generate_malformed_records(payment_file, num_malformed=3)
        
        print(f"\n✓ All CSV files generated in: {DATA_DIR}")
        print("\nRun with --continuous flag for continuous generation")
