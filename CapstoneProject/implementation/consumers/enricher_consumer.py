#!/usr/bin/env python3
"""
FinServe Analytics - Enricher Consumer
Consumes from events.parsed, enriches with metadata/risk scores, produces to events.enriched
"""

import os
import json
import time
import random
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer
from colorama import Fore, Style, init
import logging

init(autoreset=True)

KAFKA_BOOTSTRAP_SERVERS = ['localhost:29092']
INPUT_TOPIC = 'events.parsed'
OUTPUT_TOPIC = 'events.enriched'
ALERTS_TOPIC = 'alerts'
CONSUMER_GROUP = 'enricher-group'

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(os.path.join(os.path.dirname(__file__), '../logs/enricher.log')),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class EnricherConsumer:
    def __init__(self):
        self.consumer = KafkaConsumer(
            INPUT_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=CONSUMER_GROUP,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda k: k.decode('utf-8') if k else None,
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            max_poll_records=50
        )
        
        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all'
        )
        
        self.processed_count = 0
        self.alert_count = 0
    
    def calculate_risk_score(self, event):
        """Calculate risk score based on event data"""
        risk_score = 0
        
        # Failed events get higher risk
        if event.get('status') == 'failed':
            risk_score += 50
        
        # High-value transactions
        if event.get('amount') and event['amount'] > 1000:
            risk_score += 30
        
        # Auth failures
        if event['service'] == 'auth' and event.get('status') == 'failed':
            risk_score += 40
        
        # Payment failures
        if event['service'] == 'payment' and event.get('status') == 'failed':
            risk_score += 60
        
        # Add some randomness for simulation
        risk_score += random.randint(0, 20)
        
        return min(risk_score, 100)
    
    def enrich_event(self, event):
        """Add enrichment data to event"""
        enriched = event.copy()
        
        # Calculate risk score
        enriched['risk_score'] = self.calculate_risk_score(event)
        
        # Add enrichment metadata
        enriched['enriched_at'] = datetime.now().isoformat()
        
        # Add geo location (simulated)
        if event['service'] == 'auth' and 'ip_address' in event.get('metadata', {}):
            enriched['metadata']['geo_location'] = random.choice([
                'US-East', 'US-West', 'EU-West', 'Asia-Pacific'
            ])
        
        # Add fraud flag for high-risk events
        if enriched['risk_score'] > 70:
            enriched['flags'] = ['high_risk']
        elif enriched['risk_score'] > 40:
            enriched['flags'] = ['medium_risk']
        else:
            enriched['flags'] = []
        
        return enriched
    
    def should_generate_alert(self, enriched_event):
        """Determine if alert should be generated"""
        # Alert on failures
        if enriched_event.get('status') == 'failed':
            return True, 'failure_detected'
        
        # Alert on high risk
        if enriched_event.get('risk_score', 0) > 80:
            return True, 'high_risk_event'
        
        # Alert on large payments
        if (enriched_event['service'] == 'payment' and 
            enriched_event.get('amount', 0) > 3000):
            return True, 'large_transaction'
        
        return False, None
    
    def create_alert(self, event, alert_type):
        """Create alert message"""
        severity = 'critical' if event.get('risk_score', 0) > 80 else 'warning'
        
        alert = {
            'alert_id': f"ALERT-{event['event_id'][:8]}",
            'event_id': event['event_id'],
            'service': event['service'],
            'alert_type': alert_type,
            'severity': severity,
            'message': f"{alert_type.replace('_', ' ').title()} for {event['service']}",
            'event_data': {
                'event_type': event.get('event_type'),
                'status': event.get('status'),
                'amount': event.get('amount'),
                'risk_score': event.get('risk_score')
            },
            'created_at': datetime.now().isoformat()
        }
        
        return alert
    
    def process_batch(self):
        """Process a batch of messages"""
        messages = self.consumer.poll(timeout_ms=1000)
        
        if not messages:
            return
        
        batch_start = time.time()
        batch_count = 0
        
        for topic_partition, records in messages.items():
            for message in records:
                try:
                    # Enrich event
                    enriched_event = self.enrich_event(message.value)
                    
                    # Send enriched event
                    self.producer.send(
                        OUTPUT_TOPIC,
                        key=enriched_event['entity_id'],
                        value=enriched_event
                    )
                    
                    # Check if alert needed
                    should_alert, alert_type = self.should_generate_alert(enriched_event)
                    
                    if should_alert:
                        alert = self.create_alert(enriched_event, alert_type)
                        self.producer.send(ALERTS_TOPIC, value=alert)
                        self.alert_count += 1
                        logger.warning(
                            f"{Fore.YELLOW}Alert generated: {alert_type} "
                            f"for {enriched_event['service']}{Style.RESET_ALL}"
                        )
                    
                    self.processed_count += 1
                    batch_count += 1
                    
                except Exception as e:
                    logger.error(f"Error enriching event: {e}")
        
        # Flush and commit
        self.producer.flush()
        self.consumer.commit()
        
        batch_duration = time.time() - batch_start
        
        if batch_count > 0:
            logger.info(
                f"{Fore.GREEN}Enriched batch: {batch_count} messages "
                f"in {batch_duration:.2f}s{Style.RESET_ALL}"
            )
    
    def run(self):
        """Run the enricher consumer"""
        print(f"\n{'='*80}")
        print(f"{Fore.CYAN}ENRICHER CONSUMER STARTED{Style.RESET_ALL}")
        print(f"{'='*80}")
        print(f"Input Topic: {INPUT_TOPIC}")
        print(f"Output Topic: {OUTPUT_TOPIC}")
        print(f"Alerts Topic: {ALERTS_TOPIC}")
        print(f"Consumer Group: {CONSUMER_GROUP}\n")
        
        try:
            while True:
                self.process_batch()
                
                if self.processed_count % 50 == 0 and self.processed_count > 0:
                    print(f"\n{Fore.YELLOW}Statistics:{Style.RESET_ALL}")
                    print(f"  Enriched: {self.processed_count}")
                    print(f"  Alerts Generated: {self.alert_count}\n")
                
        except KeyboardInterrupt:
            print(f"\n{Fore.YELLOW}✓ Enricher consumer stopped{Style.RESET_ALL}")
        finally:
            self.close()
    
    def close(self):
        """Close connections"""
        self.producer.close()
        self.consumer.close()
        
        print(f"\n{Fore.GREEN}Final Statistics:{Style.RESET_ALL}")
        print(f"  Total Enriched: {self.processed_count}")
        print(f"  Total Alerts: {self.alert_count}")

if __name__ == "__main__":
    consumer = EnricherConsumer()
    consumer.run()
