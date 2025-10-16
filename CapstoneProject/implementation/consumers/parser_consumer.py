#!/usr/bin/env python3
"""
FinServe Analytics - Parser Consumer
Consumes from logs.raw, validates and normalizes, produces to events.parsed
"""

import os
import json
import time
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
from colorama import Fore, Style, init
import logging

init(autoreset=True)

KAFKA_BOOTSTRAP_SERVERS = ['localhost:29092']
INPUT_TOPIC = 'logs.raw'
OUTPUT_TOPIC = 'events.parsed'
DLQ_TOPIC = 'topic.logs.dlq'
CONSUMER_GROUP = 'parser-group'

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(os.path.join(os.path.dirname(__file__), '../logs/parser.log')),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class ParserConsumer:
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
        self.error_count = 0
        self.dlq_count = 0
    
    def validate_event(self, event):
        """Validate event structure and required fields"""
        required_fields = ['event_id', 'service', 'raw_data']
        
        for field in required_fields:
            if field not in event:
                raise ValueError(f"Missing required field: {field}")
        
        # Validate service
        valid_services = ['auth', 'payment', 'ux']
        if event['service'] not in valid_services:
            raise ValueError(f"Invalid service: {event['service']}")
        
        return True
    
    def normalize_event(self, raw_event):
        """Normalize and clean event data"""
        try:
            self.validate_event(raw_event)
            
            normalized = {
                'event_id': raw_event['event_id'],
                'entity_id': raw_event.get('entity_id', raw_event['event_id']),
                'service': raw_event['service'],
                'event_type': None,
                'status': None,
                'amount': None,
                'metadata': {},
                'original_timestamp': None,
                'parsed_timestamp': datetime.now().isoformat()
            }
            
            raw_data = raw_event['raw_data']
            
            # Service-specific parsing
            if raw_event['service'] == 'auth':
                normalized['event_type'] = raw_data.get('event_type', 'unknown')
                normalized['status'] = raw_data.get('status', 'unknown')
                normalized['metadata'] = {
                    'ip_address': raw_data.get('ip_address'),
                    'device': raw_data.get('device')
                }
                normalized['original_timestamp'] = raw_data.get('timestamp')
            
            elif raw_event['service'] == 'payment':
                normalized['event_type'] = raw_data.get('event_type', 'unknown')
                normalized['status'] = raw_data.get('status', 'unknown')
                normalized['amount'] = float(raw_data.get('amount', 0))
                normalized['metadata'] = {
                    'currency': raw_data.get('currency'),
                    'payment_method': raw_data.get('payment_method')
                }
                normalized['original_timestamp'] = raw_data.get('timestamp')
            
            elif raw_event['service'] == 'ux':
                normalized['event_type'] = raw_data.get('event_type', 'unknown')
                normalized['metadata'] = {
                    'page_url': raw_data.get('page_url'),
                    'duration_ms': raw_data.get('duration_ms'),
                    'browser': raw_data.get('browser')
                }
                normalized['original_timestamp'] = raw_data.get('timestamp')
            
            return normalized
            
        except Exception as e:
            raise ValueError(f"Normalization failed: {str(e)}")
    
    def send_to_dlq(self, message, error_reason, metadata):
        """Send failed message to Dead Letter Queue"""
        dlq_message = {
            'original_topic': INPUT_TOPIC,
            'partition': metadata.partition,
            'offset': metadata.offset,
            'error_reason': error_reason,
            'payload': message,
            'handler_stage': 'parser',
            'timestamp': datetime.now().isoformat()
        }
        
        try:
            self.producer.send(DLQ_TOPIC, value=dlq_message)
            self.dlq_count += 1
            logger.warning(f"Sent to DLQ: {error_reason}")
        except Exception as e:
            logger.error(f"Failed to send to DLQ: {e}")
    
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
                    # Parse and normalize
                    normalized_event = self.normalize_event(message.value)
                    
                    # Send to output topic
                    self.producer.send(
                        OUTPUT_TOPIC,
                        key=normalized_event['entity_id'],
                        value=normalized_event
                    )
                    
                    self.processed_count += 1
                    batch_count += 1
                    
                except Exception as e:
                    self.error_count += 1
                    error_reason = f"Parser error: {str(e)}"
                    self.send_to_dlq(message.value, error_reason, message)
        
        # Flush producer and commit offsets
        self.producer.flush()
        self.consumer.commit()
        
        batch_duration = time.time() - batch_start
        
        if batch_count > 0:
            logger.info(
                f"{Fore.GREEN}Processed batch: {batch_count} messages "
                f"in {batch_duration:.2f}s{Style.RESET_ALL}"
            )
    
    def run(self):
        """Run the parser consumer"""
        print(f"\n{'='*80}")
        print(f"{Fore.CYAN}PARSER CONSUMER STARTED{Style.RESET_ALL}")
        print(f"{'='*80}")
        print(f"Input Topic: {INPUT_TOPIC}")
        print(f"Output Topic: {OUTPUT_TOPIC}")
        print(f"DLQ Topic: {DLQ_TOPIC}")
        print(f"Consumer Group: {CONSUMER_GROUP}\n")
        
        try:
            while True:
                self.process_batch()
                
                # Print stats every 10 batches
                if self.processed_count % 50 == 0 and self.processed_count > 0:
                    print(f"\n{Fore.YELLOW}Statistics:{Style.RESET_ALL}")
                    print(f"  Processed: {self.processed_count}")
                    print(f"  Errors: {self.error_count}")
                    print(f"  DLQ: {self.dlq_count}\n")
                
        except KeyboardInterrupt:
            print(f"\n{Fore.YELLOW}✓ Parser consumer stopped{Style.RESET_ALL}")
        finally:
            self.close()
    
    def close(self):
        """Close connections"""
        self.producer.close()
        self.consumer.close()
        
        print(f"\n{Fore.GREEN}Final Statistics:{Style.RESET_ALL}")
        print(f"  Total Processed: {self.processed_count}")
        print(f"  Total Errors: {self.error_count}")
        print(f"  Total DLQ: {self.dlq_count}")

if __name__ == "__main__":
    consumer = ParserConsumer()
    consumer.run()
