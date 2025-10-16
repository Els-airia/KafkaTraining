#!/usr/bin/env python3
"""
FinServe Analytics - Kafka Topics Creation
Creates all required topics with proper configuration
"""

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import time

KAFKA_BOOTSTRAP_SERVERS = ['localhost:29092']

# Topic configurations based on case study requirements
TOPICS = [
    {
        'name': 'logs.raw',
        'partitions': 3,
        'replication_factor': 1,
        'retention_ms': 86400000,  # 24 hours
        'cleanup_policy': 'delete',
        'description': 'Raw, unfiltered CSV logs'
    },
    {
        'name': 'events.parsed',
        'partitions': 3,
        'replication_factor': 1,
        'retention_ms': 172800000,  # 48 hours
        'cleanup_policy': 'delete',
        'description': 'Cleaned & validated events'
    },
    {
        'name': 'events.enriched',
        'partitions': 3,
        'replication_factor': 1,
        'retention_ms': 259200000,  # 72 hours
        'cleanup_policy': 'delete',
        'description': 'Enriched data post-processing'
    },
    {
        'name': 'alerts',
        'partitions': 1,
        'replication_factor': 1,
        'retention_ms': 604800000,  # 7 days
        'cleanup_policy': 'delete',
        'description': 'Critical alerts for failed or abnormal events'
    },
    {
        'name': 'store.canonical',
        'partitions': 1,
        'replication_factor': 1,
        'cleanup_policy': 'compact',
        'description': 'Golden record of latest entity state'
    },
    {
        'name': 'topic.logs.dlq',
        'partitions': 1,
        'replication_factor': 1,
        'retention_ms': 1209600000,  # 14 days
        'cleanup_policy': 'delete',
        'description': 'Dead Letter Queue for failed messages'
    }
]

def wait_for_kafka(max_retries=30, retry_interval=2):
    """Wait for Kafka to be ready"""
    print("Waiting for Kafka to be ready...")
    
    for i in range(max_retries):
        try:
            admin_client = KafkaAdminClient(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                request_timeout_ms=5000
            )
            admin_client.close()
            print("✓ Kafka is ready!")
            return True
        except Exception as e:
            print(f"  Attempt {i+1}/{max_retries}: Kafka not ready yet...")
            time.sleep(retry_interval)
    
    print("✗ Failed to connect to Kafka")
    return False

def create_topics():
    """Create all Kafka topics with configurations"""
    
    if not wait_for_kafka():
        return False
    
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            request_timeout_ms=10000
        )
        
        print(f"\n{'='*80}")
        print("CREATING KAFKA TOPICS")
        print(f"{'='*80}\n")
        
        new_topics = []
        
        for topic_config in TOPICS:
            config = {}
            
            if 'retention_ms' in topic_config:
                config['retention.ms'] = str(topic_config['retention_ms'])
            
            config['cleanup.policy'] = topic_config['cleanup_policy']
            
            new_topic = NewTopic(
                name=topic_config['name'],
                num_partitions=topic_config['partitions'],
                replication_factor=topic_config['replication_factor'],
                topic_configs=config
            )
            new_topics.append(new_topic)
            
            print(f"Topic: {topic_config['name']}")
            print(f"  Partitions: {topic_config['partitions']}")
            print(f"  Cleanup Policy: {topic_config['cleanup_policy']}")
            if 'retention_ms' in topic_config:
                retention_hours = topic_config['retention_ms'] / (1000 * 60 * 60)
                print(f"  Retention: {retention_hours:.0f} hours")
            print(f"  Description: {topic_config['description']}")
            print()
        
        # Create topics
        try:
            admin_client.create_topics(new_topics=new_topics, validate_only=False)
            print("✓ All topics created successfully!")
        except TopicAlreadyExistsError:
            print("⚠ Some topics already exist (skipping)")
        except Exception as e:
            print(f"✗ Error creating topics: {e}")
            return False
        
        # Verify topics
        time.sleep(2)
        print(f"\n{'='*80}")
        print("VERIFYING TOPICS")
        print(f"{'='*80}\n")
        
        metadata = admin_client.list_topics()
        created_topics = [t['name'] for t in TOPICS]
        
        for topic_name in created_topics:
            if topic_name in metadata:
                print(f"✓ {topic_name:25s} - CREATED")
            else:
                print(f"✗ {topic_name:25s} - MISSING")
        
        admin_client.close()
        
        print(f"\n{'='*80}")
        print("TOPIC ARCHITECTURE")
        print(f"{'='*80}\n")
        print("Data Flow Pipeline:")
        print("  CSV Sources → logs.raw → events.parsed → events.enriched → SQLite")
        print("                    ↓           ↓               ↓")
        print("              topic.logs.dlq  alerts     store.canonical")
        print()
        
        return True
        
    except Exception as e:
        print(f"✗ Error: {e}")
        return False

if __name__ == "__main__":
    success = create_topics()
    if success:
        print("✓ Topic creation completed successfully!")
    else:
        print("✗ Topic creation failed!")
        exit(1)
