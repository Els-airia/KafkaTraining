from kafka import KafkaConsumer, KafkaProducer, TopicPartition, KafkaAdminClient
from kafka.structs import OffsetAndMetadata
from kafka.admin import NewTopic
from kafka.errors import NoBrokersAvailable, InvalidTopicError, TopicAlreadyExistsError
import json
import sys
import time
import argparse
 
# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:29092'  # Use the external listener port
SOURCE_TOPIC = 'payment'
NEXT_TOPIC = 'fulfilment'
MAX_RETRIES = 5
RETRY_DELAY = 2  # seconds
 
def get_topic_partitions(topic_name):
    """Get the number of partitions for a topic
    Args:
        topic_name (str): Name of the topic
    Returns:
        int: Number of partitions, or None if topic doesn't exist
    """
    try:
        admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
        topic_metadata = admin_client.describe_topics([topic_name])
        if topic_metadata:
            # Handle different metadata structures
            topic_info = topic_metadata[0] if isinstance(topic_metadata, list) else topic_metadata.get(topic_name)
            if isinstance(topic_info, dict) and 'partitions' in topic_info:
                return len(topic_info['partitions'])
            elif hasattr(topic_info, 'partitions'):
                return len(topic_info.partitions)
    except Exception as e:
        print(f"Error getting topic metadata: {e}")
    finally:
        admin_client.close()
    return None
 
def wait_for_kafka(retries=MAX_RETRIES, delay=RETRY_DELAY):
    """Wait for Kafka to become available"""
    for i in range(retries):
        try:
            # Try to create a consumer to test the connection
            consumer = KafkaConsumer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                request_timeout_ms=5000
            )
            consumer.close()
            print("Successfully connected to Kafka!")
            return True
        except NoBrokersAvailable:
            if i < retries - 1:  # Don't print "retrying" on the last attempt
                print(f"Kafka not yet available, retrying in {delay} seconds... ({i + 1}/{retries})")
                time.sleep(delay)
            continue
        except Exception as e:
            print(f"Unexpected error while connecting to Kafka: {e}")
            return False
   
    print(f"Could not connect to Kafka after {retries} attempts")
    return False
 
def create_consumer(partition=None, group_id='payment-consumer-group'):
    """Create a Kafka consumer instance.
    For this consumer we enforce consuming ONLY from partition 1 (business rule).
    Args:
        partition (int, optional): Ignored unless it is 1; function will force 1.
    Returns:
        KafkaConsumer
    Raises:
        ValueError: If topic has no partition 1 (i.e. fewer than 2 partitions) or invalid topic.
    """
    # Verify topic exists and check partition count
    num_partitions = get_topic_partitions(SOURCE_TOPIC)
    if num_partitions is None:
        raise InvalidTopicError(f"Topic {SOURCE_TOPIC} does not exist")
       
    # Validate partition number if specified
    if partition is not None and (partition < 0 or partition >= num_partitions):
        raise ValueError(f"Invalid partition {partition}. Topic has {num_partitions} partitions (0-{num_partitions-1})")
 
    # Create consumer with appropriate settings
    # Force partition to 1
    if num_partitions < 2:
        raise ValueError(f"Topic {SOURCE_TOPIC} must have at least 2 partitions to read from partition 1 (has {num_partitions})")
    partition = 1
    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='latest',  # Start reading only new messages
        enable_auto_commit=False,    # We will control commits manually
        group_id=group_id,           # Required so Kafka stores our committed offsets
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    topic_partition = TopicPartition(SOURCE_TOPIC, partition)
    consumer.assign([topic_partition])
    print(f"[Payment Consumer 2] Assigned exclusively to partition 1 of {num_partitions} total partitions")
       
    return consumer


def create_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: str(k).encode('utf-8') if k is not None else None
    )


def ensure_topic(topic_name: str, partitions: int = 2):
    if get_topic_partitions(topic_name) is not None:
        return
    try:
        admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
        admin.create_topics([NewTopic(name=topic_name, num_partitions=partitions, replication_factor=1)])
        print(f"[Payment] Created downstream topic '{topic_name}' with {partitions} partitions")
    except TopicAlreadyExistsError:
        pass
    except Exception as e:
        print(f"[Payment] Could not ensure topic {topic_name}: {e}")
    finally:
        try:
            admin.close()
        except Exception:
            pass
 
def receive_messages(partition=None, timeout_ms=30000, commit_mode='each', commit_batch_size=10, commit_interval_sec=5, group_id='payment-consumer-group'):  # Default timeout of 30 seconds
    """Receive and print messages from the topic
    Args:
        partition (int, optional): Specific partition to consume from. If None, consumes from all partitions.
        timeout_ms (int, optional): Consumer timeout in milliseconds. Defaults to 30000.
    """
    if not wait_for_kafka():
        return
 
    try:
        consumer = create_consumer(partition=partition, group_id=group_id)
        producer = create_producer()
        ensure_topic(NEXT_TOPIC)
        print(f"Waiting for messages on topic '{SOURCE_TOPIC}'... (Ctrl+C to stop)")

        # Set the consumer timeout
        consumer.consumer_timeout_ms = timeout_ms

        last_commit_time = time.time()
        processed_since_commit = 0

        def do_commit(force=False):
            nonlocal processed_since_commit, last_commit_time
            if commit_mode == 'none':
                return
            now = time.time()
            should_commit = False
            if commit_mode == 'each':
                should_commit = True
            elif commit_mode == 'batch' and processed_since_commit >= commit_batch_size:
                should_commit = True
            elif commit_mode == 'interval' and (now - last_commit_time) >= commit_interval_sec:
                should_commit = True
            if force:
                should_commit = True
            if not should_commit:
                return
            try:
                # Commit the next offset (kafka-python commits the last consumed offset + 1 automatically when no offsets dict passed)
                consumer.commit()
                print(f"[Commit] Offsets committed (mode={commit_mode}, processed_since_last={processed_since_commit})")
                processed_since_commit = 0
                last_commit_time = now
            except Exception as ce:
                print(f"[Commit] Failed to commit offsets: {ce}")

        # Consume messages
        for message in consumer:
            # Print message information
            # Format message header
            print("\n" + "-"*50)
            print(f"Message from Partition {message.partition}, Offset {message.offset}")
            print("-"*50)
           
            # Format key if present
            if message.key:
                try:
                    key = message.key.decode('utf-8') if isinstance(message.key, bytes) else message.key
                    print(f"Key: {key}")
                except Exception:
                    print(f"Key: {message.key} (raw bytes)")
           
            # Format value with better structure
            payload = message.value
            if isinstance(payload, dict):
                print("Value:")
                for k, v in payload.items():
                    print(f"  {k}: {v}")
            else:
                print(f"Value: {payload}")

            # Forward event to fulfilment topic
            try:
                pay_id = payload.get('id') if isinstance(payload, dict) else None
                fulfil_event = {
                    'payment_id': pay_id,
                    'event_type': 'fulfilment.ready',
                    'source_service': 'payment-service',
                    'received_timestamp': time.time(),
                    'original_payment': payload
                }
                fut = producer.send(NEXT_TOPIC, key=pay_id, value=fulfil_event, partition=1)
                meta = fut.get(timeout=10)
                print(f"[Payment -> Fulfilment] Forwarded event to {NEXT_TOPIC} partition {meta.partition} offset {meta.offset}")
            except Exception as e:
                print(f"[Payment] Failed to forward to '{NEXT_TOPIC}': {e}")

            # Track processed message for commit logic
            processed_since_commit += 1
            do_commit()

        # Final commit on normal loop exit (timeout or exhaustion)
        do_commit(force=True)
           
    except KeyboardInterrupt:
        print("\nConsumer stopped by user")
    except Exception as e:
        print(f"Error receiving messages: {e}")
    finally:
        try:
            consumer.close()
        except Exception:
            pass
        try:
            producer.close()
        except Exception:
            pass
        print("Consumer closed")
 
if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Payment Kafka Consumer 2 (forced to partition 1, manual commit configurable)')
    parser.add_argument('--timeout', type=int, default=30000, help='Consumer timeout in milliseconds')
    parser.add_argument('--commit-mode', choices=['each','batch','interval','none'], default='each', help='Manual commit strategy: each (after every msg), batch (after N), interval (time-based), none (no commits)')
    parser.add_argument('--commit-batch-size', type=int, default=10, help='Batch size for batch commit mode')
    parser.add_argument('--commit-interval-sec', type=int, default=5, help='Seconds between commits in interval mode')
    parser.add_argument('--group-id', type=str, default='payment-consumer-group', help='Consumer group id used for manual commits')
    # Keeping --partition for backward compatibility but it does nothing now
    parser.add_argument('--partition', type=int, default=1, help='(Ignored) Partition (always 1)')
    args = parser.parse_args()
 
    try:
        print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
       
        # Verify topic exists and has valid partitions
        num_partitions = get_topic_partitions(SOURCE_TOPIC)
        if num_partitions is None:
            print(f"Error: Topic {SOURCE_TOPIC} does not exist")
            sys.exit(1)
           
        print(f"\nTopic Configuration:")
        print(f"- Name: {SOURCE_TOPIC}")
        print(f"- Partitions: {num_partitions}")
       
        print(f"- Consuming from: Partition 1 (forced)")
        receive_messages(partition=1,
                         timeout_ms=args.timeout,
                         commit_mode=args.commit_mode,
                         commit_batch_size=args.commit_batch_size,
                         commit_interval_sec=args.commit_interval_sec,
                         group_id=args.group_id)
       
    except KeyboardInterrupt:
        print("\nConsumer stopped by user")
    except Exception as e:
        print(f"\nError: {str(e)}")
        sys.exit(1)
    print("Done!")