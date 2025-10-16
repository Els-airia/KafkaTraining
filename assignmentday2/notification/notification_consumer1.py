from kafka import KafkaConsumer, TopicPartition, KafkaAdminClient
from kafka.errors import NoBrokersAvailable, InvalidTopicError
import json
import sys
import time
import argparse
 
# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:29092'  # Use the external listener port
TOPIC_NAME = 'notification'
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
 
def create_consumer(partition=None):
    """Create a Kafka consumer instance
    Args:
        partition (int, optional): Specific partition to consume from. If None, consumes from all partitions.
    Returns:
        KafkaConsumer: Configured consumer instance
    Raises:
        ValueError: If partition number is invalid
    """
    # Verify topic exists and check partition count
    num_partitions = get_topic_partitions(TOPIC_NAME)
    if num_partitions is None:
        raise InvalidTopicError(f"Topic {TOPIC_NAME} does not exist")
       
    # Validate partition number if specified
    if partition is not None and (partition < 0 or partition >= num_partitions):
        raise ValueError(f"Invalid partition {partition}. Topic has {num_partitions} partitions (0-{num_partitions-1})")
 
    # Create consumer with appropriate settings
    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='earliest',  # Start reading from the beginning of the topic
        enable_auto_commit=False,
        group_id='notification-group-1' if partition is None else None,  # Only use group_id when consuming all partitions
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
   
    if partition is not None:
        # Assign specific partition
        topic_partition = TopicPartition(TOPIC_NAME, partition)
        consumer.assign([topic_partition])
        print(f"Assigned to partition {partition} of {num_partitions} total partitions")
    else:
        # Subscribe to all partitions
        consumer.subscribe([TOPIC_NAME])
        print(f"Subscribed to all {num_partitions} partitions")
       
    return consumer
 
def receive_messages(partition=None, timeout_ms=30000):  # Default timeout of 30 seconds
    """Receive and print messages from the topic
    Args:
        partition (int, optional): Specific partition to consume from. If None, consumes from all partitions.
        timeout_ms (int, optional): Consumer timeout in milliseconds. Defaults to 30000.
    """
    if not wait_for_kafka():
        return
 
    try:
        consumer = create_consumer(partition=partition)
        print(f"Waiting for messages on topic '{TOPIC_NAME}'... (Ctrl+C to stop)")
       
        # Set the consumer timeout
        consumer.consumer_timeout_ms = timeout_ms
       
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
            if isinstance(message.value, dict):
                print("Value:")
                for k, v in message.value.items():
                    print(f"  {k}: {v}")
            else:
                print(f"Value: {message.value}")
           
    except KeyboardInterrupt:
        print("\nConsumer stopped by user")
    except Exception as e:
        print(f"Error receiving messages: {e}")
    finally:
        consumer.close()
        print("Consumer closed")
 
if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Kafka Consumer with partition support')
    parser.add_argument('--partition', type=int, help='Specific partition to consume from')
    parser.add_argument('--timeout', type=int, default=30000, help='Consumer timeout in milliseconds')
    args = parser.parse_args()
 
    try:
        print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
       
        # Verify topic exists and has valid partitions
        num_partitions = get_topic_partitions(TOPIC_NAME)
        if num_partitions is None:
            print(f"Error: Topic {TOPIC_NAME} does not exist")
            sys.exit(1)

        print(f"\nTopic Configuration:")
        print(f"- Name: {TOPIC_NAME}")
        print(f"- Partitions: {num_partitions}")

        if args.partition is not None:
            if args.partition < 0 or args.partition >= num_partitions:
                print(f"Error: Invalid partition {args.partition}. Valid partitions are 0-{num_partitions-1}")
                sys.exit(1)
            print(f"- Consuming from: Partition {args.partition}")
        else:
            print("- Consuming from: All partitions (start additional OS processes for parallelism)")
        # Start a single consumer instance; run multiple processes externally to scale
        receive_messages(partition=args.partition, timeout_ms=args.timeout)
        KafkaConsumer.commit();
    except KeyboardInterrupt:
        print("\nConsumer stopped by user")
    except Exception as e:
        print(f"\nError: {str(e)}")
        sys.exit(1)
    print("Done!")