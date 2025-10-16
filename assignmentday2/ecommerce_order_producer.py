from kafka import KafkaProducer, KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError
import json
import time
import argparse
import random
import sys
 
###Connect to the Kafka server:
###2. Create a topic
###3. Produce a message to that Topic
####when I import a Module, It gives me certain Functions/Classes to wor
###
 
# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:29092'  # Use the external listener port
TOPIC_NAME = 'order'
 
def delete_topic(topic_name):
    """Delete a Kafka topic if it exists
    Args:
        topic_name (str): Name of the topic to delete
    Returns:
        bool: True if topic was deleted or didn't exist, False on error
    """
    try:
        admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
        admin_client.delete_topics([topic_name])
        print(f"Deleted topic: {topic_name}")
        admin_client.close()
        
        # Wait and verify deletion (up to 15 seconds)
        print("Waiting for topic deletion to complete...")
        for i in range(15):
            time.sleep(1)
            try:
                temp_admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
                metadata = temp_admin.list_topics()
                temp_admin.close()
                if topic_name not in metadata:
                    print(f"Topic {topic_name} successfully deleted after {i+1} seconds")
                    time.sleep(1)  # Extra second to be safe
                    return True
                else:
                    print(f"  Still waiting... ({i+1}s)")
            except Exception as e:
                print(f"  Check error: {e}")
                pass
        
        print(f"Warning: Topic deletion timed out after 15 seconds")
        return False
    except Exception as e:
        if "Unknown topic or partition" in str(e) or "UnknownTopicOrPartitionError" in str(e):
            print(f"Topic {topic_name} does not exist")
            return True
        print(f"Error deleting topic: {e}")
        return False
 
def get_topic_partitions(topic_name):
    """Get the number of partitions for an existing topic
    Args:
        topic_name (str): Name of the topic
    Returns:
        int: Number of partitions, or None if topic doesn't exist
    """
    try:
        admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
        topic_metadata = admin_client.describe_topics([topic_name])
        if topic_metadata:
            # New metadata structure is a dictionary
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
 
def create_topic(topic_name, num_partitions=2, recreate=False):
    """Create a Kafka topic with specified partitions (enforced to 2 for requirement)
    Args:
        topic_name (str): Name of the topic to create
        num_partitions (int): Requested number of partitions (will be forced to 2)
        recreate (bool): Whether to delete and recreate the topic if it exists
    Returns:
        int: Number of partitions in the topic
    """
    # Enforce exactly 2 partitions per new requirement
    if num_partitions != 2:
        print(f"[Info] Overriding requested partition count {num_partitions} -> 2 (business rule)")
        num_partitions = 2
    if recreate:
        if not delete_topic(topic_name):
            return None
 
    try:
        admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
        topic = NewTopic(name=topic_name, num_partitions=num_partitions, replication_factor=1)
        admin_client.create_topics([topic])
        admin_client.close()
        print(f"Created topic: {topic_name} with {num_partitions} partitions")
        
        # Wait for topic to be ready
        time.sleep(2)
        return num_partitions
    except TopicAlreadyExistsError:
        admin_client.close()
        existing_partitions = get_topic_partitions(topic_name)
        if existing_partitions:
            print(f"Topic {topic_name} already exists with {existing_partitions} partitions")
            return existing_partitions
        return num_partitions  # fallback to requested partition count
    except Exception as e:
        admin_client.close()
        print(f"Error creating topic: {e}")
 
def create_producer():
    """Create a Kafka producer instance"""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
 
def determine_partition_from_amount(amount: float) -> int:
    """Determine partition based on simplified 2-partition rule.
    Rules (enforced):
      - amount < 1000 -> partition 0
      - amount >= 1000 -> partition 1
    Any negative or None value defaults to partition 0.
    """
    try:
        if amount is None or amount < 0:
            return 0
        return 0 if amount < 1000 else 1
    except Exception:
        return 0  # defensive fallback

def send_messages(num_messages=5, strategy='round-robin', num_partitions=2, min_amount=100, max_amount=3000):
    """Send test messages to the topic using different partition strategies
    Args:
        num_messages (int): Number of messages to send
        strategy (str): Partition strategy ('round-robin', 'random', 'key-based', or 'amount-based')
        num_partitions (int): Number of partitions in the topic
        min_amount (float): Minimum randomly generated order amount (only for amount-based)
        max_amount (float): Maximum randomly generated order amount (only for amount-based)
    """
    # Verify topic exists and get actual partition count
    actual_partitions = get_topic_partitions(TOPIC_NAME)
    if actual_partitions is None:
        print("Error: Could not get topic partition count")
        return
    if actual_partitions != num_partitions:
        print(f"Warning: Expected {num_partitions} partitions but topic has {actual_partitions} partitions")
        num_partitions = actual_partitions
    producer = create_producer()
   
    try:
        for i in range(num_messages):
            order_amount = None
            if strategy == 'amount-based':
                # Generate a pseudo-random amount within range
                order_amount = round(random.uniform(min_amount, max_amount), 2)
                partition = determine_partition_from_amount(order_amount)
                if partition >= num_partitions:
                    # In case topic was created with fewer partitions than rules expect
                    partition = partition % num_partitions
            elif strategy == 'round-robin':
                partition = i % num_partitions
            elif strategy == 'key-based':
                partition = None  # Kafka will hash the key
            else:  # random
                partition = None  # Let Kafka decide

            msg = {
                "id": i + 1,
                "message": f"Order ID {i + 1} created {strategy} strategy",
                "timestamp": time.time(),
                "strategy": strategy,
            }
            if order_amount is not None:
                msg["amount"] = order_amount
                msg["partition_rule"] = "<1000=>0,>=1000=>1 (2 partitions)"

            if strategy == 'key-based':
                key = f"key-{i % num_partitions}"
                future = producer.send(TOPIC_NAME, key=key.encode('utf-8'), value=msg)
            elif strategy == 'amount-based':
                future = producer.send(TOPIC_NAME, value=msg, partition=partition)
            elif strategy == 'round-robin':
                future = producer.send(TOPIC_NAME, value=msg, partition=partition)
            elif strategy == 'random':
                future = producer.send(TOPIC_NAME, value=msg)
            else:
                future = producer.send(TOPIC_NAME, value=msg)

            record_metadata = future.get(timeout=10)
            amt_info = f", amount={order_amount}" if order_amount is not None else ""
            print(f"Order message {i + 1}{amt_info} sent to partition {record_metadata.partition} at offset {record_metadata.offset}")
            time.sleep(0.5)
    except Exception as e:
        print(f"Error sending message: {e}")
    finally:
        producer.close()
 
if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Kafka Producer (enforced 2 partitions with amount-based routing)')
    parser.add_argument('--partitions', type=int, default=2, help='Requested partitions (will be forced to 2)')
    parser.add_argument('--messages', type=int, default=5, help='Number of messages to send')
    parser.add_argument('--strategy', type=str, default='round-robin',
                        choices=['round-robin', 'random', 'key-based', 'amount-based'],
                        help='Partition selection strategy (amount-based applies business rules)')
    parser.add_argument('--min-amount', type=float, default=100.0, help='Minimum order amount (amount-based strategy)')
    parser.add_argument('--max-amount', type=float, default=300.0, help='Maximum order amount (amount-based strategy)')
    parser.add_argument('--recreate', action='store_true',
                        help='Delete and recreate the topic if it exists')
    args = parser.parse_args()
 
    print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
   
    # Create or recreate topic (enforced to 2 partitions)
    create_topic(TOPIC_NAME, 2, args.recreate)
   
    # Verify topic exists and get partition count
    actual_partitions = get_topic_partitions(TOPIC_NAME)
    if actual_partitions is None:
        print("Failed to verify topic creation. Exiting.")
        sys.exit(1)
       
    # First show the topic configuration
    print(f"\nTopic Configuration:")
    print(f"- Name: {TOPIC_NAME}")
    print(f"- Partitions: {actual_partitions}")
    print(f"- Strategy: {args.strategy}")
    print(f"- Business Rule: amount < 1000 -> partition 0 else partition 1 (exactly 2 partitions)")
   
    # Send messages
    print(f"\nSending {args.messages} messages using {args.strategy} strategy...")
    send_messages(args.messages, args.strategy, actual_partitions, args.min_amount, args.max_amount)
    print("Done!")