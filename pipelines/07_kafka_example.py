"""
Simple Kafka Example (without Beam's Kafka I/O)

Kafka I/O in Beam requires Java, which adds complexity.
For learning locally, this uses kafka-python directly.

For production Kafka + Beam, you'd use:
- Beam Kafka I/O (requires Java)
- Or use Pub/Sub instead (easier with Beam)

Run:
    # Setup topic
    python pipelines/07_kafka_example.py --mode=setup

    # Produce events
    python pipelines/07_kafka_example.py --mode=produce

    # Consume events (simple consumer)
    python pipelines/07_kafka_example.py --mode=consume
"""

import argparse
import json
import os
from datetime import datetime
import time


def install_kafka_python():
    """Install kafka-python if needed"""
    try:
        import kafka
    except ImportError:
        print("Installing kafka-python...")
        import subprocess
        subprocess.run(['pip', 'install', 'kafka-python'], check=True)


def setup_kafka_topic():
    """Create Kafka topic"""
    install_kafka_python()
    from kafka.admin import KafkaAdminClient, NewTopic

    bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    topic_name = 'events-topic'

    print(f"Setting up Kafka topic: {topic_name}")
    print(f"Bootstrap servers: {bootstrap_servers}")

    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers.split(','),
            client_id='beam-admin'
        )

        # Create topic with 3 partitions
        topic = NewTopic(
            name=topic_name,
            num_partitions=3,
            replication_factor=1
        )

        admin_client.create_topics([topic], validate_only=False)
        print(f"✓ Created topic '{topic_name}' with 3 partitions")

        # List topics to verify
        topics = admin_client.list_topics()
        print(f"\nAvailable topics: {topics}")

    except Exception as e:
        if 'TopicExistsException' in str(e) or 'already exists' in str(e).lower():
            print(f"✓ Topic '{topic_name}' already exists")
        else:
            print(f"Error: {e}")

    admin_client.close()


def produce_events():
    """Produce events to Kafka"""
    install_kafka_python()
    from kafka import KafkaProducer

    bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    topic = 'events-topic'

    print(f"Connecting to Kafka at {bootstrap_servers}")

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(','),
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    # Sample events (similar to SoundCloud events)
    events = [
        {'id': 1, 'user_id': 'user_1', 'action': 'login', 'timestamp': datetime.now().isoformat()},
        {'id': 2, 'user_id': 'user_2', 'action': 'play_song', 'song_id': 'song_123', 'timestamp': datetime.now().isoformat()},
        {'id': 3, 'user_id': 'user_1', 'action': 'like', 'song_id': 'song_123', 'timestamp': datetime.now().isoformat()},
        {'id': 4, 'user_id': 'user_3', 'action': 'comment', 'song_id': 'song_456', 'timestamp': datetime.now().isoformat()},
        {'id': 5, 'user_id': 'user_2', 'action': 'share', 'song_id': 'song_123', 'timestamp': datetime.now().isoformat()},
        {'id': 6, 'user_id': 'user_1', 'action': 'create_playlist', 'playlist_id': 'pl_1', 'timestamp': datetime.now().isoformat()},
        {'id': 7, 'user_id': 'user_3', 'action': 'follow', 'target_user': 'user_1', 'timestamp': datetime.now().isoformat()},
    ]

    print(f"Publishing {len(events)} events to topic '{topic}'...\n")

    for event in events:
        # Send to partition based on user_id for ordering
        partition_key = event['user_id'].encode('utf-8')
        future = producer.send(topic, value=event, key=partition_key)

        # Wait for confirmation
        record_metadata = future.get(timeout=10)

        print(f"✓ Sent: {event}")
        print(f"  └─ Partition: {record_metadata.partition}, Offset: {record_metadata.offset}")

    producer.flush()
    producer.close()

    print(f"\n✓ Published {len(events)} events to Kafka")


def consume_events():
    """Consume events from Kafka"""
    install_kafka_python()
    from kafka import KafkaConsumer

    bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    topic = 'events-topic'

    print(f"Starting Kafka consumer...")
    print(f"Bootstrap servers: {bootstrap_servers}")
    print(f"Topic: {topic}")
    print(f"Press Ctrl+C to stop...\n")

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers.split(','),
        auto_offset_reset='earliest',  # Read from beginning
        enable_auto_commit=True,
        group_id='my-consumer-group',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )

    # Simple aggregation - count by user
    user_counts = {}

    try:
        for message in consumer:
            event = message.value

            print(f"Received: {event}")
            print(f"  └─ Partition: {message.partition}, Offset: {message.offset}")

            # Aggregate by user
            user_id = event.get('user_id', 'unknown')
            user_counts[user_id] = user_counts.get(user_id, 0) + 1

            print(f"\nCurrent aggregations:")
            for user, count in sorted(user_counts.items()):
                print(f"  {user}: {count} events")
            print("-" * 60)

    except KeyboardInterrupt:
        print("\n\nStopping consumer...")
        print(f"\nFinal aggregations:")
        for user, count in sorted(user_counts.items()):
            print(f"  {user}: {count} events")

    consumer.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument(
        '--mode',
        choices=['setup', 'produce', 'consume'],
        required=True,
        help='Mode: setup topic, produce messages, or consume messages'
    )
    args = parser.parse_args()

    print("=" * 60)
    print("Kafka Streaming Example")
    print("=" * 60)
    print(f"Kafka: {os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')}")
    print("=" * 60)
    print()

    if args.mode == 'setup':
        setup_kafka_topic()
    elif args.mode == 'produce':
        produce_events()
        print("\nNext: Consume the events:")
        print("  python pipelines/07_kafka_example.py --mode=consume")
    else:
        consume_events()
