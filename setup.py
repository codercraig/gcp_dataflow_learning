#!/usr/bin/env python3
"""
Master Setup Script for Dataflow Learning Environment

This script sets up everything needed for the examples:
- Pub/Sub topics and subscriptions
- BigTable tables and column families
- GCS sample data
- cbt configuration

Run with:
    python setup.py
"""

import os
import subprocess
import json


def print_header(text):
    """Print a section header"""
    print("\n" + "=" * 70)
    print(f"  {text}")
    print("=" * 70)


def print_step(text, status=""):
    """Print a step with optional status"""
    if status:
        print(f"  {status} {text}")
    else:
        print(f"  • {text}")


def run_command(cmd, description, check=False):
    """Run a shell command"""
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, check=check)
        return result.returncode == 0, result.stdout, result.stderr
    except Exception as e:
        return False, "", str(e)


def setup_pubsub():
    """Setup Pub/Sub topics and subscriptions"""
    print_header("Setting up Pub/Sub")

    try:
        from google.cloud import pubsub_v1
    except ImportError:
        print_step("google-cloud-pubsub not installed, skipping Pub/Sub setup", "⚠️")
        return

    project_id = os.getenv('PUBSUB_PROJECT_ID', 'local-project')

    print_step(f"Project: {project_id}")
    print_step(f"Emulator: {os.getenv('PUBSUB_EMULATOR_HOST', 'Not set')}")

    publisher = pubsub_v1.PublisherClient()
    subscriber = pubsub_v1.SubscriberClient()

    # Topics to create
    topics = ['input-topic', 'output-topic']

    # Subscriptions to create
    subscriptions = {
        'input-subscription': 'input-topic',
        'output-subscription': 'output-topic'
    }

    # Create topics
    for topic_name in topics:
        topic_path = publisher.topic_path(project_id, topic_name)
        try:
            publisher.create_topic(request={"name": topic_path})
            print_step(f"Created topic: {topic_name}", "✓")
        except Exception as e:
            if 'already exists' in str(e).lower():
                print_step(f"Topic exists: {topic_name}", "→")
            else:
                print_step(f"Error creating topic {topic_name}: {e}", "✗")

    # Create subscriptions
    for sub_name, topic_name in subscriptions.items():
        topic_path = publisher.topic_path(project_id, topic_name)
        subscription_path = subscriber.subscription_path(project_id, sub_name)
        try:
            subscriber.create_subscription(
                request={"name": subscription_path, "topic": topic_path}
            )
            print_step(f"Created subscription: {sub_name}", "✓")
        except Exception as e:
            if 'already exists' in str(e).lower():
                print_step(f"Subscription exists: {sub_name}", "→")
            else:
                print_step(f"Error creating subscription {sub_name}: {e}", "✗")


def setup_bigtable():
    """Setup BigTable tables and column families"""
    print_header("Setting up BigTable")

    project_id = os.getenv('BIGTABLE_PROJECT_ID', 'local-project')
    instance_id = os.getenv('BIGTABLE_INSTANCE_ID', 'local-instance')

    print_step(f"Project: {project_id}")
    print_step(f"Instance: {instance_id}")
    print_step(f"Emulator: {os.getenv('BIGTABLE_EMULATOR_HOST', 'Not set')}")

    # Check if cbt is available
    success, _, _ = run_command(['cbt', 'help'], 'Check cbt')
    if not success:
        print_step("cbt tool not found, skipping BigTable setup", "⚠️")
        print_step("Run: docker-compose build --no-cache", "→")
        return

    # Tables and their column families
    tables_config = {
        'events': ['data', 'metadata'],
        'user_activity': ['activity', 'stats']
    }

    for table_name, families in tables_config.items():
        # Create table
        success, stdout, stderr = run_command(
            ['cbt', f'-project={project_id}', f'-instance={instance_id}', 'createtable', table_name],
            f'Create table {table_name}'
        )

        if 'already exists' in stderr.lower():
            print_step(f"Table exists: {table_name}", "→")
        elif success or 'OK' in stderr:
            print_step(f"Created table: {table_name}", "✓")
        else:
            print_step(f"Table: {table_name} - {stderr.strip()}", "!")

        # Create column families
        for family in families:
            success, _, stderr = run_command(
                ['cbt', f'-project={project_id}', f'-instance={instance_id}', 'createfamily', table_name, family],
                f'Create family {family}'
            )

            if 'already exists' in stderr.lower():
                print_step(f"  Family exists: {family}", "→")
            elif success or 'OK' in stderr:
                print_step(f"  Created family: {family}", "✓")


def setup_cbtrc():
    """Create .cbtrc configuration file"""
    print_header("Setting up cbt config")

    project_id = os.getenv('BIGTABLE_PROJECT_ID', 'local-project')
    instance_id = os.getenv('BIGTABLE_INSTANCE_ID', 'local-instance')

    cbtrc_path = os.path.expanduser('~/.cbtrc')

    config_content = f"""project = {project_id}
instance = {instance_id}
"""

    try:
        with open(cbtrc_path, 'w') as f:
            f.write(config_content)
        print_step(f"Created {cbtrc_path}", "✓")
    except Exception as e:
        print_step(f"Error creating .cbtrc: {e}", "✗")


def setup_gcs_data():
    """Create sample data for GCS examples"""
    print_header("Setting up GCS Sample Data")

    # Create directories
    for directory in ['data/input', 'data/output', 'data/gcs']:
        os.makedirs(directory, exist_ok=True)
        print_step(f"Directory: {directory}", "✓")

    # Create sample CSV data
    sample_data = """Product A,150,Electronics
Product B,75,Books
Product C,200,Electronics
Product D,50,Clothing
Product E,300,Electronics
Product F,90,Books
Product G,175,Clothing
Product H,125,Electronics
Product I,45,Books
Product J,250,Electronics"""

    input_file = 'data/input/sample_data.csv'

    if os.path.exists(input_file):
        print_step(f"Sample data exists: {input_file}", "→")
    else:
        try:
            with open(input_file, 'w') as f:
                f.write(sample_data)
            print_step(f"Created sample data: {input_file}", "✓")
        except Exception as e:
            print_step(f"Error creating sample data: {e}", "✗")


def setup_kafka():
    """Setup Kafka topics"""
    print_header("Setting up Kafka")

    # Check if kafka-python is available
    try:
        from kafka.admin import KafkaAdminClient, NewTopic
    except ImportError:
        print_step("kafka-python not installed", "⚠️")
        print_step("Run: pip install kafka-python (inside container)", "→")
        return

    bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    print_step(f"Bootstrap servers: {bootstrap_servers}")

    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers.split(','),
            client_id='setup-admin',
            request_timeout_ms=5000
        )

        topic = NewTopic(name='events-topic', num_partitions=3, replication_factor=1)

        admin_client.create_topics([topic], validate_only=False)
        print_step("Created topic: events-topic", "✓")

        admin_client.close()
    except Exception as e:
        if 'already exists' in str(e).lower():
            print_step("Topic exists: events-topic", "→")
        else:
            print_step(f"Kafka not available (normal if not using Kafka)", "→")


def print_summary():
    """Print setup summary"""
    print_header("Setup Complete!")

    print("\n  ✓ Ready to run pipelines!\n")
    print("  Quick Start:")
    print("    1. python pipelines/01_hello_world.py")
    print("    2. python pipelines/02_word_count.py")
    print("    3. python pipelines/06_pubsub_to_bigtable.py --mode=publish")
    print("    4. python pipelines/06_pubsub_to_bigtable.py --mode=process")
    print("\n  View BigTable data:")
    print("    cbt read events")
    print("    python scripts/view_bigtable_simple.py")
    print("\n" + "=" * 70 + "\n")


def main():
    """Main setup function"""
    print("\n" + "=" * 70)
    print("  Dataflow Learning Environment Setup")
    print("=" * 70)

    # Run all setup steps
    setup_gcs_data()
    setup_pubsub()
    setup_bigtable()
    setup_cbtrc()
    setup_kafka()

    # Print summary
    print_summary()


if __name__ == '__main__':
    main()
