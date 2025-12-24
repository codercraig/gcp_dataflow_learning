"""
Pub/Sub Pipeline - Reading from and Writing to Pub/Sub

This pipeline demonstrates:
1. Writing messages to Pub/Sub
2. Reading messages from Pub/Sub (streaming mode)
3. Processing messages
4. Writing results to another topic

Prerequisites:
    - Run setup_pubsub.py first to create topics and subscriptions
    - Pub/Sub emulator must be running (via docker-compose)

Run publisher:
    python pipelines/03_pubsub_example.py --mode=publish

Run streaming consumer:
    python pipelines/03_pubsub_example.py --mode=subscribe
"""

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.io.gcp.pubsub import ReadFromPubSub, WriteToPubSub
import argparse
import json
import os
from datetime import datetime


def parse_message(message):
    """Parse Pub/Sub message"""
    try:
        data = json.loads(message.decode('utf-8'))
        return data
    except Exception as e:
        return {'error': str(e), 'raw': message.decode('utf-8', errors='ignore')}


def transform_message(data):
    """Transform the message - add processing timestamp"""
    if isinstance(data, dict):
        data['processed_at'] = datetime.now().isoformat()
        data['message_upper'] = data.get('message', '').upper()
    return json.dumps(data).encode('utf-8')


def run_publisher():
    """Publish sample messages to Pub/Sub"""
    project_id = os.getenv('PUBSUB_PROJECT_ID', 'local-project')
    topic = f'projects/{project_id}/topics/input-topic'

    # Configure pipeline for streaming (required for Pub/Sub I/O)
    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True

    # Sample messages to publish
    messages = [
        {'id': 1, 'message': 'Hello from Pub/Sub!', 'timestamp': datetime.now().isoformat()},
        {'id': 2, 'message': 'Learning Apache Beam', 'timestamp': datetime.now().isoformat()},
        {'id': 3, 'message': 'Pub/Sub is awesome', 'timestamp': datetime.now().isoformat()},
        {'id': 4, 'message': 'Dataflow rocks!', 'timestamp': datetime.now().isoformat()},
    ]

    with beam.Pipeline(options=options) as pipeline:
        (
            pipeline
            | 'Create Messages' >> beam.Create(messages)
            | 'To JSON' >> beam.Map(lambda x: json.dumps(x).encode('utf-8'))
            | 'Publish to Pub/Sub' >> WriteToPubSub(topic=topic)
        )

    print(f"Published {len(messages)} messages to {topic}")


def run_subscriber():
    """Subscribe to Pub/Sub and process messages"""
    project_id = os.getenv('PUBSUB_PROJECT_ID', 'local-project')
    input_subscription = f'projects/{project_id}/subscriptions/input-subscription'
    output_topic = f'projects/{project_id}/topics/output-topic'

    # Configure pipeline for streaming
    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=options) as pipeline:
        messages = (
            pipeline
            | 'Read from Pub/Sub' >> ReadFromPubSub(subscription=input_subscription)
            | 'Parse JSON' >> beam.Map(parse_message)
            | 'Print Original' >> beam.Map(lambda x: print(f"Received: {x}") or x)
            | 'Transform' >> beam.Map(transform_message)
            | 'Print Transformed' >> beam.Map(lambda x: print(f"Sending: {x.decode('utf-8')}") or x)
            | 'Write to Output Topic' >> WriteToPubSub(topic=output_topic)
        )


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument(
        '--mode',
        choices=['publish', 'subscribe'],
        required=True,
        help='Mode to run: publish or subscribe'
    )
    args, _ = parser.parse_known_args()

    print(f"Pub/Sub Emulator Host: {os.getenv('PUBSUB_EMULATOR_HOST', 'Not set')}")
    print(f"Project ID: {os.getenv('PUBSUB_PROJECT_ID', 'Not set')}")

    if args.mode == 'publish':
        print("\nRunning Publisher Pipeline...")
        run_publisher()
        print("Publisher completed!")
    else:
        print("\nRunning Subscriber Pipeline (streaming - press Ctrl+C to stop)...")
        run_subscriber()
