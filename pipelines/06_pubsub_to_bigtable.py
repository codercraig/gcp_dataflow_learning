"""
Pub/Sub to BigTable Streaming Pipeline

This pipeline demonstrates a real-world streaming architecture:
1. Read streaming events from Pub/Sub
2. Process and enrich the data
3. Write to BigTable for low-latency queries

This is similar to what SoundCloud and other companies use for
real-time analytics and event processing.

Prerequisites:
    - Run setup_pubsub.py to create topics
    - Run setup_bigtable.py to create tables
    - Both emulators must be running

Run publisher (in one terminal):
    python pipelines/06_pubsub_to_bigtable.py --mode=publish

Run streaming processor (in another terminal):
    python pipelines/06_pubsub_to_bigtable.py --mode=process
"""

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.io.gcp.pubsub import ReadFromPubSub, WriteToPubSub
import argparse
import json
import os
from datetime import datetime
import hashlib
import subprocess


class WriteToBigTable(beam.DoFn):
    """Write events to BigTable using cbt CLI (works with emulator)"""

    def __init__(self, project_id, instance_id, table_id):
        self.project_id = project_id
        self.instance_id = instance_id
        self.table_id = table_id

    def process(self, element):
        """Write a row to BigTable using cbt command"""
        try:
            # Parse the message
            if isinstance(element, bytes):
                data = json.loads(element.decode("utf-8"))
            else:
                data = element

            # Create a row key with hash prefix to avoid hotspotting
            # Format: {hash_prefix}#{event_id}#{timestamp}
            # The hash prefix distributes writes across nodes
            timestamp = data.get("timestamp", datetime.now().isoformat())
            event_id = str(data.get("id", hashlib.md5(str(data).encode()).hexdigest()[:8]))

            # Hash the event_id and take first 4 chars (65k buckets for distribution)
            hash_prefix = hashlib.md5(event_id.encode()).hexdigest()[:4]
            row_key = f"{hash_prefix}#{event_id}#{timestamp}"

            # Build cbt set command
            # Format: cbt set TABLE ROW_KEY FAMILY:COLUMN=VALUE
            cbt_base = [
                'cbt',
                f'-project={self.project_id}',
                f'-instance={self.instance_id}',
                'set',
                self.table_id,
                row_key
            ]

            # Add all columns in a single command
            message = data.get("message", "")
            event_type = data.get("event_type", "unknown")
            processed_at = datetime.now().isoformat()

            columns = [
                f'data:message={message}',
                f'data:event_type={event_type}',
                f'metadata:processed_at={processed_at}',
                f'metadata:source=pubsub-stream'
            ]

            cmd = cbt_base + columns

            # Execute cbt command
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                check=False
            )

            if result.returncode == 0:
                print(f"✓ Written to BigTable: {row_key}")
                yield data
            else:
                print(f"✗ Error writing to BigTable: {result.stderr}")
                yield element

        except Exception as e:
            print(f"✗ Error writing to BigTable: {e}")
            yield element


def run_publisher():
    """Publish sample events to Pub/Sub"""
    project_id = os.getenv("PUBSUB_PROJECT_ID", "local-project")
    topic = f"projects/{project_id}/topics/input-topic"

    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True

    # Sample events
    events = [
        {
            "id": 1,
            "message": "User logged in",
            "event_type": "auth",
            "timestamp": datetime.now().isoformat(),
        },
        {
            "id": 2,
            "message": "Song played",
            "event_type": "media",
            "timestamp": datetime.now().isoformat(),
        },
        {
            "id": 3,
            "message": "Playlist created",
            "event_type": "user_action",
            "timestamp": datetime.now().isoformat(),
        },
        {
            "id": 4,
            "message": "Comment posted",
            "event_type": "social",
            "timestamp": datetime.now().isoformat(),
        },
        {
            "id": 5,
            "message": "Track uploaded",
            "event_type": "media",
            "timestamp": datetime.now().isoformat(),
        },
    ]

    with beam.Pipeline(options=options) as pipeline:
        (
            pipeline
            | "Create Events" >> beam.Create(events)
            | "To JSON" >> beam.Map(lambda x: json.dumps(x).encode("utf-8"))
            | "Publish to Pub/Sub" >> WriteToPubSub(topic=topic)
        )

    print(f"Published {len(events)} events to {topic}")


def run_processor():
    """Process events from Pub/Sub and write to BigTable"""
    project_id = os.getenv("PUBSUB_PROJECT_ID", "local-project")
    subscription = f"projects/{project_id}/subscriptions/input-subscription"

    bt_project_id = os.getenv("BIGTABLE_PROJECT_ID", "local-project")
    bt_instance_id = os.getenv("BIGTABLE_INSTANCE_ID", "local-instance")
    table_id = "events"

    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True

    print(f"\nStarting streaming pipeline:")
    print(f"  Reading from: {subscription}")
    print(f"  Writing to: {bt_project_id}/{bt_instance_id}/{table_id}")
    print(f"  Press Ctrl+C to stop...\n")

    with beam.Pipeline(options=options) as pipeline:
        events = (
            pipeline
            | "Read from Pub/Sub" >> ReadFromPubSub(subscription=subscription)
            | "Parse JSON" >> beam.Map(lambda x: json.loads(x.decode("utf-8")))
            | "Print Event" >> beam.Map(lambda x: print(f"Processing: {x}") or x)
            | "Write to BigTable"
            >> beam.ParDo(WriteToBigTable(bt_project_id, bt_instance_id, table_id))
            | "Count Events"
            >> beam.Map(lambda x: print(f"Event written successfully") or x)
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--mode",
        choices=["publish", "process"],
        required=True,
        help="Mode: publish events or process events",
    )
    args, _ = parser.parse_known_args()

    print("=" * 60)
    print("Pub/Sub → BigTable Streaming Pipeline")
    print("=" * 60)
    print(f"Pub/Sub Emulator: {os.getenv('PUBSUB_EMULATOR_HOST', 'Not set')}")
    print(f"BigTable Emulator: {os.getenv('BIGTABLE_EMULATOR_HOST', 'Not set')}")
    print("=" * 60)

    if args.mode == "publish":
        print("\n📤 Publishing events...")
        run_publisher()
        print("\n✓ Publisher completed!")
        print("\nNow run the processor to write them to BigTable:")
        print("  python pipelines/06_pubsub_to_bigtable.py --mode=process")
    else:
        print("\n⚡ Starting streaming processor...")
        run_processor()
