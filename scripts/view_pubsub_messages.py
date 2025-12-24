"""
Simple Pub/Sub Message Viewer

Pulls and displays messages from a Pub/Sub subscription without using Beam.
Useful for quickly checking what's in a topic.

Run with:
    python scripts/view_pubsub_messages.py
"""

from google.cloud import pubsub_v1
import os
import json
import time


def view_messages(subscription_name='input-subscription', max_messages=10):
    """Pull and display messages from a subscription"""
    project_id = os.getenv('PUBSUB_PROJECT_ID', 'local-project')

    subscriber = pubsub_v1.SubscriberClient()
    subscription_path = subscriber.subscription_path(project_id, subscription_name)

    print(f"Pulling messages from: {subscription_path}")
    print(f"Pub/Sub Emulator: {os.getenv('PUBSUB_EMULATOR_HOST', 'Not set')}")
    print("-" * 60)

    # Pull messages
    response = subscriber.pull(
        request={
            "subscription": subscription_path,
            "max_messages": max_messages,
        },
        timeout=5.0
    )

    if not response.received_messages:
        print("No messages available.")
        return

    print(f"\nReceived {len(response.received_messages)} message(s):\n")

    ack_ids = []
    for i, received_message in enumerate(response.received_messages, 1):
        message = received_message.message

        # Try to parse as JSON
        try:
            data = json.loads(message.data.decode('utf-8'))
            print(f"Message {i}:")
            print(f"  Data: {json.dumps(data, indent=4)}")
        except:
            print(f"Message {i}:")
            print(f"  Data (raw): {message.data.decode('utf-8', errors='ignore')}")

        if message.attributes:
            print(f"  Attributes: {dict(message.attributes)}")

        print(f"  Message ID: {message.message_id}")
        print(f"  Publish Time: {message.publish_time}")
        print("-" * 60)

        ack_ids.append(received_message.ack_id)

    # Ask user if they want to acknowledge (delete) the messages
    response = input("\nAcknowledge (delete) these messages? (y/N): ").strip().lower()

    if response == 'y':
        if ack_ids:
            subscriber.acknowledge(
                request={"subscription": subscription_path, "ack_ids": ack_ids}
            )
            print("✓ Messages acknowledged (deleted from subscription)")
    else:
        print("Messages left in subscription (will be redelivered)")


if __name__ == '__main__':
    import argparse

    parser = argparse.ArgumentParser(description='View Pub/Sub messages')
    parser.add_argument(
        '--subscription',
        default='input-subscription',
        help='Subscription name (default: input-subscription)'
    )
    parser.add_argument(
        '--max-messages',
        type=int,
        default=10,
        help='Maximum messages to pull (default: 10)'
    )

    args = parser.parse_args()

    try:
        view_messages(args.subscription, args.max_messages)
    except Exception as e:
        print(f"Error: {e}")
        print("\nMake sure:")
        print("  1. Pub/Sub emulator is running")
        print("  2. You've run setup_pubsub.py")
        print("  3. Messages have been published")
