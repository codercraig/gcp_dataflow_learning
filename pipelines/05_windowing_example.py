"""
Windowing and Aggregation Example

This pipeline demonstrates:
1. Fixed time windows
2. GroupByKey operations
3. Combining per key
4. Late data handling

This simulates processing timestamped events in batches.

Run with:
    python pipelines/05_windowing_example.py
"""

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam import window
from datetime import datetime, timedelta
import random


class GenerateEvents(beam.DoFn):
    """Generate sample timestamped events"""

    def process(self, element):
        """
        Generate events with timestamps spread over time
        """
        base_time = datetime.now()
        event_types = ['click', 'view', 'purchase', 'add_to_cart']
        users = ['user_1', 'user_2', 'user_3', 'user_4', 'user_5']

        for i in range(element):
            # Create events with timestamps spread over 60 seconds
            timestamp = base_time + timedelta(seconds=random.randint(0, 60))
            event = {
                'user_id': random.choice(users),
                'event_type': random.choice(event_types),
                'timestamp': timestamp.isoformat(),
                'value': random.randint(1, 100)
            }
            yield beam.window.TimestampedValue(event, timestamp.timestamp())


class FormatWindowedResult(beam.DoFn):
    """Format the windowed aggregation results"""

    def process(self, element, window=beam.DoFn.WindowParam):
        key, values = element
        window_start = datetime.fromtimestamp(window.start)
        window_end = datetime.fromtimestamp(window.end)

        result = (
            f"Window [{window_start.strftime('%H:%M:%S')} - {window_end.strftime('%H:%M:%S')}] "
            f"User: {key}, Events: {len(values)}, Total Value: {sum(v['value'] for v in values)}"
        )
        yield result


def run():
    options = PipelineOptions()

    with beam.Pipeline(options=options) as pipeline:
        # Generate sample events
        events = (
            pipeline
            | 'Create Seed' >> beam.Create([50])  # Generate 50 events
            | 'Generate Events' >> beam.ParDo(GenerateEvents())
        )

        # Apply fixed 10-second windows
        windowed_events = (
            events
            | 'Apply 10s Windows' >> beam.WindowInto(
                window.FixedWindows(10),  # 10-second windows
                allowed_lateness=5,  # Allow 5 seconds of late data
            )
        )

        # Group by user_id and aggregate
        user_activity = (
            windowed_events
            | 'Extract User ID' >> beam.Map(lambda x: (x['user_id'], x))
            | 'Group by User' >> beam.GroupByKey()
            | 'Format Results' >> beam.ParDo(FormatWindowedResult())
            | 'Print' >> beam.Map(print)
        )

        # Also count events by type per window
        event_counts = (
            windowed_events
            | 'Extract Event Type' >> beam.Map(lambda x: (x['event_type'], 1))
            | 'Count by Type' >> beam.CombinePerKey(sum)
            | 'Format Counts' >> beam.Map(
                lambda x: f"Event Type: {x[0]}, Count: {x[1]}"
            )
            | 'Print Counts' >> beam.Map(print)
        )


if __name__ == '__main__':
    print("Running Windowing Pipeline...")
    print("This demonstrates fixed time windows and aggregations\n")
    run()
    print("\nPipeline completed!")
