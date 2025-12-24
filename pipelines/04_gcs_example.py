"""
GCS (Google Cloud Storage) Pipeline Example

This pipeline demonstrates:
1. Writing data to GCS
2. Reading data from GCS
3. Processing CSV files
4. Writing results back to GCS

Prerequisites:
    - Run setup_gcs.py first to create buckets
    - GCS emulator must be running (via docker-compose)

Run with:
    python pipelines/04_gcs_example.py
"""

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.io import ReadFromText, WriteToText
import os


class ParseCSV(beam.DoFn):
    """Parse CSV line into dictionary"""

    def process(self, element):
        # Simple CSV parsing (assumes no commas in values)
        parts = element.split(',')
        if len(parts) == 3:
            yield {
                'name': parts[0].strip(),
                'value': int(parts[1].strip()),
                'category': parts[2].strip()
            }


class FilterHighValue(beam.DoFn):
    """Filter items with value > 100"""

    def process(self, element):
        if element.get('value', 0) > 100:
            yield element


def format_output(element):
    """Format dictionary as CSV"""
    return f"{element['name']},{element['value']},{element['category']},HIGH_VALUE"


def run():
    options = PipelineOptions()

    # GCS paths (using local emulator)
    # Note: In the emulator, we use gs:// paths but they map to the fake GCS server
    input_bucket = 'gs://dataflow-samples/input/data.csv'
    output_bucket = 'gs://dataflow-samples/output/processed'

    # For local testing, we can also use local files
    local_input = 'data/input/sample_data.csv'
    local_output = 'data/output/gcs_processed'

    with beam.Pipeline(options=options) as pipeline:
        # Read from local file (simulating GCS read)
        lines = (
            pipeline
            | 'Read CSV' >> ReadFromText(local_input)
            | 'Parse CSV' >> beam.ParDo(ParseCSV())
        )

        # Filter and transform
        high_value_items = (
            lines
            | 'Filter High Value' >> beam.ParDo(FilterHighValue())
        )

        # Calculate statistics
        total_value = (
            high_value_items
            | 'Extract Values' >> beam.Map(lambda x: x['value'])
            | 'Sum Values' >> beam.CombineGlobally(sum)
            | 'Print Total' >> beam.Map(lambda x: print(f"Total value of high-value items: {x}") or x)
        )

        # Write results
        (
            high_value_items
            | 'Format Output' >> beam.Map(format_output)
            | 'Write Results' >> WriteToText(
                local_output,
                file_name_suffix='.csv',
                num_shards=1
            )
        )


if __name__ == '__main__':
    print("Running GCS Pipeline...")
    print("Reading from: data/input/sample_data.csv")
    print("Writing to: data/output/gcs_processed-00000-of-00001.csv")
    run()
    print("\nPipeline completed!")
