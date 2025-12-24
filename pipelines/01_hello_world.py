"""
Hello World Pipeline - Basic Apache Beam Example

This is the simplest possible Beam pipeline. It:
1. Creates a collection of strings
2. Transforms each string to uppercase
3. Prints the results

Run with:
    python pipelines/01_hello_world.py
"""

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions


def run():
    # DirectRunner is the default - runs locally on your machine
    options = PipelineOptions()

    with beam.Pipeline(options=options) as pipeline:
        # Create a PCollection from a list of strings
        messages = pipeline | "Create Messages" >> beam.Create(
            [
                "Hello World!",
                "Welcome to Apache Beam",
                "Learning Dataflow locally",
                "Direct Runner is great for testing",
            ]
        )

        # Transform: Convert to uppercase
        uppercase_messages = messages | "To Uppercase" >> beam.Map(lambda x: x.lower())

        # Print the results
        uppercase_messages | "Print Results" >> beam.Map(print)


if __name__ == "__main__":
    print("Running Hello World Pipeline...")
    run()
    print("Pipeline completed!")
