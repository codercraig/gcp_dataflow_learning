"""
Word Count Pipeline - Classic Beam Example

This pipeline demonstrates:
1. Reading data from a collection
2. FlatMap transformation (one-to-many)
3. Counting elements
4. Formatting output
5. Writing to a file

Run with:
    python pipelines/02_word_count.py
"""

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
import re


class ExtractWords(beam.DoFn):
    """Custom DoFn to extract words from text"""

    def process(self, element):
        """
        Args:
            element: A line of text

        Yields:
            Individual words (lowercase, alphanumeric only)
        """
        words = re.findall(r'[a-zA-Z]+', element)
        for word in words:
            yield word.lower()


def format_result(word_count):
    """Format the (word, count) tuple as a string"""
    word, count = word_count
    return f'{word}: {count}'


def run():
    options = PipelineOptions()

    # Sample text data
    sample_text = [
        'To be or not to be that is the question',
        'Whether tis nobler in the mind to suffer',
        'The slings and arrows of outrageous fortune',
        'Or to take arms against a sea of troubles'
    ]

    with beam.Pipeline(options=options) as pipeline:
        # Create the pipeline
        word_counts = (
            pipeline
            | 'Create Text' >> beam.Create(sample_text)
            | 'Extract Words' >> beam.ParDo(ExtractWords())
            | 'Count Words' >> beam.combiners.Count.PerElement()
            | 'Format Output' >> beam.Map(format_result)
        )

        # Print results
        word_counts | 'Print' >> beam.Map(print)

        # Also write to file
        word_counts | 'Write to File' >> beam.io.WriteToText(
            'data/output/word_count',
            file_name_suffix='.txt',
            num_shards=1
        )


if __name__ == '__main__':
    print("Running Word Count Pipeline...")
    run()
    print("Pipeline completed! Check data/output/word_count-00000-of-00001.txt")
