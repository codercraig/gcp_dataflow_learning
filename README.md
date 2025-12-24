# Apache Beam / Dataflow Local Learning Environment

A complete local development environment for learning Apache Beam and Google Cloud Dataflow. This setup allows you to run Beam pipelines entirely on your local machine with emulated GCP services.

## What's Included

- **Apache Beam SDK** with DirectRunner (local execution)
- **GCP Pub/Sub Emulator** for message streaming
- **GCS Emulator** (Fake GCS Server) for cloud storage
- **Kafka** for additional streaming examples
- **Example Pipelines** from basic to advanced

## Prerequisites

- Docker and Docker Compose installed
- Basic Python knowledge
- Text editor or IDE

## Quick Start

### 1. Start the Environment

```bash
# Start all services (Pub/Sub, GCS, Kafka)
docker-compose up -d

# Check that all services are running
docker-compose ps
```

### 2. Access the Development Container

```bash
# Enter the Beam development container
docker-compose exec beam-dev bash

# You're now inside the container with all dependencies installed
```

### 3. Run Setup (One Time)

```bash
# Inside the container, setup everything
python setup.py
```

This creates:
- Pub/Sub topics and subscriptions
- BigTable tables and column families
- Sample data files
- cbt configuration

### 4. Run Your First Pipeline

```bash
# Inside the container, run the hello world example
python pipelines/01_hello_world.py
```

You should see output like:
```
Running Hello World Pipeline...
HELLO WORLD!
WELCOME TO APACHE BEAM
LEARNING DATAFLOW LOCALLY
DIRECT RUNNER IS GREAT FOR TESTING
Pipeline completed!
```

## Example Pipelines

### 01 - Hello World
**File:** [pipelines/01_hello_world.py](pipelines/01_hello_world.py)

The simplest possible pipeline. Learn:
- Creating a Pipeline
- Using beam.Create
- Map transformations
- Basic pipeline structure

```bash
python pipelines/01_hello_world.py
```

### 02 - Word Count
**File:** [pipelines/02_word_count.py](pipelines/02_word_count.py)

Classic Beam example. Learn:
- Custom DoFn classes
- FlatMap (one-to-many transformations)
- Combiners (Count.PerElement)
- Writing to files

```bash
python pipelines/02_word_count.py
```

Check the output:
```bash
cat data/output/word_count-00000-of-00001.txt
```

### 03 - Pub/Sub Streaming
**File:** [pipelines/03_pubsub_example.py](pipelines/03_pubsub_example.py)

Real-time message processing. Learn:
- Reading from Pub/Sub
- Writing to Pub/Sub
- Streaming pipelines
- JSON message processing

Publish some messages:
```bash
python pipelines/03_pubsub_example.py --mode=publish
```

Run the streaming consumer (press Ctrl+C to stop):
```bash
python pipelines/03_pubsub_example.py --mode=subscribe
```

### 04 - GCS File Processing
**File:** [pipelines/04_gcs_example.py](pipelines/04_gcs_example.py)

Cloud Storage operations. Learn:
- Reading CSV files
- Data filtering
- Global aggregations
- Writing structured output

Setup sample data:
```bash
python scripts/setup_gcs.py
```

Run the pipeline:
```bash
python pipelines/04_gcs_example.py
```

Check results:
```bash
cat data/output/gcs_processed-00000-of-00001.csv
```

### 05 - Windowing & Aggregation
**File:** [pipelines/05_windowing_example.py](pipelines/05_windowing_example.py)

Time-based processing. Learn:
- Fixed time windows
- Timestamped events
- GroupByKey operations
- Per-key aggregations
- Late data handling

```bash
python pipelines/05_windowing_example.py
```

## Key Concepts Explained

### Pipeline Structure
Every Beam pipeline follows this pattern:
```python
with beam.Pipeline(options=options) as pipeline:
    result = (
        pipeline
        | 'Step 1' >> beam.Transform1()
        | 'Step 2' >> beam.Transform2()
        | 'Step 3' >> beam.Transform3()
    )
```

### Common Transformations

- **Map**: 1-to-1 transformation
  ```python
  | beam.Map(lambda x: x * 2)
  ```

- **FlatMap**: 1-to-many transformation
  ```python
  | beam.FlatMap(lambda x: x.split(','))
  ```

- **Filter**: Keep only matching elements
  ```python
  | beam.Filter(lambda x: x > 10)
  ```

- **GroupByKey**: Group values by key
  ```python
  | beam.Map(lambda x: (x['key'], x))
  | beam.GroupByKey()
  ```

- **CombinePerKey**: Aggregate values per key
  ```python
  | beam.CombinePerKey(sum)
  ```

### DirectRunner vs Dataflow Runner

**DirectRunner** (what we're using):
- Runs on your local machine
- Great for development and testing
- Single machine, limited scale
- Fast feedback loop

**DataflowRunner** (production):
- Runs on Google Cloud
- Distributed, auto-scaling
- Handles massive datasets
- Costs money to run

To switch to Dataflow (when ready):
```python
options = PipelineOptions([
    '--runner=DataflowRunner',
    '--project=your-gcp-project',
    '--region=us-central1',
    '--temp_location=gs://your-bucket/temp'
])
```

## Understanding the Environment

### Environment Variables
When inside the container, these are set:
- `PUBSUB_EMULATOR_HOST=pubsub-emulator:8085`
- `PUBSUB_PROJECT_ID=local-project`
- `GCS_EMULATOR_HOST=http://gcs-emulator:4443`

### Service Endpoints
- Pub/Sub Emulator: `localhost:8085`
- GCS Emulator: `localhost:4443`
- Kafka: `localhost:9092`

### Data Directories
- `data/input/` - Input files
- `data/output/` - Pipeline output files
- `data/gcs/` - GCS emulator storage

## Next Steps for Learning

### 1. Modify Existing Examples
- Change the word count to count characters
- Add more filters to the GCS example
- Modify window sizes in the windowing example

### 2. Create Your Own Pipeline
Try building a pipeline that:
- Reads from a CSV file
- Filters and transforms data
- Groups by a key
- Writes results to multiple outputs

### 3. Explore Advanced Concepts
- Side inputs
- Composite transforms
- Custom I/O connectors
- State and timers
- Testing pipelines

### 4. Learn More About Beam
- [Apache Beam Documentation](https://beam.apache.org/documentation/)
- [Beam Programming Guide](https://beam.apache.org/documentation/programming-guide/)
- [Beam Python SDK](https://beam.apache.org/documentation/sdks/python/)

## Common Issues & Solutions

### Pipeline doesn't start
```bash
# Check if all services are running
docker-compose ps

# Restart services
docker-compose restart
```

### Import errors
```bash
# Rebuild the container
docker-compose build beam-dev
docker-compose up -d
```

### Pub/Sub connection issues
```bash
# Check emulator is running
curl http://localhost:8085

# Recreate topics
python scripts/setup_pubsub.py
```

### Can't see output files
```bash
# Make sure you're in the right directory
ls -la data/output/

# Check permissions
chmod -R 755 data/
```

## Stopping the Environment

```bash
# Stop all services
docker-compose down

# Stop and remove all data
docker-compose down -v
```

## Project Structure

```
gcp_dataflow_learning/
├── docker-compose.yml          # Service orchestration
├── Dockerfile                  # Beam dev environment
├── requirements.txt            # Python dependencies
├── README.md                   # This file
├── pipelines/                  # Example pipelines
│   ├── 01_hello_world.py
│   ├── 02_word_count.py
│   ├── 03_pubsub_example.py
│   ├── 04_gcs_example.py
│   └── 05_windowing_example.py
├── scripts/                    # Setup scripts
│   ├── setup_pubsub.py
│   └── setup_gcs.py
└── data/                       # Data directory
    ├── input/                  # Input files
    ├── output/                 # Pipeline outputs
    └── gcs/                    # GCS emulator storage
```

## Tips for Learning

1. **Start Simple**: Run the examples in order, they build on each other
2. **Read the Code**: Each pipeline is heavily commented
3. **Experiment**: Modify the pipelines and see what happens
4. **Check Outputs**: Always verify your pipeline results
5. **Use Print Statements**: `beam.Map(print)` is your friend for debugging
6. **Read Error Messages**: Beam errors are usually descriptive

## Resources

- [Apache Beam Python SDK](https://beam.apache.org/documentation/sdks/python/)
- [Dataflow Documentation](https://cloud.google.com/dataflow/docs)
- [Beam Codelabs](https://beam.apache.org/documentation/resources/learning-resources/)
- [Beam Katas](https://github.com/apache/beam/tree/master/learning/katas)

## What Makes This Like SoundCloud's Architecture?

SoundCloud and similar companies use streaming architectures with:
- Real-time event processing (Pub/Sub)
- Scalable data pipelines (Dataflow)
- Cloud storage for artifacts (GCS)
- Stream processing (Kafka)

This setup gives you hands-on experience with the same technologies and patterns used in production systems.

Happy Learning!
