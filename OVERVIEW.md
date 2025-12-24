# Apache Beam / Dataflow Learning - Complete Overview

## What You Have

A **production-ready streaming architecture** running 100% locally:

```
Events → Pub/Sub → Dataflow → BigTable
                              ↓
                         (also BigQuery)
```

## Quick Start

```bash
# 1. Start services
docker-compose up -d

# 2. Enter container
docker-compose exec beam-dev bash

# 3. Setup everything (one time)
python setup.py

# 4. Run the full streaming pipeline
python pipelines/06_pubsub_to_bigtable.py --mode=publish
python pipelines/06_pubsub_to_bigtable.py --mode=process

# 5. View results
cbt read events
```

## Files That Matter

| File | Purpose |
|------|---------|
| `setup.py` | **Run this first!** Sets up everything |
| `docker-compose.yml` | Defines all services (Pub/Sub, BigTable, Kafka) |
| `pipelines/06_pubsub_to_bigtable.py` | **Main streaming pipeline** |
| `README.md` | Full documentation |
| `GETTING_STARTED.md` | 5-minute quick start |

## Documentation

- **[GETTING_STARTED.md](GETTING_STARTED.md)** - Start here! 5-minute guide
- **[README.md](README.md)** - Complete reference with all pipelines
- **[BIGTABLE_GUIDE.md](BIGTABLE_GUIDE.md)** - Deep dive on BigTable design
- **[SCALING_TO_BILLIONS.md](SCALING_TO_BILLIONS.md)** - Production scaling guide

## Example Pipelines

| # | Pipeline | Teaches | Run Time |
|---|----------|---------|----------|
| 01 | `hello_world.py` | Basic transforms | 5 sec |
| 02 | `word_count.py` | Aggregations | 5 sec |
| 03 | `pubsub_example.py` | Streaming basics | Continuous |
| 04 | `gcs_example.py` | File processing | 5 sec |
| 05 | `windowing_example.py` | Time windows | 5 sec |
| 06 | `pubsub_to_bigtable.py` | **Full stack!** | Continuous |
| 07 | `kafka_simple.py` | Kafka streaming | Continuous |

**Pipeline 06 is the main one** - it shows the complete real-world architecture.

## Data Sinks - Where Data Goes

### BigTable (What You Have)
```python
# Low-latency NoSQL database
# Use case: Real-time queries, event storage
Pub/Sub → Dataflow → BigTable
```
- ✓ Millisecond latency
- ✓ Billions of rows
- ✓ Point lookups & scans

### BigQuery (Production Alternative)
```python
# Analytics database
# Use case: Complex queries, data warehousing
Pub/Sub → Dataflow → BigQuery
# OR
Pub/Sub → BigQuery Subscription (direct, no Dataflow!)
```

**Two ways to get data into BigQuery:**

1. **Dataflow Pipeline** (what you'd code)
```python
events | beam.io.WriteToBigQuery(
    'project:dataset.table',
    schema='user_id:STRING,action:STRING,timestamp:TIMESTAMP'
)
```

2. **BigQuery Subscription** (managed, no code!)
```bash
# Create a Pub/Sub subscription that writes directly to BigQuery
gcloud pubsub subscriptions create bq-sub \
  --topic=events-topic \
  --bigquery-table=project:dataset.table
```

**When to use what:**
- **BigTable**: Real-time apps, low-latency reads, event storage
- **BigQuery**: Analytics, complex queries, data warehousing, SQL

## Scaling: Local → Production

### Local (Now)
```python
options = PipelineOptions()  # DirectRunner
```
- 1 machine
- Thousands of events
- Perfect for learning

### Production
```python
options = PipelineOptions([
    '--runner=DataflowRunner',
    '--max_num_workers=1000'
])
```
- Auto-scales to 1000+ workers
- Billions of events/day
- Same code!

## Common Commands

```bash
# View BigTable data
cbt read events
python scripts/view_bigtable_simple.py

# View Pub/Sub messages
python scripts/view_pubsub_messages.py

# Publish test events
python pipelines/06_pubsub_to_bigtable.py --mode=publish

# Re-run setup (safe, idempotent)
python setup.py

# Stop everything
docker-compose down
```

## Architecture Comparison

### What You Built (Streaming)
```
User Events → Pub/Sub → Dataflow → BigTable
                                   ↓
                              Low-latency reads
                              (Real-time apps)
```

### Analytics Alternative (Batch/Streaming)
```
User Events → Pub/Sub → BigQuery Subscription
                       ↓
                    BigQuery
                       ↓
                  Complex SQL queries
                  (Analytics, BI tools)
```

### Full Stack (Both!)
```
User Events → Pub/Sub ─┬→ Dataflow → BigTable (real-time)
                       └→ BigQuery Sub (analytics)
```

## Key Concepts You Learned

- ✓ **Streaming pipelines** (Pub/Sub, continuous processing)
- ✓ **Batch pipelines** (files, bounded data)
- ✓ **Transforms** (Map, FlatMap, GroupBy, Combine)
- ✓ **Windowing** (time-based aggregations)
- ✓ **BigTable design** (row keys, column families, avoiding hotspots)
- ✓ **Local development** (emulators, DirectRunner)
- ✓ **Production patterns** (same code, different runner)

## What's Next?

1. ✓ Run all pipelines (01-07)
2. Modify pipelines to experiment
3. Read [SCALING_TO_BILLIONS.md](SCALING_TO_BILLIONS.md)
4. When ready: Deploy to GCP with DataflowRunner
5. Add BigQuery as a sink (optional)

## Need Help?

- **Quick start**: [GETTING_STARTED.md](GETTING_STARTED.md)
- **Full docs**: [README.md](README.md)
- **BigTable deep dive**: [BIGTABLE_GUIDE.md](BIGTABLE_GUIDE.md)
- **Scaling info**: [SCALING_TO_BILLIONS.md](SCALING_TO_BILLIONS.md)

You have a **production-ready architecture** running locally! 🚀
