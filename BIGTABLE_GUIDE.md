# BigTable Quick Start Guide

BigTable is a NoSQL database designed for **low-latency, high-throughput** workloads. Perfect for streaming data pipelines!

## Why BigTable?

- **Fast**: Single-digit millisecond latency
- **Scalable**: Handles petabytes of data
- **Time-series friendly**: Great for event data with timestamps
- **Used by**: SoundCloud, Spotify, and other streaming platforms

## Setup (One-time)

First, restart your containers to include BigTable emulator:

```bash
# Stop existing containers
docker-compose down

# Rebuild and start with BigTable
docker-compose up -d --build

# Wait for services to start
docker-compose ps

# Enter the container
docker-compose exec beam-dev bash
```

Then setup BigTable tables:

```bash
python scripts/setup_bigtable.py
```

This creates:
- **events** table - For storing streaming events
  - `data` column family - Event data
  - `metadata` column family - Processing metadata
- **user_activity** table - For aggregated user data
  - `activity` column family
  - `stats` column family

## Quick Example - Pub/Sub to BigTable

This is a common real-world pattern used by streaming platforms:

### Step 1: Publish Events

```bash
python pipelines/06_pubsub_to_bigtable.py --mode=publish
```

This publishes 5 sample events (login, song play, playlist created, etc.)

### Step 2: Process Streaming Events

In the same terminal or a new one:

```bash
python pipelines/06_pubsub_to_bigtable.py --mode=process
```

This starts a **streaming pipeline** that:
1. Reads events from Pub/Sub
2. Processes them
3. Writes to BigTable
4. Runs continuously (press Ctrl+C to stop)

You'll see output like:
```
Processing: {'id': 1, 'message': 'User logged in', ...}
✓ Written to BigTable: 2025-12-24T10:30:00#1
Event written successfully
```

### Step 3: View Data in BigTable

While the processor is running (or after), view your data:

```bash
# View all events
python scripts/view_bigtable.py

# View only 5 rows
python scripts/view_bigtable.py --limit 5

# Filter by date prefix
python scripts/view_bigtable.py --prefix "2025-12-24"

# Count total rows
python scripts/view_bigtable.py --count

# List all tables
python scripts/view_bigtable.py --list
```

## Understanding BigTable Data Model

BigTable is **NOT** like SQL. It's a sparse, distributed, persistent multidimensional sorted map.

### Key Concepts

**Row Key**: Unique identifier (like a primary key)
- In our example: `timestamp#event_id`
- Sorted lexicographically
- Design for your query patterns!

**Column Family**: Groups related columns
- Must be defined at table creation
- In our example: `data` and `metadata`

**Column**: Actual data storage
- Within a family: `data:message`, `data:event_type`
- Can have multiple versions (we keep 1)

**Timestamp**: Each cell has a timestamp
- Automatic versioning
- We use GC rules to keep only latest

### Example Row Structure

```
Row Key: 2025-12-24T10:30:00#1
├─ [data]
│  ├─ message: "User logged in"
│  │  └─ timestamp: 2025-12-24 10:30:00
│  └─ event_type: "auth"
│     └─ timestamp: 2025-12-24 10:30:00
└─ [metadata]
   ├─ processed_at: "2025-12-24T10:30:01"
   │  └─ timestamp: 2025-12-24 10:30:01
   └─ source: "pubsub-stream"
      └─ timestamp: 2025-12-24 10:30:01
```

## Real-World Use Cases

### 1. User Activity Tracking (like SoundCloud)
```
Row Key: user_id#timestamp
Columns: song_id, action (play/pause/skip), duration
```

### 2. Time-Series Metrics
```
Row Key: metric_name#timestamp
Columns: value, tags, metadata
```

### 3. Event Logging
```
Row Key: timestamp#event_id
Columns: event_type, user_id, details
```

## Row Key Design Best Practices

Your row key design is CRITICAL for performance:

### ✓ Good Row Keys

```python
# Time-ordered with unique suffix
f"{timestamp}#{event_id}"

# User-specific time-series
f"{user_id}#{timestamp}"

# Metric with time
f"{metric_name}#{reverse_timestamp}"  # reverse for latest-first
```

### ✗ Bad Row Keys

```python
# Sequential IDs - creates hotspots
f"{counter}"

# Timestamp only - not unique
f"{timestamp}"

# Random UUIDs - can't do range scans efficiently
f"{uuid.uuid4()}"
```

## Querying Patterns

BigTable is optimized for:
- **Row key lookups** - Super fast
- **Row key prefix scans** - Fast
- **Full table scans** - Slower but parallel

NOT optimized for:
- Queries on non-key columns
- JOINs (NoSQL, remember?)
- Complex WHERE clauses

## Integration with Dataflow

### Batch Write Pattern
```python
class WriteToBigTable(beam.DoFn):
    def process(self, element):
        row = table.direct_row(row_key)
        row.set_cell(family, column, value)
        row.commit()
```

### Streaming Write Pattern
Same as batch! BigTable handles both seamlessly.

### Read Pattern
```python
rows = table.read_rows(
    start_key=b"2025-12-24",
    end_key=b"2025-12-25"
)
```

## Common Commands

```bash
# Setup
python scripts/setup_bigtable.py

# Publish events
python pipelines/06_pubsub_to_bigtable.py --mode=publish

# Process streaming
python pipelines/06_pubsub_to_bigtable.py --mode=process

# View data
python scripts/view_bigtable.py
python scripts/view_bigtable.py --limit 20
python scripts/view_bigtable.py --table user_activity
python scripts/view_bigtable.py --count

# List tables
python scripts/view_bigtable.py --list
```

## Architecture: Pub/Sub + Dataflow + BigTable

This is a common streaming architecture:

```
┌─────────────┐     ┌──────────────┐     ┌──────────────┐
│   Pub/Sub   │────▶│   Dataflow   │────▶│   BigTable   │
│  (Events)   │     │ (Processing) │     │  (Storage)   │
└─────────────┘     └──────────────┘     └──────────────┘
  Real-time           Scalable              Low-latency
  Ingestion           Transform             Queries
```

**Why this works:**
- Pub/Sub buffers incoming events (handles spikes)
- Dataflow processes and enriches (stateful, scalable)
- BigTable stores results (fast reads/writes)

## Next Steps

1. **Modify the pipeline** - Change what columns you write
2. **Add aggregations** - Count events by type before writing
3. **Try batch writes** - Write multiple rows at once
4. **Experiment with row keys** - See how it affects queries

## Tips

- **Use column families wisely** - Group related data
- **Design row keys for your queries** - Most important decision
- **Keep values small** - BigTable is not for storing large blobs
- **Use GC rules** - Prevent unlimited version growth
- **Batch writes when possible** - More efficient than one-by-one

## Troubleshooting

**Can't connect to emulator:**
```bash
# Check emulator is running
docker-compose ps bigtable-emulator

# Check environment variable
echo $BIGTABLE_EMULATOR_HOST
```

**Table doesn't exist:**
```bash
python scripts/setup_bigtable.py
```

**No data showing up:**
```bash
# Make sure processor is running
python pipelines/06_pubsub_to_bigtable.py --mode=process

# Check if messages are in Pub/Sub
python scripts/view_pubsub_messages.py
```

Happy streaming with BigTable! 🚀
