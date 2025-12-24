# Getting Started - 5 Minute Guide

## Step 1: Start Everything (1 minute)

```bash
docker-compose up -d
```

Wait for services to start (about 30 seconds).

## Step 2: Enter the Container (10 seconds)

```bash
docker-compose exec beam-dev bash
```

You're now inside the development environment with Apache Beam installed!

## Step 3: Setup Everything (30 seconds)

```bash
python setup.py
```

This creates all needed resources (Pub/Sub topics, BigTable tables, sample data).

## Step 4: Run Your First Pipeline (30 seconds)

```bash
python pipelines/01_hello_world.py
```

You should see:
```
Running Hello World Pipeline...
HELLO WORLD!
WELCOME TO APACHE BEAM
...
Pipeline completed!
```

Congratulations! You just ran your first Apache Beam pipeline!

## Step 5: Run Word Count (1 minute)

```bash
python pipelines/02_word_count.py
cat data/output/word_count-00000-of-00001.txt
```

You'll see word counts from Shakespeare!

## Step 6: Try Pub/Sub to BigTable (2 minutes)

Publish messages:
```bash
python pipelines/03_pubsub_example.py --mode=publish
```

Read messages (in another terminal, run `docker-compose exec beam-dev bash` first):
```bash
python pipelines/03_pubsub_example.py --mode=subscribe
```

Press Ctrl+C to stop the streaming pipeline.

## What Just Happened?

You just:
1. Ran a local batch pipeline (DirectRunner)
2. Processed text data with transformations
3. Used a streaming pipeline with Pub/Sub

All without touching Google Cloud!

## Next Steps

1. Read [README.md](README.md) for full documentation
2. Look at the code in `pipelines/` - it's heavily commented
3. Modify the examples to learn
4. Create your own pipeline

## Quick Reference

**Start services:**
```bash
docker-compose up -d
```

**Enter container:**
```bash
docker-compose exec beam-dev bash
```

**Stop everything:**
```bash
docker-compose down
```

**View logs:**
```bash
docker-compose logs -f
```

## Need Help?

Check [README.md](README.md) for:
- Detailed explanations
- Troubleshooting
- Learning resources
- Common issues

Have fun learning Apache Beam!
