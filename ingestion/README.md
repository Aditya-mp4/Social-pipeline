# Ingestion Layer — Social Media Kafka Pipeline

This layer simulates a real-time social media feed using Kafka,
validates and enriches each post, then writes it to PostgreSQL
for downstream transformation and AI processing.

---

## Architecture

```
[Producer] → Kafka topic: social.raw → [Consumer] → PostgreSQL: raw.social_posts
```

---

## Quick Start

### 1. Start infrastructure
```bash
docker-compose up -d
```
Wait ~15 seconds for Kafka and PostgreSQL to be ready.

### 2. Install Python dependencies
```bash
cd ingestion
pip install -r requirements.txt
```

### 3. Start the consumer (terminal 1)
```bash
python consumer.py
```

### 4. Start the producer (terminal 2)
```bash
python producer.py
```

You should see posts flowing into Kafka and being written to PostgreSQL in real time.

---

## What the Producer does
- Generates realistic social media posts with hashtags, likes, reposts
- Uses the author's username as the Kafka **partition key** (all posts from
  the same user land on the same partition — preserving order per user)
- Publishes at a configurable rate (default: 5 posts/sec)

## What the Consumer does
- Reads from the `social.raw` topic in a consumer group
- **Validates** schema — skips malformed messages
- **Enriches** each post: extracts @mentions, computes word count
- **Batch-writes** to PostgreSQL with `ON CONFLICT DO NOTHING` (idempotent)
- **Manual commit** — Kafka offset only advances after a successful DB write

## Key design decisions

| Decision | Reason |
|---|---|
| Partition by user | Preserves per-user ordering |
| `acks=all` on producer | No data loss on broker failure |
| Manual offset commit | At-least-once delivery guarantee |
| `ON CONFLICT DO NOTHING` | Idempotent inserts — safe to replay |

---

## Monitor
- **Kafka UI**: http://localhost:8080
- **PostgreSQL**: `psql -h localhost -U pipeline_user -d pipeline`
  ```sql
  SELECT platform, COUNT(*) FROM raw.social_posts GROUP BY 1;
  ```

---

## Next layer
→ **Transform Layer** — dbt models clean and aggregate `raw.social_posts`
   into `analytics.posts_enriched` for the AI layer.
