# AI Layer — Claude API + RAG

The AI layer reads from `analytics.posts_enriched` and enriches each post
with sentiment analysis and summaries via Claude API, then generates
grounded hourly trend reports using a RAG pipeline with pgvector.

---

## Structure

```
ai_layer/
├── requirements.txt
├── processors/
│   └── sentiment_processor.py     # Batch Claude API: sentiment + summary
├── rag/
│   └── trend_summariser.py        # RAG pipeline: embed → search → summarise
└── airflow/dags/
    └── social_pipeline_ai.py      # Two Airflow DAGs
```

---

## What gets built

### `analytics.ai_enriched` table
| Column | Description |
|---|---|
| `id` | Post ID (FK to posts_enriched) |
| `sentiment` | positive / negative / neutral / mixed |
| `sentiment_score` | Float -1.0 to 1.0 |
| `summary` | ≤15-word summary of the post |
| `topics` | 1-3 topic strings (e.g. ["kafka", "streaming"]) |
| `is_question` | True if the post is asking something |
| `toxicity_flag` | True if harmful content detected |
| `model_used` | Claude model version |
| `prompt_tokens` | Token usage for cost tracking |

### `analytics.post_embeddings` table
Stores 1024-dimensional Voyage embeddings for each post,
indexed with IVFFlat for fast cosine similarity search.

---

## Components

### 1. Sentiment Processor (`processors/sentiment_processor.py`)
- Reads unprocessed posts from `analytics.posts_enriched`
- Sends batches of 20 to Claude with a structured JSON prompt
- Parses Claude's response and writes to `analytics.ai_enriched`
- Runs in a loop, sleeping 30s when no posts remain
- **Idempotent** — `ON CONFLICT DO NOTHING` prevents double-processing

### 2. RAG Trend Summariser (`rag/trend_summariser.py`)
Full 4-step RAG pipeline:

```
1. RETRIEVE  — fetch top 50 engaged posts from last hour (PostgreSQL)
2. EMBED     — embed post texts via Voyage AI (1024-dim vectors)
3. SEARCH    — cosine similarity search via pgvector (top-10 cluster)
4. GENERATE  — Claude writes a grounded trend report (no hallucination)
```

Output example:
```json
{
  "headline": "Kafka and streaming architectures dominating tech discourse",
  "summary": "Engineers are actively debating partition strategies...",
  "top_topics": ["kafka", "streaming", "data engineering"],
  "sentiment_mix": {"positive": 60, "negative": 15, "neutral": 25},
  "notable_post": "Just deployed a new Kafka pipeline in prod...",
  "confidence": "high",
  "post_count": 10
}
```

---

## Key design decisions

| Decision | Reason |
|---|---|
| Batch 20 posts per Claude call | Reduces API calls by 20× vs. one-by-one |
| `ready_for_ai` flag from transform layer | Only English posts ≥5 words get sent |
| RAG over raw generation | Summaries grounded in real posts — no hallucination |
| pgvector IVFFlat index | Fast approximate cosine search at scale |
| Token usage logged | Enables cost tracking and budget alerts |

---

## Setup

### 1. Set your API key
```bash
export ANTHROPIC_API_KEY=your_key_here
```

### 2. Install dependencies
```bash
pip install -r requirements.txt
```

### 3. Enable pgvector in PostgreSQL
```sql
CREATE EXTENSION IF NOT EXISTS vector;
```

### 4. Run the sentiment processor
```bash
python processors/sentiment_processor.py
```

### 5. Run the RAG trend summariser
```bash
python rag/trend_summariser.py
```

---

## Airflow DAGs

| DAG | Schedule | What it does |
|---|---|---|
| `social_pipeline_ai_sentiment` | Every 15 min | Batch sentiment + summary via Claude |
| `social_pipeline_ai_trends` | Hourly | RAG trend report via pgvector + Claude |

---

## Next layer
→ **Serving Layer** — FastAPI exposes `ai_enriched` and trend summaries
  as REST endpoints for dashboards and downstream consumers.
