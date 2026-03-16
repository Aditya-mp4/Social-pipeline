# Social Media AI Pipeline

An end-to-end data engineering + AI integration portfolio project.
Demonstrates real-time ingestion, transformation, AI enrichment, and REST serving
of social media text data using Kafka, PostgreSQL, dbt, Airflow, Claude API, and FastAPI.



## Project Structure

```
social-pipeline/
├── docker-compose.yml
├── ingestion/
│   ├── producer.py                        # Kafka producer — simulates social feed
│   ├── consumer.py                        # Kafka consumer — validates + writes to DB
│   ├── requirements.txt
│   └── README.md
├── transform/
│   ├── airflow/dags/
│   │   └── social_pipeline_transform.py   # Airflow DAG — runs every 15 min
│   ├── dbt/models/staging/
│   │   ├── stg_social_posts.sql           # Cleans raw posts (VIEW)
│   │   └── schema.yml
│   ├── dbt/models/marts/
│   │   ├── posts_enriched.sql             # Engagement scores + AI-ready flag (TABLE)
│   │   ├── hashtag_trends.sql             # Hourly trending hashtags (TABLE)
│   │   └── schema.yml
│   ├── requirements.txt
│   └── README.md
├── ai_layer/
│   ├── processors/
│   │   └── sentiment_processor.py         # Batch Claude API: sentiment + summary
│   ├── rag/
│   │   └── trend_summariser.py            # RAG: embed → pgvector search → Claude
│   ├── airflow/dags/
│   │   └── social_pipeline_ai.py          # Two Airflow DAGs (sentiment + trends)
│   ├── requirements.txt
│   └── README.md
├── serving/
│   ├── main.py                            # FastAPI app entrypoint
│   ├── database.py                        # Async SQLAlchemy engine
│   ├── schemas.py                         # Pydantic response models
│   ├── routers/
│   │   ├── posts.py                       # GET /posts, GET /posts/{id}
│   │   ├── trends.py                      # GET /trends, GET /trends/hashtags
│   │   ├── stats.py                       # GET /stats
│   │   └── analyse.py                     # POST /analyse (on-demand Claude)
│   ├── requirements.txt
│   └── README.md
└── README.md
```

---

## Full Data Flow

```
[Kafka Producer]
      │  social.raw topic
      ▼
[Kafka Consumer] ──► raw.social_posts (PostgreSQL)
      │
      ▼  Airflow every 15 min
[dbt staging]    ──► staging.stg_social_posts (VIEW)
      │
      ▼
[dbt marts]      ──► analytics.posts_enriched  (TABLE)
                 ──► analytics.hashtag_trends   (TABLE)
      │
      ▼  Airflow every 15 min
[Claude API]     ──► analytics.ai_enriched  (sentiment, summary, topics)
      │
      ▼  Airflow hourly
[RAG Pipeline]   ──► Trend report (pgvector + Claude)
      │
      ▼
[FastAPI]        ──► REST API (posts, trends, stats, on-demand analysis)
```

---

## Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.11+
- `ANTHROPIC_API_KEY` environment variable

### 1. Start infrastructure
```bash
docker-compose up -d
```

### 2. Run ingestion
```bash
pip install -r ingestion/requirements.txt
python ingestion/consumer.py   # terminal 1
python ingestion/producer.py   # terminal 2
```

### 3. Run transforms
```bash
pip install -r transform/requirements.txt
cd transform/dbt && dbt run
```

### 4. Run AI layer
```bash
pip install -r ai_layer/requirements.txt
export ANTHROPIC_API_KEY=your_key_here
python ai_layer/processors/sentiment_processor.py
python ai_layer/rag/trend_summariser.py
```

### 5. Start the API
```bash
pip install -r serving/requirements.txt
uvicorn serving.main:app --reload --port 8000
```

API docs: http://localhost:8000/docs
Kafka UI: http://localhost:8080

---

## API Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Health check |
| `GET` | `/posts` | Paginated enriched posts with filters |
| `GET` | `/posts/{id}` | Single post with full AI enrichment |
| `GET` | `/trends` | Latest hourly RAG trend report |
| `GET` | `/trends/hashtags` | Top trending hashtags |
| `GET` | `/stats` | Pipeline volume + health stats |
| `POST` | `/analyse` | On-demand Claude analysis of any text |

---

## Tech Stack

| Layer     | Tools                                    |
|-----------|------------------------------------------|
| Ingestion | Apache Kafka, kafka-python               |
| Storage   | PostgreSQL 16, pgvector                  |
| Transform | dbt, Apache Airflow                      |
| AI Layer  | Claude API (Anthropic), Voyage AI        |
| Serving   | FastAPI, SQLAlchemy (async), asyncpg     |

---

## Key Engineering Decisions

| Decision | Reason |
|---|---|
| Partition by user in Kafka | Preserves per-user message ordering |
| `acks=all` on producer | Zero data loss on broker failure |
| Manual Kafka offset commit | At-least-once delivery guarantee |
| `ON CONFLICT DO NOTHING` everywhere | Idempotent — safe to replay any stage |
| `ready_for_ai` flag in dbt | Only meaningful English posts hit the API |
| Batch 20 posts per Claude call | 20× fewer API calls vs. one-by-one |
| RAG for trend summaries | Grounded in real data — no hallucination |
| pgvector IVFFlat index | Fast approximate cosine search at scale |
| Async FastAPI + asyncpg | Non-blocking I/O — handles concurrent requests |
