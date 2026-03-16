# Serving Layer — FastAPI

Exposes the AI-enriched pipeline data as a production-ready REST API.
Built with async FastAPI + SQLAlchemy for high-throughput, non-blocking reads.

---

## Structure

```
serving/
├── main.py                   # App entrypoint, middleware, router registration
├── database.py               # Async SQLAlchemy engine + session factory
├── schemas.py                # Pydantic response models
├── requirements.txt
├── routers/
│   ├── posts.py              # GET /posts, GET /posts/{id}
│   ├── trends.py             # GET /trends, GET /trends/hashtags
│   ├── stats.py              # GET /stats
│   └── analyse.py            # POST /analyse (on-demand Claude)
└── README.md
```

---

## Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Health check |
| `GET` | `/posts` | Paginated enriched posts with filters |
| `GET` | `/posts/{id}` | Single post with full AI enrichment |
| `GET` | `/trends` | Latest hourly RAG trend report |
| `GET` | `/trends/hashtags` | Top trending hashtags |
| `GET` | `/stats` | Pipeline volume + health stats |
| `POST` | `/analyse` | On-demand Claude analysis of any text |

### Query parameters — `GET /posts`

| Param | Type | Description |
|---|---|---|
| `platform` | string | Filter by platform (twitter, linkedin, etc.) |
| `sentiment` | string | Filter by sentiment (positive, negative, etc.) |
| `hashtag` | string | Filter by hashtag (e.g. `#AI`) |
| `tier` | string | Engagement tier: viral, high, medium, low |
| `ai_only` | bool | Only return AI-processed posts |
| `page` | int | Page number (default 1) |
| `page_size` | int | Results per page (default 20, max 100) |

---

## Example responses

### `GET /posts?sentiment=positive&tier=viral`
```json
{
  "total": 42,
  "page": 1,
  "page_size": 20,
  "results": [
    {
      "id": "abc-123",
      "platform": "twitter",
      "author": "priya_ml",
      "text": "Just deployed a new Kafka pipeline in prod — zero downtime 🚀 #DataEngineering",
      "engagement_score": 0.94,
      "engagement_tier": "viral",
      "ai": {
        "sentiment": "positive",
        "sentiment_score": 0.91,
        "summary": "Successful zero-downtime Kafka deployment celebrated",
        "topics": ["kafka", "data engineering", "deployment"],
        "is_question": false,
        "toxicity_flag": false
      }
    }
  ]
}
```

### `POST /analyse`
```json
// Request
{ "text": "Is anyone else struggling with Kafka consumer lag in production?" }

// Response
{
  "sentiment": "negative",
  "sentiment_score": -0.42,
  "summary": "User asks about Kafka consumer lag issues",
  "topics": ["kafka", "consumer lag", "production"],
  "is_question": true,
  "toxicity_flag": false,
  "model_used": "claude-sonnet-4-20250514"
}
```

---

## Setup & Run

```bash
pip install -r requirements.txt

export ANTHROPIC_API_KEY=your_key_here
export DATABASE_URL=postgresql+asyncpg://pipeline_user:pipeline_pass@localhost:5432/pipeline

# Run the server
uvicorn serving.main:app --reload --port 8000
```

Interactive API docs: http://localhost:8000/docs

---

## Key design decisions

| Decision | Reason |
|---|---|
| Async SQLAlchemy + asyncpg | Non-blocking DB reads — handles concurrent requests efficiently |
| Pydantic v2 schemas | Fast validation + automatic OpenAPI docs generation |
| Dependency injection for DB | Testable — easy to swap in a mock session for unit tests |
| `POST /analyse` endpoint | Lets interviewers demo the AI layer live without needing the full pipeline |
