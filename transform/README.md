# Transform Layer — dbt + Airflow

Cleans, models, and enriches raw social posts into analytics-ready tables.
Runs every 15 minutes via Airflow, triggered after the ingestion layer.

---

## Structure

```
transform/
├── requirements.txt
├── airflow/
│   └── dags/
│       └── social_pipeline_transform.py   # Airflow DAG (runs every 15 min)
└── dbt/
    ├── dbt_project.yml
    ├── profiles.yml
    └── models/
        ├── staging/
        │   ├── stg_social_posts.sql        # Cleans raw posts (VIEW)
        │   └── schema.yml                  # Tests: unique, not_null, accepted_values
        └── marts/
            ├── posts_enriched.sql          # Engagement scores + AI-ready flag (TABLE)
            ├── hashtag_trends.sql          # Hourly trending hashtags (TABLE)
            └── schema.yml
```

---

## Data Flow

```
raw.social_posts
    └── stg_social_posts        (VIEW  — always fresh)
            ├── posts_enriched  (TABLE — fast reads for AI + serving)
            └── hashtag_trends  (TABLE — hourly aggregations)
```

---

## Models

### `stg_social_posts` (staging, VIEW)
Cleans `raw.social_posts`:
- Lowercases platform and author
- Deduplicates and lowercases hashtags and mentions
- Filters out empty text, future-dated posts, and suspected bots

### `posts_enriched` (mart, TABLE)
Adds to staging:
- **Engagement score** — normalised 0–1 (likes + 3×reposts / max)
- **Engagement tier** — viral / high / medium / low
- **Temporal features** — hour of day, day of week, hour bucket
- **`ready_for_ai` flag** — English posts with ≥5 words

### `hashtag_trends` (mart, TABLE)
- Explodes `hashtags` array per post
- Aggregates by hour bucket + platform
- Ranks hashtags by post count + engagement within each hour

---

## Airflow DAG: `social_pipeline_transform`

| Step | Task | What it does |
|---|---|---|
| 1 | `check_source_freshness` | Ensures raw data is recent |
| 2 | `test_staging_sources` | dbt tests on staging models |
| 3 | `run_staging` | Materialise staging views |
| 4 | `run_marts` | Materialise mart tables |
| 5 | `test_marts` | dbt tests on mart outputs |
| 6 | `log_stats` | Prints row counts to Airflow logs |

---

## Run manually

```bash
cd transform/dbt

# Install dbt
pip install -r ../requirements.txt

# Run full pipeline
dbt run

# Run tests
dbt test

# Run only marts
dbt run --select marts
```

---

## Next layer
→ **AI Layer** — reads `analytics.posts_enriched WHERE ready_for_ai`
  and enriches each post with Claude API sentiment + summary.
