"""
AI Processor — Sentiment & Summary
=====================================
Reads posts from analytics.posts_enriched WHERE ready_for_ai = true
and not yet processed, sends them to Claude API in batches,
then writes structured results back to analytics.ai_enriched.

Output schema: analytics.ai_enriched
"""

import json
import logging
import time
from datetime import datetime, timezone

import anthropic
import psycopg2
import psycopg2.extras

# ── Logging ────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

# ── Config ─────────────────────────────────────────────────────────────────
DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "pipeline",
    "user": "pipeline_user",
    "password": "pipeline_pass",
}

BATCH_SIZE = 20          # Posts per Claude API call
SLEEP_BETWEEN_BATCHES = 1.0   # Seconds — respect rate limits

# ── Claude client ──────────────────────────────────────────────────────────
client = anthropic.Anthropic()  # Reads ANTHROPIC_API_KEY from env


# ── DB helpers ─────────────────────────────────────────────────────────────

def get_connection():
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False
    return conn


def ensure_schema(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS analytics.ai_enriched (
                id               TEXT PRIMARY KEY,
                processed_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                sentiment        TEXT NOT NULL,
                sentiment_score  NUMERIC(4,3),
                summary          TEXT,
                topics           TEXT[],
                is_question      BOOLEAN,
                toxicity_flag    BOOLEAN DEFAULT FALSE,
                model_used       TEXT,
                prompt_tokens    INT,
                completion_tokens INT
            );
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_ai_sentiment
                ON analytics.ai_enriched (sentiment);
        """)
    conn.commit()
    log.info("Schema ready: analytics.ai_enriched")


def fetch_unprocessed(conn, limit: int) -> list[dict]:
    """Fetch posts that are ready for AI but not yet processed."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT p.id, p.text, p.hashtags, p.platform, p.engagement_tier
            FROM analytics.posts_enriched p
            LEFT JOIN analytics.ai_enriched a ON a.id = p.id
            WHERE p.ready_for_ai = true
              AND a.id IS NULL
            ORDER BY p.posted_at DESC
            LIMIT %s;
        """, (limit,))
        return [dict(row) for row in cur.fetchall()]


def write_results(conn, results: list[dict]):
    rows = [
        (
            r["id"],
            r["sentiment"],
            r["sentiment_score"],
            r["summary"],
            r["topics"],
            r["is_question"],
            r.get("toxicity_flag", False),
            r["model_used"],
            r["prompt_tokens"],
            r["completion_tokens"],
        )
        for r in results
    ]
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, """
            INSERT INTO analytics.ai_enriched
                (id, sentiment, sentiment_score, summary, topics,
                 is_question, toxicity_flag, model_used,
                 prompt_tokens, completion_tokens)
            VALUES %s
            ON CONFLICT (id) DO NOTHING;
        """, rows)
    conn.commit()
    log.info("Wrote %d AI-enriched records", len(rows))


# ── Prompt ─────────────────────────────────────────────────────────────────

SYSTEM_PROMPT = """You are a social media analytics engine.
Analyse each post and return a JSON array — one object per post, same order as input.

Each object must have exactly these keys:
- id:               string  (copy from input)
- sentiment:        "positive" | "negative" | "neutral" | "mixed"
- sentiment_score:  float -1.0 to 1.0 (negative = negative sentiment)
- summary:          string, max 15 words, captures the core point
- topics:           array of 1-3 lowercase topic strings (e.g. ["kafka", "streaming"])
- is_question:      boolean, true if the post is asking something
- toxicity_flag:    boolean, true if the post contains harmful or offensive content

Return ONLY the JSON array. No preamble, no markdown, no explanation."""


def build_user_prompt(posts: list[dict]) -> str:
    items = [
        {"id": p["id"], "text": p["text"], "platform": p["platform"]}
        for p in posts
    ]
    return json.dumps(items, ensure_ascii=False)


# ── Claude API call ────────────────────────────────────────────────────────

def call_claude(posts: list[dict]) -> list[dict]:
    """Send a batch of posts to Claude and return parsed results."""
    message = client.messages.create(
        model="claude-sonnet-4-20250514",
        max_tokens=1024,
        system=SYSTEM_PROMPT,
        messages=[
            {"role": "user", "content": build_user_prompt(posts)}
        ],
    )

    raw_text = message.content[0].text.strip()

    # Strip markdown code fences if present
    if raw_text.startswith("```"):
        raw_text = raw_text.split("\n", 1)[-1].rsplit("```", 1)[0].strip()

    parsed = json.loads(raw_text)

    # Attach token usage and model info to each result
    for item in parsed:
        item["model_used"] = message.model
        item["prompt_tokens"] = message.usage.input_tokens
        item["completion_tokens"] = message.usage.output_tokens

    return parsed


# ── Main processing loop ───────────────────────────────────────────────────

def process_batch(conn, posts: list[dict]) -> int:
    """Process one batch. Returns number of records written."""
    try:
        results = call_claude(posts)
    except json.JSONDecodeError as e:
        log.error("Claude returned invalid JSON: %s", e)
        return 0
    except anthropic.APIError as e:
        log.error("Claude API error: %s", e)
        return 0

    # Validate we got back the right number of results
    if len(results) != len(posts):
        log.warning(
            "Result count mismatch: sent %d, got %d", len(posts), len(results)
        )

    write_results(conn, results)
    return len(results)


def main():
    conn = get_connection()
    ensure_schema(conn)

    total_processed = 0

    log.info("AI Processor started — batch size: %d", BATCH_SIZE)

    while True:
        posts = fetch_unprocessed(conn, BATCH_SIZE)

        if not posts:
            log.info("No unprocessed posts found. Sleeping 30s...")
            time.sleep(30)
            continue

        log.info("Processing batch of %d posts...", len(posts))
        n = process_batch(conn, posts)
        total_processed += n

        log.info(
            "Batch done. Written: %d | Total session: %d",
            n, total_processed
        )

        time.sleep(SLEEP_BETWEEN_BATCHES)


if __name__ == "__main__":
    main()
