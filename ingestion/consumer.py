"""
Social Media Kafka Consumer
=============================
Consumes posts from the social.raw topic, validates the schema,
applies basic enrichment (word count, mention extraction),
and writes records to PostgreSQL for downstream processing.

Topic in:  social.raw
Table out: raw.social_posts
"""

import json
import re
import logging
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
from kafka import KafkaConsumer

# ── Logging ────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

# ── Config ─────────────────────────────────────────────────────────────────
KAFKA_BROKER = "localhost:9092"
TOPIC = "social.raw"
CONSUMER_GROUP = "ingestion.social"

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "pipeline",
    "user": "pipeline_user",
    "password": "pipeline_pass",
}

# ── Required fields for schema validation ──────────────────────────────────
REQUIRED_FIELDS = {"id", "timestamp", "platform", "user", "text"}


# ── DB helpers ─────────────────────────────────────────────────────────────

def get_connection():
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False
    return conn


def ensure_schema(conn):
    """Create the raw schema and table if they don't exist."""
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS raw;")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS raw.social_posts (
                id            TEXT PRIMARY KEY,
                ingested_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                posted_at     TIMESTAMPTZ,
                platform      TEXT NOT NULL,
                author        TEXT NOT NULL,
                text          TEXT NOT NULL,
                hashtags      TEXT[],
                mentions      TEXT[],
                word_count    INT,
                likes         INT DEFAULT 0,
                reposts       INT DEFAULT 0,
                language      TEXT,
                raw_payload   JSONB NOT NULL
            );
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_social_platform
                ON raw.social_posts (platform);
            CREATE INDEX IF NOT EXISTS idx_social_posted_at
                ON raw.social_posts (posted_at DESC);
        """)
    conn.commit()
    log.info("Schema ready: raw.social_posts")


# ── Enrichment ─────────────────────────────────────────────────────────────

def extract_mentions(text: str) -> list[str]:
    """Pull @username mentions from post text."""
    return re.findall(r"@(\w+)", text)


def enrich(raw: dict) -> dict:
    """Add computed fields to a raw post."""
    return {
        **raw,
        "mentions": extract_mentions(raw.get("text", "")),
        "word_count": len(raw.get("text", "").split()),
    }


# ── Validation ─────────────────────────────────────────────────────────────

def validate(post: dict) -> bool:
    missing = REQUIRED_FIELDS - post.keys()
    if missing:
        log.warning("Skipping post — missing fields: %s", missing)
        return False
    if not post["text"].strip():
        log.warning("Skipping post — empty text (id=%s)", post.get("id"))
        return False
    return True


# ── Write batch to DB ──────────────────────────────────────────────────────

INSERT_SQL = """
    INSERT INTO raw.social_posts
        (id, posted_at, platform, author, text, hashtags,
         mentions, word_count, likes, reposts, language, raw_payload)
    VALUES %s
    ON CONFLICT (id) DO NOTHING;
"""


def write_batch(conn, posts: list[dict]):
    rows = [
        (
            p["id"],
            p.get("timestamp"),
            p["platform"],
            p["user"],
            p["text"],
            p.get("hashtags", []),
            p.get("mentions", []),
            p.get("word_count", 0),
            p.get("likes", 0),
            p.get("reposts", 0),
            p.get("language", "unknown"),
            json.dumps(p),
        )
        for p in posts
    ]
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, INSERT_SQL, rows)
    conn.commit()
    log.info("Wrote %d posts to raw.social_posts", len(rows))


# ── Main consumer loop ─────────────────────────────────────────────────────

def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,          # Manual commit after DB write
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        max_poll_records=100,
        session_timeout_ms=30_000,
    )

    log.info("Consumer started | topic=%s group=%s", TOPIC, CONSUMER_GROUP)

    conn = get_connection()
    ensure_schema(conn)

    try:
        for message_batch in consumer:
            # Poll returns one message at a time with this iterator style;
            # collect a micro-batch by polling manually for larger throughput.
            batch = []
            raw = message_batch.value

            if validate(raw):
                enriched = enrich(raw)
                batch.append(enriched)

            if batch:
                write_batch(conn, batch)
                consumer.commit()   # Commit only after successful DB write

    except KeyboardInterrupt:
        log.info("Consumer stopped by user")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
