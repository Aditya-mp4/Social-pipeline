"""
RAG Pipeline — Trend Summariser
=================================
Retrieves the top trending posts from the last hour,
embeds them into a vector store, then uses Claude to generate
a natural-language trend summary grounded in real post content.

This demonstrates Retrieval-Augmented Generation (RAG):
  1. Retrieve  — fetch relevant posts from PostgreSQL + vector search
  2. Augment   — build a context window from retrieved content
  3. Generate  — Claude writes a grounded summary (no hallucination)
"""

import json
import logging
from datetime import datetime, timedelta, timezone

import anthropic
import numpy as np
import psycopg2
import psycopg2.extras

log = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)

# ── Config ─────────────────────────────────────────────────────────────────
DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "pipeline",
    "user": "pipeline_user",
    "password": "pipeline_pass",
}

client = anthropic.Anthropic()
EMBED_MODEL = "voyage-3"             # Anthropic's embedding model via voyage-ai
TOP_K = 10                            # Posts to retrieve per hashtag


# ── DB helpers ─────────────────────────────────────────────────────────────

def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def ensure_vector_schema(conn):
    """Enable pgvector and create embeddings table."""
    with conn.cursor() as cur:
        cur.execute("CREATE EXTENSION IF NOT EXISTS vector;")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS analytics.post_embeddings (
                id          TEXT PRIMARY KEY,
                embedding   vector(1024),
                embedded_at TIMESTAMPTZ DEFAULT NOW()
            );
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_post_embeddings_ivfflat
                ON analytics.post_embeddings
                USING ivfflat (embedding vector_cosine_ops)
                WITH (lists = 50);
        """)
    conn.commit()
    log.info("Vector schema ready: analytics.post_embeddings")


# ── Step 1: Retrieve trending posts ───────────────────────────────────────

def fetch_trending_posts(conn, hours: int = 1, limit: int = 50) -> list[dict]:
    """Fetch the most-engaged posts from the last N hours."""
    since = datetime.now(timezone.utc) - timedelta(hours=hours)
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT
                p.id,
                p.text,
                p.hashtags,
                p.platform,
                p.engagement_score,
                p.engagement_tier,
                a.sentiment,
                a.summary,
                a.topics
            FROM analytics.posts_enriched p
            LEFT JOIN analytics.ai_enriched a ON a.id = p.id
            WHERE p.posted_at >= %s
              AND p.ready_for_ai = true
            ORDER BY p.engagement_score DESC
            LIMIT %s;
        """, (since, limit))
        return [dict(row) for row in cur.fetchall()]


# ── Step 2: Embed posts ────────────────────────────────────────────────────

def embed_texts(texts: list[str]) -> list[list[float]]:
    """
    Embed a list of texts using Anthropic's Voyage embedding model.
    Returns a list of 1024-dimensional vectors.
    """
    import voyageai
    vo = voyageai.Client()
    result = vo.embed(texts, model="voyage-3", input_type="document")
    return result.embeddings


def upsert_embeddings(conn, posts: list[dict], embeddings: list[list[float]]):
    """Store embeddings in pgvector table."""
    rows = [
        (post["id"], embedding)
        for post, embedding in zip(posts, embeddings)
    ]
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, """
            INSERT INTO analytics.post_embeddings (id, embedding)
            VALUES %s
            ON CONFLICT (id) DO UPDATE SET
                embedding   = EXCLUDED.embedding,
                embedded_at = NOW();
        """, rows)
    conn.commit()
    log.info("Upserted %d embeddings", len(rows))


# ── Step 3: Vector similarity search ──────────────────────────────────────

def similarity_search(
    conn,
    query_embedding: list[float],
    top_k: int = TOP_K
) -> list[dict]:
    """Find the most semantically similar posts to a query embedding."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT
                e.id,
                p.text,
                p.hashtags,
                p.platform,
                p.engagement_score,
                a.sentiment,
                1 - (e.embedding <=> %s::vector) AS similarity
            FROM analytics.post_embeddings e
            JOIN analytics.posts_enriched p ON p.id = e.id
            LEFT JOIN analytics.ai_enriched a ON a.id = e.id
            ORDER BY e.embedding <=> %s::vector
            LIMIT %s;
        """, (query_embedding, query_embedding, top_k))
        return [dict(row) for row in cur.fetchall()]


# ── Step 4: RAG — generate trend summary ──────────────────────────────────

RAG_SYSTEM_PROMPT = """You are a social media trends analyst.
You will be given a set of real posts from the last hour, along with their
sentiment labels and engagement scores.

Your job is to write a concise, insightful trend report grounded strictly
in the provided posts. Do not invent claims — every point must be supported
by the posts you were given.

Format your response as JSON with these keys:
- headline:      string, one punchy sentence capturing the main trend
- summary:       string, 2-3 sentences expanding on the headline
- top_topics:    array of up to 5 topic strings driving conversation
- sentiment_mix: object with keys positive/negative/neutral/mixed as percentages
- notable_post:  string, the single most representative post text (verbatim)
- confidence:    "high" | "medium" | "low" based on how many posts you had

Return ONLY the JSON. No markdown, no explanation."""


def build_rag_context(posts: list[dict]) -> str:
    """Format retrieved posts as structured context for Claude."""
    lines = []
    for i, p in enumerate(posts, 1):
        sentiment = p.get("sentiment", "unknown")
        score = p.get("engagement_score", 0)
        lines.append(
            f"[{i}] platform={p['platform']} sentiment={sentiment} "
            f"engagement={score:.3f}\n    \"{p['text']}\""
        )
    return "\n\n".join(lines)


def generate_trend_summary(posts: list[dict]) -> dict:
    """Use RAG to produce a grounded trend summary."""
    context = build_rag_context(posts)

    message = client.messages.create(
        model="claude-sonnet-4-20250514",
        max_tokens=512,
        system=RAG_SYSTEM_PROMPT,
        messages=[{
            "role": "user",
            "content": (
                f"Here are {len(posts)} trending posts from the last hour:\n\n"
                f"{context}\n\n"
                "Write the trend report."
            )
        }],
    )

    raw = message.content[0].text.strip()
    if raw.startswith("```"):
        raw = raw.split("\n", 1)[-1].rsplit("```", 1)[0].strip()

    result = json.loads(raw)
    result["post_count"] = len(posts)
    result["generated_at"] = datetime.now(timezone.utc).isoformat()
    return result


# ── Orchestrator ───────────────────────────────────────────────────────────

def run_rag_pipeline(hours: int = 1) -> dict:
    """
    Full RAG pipeline:
      1. Retrieve trending posts from DB
      2. Embed them into pgvector
      3. Use similarity search to find the most representative cluster
      4. Generate a grounded trend summary with Claude
    """
    conn = get_connection()
    ensure_vector_schema(conn)

    # 1. Retrieve
    log.info("Fetching trending posts from last %d hour(s)...", hours)
    posts = fetch_trending_posts(conn, hours=hours)

    if not posts:
        log.warning("No trending posts found.")
        return {"error": "No posts available for the requested time window."}

    log.info("Retrieved %d posts", len(posts))

    # 2. Embed
    texts = [p["text"] for p in posts]
    log.info("Embedding %d posts...", len(texts))
    embeddings = embed_texts(texts)
    upsert_embeddings(conn, posts, embeddings)

    # 3. Similarity search — find cluster around the top post
    top_post_embedding = embeddings[0]  # Highest engagement
    log.info("Running similarity search...")
    similar_posts = similarity_search(conn, top_post_embedding, top_k=TOP_K)

    # 4. Generate
    log.info("Generating trend summary with Claude...")
    summary = generate_trend_summary(similar_posts)

    conn.close()
    return summary


if __name__ == "__main__":
    import pprint
    result = run_rag_pipeline(hours=1)
    pprint.pprint(result)
