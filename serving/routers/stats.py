"""
Router: /stats
Pipeline health and volume statistics.
"""

from fastapi import APIRouter, Depends
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..database import get_db
from ..schemas import PipelineStats

router = APIRouter()


@router.get("", response_model=PipelineStats)
async def pipeline_stats(db: AsyncSession = Depends(get_db)):
    """Return a full snapshot of pipeline health and data volumes."""

    # Total counts
    counts = await db.execute(text("""
        SELECT
            (SELECT COUNT(*) FROM raw.social_posts)               AS raw_posts,
            (SELECT COUNT(*) FROM analytics.posts_enriched)       AS enriched_posts,
            (SELECT COUNT(*) FROM analytics.ai_enriched)          AS ai_processed,
            (SELECT COUNT(*)
             FROM analytics.posts_enriched p
             LEFT JOIN analytics.ai_enriched a ON a.id = p.id
             WHERE p.ready_for_ai AND a.id IS NULL)               AS ai_pending,
            (SELECT MAX(ingested_at) FROM raw.social_posts)       AS last_ingested_at
    """))
    c = counts.mappings().first()

    # Platform breakdown
    platform_rows = await db.execute(text("""
        SELECT platform, COUNT(*)::int AS cnt
        FROM analytics.posts_enriched
        GROUP BY platform
        ORDER BY cnt DESC
    """))
    platforms = {r["platform"]: r["cnt"] for r in platform_rows.mappings()}

    # Sentiment distribution
    sentiment_rows = await db.execute(text("""
        SELECT sentiment, COUNT(*)::int AS cnt
        FROM analytics.ai_enriched
        GROUP BY sentiment
        ORDER BY cnt DESC
    """))
    sentiments = {r["sentiment"]: r["cnt"] for r in sentiment_rows.mappings()}

    # Top 5 hashtags overall
    hashtag_rows = await db.execute(text("""
        SELECT hashtag, SUM(post_count)::int AS total
        FROM analytics.hashtag_trends
        GROUP BY hashtag
        ORDER BY total DESC
        LIMIT 5
    """))
    top_hashtags = [
        {"hashtag": r["hashtag"], "count": r["total"]}
        for r in hashtag_rows.mappings()
    ]

    return PipelineStats(
        raw_posts=c["raw_posts"],
        enriched_posts=c["enriched_posts"],
        ai_processed=c["ai_processed"],
        ai_pending=c["ai_pending"],
        platforms=platforms,
        sentiment_distribution=sentiments,
        top_hashtags=top_hashtags,
        last_ingested_at=c["last_ingested_at"],
    )
