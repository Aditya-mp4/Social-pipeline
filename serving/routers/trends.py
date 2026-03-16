"""
Router: /trends
Exposes trending hashtags and latest RAG-generated trend report.
"""

from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..database import get_db
from ..schemas import HashtagTrend, TrendReport
from datetime import datetime, timezone

router = APIRouter()


@router.get("/hashtags", response_model=list[HashtagTrend])
async def trending_hashtags(
    hours:     int           = Query(1, ge=1, le=24, description="Lookback window in hours"),
    platform:  str | None    = Query(None, description="Filter by platform"),
    limit:     int           = Query(10, ge=1, le=50),
    db: AsyncSession = Depends(get_db),
):
    """Return the top trending hashtags for the given time window."""
    params: dict = {"hours": hours, "limit": limit}
    platform_filter = ""
    if platform:
        platform_filter = "AND platform = :platform"
        params["platform"] = platform.lower()

    rows = await db.execute(
        text(f"""
            SELECT
                hashtag,
                SUM(post_count)::int             AS post_count,
                ROUND(AVG(avg_engagement)::numeric, 4) AS avg_engagement,
                SUM(total_likes)::int            AS total_likes,
                MIN(trend_rank)::int             AS trend_rank,
                NULL::text                       AS platform
            FROM analytics.hashtag_trends
            WHERE hour_bucket >= NOW() - INTERVAL ':hours hours'
              {platform_filter}
            GROUP BY hashtag
            ORDER BY post_count DESC, avg_engagement DESC
            LIMIT :limit
        """),
        params,
    )
    return [HashtagTrend(**dict(r)) for r in rows.mappings()]


@router.get("", response_model=TrendReport)
async def latest_trend_report(db: AsyncSession = Depends(get_db)):
    """
    Return the latest RAG-generated trend report.
    The report is produced hourly by the Airflow AI DAG.
    """
    row = await db.execute(
        text("""
            SELECT *
            FROM analytics.trend_reports
            ORDER BY generated_at DESC
            LIMIT 1
        """)
    )
    r = row.mappings().first()

    if not r:
        # Return a placeholder if no report has been generated yet
        return TrendReport(
            generated_at=datetime.now(timezone.utc),
            headline="No trend report available yet.",
            summary="The hourly Airflow job has not run yet. Check back soon.",
            top_topics=[],
            sentiment_mix={},
            notable_post=None,
            confidence="low",
            post_count=0,
        )

    return TrendReport(**dict(r))
