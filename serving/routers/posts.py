"""
Router: /posts
Paginated, filterable access to AI-enriched social posts.
"""

from typing import Optional
from fastapi import APIRouter, Depends, Query, HTTPException
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..database import get_db
from ..schemas import PostListResponse, PostResponse, AIEnrichment

router = APIRouter()


@router.get("", response_model=PostListResponse)
async def list_posts(
    platform:   Optional[str] = Query(None, description="Filter by platform"),
    sentiment:  Optional[str] = Query(None, description="Filter by sentiment"),
    hashtag:    Optional[str] = Query(None, description="Filter by hashtag (e.g. #AI)"),
    tier:       Optional[str] = Query(None, description="Engagement tier: viral|high|medium|low"),
    ai_only:    bool          = Query(False, description="Only return AI-processed posts"),
    page:       int           = Query(1, ge=1),
    page_size:  int           = Query(20, ge=1, le=100),
    db: AsyncSession = Depends(get_db),
):
    offset = (page - 1) * page_size

    filters = ["1=1"]
    params: dict = {"limit": page_size, "offset": offset}

    if platform:
        filters.append("p.platform = :platform")
        params["platform"] = platform.lower()
    if tier:
        filters.append("p.engagement_tier = :tier")
        params["tier"] = tier.lower()
    if hashtag:
        filters.append(":hashtag = ANY(p.hashtags)")
        params["hashtag"] = hashtag.lower().lstrip("#")
    if sentiment:
        filters.append("a.sentiment = :sentiment")
        params["sentiment"] = sentiment.lower()
    if ai_only:
        filters.append("a.id IS NOT NULL")

    where = " AND ".join(filters)

    count_q = await db.execute(
        text(f"""
            SELECT COUNT(*)
            FROM analytics.posts_enriched p
            LEFT JOIN analytics.ai_enriched a ON a.id = p.id
            WHERE {where}
        """),
        params,
    )
    total = count_q.scalar()

    rows = await db.execute(
        text(f"""
            SELECT
                p.id, p.posted_at, p.platform, p.author, p.text,
                p.hashtags, p.likes, p.reposts,
                p.engagement_score, p.engagement_tier,
                a.sentiment, a.sentiment_score, a.summary,
                a.topics, a.is_question, a.toxicity_flag
            FROM analytics.posts_enriched p
            LEFT JOIN analytics.ai_enriched a ON a.id = p.id
            WHERE {where}
            ORDER BY p.posted_at DESC
            LIMIT :limit OFFSET :offset
        """),
        params,
    )

    results = []
    for row in rows.mappings():
        ai = None
        if row["sentiment"]:
            ai = AIEnrichment(
                sentiment=row["sentiment"],
                sentiment_score=row["sentiment_score"],
                summary=row["summary"],
                topics=row["topics"],
                is_question=row["is_question"] or False,
                toxicity_flag=row["toxicity_flag"] or False,
            )
        results.append(PostResponse(
            id=row["id"],
            posted_at=row["posted_at"],
            platform=row["platform"],
            author=row["author"],
            text=row["text"],
            hashtags=row["hashtags"],
            likes=row["likes"],
            reposts=row["reposts"],
            engagement_score=row["engagement_score"],
            engagement_tier=row["engagement_tier"],
            ai=ai,
        ))

    return PostListResponse(
        total=total, page=page, page_size=page_size, results=results
    )


@router.get("/{post_id}", response_model=PostResponse)
async def get_post(post_id: str, db: AsyncSession = Depends(get_db)):
    row = await db.execute(
        text("""
            SELECT
                p.id, p.posted_at, p.platform, p.author, p.text,
                p.hashtags, p.likes, p.reposts,
                p.engagement_score, p.engagement_tier,
                a.sentiment, a.sentiment_score, a.summary,
                a.topics, a.is_question, a.toxicity_flag
            FROM analytics.posts_enriched p
            LEFT JOIN analytics.ai_enriched a ON a.id = p.id
            WHERE p.id = :id
        """),
        {"id": post_id},
    )
    r = row.mappings().first()
    if not r:
        raise HTTPException(status_code=404, detail="Post not found")

    ai = None
    if r["sentiment"]:
        ai = AIEnrichment(
            sentiment=r["sentiment"],
            sentiment_score=r["sentiment_score"],
            summary=r["summary"],
            topics=r["topics"],
            is_question=r["is_question"] or False,
            toxicity_flag=r["toxicity_flag"] or False,
        )

    return PostResponse(
        id=r["id"], posted_at=r["posted_at"], platform=r["platform"],
        author=r["author"], text=r["text"], hashtags=r["hashtags"],
        likes=r["likes"], reposts=r["reposts"],
        engagement_score=r["engagement_score"],
        engagement_tier=r["engagement_tier"], ai=ai,
    )
