"""
Schemas — Pydantic response models for all API endpoints.
"""

from datetime import datetime
from typing import Optional
from pydantic import BaseModel, Field


# ── Posts ───────────────────────────────────────────────────────────────────

class AIEnrichment(BaseModel):
    sentiment: str
    sentiment_score: Optional[float]
    summary: Optional[str]
    topics: Optional[list[str]]
    is_question: bool
    toxicity_flag: bool

    class Config:
        from_attributes = True


class PostResponse(BaseModel):
    id: str
    posted_at: Optional[datetime]
    platform: str
    author: str
    text: str
    hashtags: Optional[list[str]]
    likes: int
    reposts: int
    engagement_score: Optional[float]
    engagement_tier: Optional[str]
    ai: Optional[AIEnrichment] = None

    class Config:
        from_attributes = True


class PostListResponse(BaseModel):
    total: int
    page: int
    page_size: int
    results: list[PostResponse]


# ── Trends ──────────────────────────────────────────────────────────────────

class HashtagTrend(BaseModel):
    hashtag: str
    post_count: int
    avg_engagement: float
    total_likes: int
    trend_rank: int
    platform: Optional[str]

    class Config:
        from_attributes = True


class TrendReport(BaseModel):
    generated_at: datetime
    headline: str
    summary: str
    top_topics: list[str]
    sentiment_mix: dict[str, float]
    notable_post: Optional[str]
    confidence: str
    post_count: int


# ── Stats ────────────────────────────────────────────────────────────────────

class PipelineStats(BaseModel):
    raw_posts: int
    enriched_posts: int
    ai_processed: int
    ai_pending: int
    platforms: dict[str, int]
    sentiment_distribution: dict[str, int]
    top_hashtags: list[dict]
    last_ingested_at: Optional[datetime]


# ── On-demand analysis ───────────────────────────────────────────────────────

class AnalyseRequest(BaseModel):
    text: str = Field(..., min_length=5, max_length=2000)


class AnalyseResponse(BaseModel):
    sentiment: str
    sentiment_score: float
    summary: str
    topics: list[str]
    is_question: bool
    toxicity_flag: bool
    model_used: str
