-- models/marts/hashtag_trends.sql
-- ─────────────────────────────────────────────────────────────────────────────
-- Mart: Hashtag Trends
-- Explodes the hashtags array and aggregates by hour bucket.
-- Feeds the dashboard and the AI trend-summarisation job.
-- ─────────────────────────────────────────────────────────────────────────────

WITH exploded AS (
    SELECT
        hour_bucket,
        date_posted,
        platform,
        UNNEST(hashtags)                                AS hashtag,
        engagement_score,
        likes,
        reposts
    FROM {{ ref('posts_enriched') }}
    WHERE CARDINALITY(hashtags) > 0
),

aggregated AS (
    SELECT
        hour_bucket,
        date_posted,
        platform,
        hashtag,
        COUNT(*)                                        AS post_count,
        ROUND(AVG(engagement_score)::NUMERIC, 4)        AS avg_engagement,
        SUM(likes)                                      AS total_likes,
        SUM(reposts)                                    AS total_reposts
    FROM exploded
    GROUP BY 1, 2, 3, 4
)

SELECT
    *,
    -- Rank hashtags within each hour bucket for trend detection
    RANK() OVER (
        PARTITION BY hour_bucket
        ORDER BY post_count DESC, avg_engagement DESC
    )                                                   AS trend_rank
FROM aggregated
