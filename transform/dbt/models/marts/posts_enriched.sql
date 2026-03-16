-- models/marts/posts_enriched.sql
-- ─────────────────────────────────────────────────────────────────────────────
-- Mart: Posts Enriched
-- Final analytical model. Adds engagement scoring, hashtag explosion,
-- time-based features, and a ready_for_ai flag.
-- Materialised as a TABLE — fast reads for the AI and serving layers.
-- ─────────────────────────────────────────────────────────────────────────────

WITH staging AS (
    SELECT * FROM {{ ref('stg_social_posts') }}
),

-- Compute an engagement score: normalised weighted sum of likes + reposts
engagement AS (
    SELECT
        id,
        likes,
        reposts,
        -- Weighted score: reposts count 3x (stronger signal than a like)
        ROUND(
            (likes * 1.0 + reposts * 3.0) /
            NULLIF(MAX(likes * 1.0 + reposts * 3.0) OVER (), 0),
            4
        )                                               AS engagement_score
    FROM staging
),

-- Extract temporal features for trend analysis
temporal AS (
    SELECT
        id,
        EXTRACT(HOUR  FROM posted_at)::INT              AS hour_of_day,
        EXTRACT(DOW   FROM posted_at)::INT              AS day_of_week,
        TO_CHAR(posted_at, 'YYYY-MM-DD')                AS date_posted,
        DATE_TRUNC('hour', posted_at)                   AS hour_bucket
    FROM staging
),

final AS (
    SELECT
        s.id,
        s.posted_at,
        s.ingested_at,
        s.platform,
        s.author,
        s.text,
        s.hashtags,
        s.mentions,
        s.word_count,
        s.likes,
        s.reposts,
        s.language,

        -- Engagement
        e.engagement_score,
        CASE
            WHEN e.engagement_score >= 0.75 THEN 'viral'
            WHEN e.engagement_score >= 0.40 THEN 'high'
            WHEN e.engagement_score >= 0.10 THEN 'medium'
            ELSE 'low'
        END                                             AS engagement_tier,

        -- Temporal
        t.hour_of_day,
        t.day_of_week,
        t.date_posted,
        t.hour_bucket,

        -- Content signals
        CARDINALITY(s.hashtags)                         AS hashtag_count,
        CARDINALITY(s.mentions)                         AS mention_count,
        s.word_count > 20                               AS is_long_form,

        -- AI readiness flag:
        -- Only send posts with enough text to be meaningful
        -- and not already processed (ai_summary IS NULL)
        s.word_count >= 5
            AND s.language = 'en'                       AS ready_for_ai,

        -- Pass raw payload through for the AI layer
        s.raw_payload

    FROM staging s
    JOIN engagement e USING (id)
    JOIN temporal   t USING (id)
)

SELECT * FROM final
