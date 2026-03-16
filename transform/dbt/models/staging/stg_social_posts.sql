-- models/staging/stg_social_posts.sql
-- ─────────────────────────────────────────────────────────────────────────────
-- Staging: Social Posts
-- Cleans and normalises raw.social_posts into a reliable staging layer.
-- Materialised as a VIEW — always reflects the latest raw data.
-- ─────────────────────────────────────────────────────────────────────────────

WITH source AS (
    SELECT * FROM raw.social_posts
),

cleaned AS (
    SELECT
        id,
        ingested_at,
        posted_at,

        -- Normalise platform to lowercase
        LOWER(TRIM(platform))                           AS platform,

        -- Normalise author handle
        LOWER(TRIM(author))                             AS author,

        -- Strip leading/trailing whitespace from text
        TRIM(text)                                      AS text,

        -- Deduplicate hashtags and lowercase them
        ARRAY(
            SELECT DISTINCT LOWER(tag)
            FROM UNNEST(hashtags) AS tag
            WHERE tag IS NOT NULL AND tag != ''
        )                                               AS hashtags,

        -- Deduplicate mentions and lowercase them
        ARRAY(
            SELECT DISTINCT LOWER(mention)
            FROM UNNEST(mentions) AS mention
            WHERE mention IS NOT NULL AND mention != ''
        )                                               AS mentions,

        word_count,
        likes,
        reposts,
        COALESCE(language, 'unknown')                   AS language,
        raw_payload

    FROM source
    WHERE
        -- Drop rows with empty text
        TRIM(text) != ''
        -- Drop future-dated posts (data quality guard)
        AND posted_at <= NOW()
        -- Drop posts with suspiciously high engagement (bot filter)
        AND likes    < 1_000_000
        AND reposts  < 500_000
)

SELECT * FROM cleaned
