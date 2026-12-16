-- =============================================================================
-- Editorial Analytics Pipeline — Analytical SQL Views (BI / Power BI / Metabase)
-- Demonstrates downstream insights unlocked by unifying GA4 + CMS + HR + NLP.
-- =============================================================================

-- 1. Fractional Author Attribution (avoids double-counting views on co-authored stories)
CREATE VIEW vw_author_attribution AS
SELECT
    author,
    MAX(matched_hr_name)                                              AS hr_canonical_name,
    MAX(CAST(is_staff_match AS INT))                                  AS is_staff_match,
    MAX(CAST(is_internal_content AS INT))                             AS is_internal_content,
    COUNT(DISTINCT id)                                                AS unique_articles,
    SUM(CAST(screen_page_views AS FLOAT) / NULLIF(author_count, 0))   AS attributed_pageviews,
    SUM(screen_page_views)                                            AS gross_pageviews,
    ROUND(1.0 * SUM(user_engagement_duration) / NULLIF(SUM(active_users), 0), 1) AS avg_engagement_sec,
    ROUND(100.0 * SUM(scrolled_users) / NULLIF(SUM(total_users), 0), 1)          AS scroll_completion_pct
FROM processed_ga4_cms_daily
GROUP BY author;

-- 2. Sentiment vs. Engagement & Subscription Conversion ROI
CREATE VIEW vw_sentiment_roi AS
WITH article_day AS (
    SELECT
        id,
        start_date_ga4,
        MAX(section_standardized) AS section_standardized,
        MAX(predicted_sentiment)  AS predicted_sentiment,
        MAX(screen_page_views)    AS views,
        MAX(total_users)          AS users,
        MAX(active_users)         AS active_users,
        MAX(scrolled_users)       AS scrolled_users,
        MAX(user_engagement_duration) AS eng_sec
    FROM processed_ga4_cms_daily
    GROUP BY id, start_date_ga4
)
SELECT
    a.section_standardized,
    a.predicted_sentiment,
    COUNT(DISTINCT a.id) AS articles,
    SUM(a.views)         AS total_views,
    ROUND(1.0 * SUM(a.eng_sec) / NULLIF(SUM(a.active_users), 0), 1)   AS avg_engagement_sec,
    ROUND(100.0 * SUM(a.scrolled_users) / NULLIF(SUM(a.users), 0), 1) AS scroll_rate_pct,
    ROUND(
        1000.0 * SUM(COALESCE(e.click_subscription + e.subscribe_sidebar_cta + e.subscribe_menu_cta, 0))
        / NULLIF(SUM(a.views), 0),
        2
    ) AS subscription_clicks_per_1k_views
FROM article_day a
LEFT JOIN ga4_events_daily e
    ON e.id = a.id AND e.start_date_ga4 = a.start_date_ga4
GROUP BY a.section_standardized, a.predicted_sentiment;

-- 3. Video Distribution Health: Embed vs. Direct Playback
CREATE VIEW vw_video_distribution AS
SELECT
    ga4_date,
    platform_origin,
    COUNT(DISTINCT video_id) AS active_videos,
    SUM(video_play_total)    AS total_plays,
    SUM(video_play_embed)    AS embed_plays,
    SUM(video_play_direct)   AS direct_plays,
    ROUND(100.0 * SUM(video_play_embed) / NULLIF(SUM(video_play_total), 0), 1) AS embed_share_pct
FROM ga4_videos_daily
GROUP BY ga4_date, platform_origin;
