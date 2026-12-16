-- =============================================================================
-- Editorial Analytics Pipeline — Production SQL Server DDL Schema
-- Compatible with SQL Server 2019+ / Azure SQL (ODBC Driver 18)
-- =============================================================================

CREATE TABLE dbo.raw_ga4_daily (
    id                       VARCHAR(100)  NOT NULL,
    page_path                NVARCHAR(255) NOT NULL,
    screen_page_views        INT           NOT NULL,
    user_engagement_duration BIGINT        NOT NULL,
    total_users              INT           NOT NULL,
    scrolled_users           INT           NOT NULL,
    active_users             INT           NOT NULL,
    sessions                 INT           NOT NULL,
    engaged_sessions         INT           NOT NULL,
    start_date_ga4           DATE          NOT NULL,
    end_date_ga4             DATE          NOT NULL,
    CONSTRAINT PK_raw_ga4_daily PRIMARY KEY CLUSTERED (start_date_ga4, id)
);
GO

CREATE TABLE dbo.home_ga4_cities (
    city              NVARCHAR(150) NOT NULL,
    region            NVARCHAR(150) NOT NULL,
    start_date_ga4    DATE          NOT NULL,
    end_date_ga4      DATE          NOT NULL,
    property_id       VARCHAR(32)   NOT NULL,
    screen_page_views INT           NOT NULL,
    sessions          INT           NOT NULL,
    total_users       INT           NOT NULL,
    CONSTRAINT PK_home_ga4_cities PRIMARY KEY CLUSTERED (property_id, start_date_ga4, city, region)
);
GO

CREATE TABLE dbo.home_ga4_regions (
    city              NVARCHAR(150) NOT NULL,
    region            NVARCHAR(150) NOT NULL,
    start_date_ga4    DATE          NOT NULL,
    end_date_ga4      DATE          NOT NULL,
    property_id       VARCHAR(32)   NOT NULL,
    unified_page_path NVARCHAR(255) NOT NULL,
    screen_page_views INT           NOT NULL,
    sessions          INT           NOT NULL,
    total_users       INT           NOT NULL,
    CONSTRAINT PK_home_ga4_regions PRIMARY KEY CLUSTERED (
        property_id, start_date_ga4, unified_page_path, city, region
    )
);
GO

CREATE TABLE dbo.processed_cms_daily (
    id                   VARCHAR(100)  NOT NULL,
    section_raw          NVARCHAR(150) NOT NULL,
    title                NVARCHAR(400) NOT NULL,
    published_at         DATETIME2(0)  NOT NULL,
    author               NVARCHAR(200) NOT NULL,
    url_path             NVARCHAR(500) NOT NULL,
    section_standardized NVARCHAR(120) NOT NULL,
    is_staff_match       BIT           NOT NULL,
    similarity_score     DECIMAL(5,2)  NOT NULL,
    matched_hr_name      NVARCHAR(200) NOT NULL,
    is_internal_content  BIT           NOT NULL,
    author_count         INT           NOT NULL,
    predicted_sentiment  VARCHAR(16)   NOT NULL,
    CONSTRAINT PK_processed_cms_daily PRIMARY KEY CLUSTERED (id, author)
);
CREATE NONCLUSTERED INDEX IX_processed_cms_published
    ON dbo.processed_cms_daily (published_at) INCLUDE (section_standardized, predicted_sentiment);
GO

CREATE TABLE dbo.processed_ga4_cms_daily (
    id                       VARCHAR(100)  NOT NULL,
    page_path                NVARCHAR(255) NOT NULL,
    screen_page_views        INT           NOT NULL,
    user_engagement_duration BIGINT        NOT NULL,
    total_users              INT           NOT NULL,
    scrolled_users           INT           NOT NULL,
    active_users             INT           NOT NULL,
    sessions                 INT           NOT NULL,
    engaged_sessions         INT           NOT NULL,
    start_date_ga4           DATE          NOT NULL,
    end_date_ga4             DATE          NOT NULL,
    section_raw              NVARCHAR(150) NOT NULL,
    title                    NVARCHAR(400) NOT NULL,
    published_at             DATETIME2(0)  NOT NULL,
    author                   NVARCHAR(200) NOT NULL,
    url_path                 NVARCHAR(500) NOT NULL,
    section_standardized     NVARCHAR(120) NOT NULL,
    is_staff_match           BIT           NOT NULL,
    similarity_score         DECIMAL(5,2)  NOT NULL,
    matched_hr_name          NVARCHAR(200) NOT NULL,
    is_internal_content      BIT           NOT NULL,
    author_count             INT           NOT NULL,
    predicted_sentiment      VARCHAR(16)   NOT NULL,
    CONSTRAINT PK_processed_ga4_cms_daily PRIMARY KEY CLUSTERED (id, start_date_ga4, author)
);
CREATE NONCLUSTERED INDEX IX_ga4_cms_date
    ON dbo.processed_ga4_cms_daily (start_date_ga4) INCLUDE (section_standardized, predicted_sentiment, is_internal_content);
GO

CREATE TABLE dbo.ga4_events_daily (
    id                     VARCHAR(100)  NOT NULL,
    page_title             NVARCHAR(255) NOT NULL,
    start_date_ga4         DATE          NOT NULL,
    end_date_ga4           DATE          NOT NULL,
    article_audio_play     INT           NOT NULL DEFAULT 0,
    article_audio_pause    INT           NOT NULL DEFAULT 0,
    article_audio_ended    INT           NOT NULL DEFAULT 0,
    click_subscription     INT           NOT NULL DEFAULT 0,
    subscribe_sidebar_cta  INT           NOT NULL DEFAULT 0,
    subscribe_menu_cta     INT           NOT NULL DEFAULT 0,
    click_whatsapp_header  INT           NOT NULL DEFAULT 0,
    digital_edition_menu   INT           NOT NULL DEFAULT 0,
    contact_submit         INT           NOT NULL DEFAULT 0,
    share                  INT           NOT NULL DEFAULT 0,
    radio_next             INT           NOT NULL DEFAULT 0,
    radio_play             INT           NOT NULL DEFAULT 0,
    radio_prev             INT           NOT NULL DEFAULT 0,
    newsletter_submit      INT           NOT NULL DEFAULT 0,
    user_access_key_used   INT           NOT NULL DEFAULT 0,
    click_whatsapp_sidebar INT           NOT NULL DEFAULT 0,
    view_search_results    INT           NOT NULL DEFAULT 0,
    CONSTRAINT PK_ga4_events_daily PRIMARY KEY CLUSTERED (start_date_ga4, id)
);
GO

CREATE TABLE dbo.ga4_site_monthly (
    property_id                    VARCHAR(32)    NOT NULL,
    year_month                     CHAR(7)        NOT NULL,
    month_ref_date                 DATE           NOT NULL,
    collection_start_date          DATE           NOT NULL,
    collection_end_date            DATE           NOT NULL,
    is_month_closed                BIT            NOT NULL,
    page_view                      BIGINT         NOT NULL,
    screen_view                    BIGINT         NOT NULL,
    video_play                     BIGINT         NOT NULL,
    page_view_web_stories          BIGINT         NOT NULL,
    total_views                    BIGINT         NOT NULL,
    sessions                       BIGINT         NOT NULL,
    total_users                    BIGINT         NOT NULL,
    active_users                   BIGINT         NOT NULL,
    new_users                      BIGINT         NOT NULL,
    total_engagement_sec           BIGINT         NOT NULL,
    avg_engagement_active_user_sec DECIMAL(10,2)  NOT NULL,
    avg_session_duration_sec       DECIMAL(10,2)  NOT NULL,
    pageviews_per_user             DECIMAL(10,4)  NOT NULL,
    updated_at                     DATETIME2(0)   NOT NULL,
    CONSTRAINT PK_ga4_site_monthly PRIMARY KEY CLUSTERED (property_id, year_month)
);
GO

CREATE TABLE dbo.ga4_videos_daily (
    property_id       VARCHAR(32)   NOT NULL,
    ga4_date          DATE          NOT NULL,
    host_name         NVARCHAR(120) NOT NULL,
    video_id          NVARCHAR(255) NOT NULL,
    platform_origin   VARCHAR(40)   NOT NULL,
    video_slug        NVARCHAR(500) NOT NULL,
    video_url         NVARCHAR(600) NOT NULL,
    video_title       NVARCHAR(350) NOT NULL,
    video_play_total  INT           NOT NULL,
    video_play_embed  INT           NOT NULL,
    video_play_direct INT           NOT NULL,
    updated_at        DATETIME2(0)  NOT NULL,
    CONSTRAINT PK_ga4_videos_daily PRIMARY KEY CLUSTERED (property_id, ga4_date, host_name, video_id)
);
GO
