-- Supabase Database Schema for Web Crawler
-- Run this in your Supabase SQL editor

-- Enable UUID extension
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Crawl Jobs table (tracks crawl sessions)
CREATE TABLE IF NOT EXISTS crawl_jobs (
    id UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW(),

    -- Job details
    name TEXT,
    domains TEXT[], -- Array of domains to crawl
    status TEXT DEFAULT 'pending' CHECK (status IN ('pending', 'running', 'completed', 'failed', 'cancelled')),

    -- Progress tracking
    total_pages INTEGER DEFAULT 0,
    crawled_pages INTEGER DEFAULT 0,
    successful_pages INTEGER DEFAULT 0,
    failed_pages INTEGER DEFAULT 0,

    -- Timing
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,

    -- Configuration
    max_pages_per_domain INTEGER DEFAULT 100,
    max_depth INTEGER DEFAULT 2,
    concurrent_requests INTEGER DEFAULT 5,

    -- User tracking (for future use)
    user_id TEXT,

    -- Metadata
    metadata JSONB DEFAULT '{}'::jsonb
);

-- Crawled Pages table (stores individual page data)
CREATE TABLE IF NOT EXISTS crawled_pages (
    id UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
    job_id UUID REFERENCES crawl_jobs(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ DEFAULT NOW(),

    -- URL Information
    url TEXT NOT NULL,
    domain TEXT NOT NULL,
    path TEXT,

    -- Status
    status_code INTEGER,
    success BOOLEAN DEFAULT false,
    error_message TEXT,

    -- Basic SEO Data
    title TEXT,
    meta_description TEXT,
    meta_keywords TEXT,
    canonical_url TEXT,
    robots_meta TEXT,

    -- Headers (stored as arrays)
    h1_tags TEXT[],
    h2_tags TEXT[],

    -- Open Graph
    og_title TEXT,
    og_description TEXT,
    og_image TEXT,

    -- Content Metrics
    word_count INTEGER DEFAULT 0,
    link_count INTEGER DEFAULT 0,
    internal_link_count INTEGER DEFAULT 0,
    external_link_count INTEGER DEFAULT 0,
    image_count INTEGER DEFAULT 0,

    -- Performance Metrics
    response_time_ms INTEGER,
    response_size_bytes INTEGER,
    content_type TEXT,

    -- Structured Data (JSON-LD)
    schema_markup JSONB DEFAULT '[]'::jsonb,

    -- Full extracted data (for flexibility)
    raw_data JSONB DEFAULT '{}'::jsonb,

    -- Indexing
    UNIQUE(job_id, url)
);

-- Links table (stores link relationships)
CREATE TABLE IF NOT EXISTS page_links (
    id UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
    source_page_id UUID REFERENCES crawled_pages(id) ON DELETE CASCADE,
    job_id UUID REFERENCES crawl_jobs(id) ON DELETE CASCADE,

    -- Link details
    target_url TEXT NOT NULL,
    anchor_text TEXT,
    rel_attribute TEXT,
    is_internal BOOLEAN DEFAULT false,
    is_follow BOOLEAN DEFAULT true,

    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Create indexes for better query performance
CREATE INDEX idx_crawl_jobs_status ON crawl_jobs(status);
CREATE INDEX idx_crawl_jobs_user_id ON crawl_jobs(user_id);
CREATE INDEX idx_crawl_jobs_created_at ON crawl_jobs(created_at DESC);

CREATE INDEX idx_crawled_pages_job_id ON crawled_pages(job_id);
CREATE INDEX idx_crawled_pages_url ON crawled_pages(url);
CREATE INDEX idx_crawled_pages_domain ON crawled_pages(domain);
CREATE INDEX idx_crawled_pages_status_code ON crawled_pages(status_code);
CREATE INDEX idx_crawled_pages_created_at ON crawled_pages(created_at DESC);

CREATE INDEX idx_page_links_source ON page_links(source_page_id);
CREATE INDEX idx_page_links_job_id ON page_links(job_id);

-- Create views for easier querying
CREATE OR REPLACE VIEW crawl_job_summary AS
SELECT
    j.*,
    COUNT(DISTINCT p.domain) as unique_domains,
    AVG(p.response_time_ms) as avg_response_time,
    AVG(p.word_count) as avg_word_count,
    COUNT(CASE WHEN p.status_code = 404 THEN 1 END) as pages_404,
    COUNT(CASE WHEN p.status_code >= 500 THEN 1 END) as pages_5xx
FROM crawl_jobs j
LEFT JOIN crawled_pages p ON j.id = p.job_id
GROUP BY j.id;

-- Function to update job progress
CREATE OR REPLACE FUNCTION update_job_progress()
RETURNS TRIGGER AS $$
BEGIN
    UPDATE crawl_jobs
    SET
        crawled_pages = (
            SELECT COUNT(*) FROM crawled_pages WHERE job_id = NEW.job_id
        ),
        successful_pages = (
            SELECT COUNT(*) FROM crawled_pages WHERE job_id = NEW.job_id AND success = true
        ),
        failed_pages = (
            SELECT COUNT(*) FROM crawled_pages WHERE job_id = NEW.job_id AND success = false
        ),
        updated_at = NOW()
    WHERE id = NEW.job_id;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Trigger to automatically update job progress
CREATE TRIGGER update_job_progress_trigger
AFTER INSERT OR UPDATE ON crawled_pages
FOR EACH ROW
EXECUTE FUNCTION update_job_progress();

-- Row Level Security (RLS) - Enable if needed
-- ALTER TABLE crawl_jobs ENABLE ROW LEVEL SECURITY;
-- ALTER TABLE crawled_pages ENABLE ROW LEVEL SECURITY;
-- ALTER TABLE page_links ENABLE ROW LEVEL SECURITY;