/**
 * Crawler Database Integration
 * Integrates with existing Supabase setup for the Semly-Pro project
 */

import { createClient } from '@supabase/supabase-js';
import { CrawlResult } from './crawler-engine';

// Use the existing Supabase configuration
const supabaseUrl = process.env.NEXT_PUBLIC_SUPABASE_URL!;
const supabaseServiceKey = process.env.SUPABASE_SERVICE_KEY!;

// Database Types for Crawler
export interface CrawlJob {
  id: string;
  organization_id: string | null;
  user_id: string;
  created_at: string;
  updated_at: string;

  // Job details
  name?: string;
  domains: string[];
  status: 'pending' | 'running' | 'completed' | 'failed' | 'cancelled';

  // Progress tracking
  total_pages: number;
  crawled_pages: number;
  successful_pages: number;
  failed_pages: number;

  // Timing
  started_at?: string;
  completed_at?: string;

  // Configuration
  max_pages_per_domain: number;
  max_depth: number;
  concurrent_requests: number;

  // Metadata
  metadata: Record<string, any>;
}

export interface CrawledPage {
  id: string;
  job_id: string;
  created_at: string;

  // URL Information
  url: string;
  domain: string;
  path?: string;

  // Status
  status_code?: number;
  success: boolean;
  error_message?: string;

  // SEO Data
  title?: string;
  meta_description?: string;
  meta_keywords?: string;
  canonical_url?: string;
  robots_meta?: string;

  // Headers
  h1_tags?: string[];
  h2_tags?: string[];
  h3_tags?: string[];

  // Open Graph
  og_title?: string;
  og_description?: string;
  og_image?: string;

  // Content Metrics
  word_count: number;
  link_count: number;
  internal_link_count: number;
  external_link_count: number;
  image_count: number;

  // Performance
  response_time_ms?: number;
  response_size_bytes?: number;
  content_type?: string;

  // Structured Data
  schema_markup?: any[];

  // Full data
  raw_data: Record<string, any>;
}

export class CrawlerDB {
  private supabase;

  constructor() {
    // Use service key for server-side operations
    this.supabase = createClient(supabaseUrl, supabaseServiceKey, {
      auth: {
        persistSession: false,
        autoRefreshToken: false,
      },
    });
  }

  /**
   * Create a new crawl job
   */
  async createJob(params: {
    userId: string;
    organizationId?: string;
    name?: string;
    domains: string[];
    maxPagesPerDomain?: number;
    maxDepth?: number;
    concurrentRequests?: number;
  }): Promise<CrawlJob | null> {
    const { data, error } = await this.supabase
      .from('crawl_jobs')
      .insert({
        user_id: params.userId,
        organization_id: params.organizationId || null,
        name: params.name,
        domains: params.domains,
        max_pages_per_domain: params.maxPagesPerDomain || 100,
        max_depth: params.maxDepth || 2,
        concurrent_requests: params.concurrentRequests || 5,
        total_pages: params.domains.length * (params.maxPagesPerDomain || 100),
        status: 'pending',
        crawled_pages: 0,
        successful_pages: 0,
        failed_pages: 0,
        metadata: {},
      })
      .select()
      .single();

    if (error) {
      console.error('Error creating crawl job:', error);
      return null;
    }

    return data;
  }

  /**
   * Update job status
   */
  async updateJobStatus(
    jobId: string,
    status: CrawlJob['status'],
    additionalData?: Partial<CrawlJob>
  ): Promise<boolean> {
    const updateData: any = {
      status,
      updated_at: new Date().toISOString()
    };

    if (status === 'running' && !additionalData?.started_at) {
      updateData.started_at = new Date().toISOString();
    }

    if (status === 'completed' || status === 'failed') {
      updateData.completed_at = new Date().toISOString();
    }

    const { error } = await this.supabase
      .from('crawl_jobs')
      .update({ ...updateData, ...additionalData })
      .eq('id', jobId);

    if (error) {
      console.error('Error updating job status:', error);
      return false;
    }

    return true;
  }

  /**
   * Save crawled page data
   */
  async saveCrawledPage(
    jobId: string,
    crawlResult: CrawlResult
  ): Promise<CrawledPage | null> {
    const url = new URL(crawlResult.url);

    const pageData: Partial<CrawledPage> = {
      job_id: jobId,
      url: crawlResult.url,
      domain: url.hostname,
      path: url.pathname,
      success: crawlResult.success,
      error_message: crawlResult.error,
    };

    if (crawlResult.success && crawlResult.data) {
      const data = crawlResult.data;

      pageData.status_code = data.statusCode;
      pageData.title = data.title || undefined;
      pageData.meta_description = data.metaDescription || undefined;
      pageData.meta_keywords = data.metaKeywords || undefined;
      pageData.canonical_url = data.canonical || undefined;
      pageData.robots_meta = data.robots || undefined;

      pageData.h1_tags = data.h1;
      pageData.h2_tags = data.h2;
      pageData.h3_tags = data.h3;

      pageData.og_title = data.ogTitle || undefined;
      pageData.og_description = data.ogDescription || undefined;
      pageData.og_image = data.ogImage || undefined;

      pageData.word_count = data.wordCount;
      pageData.link_count = data.linkCount;
      pageData.internal_link_count = data.internalLinkCount;
      pageData.external_link_count = data.externalLinkCount;
      pageData.image_count = data.imageCount;

      pageData.response_time_ms = Math.round(data.responseTime);
      pageData.response_size_bytes = data.responseSize;
      pageData.content_type = data.contentType || undefined;

      pageData.schema_markup = data.schemaMarkup;
      pageData.raw_data = data as any;
    }

    const { data, error } = await this.supabase
      .from('crawled_pages')
      .insert(pageData)
      .select()
      .single();

    if (error) {
      console.error('Error saving crawled page:', error);
      return null;
    }

    return data;
  }

  /**
   * Get job by ID
   */
  async getJob(jobId: string): Promise<CrawlJob | null> {
    const { data, error } = await this.supabase
      .from('crawl_jobs')
      .select('*')
      .eq('id', jobId)
      .single();

    if (error) {
      console.error('Error fetching job:', error);
      return null;
    }

    return data;
  }

  /**
   * Get crawled pages for a job
   */
  async getCrawledPages(
    jobId: string,
    limit = 100,
    offset = 0
  ): Promise<CrawledPage[]> {
    const { data, error } = await this.supabase
      .from('crawled_pages')
      .select('*')
      .eq('job_id', jobId)
      .order('created_at', { ascending: false })
      .range(offset, offset + limit - 1);

    if (error) {
      console.error('Error fetching crawled pages:', error);
      return [];
    }

    return data || [];
  }

  /**
   * Get recent jobs for a user or organization
   */
  async getRecentJobs(
    userId: string,
    organizationId?: string,
    limit = 10
  ): Promise<CrawlJob[]> {
    let query = this.supabase
      .from('crawl_jobs')
      .select('*');

    if (organizationId) {
      query = query.eq('organization_id', organizationId);
    } else {
      query = query.eq('user_id', userId);
    }

    const { data, error } = await query
      .order('created_at', { ascending: false })
      .limit(limit);

    if (error) {
      console.error('Error fetching recent jobs:', error);
      return [];
    }

    return data || [];
  }

  /**
   * Get job statistics
   */
  async getJobStats(jobId: string) {
    const { data, error } = await this.supabase
      .from('crawled_pages')
      .select('status_code, success, response_time_ms, word_count')
      .eq('job_id', jobId);

    if (error) {
      console.error('Error fetching job stats:', error);
      return null;
    }

    if (!data || data.length === 0) {
      return null;
    }

    const stats = {
      totalPages: data.length,
      successfulPages: data.filter(p => p.success).length,
      failedPages: data.filter(p => !p.success).length,
      avgResponseTime: data.reduce((sum, p) => sum + (p.response_time_ms || 0), 0) / data.length,
      avgWordCount: data.reduce((sum, p) => sum + (p.word_count || 0), 0) / data.length,
      statusCodes: {} as Record<string, number>,
    };

    // Count status codes
    data.forEach(page => {
      const code = page.status_code?.toString() || 'unknown';
      stats.statusCodes[code] = (stats.statusCodes[code] || 0) + 1;
    });

    return stats;
  }

  /**
   * Delete a job and all associated pages
   */
  async deleteJob(jobId: string): Promise<boolean> {
    const { error } = await this.supabase
      .from('crawl_jobs')
      .delete()
      .eq('id', jobId);

    if (error) {
      console.error('Error deleting job:', error);
      return false;
    }

    return true;
  }
}