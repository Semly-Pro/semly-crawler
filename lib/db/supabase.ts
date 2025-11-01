import { createClient } from '@supabase/supabase-js';
import { CrawlResult } from '../crawler/simple-crawler';

// Database Types
export interface CrawlJob {
  id: string;
  created_at: string;
  updated_at: string;
  name?: string;
  domains: string[];
  status: 'pending' | 'running' | 'completed' | 'failed' | 'cancelled';
  total_pages: number;
  crawled_pages: number;
  successful_pages: number;
  failed_pages: number;
  started_at?: string;
  completed_at?: string;
  max_pages_per_domain: number;
  max_depth: number;
  concurrent_requests: number;
  user_id?: string;
  metadata: Record<string, any>;
}

export interface CrawledPage {
  id: string;
  job_id: string;
  created_at: string;
  url: string;
  domain: string;
  path?: string;
  status_code?: number;
  success: boolean;
  error_message?: string;
  title?: string;
  meta_description?: string;
  meta_keywords?: string;
  canonical_url?: string;
  robots_meta?: string;
  h1_tags?: string[];
  h2_tags?: string[];
  og_title?: string;
  og_description?: string;
  og_image?: string;
  word_count: number;
  link_count: number;
  internal_link_count: number;
  external_link_count: number;
  image_count: number;
  response_time_ms?: number;
  response_size_bytes?: number;
  content_type?: string;
  schema_markup?: any[];
  raw_data: Record<string, any>;
}

// Initialize Supabase client
const supabaseUrl = process.env.NEXT_PUBLIC_SUPABASE_URL;
const supabaseAnonKey = process.env.NEXT_PUBLIC_SUPABASE_ANON_KEY;
const supabaseServiceKey = process.env.SUPABASE_SERVICE_KEY;

if (!supabaseUrl || !supabaseAnonKey) {
  console.warn('Supabase environment variables not set. Database features will be disabled.');
}

// Public client (for client-side usage)
export const supabase = supabaseUrl && supabaseAnonKey
  ? createClient(supabaseUrl, supabaseAnonKey)
  : null;

// Service client (for server-side usage with full privileges)
export const supabaseAdmin = supabaseUrl && supabaseServiceKey
  ? createClient(supabaseUrl, supabaseServiceKey)
  : null;

// Database helper functions
export class CrawlerDB {
  private client;

  constructor(useAdmin = false) {
    this.client = useAdmin ? supabaseAdmin : supabase;
    if (!this.client) {
      throw new Error('Supabase client not initialized. Please set environment variables.');
    }
  }

  // Create a new crawl job
  async createJob(params: {
    name?: string;
    domains: string[];
    maxPagesPerDomain?: number;
    maxDepth?: number;
    concurrentRequests?: number;
    userId?: string;
  }): Promise<CrawlJob | null> {
    const { data, error } = await this.client!
      .from('crawl_jobs')
      .insert({
        name: params.name,
        domains: params.domains,
        max_pages_per_domain: params.maxPagesPerDomain || 100,
        max_depth: params.maxDepth || 2,
        concurrent_requests: params.concurrentRequests || 5,
        user_id: params.userId,
        total_pages: params.domains.length * (params.maxPagesPerDomain || 100),
      })
      .select()
      .single();

    if (error) {
      console.error('Error creating crawl job:', error);
      return null;
    }

    return data;
  }

  // Update job status
  async updateJobStatus(
    jobId: string,
    status: CrawlJob['status'],
    additionalData?: Partial<CrawlJob>
  ): Promise<boolean> {
    const updateData: any = { status, updated_at: new Date().toISOString() };

    if (status === 'running' && !additionalData?.started_at) {
      updateData.started_at = new Date().toISOString();
    }

    if (status === 'completed' || status === 'failed') {
      updateData.completed_at = new Date().toISOString();
    }

    const { error } = await this.client!
      .from('crawl_jobs')
      .update({ ...updateData, ...additionalData })
      .eq('id', jobId);

    if (error) {
      console.error('Error updating job status:', error);
      return false;
    }

    return true;
  }

  // Save crawled page data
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
      pageData.og_title = data.ogTitle || undefined;
      pageData.og_description = data.ogDescription || undefined;
      pageData.og_image = data.ogImage || undefined;
      pageData.word_count = data.wordCount;
      pageData.link_count = data.linkCount;
      pageData.image_count = data.imageCount;
      pageData.response_time_ms = Math.round(data.responseTime);
      pageData.response_size_bytes = data.responseSize;
      pageData.content_type = data.contentType || undefined;
      pageData.schema_markup = data.schemaMarkup;
      pageData.raw_data = data as any;
    }

    const { data, error } = await this.client!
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

  // Get job by ID
  async getJob(jobId: string): Promise<CrawlJob | null> {
    const { data, error } = await this.client!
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

  // Get crawled pages for a job
  async getCrawledPages(
    jobId: string,
    limit = 100,
    offset = 0
  ): Promise<CrawledPage[]> {
    const { data, error } = await this.client!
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

  // Get job statistics
  async getJobStats(jobId: string) {
    const { data, error } = await this.client!
      .from('crawl_job_summary')
      .select('*')
      .eq('id', jobId)
      .single();

    if (error) {
      console.error('Error fetching job stats:', error);
      return null;
    }

    return data;
  }

  // Get recent jobs
  async getRecentJobs(limit = 10): Promise<CrawlJob[]> {
    const { data, error } = await this.client!
      .from('crawl_jobs')
      .select('*')
      .order('created_at', { ascending: false })
      .limit(limit);

    if (error) {
      console.error('Error fetching recent jobs:', error);
      return [];
    }

    return data || [];
  }
}