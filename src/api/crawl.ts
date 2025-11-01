/**
 * Crawl API Route
 * Handles website crawling requests
 */

import { Router } from 'express';
import { z } from 'zod';
import { CrawlerDB } from '../lib/crawler-db';
import { CrawlerQueue } from '../lib/crawler-queue';

const router = Router();

// Request validation schema
const crawlRequestSchema = z.object({
  url: z.string().url(),
  projectId: z.string(),
  userId: z.string(),
  options: z.object({
    maxPages: z.number().min(1).max(1000).default(50),
    maxDepth: z.number().min(0).max(5).default(2),
    followLinks: z.boolean().default(true),
    respectRobotsTxt: z.boolean().default(true),
    crawlDelay: z.number().min(100).max(10000).default(1000),
  }).optional(),
});

// POST /api/crawl - Start a new crawl job
router.post('/', async (req, res) => {
  try {
    // Validate request body
    const validatedData = crawlRequestSchema.parse(req.body);

    const db = new CrawlerDB();
    const queue = new CrawlerQueue();

    // Check if user has permission
    const existingJobs = await db.getActiveJobsCount(validatedData.userId);
    const maxConcurrentJobs = parseInt(process.env.MAX_CONCURRENT_JOBS || '3');

    if (existingJobs >= maxConcurrentJobs) {
      return res.status(429).json({
        error: 'Too many active crawl jobs',
        maxJobs: maxConcurrentJobs,
        activeJobs: existingJobs,
      });
    }

    // Create job in database
    const job = await db.createJob({
      url: validatedData.url,
      project_id: validatedData.projectId,
      user_id: validatedData.userId,
      max_pages: validatedData.options?.maxPages || 50,
      max_depth: validatedData.options?.maxDepth || 2,
      follow_links: validatedData.options?.followLinks ?? true,
      respect_robots_txt: validatedData.options?.respectRobotsTxt ?? true,
      crawl_delay: validatedData.options?.crawlDelay || 1000,
    });

    // Queue the crawl job
    await queue.queueCrawlJob(job.id, validatedData.url, validatedData.options || {});

    res.status(201).json({
      success: true,
      jobId: job.id,
      status: job.status,
      message: 'Crawl job queued successfully',
    });
  } catch (error) {
    if (error instanceof z.ZodError) {
      return res.status(400).json({
        error: 'Validation error',
        details: error.errors,
      });
    }

    console.error('Error starting crawl:', error);
    res.status(500).json({
      error: 'Failed to start crawl',
      message: error instanceof Error ? error.message : 'Unknown error',
    });
  }
});

export default router;