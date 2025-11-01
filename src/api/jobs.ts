/**
 * Jobs API Route
 * Handles job status and management
 */

import { Router } from 'express';
import { CrawlerDB } from '../lib/crawler-db';

const router = Router();

// GET /api/jobs/:jobId - Get job details
router.get('/:jobId', async (req, res) => {
  try {
    const { jobId } = req.params;
    const { includePages } = req.query;

    const db = new CrawlerDB();
    const job = await db.getJob(jobId);

    if (!job) {
      return res.status(404).json({
        error: 'Job not found',
      });
    }

    // Get job statistics
    const stats = await db.getJobStats(jobId);

    let pages: any[] = [];
    if (includePages === 'true') {
      pages = await db.getCrawledPages(jobId, 100, 0);
    }

    res.json({
      success: true,
      job,
      stats,
      pages,
    });
  } catch (error) {
    console.error('Error fetching job:', error);
    res.status(500).json({
      error: 'Failed to fetch job details',
      message: error instanceof Error ? error.message : 'Unknown error',
    });
  }
});

// GET /api/jobs - List user's jobs
router.get('/', async (req, res) => {
  try {
    const { userId, status, limit = '10', offset = '0' } = req.query;

    if (!userId) {
      return res.status(400).json({
        error: 'userId is required',
      });
    }

    const db = new CrawlerDB();
    const jobs = await db.getUserJobs(
      userId as string,
      status as string,
      parseInt(limit as string),
      parseInt(offset as string)
    );

    res.json({
      success: true,
      jobs,
    });
  } catch (error) {
    console.error('Error fetching jobs:', error);
    res.status(500).json({
      error: 'Failed to fetch jobs',
      message: error instanceof Error ? error.message : 'Unknown error',
    });
  }
});

// PATCH /api/jobs/:jobId - Update job status
router.patch('/:jobId', async (req, res) => {
  try {
    const { jobId } = req.params;
    const { status, error } = req.body;

    if (!status) {
      return res.status(400).json({
        error: 'Status is required',
      });
    }

    const db = new CrawlerDB();
    const job = await db.getJob(jobId);

    if (!job) {
      return res.status(404).json({
        error: 'Job not found',
      });
    }

    await db.updateJobStatus(jobId, status, error);

    res.json({
      success: true,
      message: 'Job updated successfully',
    });
  } catch (error) {
    console.error('Error updating job:', error);
    res.status(500).json({
      error: 'Failed to update job',
      message: error instanceof Error ? error.message : 'Unknown error',
    });
  }
});

// DELETE /api/jobs/:jobId - Delete job
router.delete('/:jobId', async (req, res) => {
  try {
    const { jobId } = req.params;

    const db = new CrawlerDB();
    const job = await db.getJob(jobId);

    if (!job) {
      return res.status(404).json({
        error: 'Job not found',
      });
    }

    await db.deleteJob(jobId);

    res.json({
      success: true,
      message: 'Job deleted successfully',
    });
  } catch (error) {
    console.error('Error deleting job:', error);
    res.status(500).json({
      error: 'Failed to delete job',
      message: error instanceof Error ? error.message : 'Unknown error',
    });
  }
});

export default router;