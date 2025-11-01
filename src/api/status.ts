/**
 * Status API Route
 * Health check and service status
 */

import { Router } from 'express';
import { createClient } from '@supabase/supabase-js';

const router = Router();

// GET /api/status - Service status
router.get('/', async (req, res) => {
  try {
    // Check database connection
    const supabaseUrl = process.env.NEXT_PUBLIC_SUPABASE_URL;
    const supabaseKey = process.env.SUPABASE_SERVICE_ROLE_KEY;

    let dbStatus = 'unknown';
    if (supabaseUrl && supabaseKey) {
      try {
        const supabase = createClient(supabaseUrl, supabaseKey);
        const { error } = await supabase.from('crawler_jobs').select('count').limit(1);
        dbStatus = error ? 'error' : 'connected';
      } catch {
        dbStatus = 'error';
      }
    } else {
      dbStatus = 'not configured';
    }

    res.json({
      service: 'semly-crawler',
      version: '1.0.0',
      status: 'operational',
      database: dbStatus,
      timestamp: new Date().toISOString(),
      environment: process.env.NODE_ENV || 'development',
      features: {
        queueEnabled: !!process.env.QSTASH_TOKEN,
        maxPages: process.env.MAX_PAGES_PER_CRAWL || 50,
        maxConcurrentJobs: process.env.MAX_CONCURRENT_JOBS || 3,
      },
    });
  } catch (error) {
    console.error('Status check error:', error);
    res.status(500).json({
      service: 'semly-crawler',
      status: 'error',
      error: error instanceof Error ? error.message : 'Unknown error',
    });
  }
});

export default router;