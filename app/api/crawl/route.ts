import { NextRequest, NextResponse } from 'next/server';
import { crawlPage, crawlMultiplePages } from '@/lib/crawler/simple-crawler';
import { CrawlerDB } from '@/lib/db/supabase';

// Single page crawl
export async function POST(request: NextRequest) {
  try {
    const body = await request.json();
    const { url, saveToDb, jobId } = body;

    if (!url) {
      return NextResponse.json(
        { error: 'URL is required' },
        { status: 400 }
      );
    }

    // Crawl the page
    const result = await crawlPage(url);

    // Save to database if requested
    if (saveToDb && jobId) {
      try {
        const db = new CrawlerDB(true); // Use admin client for server-side
        await db.saveCrawledPage(jobId, result);
      } catch (dbError) {
        console.error('Database save error:', dbError);
        // Continue even if DB save fails
      }
    }

    return NextResponse.json({
      success: true,
      result
    });

  } catch (error: any) {
    console.error('Crawl error:', error);
    return NextResponse.json(
      { error: error.message || 'Failed to crawl URL' },
      { status: 500 }
    );
  }
}

// Batch crawl
export async function PUT(request: NextRequest) {
  try {
    const body = await request.json();
    const { urls, concurrency = 5, createJob = false, jobName } = body;

    if (!urls || !Array.isArray(urls) || urls.length === 0) {
      return NextResponse.json(
        { error: 'URLs array is required' },
        { status: 400 }
      );
    }

    let jobId: string | undefined;

    // Create a job if requested
    if (createJob) {
      try {
        const db = new CrawlerDB(true);
        const domains = [...new Set(urls.map(url => new URL(url).hostname))];
        const job = await db.createJob({
          name: jobName || `Crawl ${domains.length} domains`,
          domains,
          maxPagesPerDomain: Math.ceil(urls.length / domains.length),
          concurrentRequests: concurrency,
        });

        if (job) {
          jobId = job.id;
          await db.updateJobStatus(jobId, 'running');
        }
      } catch (dbError) {
        console.error('Job creation error:', dbError);
      }
    }

    // Crawl pages
    const results = await crawlMultiplePages(
      urls,
      concurrency,
      async (url, index, total) => {
        console.log(`[${index}/${total}] Completed: ${url}`);

        // Save to database if we have a job
        if (jobId) {
          try {
            const db = new CrawlerDB(true);
            const result = results.find(r => r.url === url);
            if (result) {
              await db.saveCrawledPage(jobId, result);
            }
          } catch (dbError) {
            console.error('Failed to save page:', dbError);
          }
        }
      }
    );

    // Update job status if created
    if (jobId) {
      try {
        const db = new CrawlerDB(true);
        await db.updateJobStatus(jobId, 'completed');
      } catch (dbError) {
        console.error('Job update error:', dbError);
      }
    }

    // Calculate summary
    const summary = {
      total: results.length,
      successful: results.filter(r => r.success).length,
      failed: results.filter(r => !r.success).length,
      averageResponseTime: results
        .filter(r => r.success && r.data)
        .reduce((sum, r) => sum + (r.data?.responseTime || 0), 0) /
        results.filter(r => r.success).length || 0,
    };

    return NextResponse.json({
      success: true,
      jobId,
      summary,
      results
    });

  } catch (error: any) {
    console.error('Batch crawl error:', error);
    return NextResponse.json(
      { error: error.message || 'Failed to crawl URLs' },
      { status: 500 }
    );
  }
}