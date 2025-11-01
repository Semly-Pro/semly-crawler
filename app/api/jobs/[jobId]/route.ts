import { NextRequest, NextResponse } from 'next/server';
import { CrawlerDB } from '@/lib/db/supabase';

// Get job details and pages
export async function GET(
  request: NextRequest,
  { params }: { params: { jobId: string } }
) {
  try {
    const { jobId } = params;
    const { searchParams } = new URL(request.url);
    const includePages = searchParams.get('includePages') === 'true';
    const limit = parseInt(searchParams.get('limit') || '100');
    const offset = parseInt(searchParams.get('offset') || '0');

    const db = new CrawlerDB();

    // Get job details
    const job = await db.getJob(jobId);
    if (!job) {
      return NextResponse.json(
        { error: 'Job not found' },
        { status: 404 }
      );
    }

    // Get job statistics
    const stats = await db.getJobStats(jobId);

    // Optionally get crawled pages
    let pages = [];
    if (includePages) {
      pages = await db.getCrawledPages(jobId, limit, offset);
    }

    return NextResponse.json({
      success: true,
      job,
      stats,
      pages
    });

  } catch (error: any) {
    console.error('Error fetching job:', error);
    return NextResponse.json(
      { error: error.message || 'Failed to fetch job' },
      { status: 500 }
    );
  }
}

// Update job status
export async function PATCH(
  request: NextRequest,
  { params }: { params: { jobId: string } }
) {
  try {
    const { jobId } = params;
    const body = await request.json();
    const { status, ...additionalData } = body;

    if (!status) {
      return NextResponse.json(
        { error: 'Status is required' },
        { status: 400 }
      );
    }

    const db = new CrawlerDB(true);
    const success = await db.updateJobStatus(jobId, status, additionalData);

    if (!success) {
      throw new Error('Failed to update job status');
    }

    return NextResponse.json({
      success: true,
      message: 'Job status updated'
    });

  } catch (error: any) {
    console.error('Error updating job:', error);
    return NextResponse.json(
      { error: error.message || 'Failed to update job' },
      { status: 500 }
    );
  }
}