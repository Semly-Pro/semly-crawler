import { NextRequest, NextResponse } from 'next/server';
import { CrawlerDB } from '@/lib/db/supabase';

// Get all jobs or create a new job
export async function GET(request: NextRequest) {
  try {
    const db = new CrawlerDB();
    const jobs = await db.getRecentJobs(20);

    return NextResponse.json({
      success: true,
      jobs
    });

  } catch (error: any) {
    console.error('Error fetching jobs:', error);
    return NextResponse.json(
      { error: error.message || 'Failed to fetch jobs' },
      { status: 500 }
    );
  }
}

// Create a new job
export async function POST(request: NextRequest) {
  try {
    const body = await request.json();
    const {
      name,
      domains,
      maxPagesPerDomain = 100,
      maxDepth = 2,
      concurrentRequests = 5,
    } = body;

    if (!domains || !Array.isArray(domains) || domains.length === 0) {
      return NextResponse.json(
        { error: 'Domains array is required' },
        { status: 400 }
      );
    }

    const db = new CrawlerDB(true);
    const job = await db.createJob({
      name,
      domains,
      maxPagesPerDomain,
      maxDepth,
      concurrentRequests,
    });

    if (!job) {
      throw new Error('Failed to create job');
    }

    return NextResponse.json({
      success: true,
      job
    });

  } catch (error: any) {
    console.error('Error creating job:', error);
    return NextResponse.json(
      { error: error.message || 'Failed to create job' },
      { status: 500 }
    );
  }
}