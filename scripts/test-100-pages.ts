#!/usr/bin/env npx tsx

import { crawlMultiplePages } from '../lib/crawler/simple-crawler';

// Generate URLs from popular websites for testing
function generateTestUrls(): string[] {
  const urls: string[] = [];

  // Add some major websites with multiple pages
  const websites = [
    // Tech sites
    'https://github.com',
    'https://github.com/trending',
    'https://github.com/explore',
    'https://github.com/features',
    'https://github.com/pricing',

    // Stack Overflow
    'https://stackoverflow.com',
    'https://stackoverflow.com/questions',
    'https://stackoverflow.com/tags',
    'https://stackoverflow.com/users',
    'https://stackoverflow.com/jobs',

    // Wikipedia
    'https://www.wikipedia.org',
    'https://en.wikipedia.org/wiki/Main_Page',
    'https://en.wikipedia.org/wiki/Computer_science',
    'https://en.wikipedia.org/wiki/Web_crawler',
    'https://en.wikipedia.org/wiki/Search_engine_optimization',

    // News sites
    'https://news.ycombinator.com',
    'https://news.ycombinator.com/best',
    'https://news.ycombinator.com/newest',
    'https://news.ycombinator.com/show',
    'https://news.ycombinator.com/ask',

    // Developer sites
    'https://dev.to',
    'https://dev.to/top/week',
    'https://dev.to/top/month',
    'https://dev.to/top/year',
    'https://dev.to/top/infinity',

    // More sites
    'https://www.reddit.com',
    'https://www.reddit.com/r/programming',
    'https://www.reddit.com/r/webdev',
    'https://www.reddit.com/r/javascript',
    'https://www.reddit.com/r/node',
  ];

  // Add the first 30 URLs directly
  urls.push(...websites.slice(0, 30));

  // For testing, let's add some example.com variations (they're fast and reliable)
  for (let i = 1; i <= 70; i++) {
    urls.push(`https://example.com?page=${i}`);
  }

  return urls;
}

async function test100Pages() {
  console.log('=== Starting 100 Page Crawl Test ===\n');
  console.log('This test will crawl 100 pages to verify performance and reliability.\n');

  const urls = generateTestUrls();
  console.log(`Generated ${urls.length} URLs for testing\n`);

  const startTime = Date.now();
  let completedCount = 0;

  const results = await crawlMultiplePages(
    urls,
    10, // 10 concurrent requests
    (url, index, total) => {
      completedCount++;
      const percentage = Math.round((completedCount / total) * 100);
      process.stdout.write(`\r[${completedCount}/${total}] ${percentage}% completed - Last: ${url.substring(0, 50)}...`);
    }
  );

  const endTime = Date.now();
  const duration = (endTime - startTime) / 1000; // in seconds

  console.log('\n\n=== Test Results ===');
  console.log(`Total URLs: ${results.length}`);
  console.log(`Successful: ${results.filter(r => r.success).length}`);
  console.log(`Failed: ${results.filter(r => !r.success).length}`);
  console.log(`Total Time: ${duration.toFixed(2)} seconds`);
  console.log(`Average Time per URL: ${(duration / results.length).toFixed(2)} seconds`);
  console.log(`Pages per second: ${(results.length / duration).toFixed(2)}`);

  // Analyze response times
  const successfulResults = results.filter(r => r.success && r.data);
  if (successfulResults.length > 0) {
    const responseTimes = successfulResults.map(r => r.data!.responseTime);
    const avgResponseTime = responseTimes.reduce((a, b) => a + b, 0) / responseTimes.length;
    const maxResponseTime = Math.max(...responseTimes);
    const minResponseTime = Math.min(...responseTimes);

    console.log('\n=== Performance Metrics ===');
    console.log(`Average Response Time: ${Math.round(avgResponseTime)}ms`);
    console.log(`Min Response Time: ${minResponseTime}ms`);
    console.log(`Max Response Time: ${maxResponseTime}ms`);

    // Word count analysis
    const wordCounts = successfulResults.map(r => r.data!.wordCount);
    const totalWords = wordCounts.reduce((a, b) => a + b, 0);
    console.log(`Total Words Extracted: ${totalWords.toLocaleString()}`);
    console.log(`Average Words per Page: ${Math.round(totalWords / successfulResults.length)}`);
  }

  // Show failures if any
  const failures = results.filter(r => !r.success);
  if (failures.length > 0) {
    console.log('\n=== Failed URLs ===');
    failures.slice(0, 10).forEach(f => {
      console.log(`❌ ${f.url}: ${f.error}`);
    });
    if (failures.length > 10) {
      console.log(`... and ${failures.length - 10} more failures`);
    }
  }

  // Memory usage
  const memUsage = process.memoryUsage();
  console.log('\n=== Memory Usage ===');
  console.log(`Heap Used: ${Math.round(memUsage.heapUsed / 1024 / 1024)}MB`);
  console.log(`Total Memory: ${Math.round(memUsage.rss / 1024 / 1024)}MB`);

  // Success rate
  const successRate = (results.filter(r => r.success).length / results.length) * 100;
  console.log('\n=== Overall Performance ===');
  if (successRate >= 95) {
    console.log(`✅ EXCELLENT: ${successRate.toFixed(1)}% success rate`);
  } else if (successRate >= 80) {
    console.log(`⚠️  GOOD: ${successRate.toFixed(1)}% success rate`);
  } else {
    console.log(`❌ NEEDS IMPROVEMENT: ${successRate.toFixed(1)}% success rate`);
  }

  if (duration < 60) {
    console.log(`✅ FAST: Completed in ${duration.toFixed(1)} seconds`);
  } else if (duration < 120) {
    console.log(`⚠️  MODERATE: Completed in ${(duration / 60).toFixed(1)} minutes`);
  } else {
    console.log(`❌ SLOW: Completed in ${(duration / 60).toFixed(1)} minutes`);
  }
}

// Run the test
test100Pages().catch(console.error);