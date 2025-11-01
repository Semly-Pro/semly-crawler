#!/usr/bin/env npx tsx

const API_BASE = 'http://localhost:3001/api';

async function testSingleCrawl() {
  console.log('=== Testing Single URL Crawl API ===\n');

  const response = await fetch(`${API_BASE}/crawl`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      url: 'https://example.com',
      saveToDb: false
    })
  });

  const data = await response.json();

  if (data.success && data.result) {
    console.log('✅ API Test Successful!');
    console.log('URL:', data.result.url);
    console.log('Title:', data.result.data?.title);
    console.log('Word Count:', data.result.data?.wordCount);
    console.log('Response Time:', data.result.data?.responseTime, 'ms');
  } else {
    console.log('❌ API Test Failed:', data.error);
  }
}

async function testBatchCrawl() {
  console.log('\n=== Testing Batch Crawl API ===\n');

  const response = await fetch(`${API_BASE}/crawl`, {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      urls: [
        'https://example.com',
        'https://www.wikipedia.org',
        'https://github.com'
      ],
      concurrency: 3,
      createJob: false
    })
  });

  const data = await response.json();

  if (data.success && data.summary) {
    console.log('✅ Batch API Test Successful!');
    console.log('Total URLs:', data.summary.total);
    console.log('Successful:', data.summary.successful);
    console.log('Failed:', data.summary.failed);
    console.log('Avg Response Time:', Math.round(data.summary.averageResponseTime), 'ms');
  } else {
    console.log('❌ Batch API Test Failed:', data.error);
  }
}

async function main() {
  try {
    await testSingleCrawl();
    await testBatchCrawl();
    console.log('\n✅ All API tests completed!');
  } catch (error) {
    console.error('❌ Test failed:', error);
  }
}

main();