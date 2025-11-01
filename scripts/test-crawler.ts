import { crawlPage, crawlMultiplePages } from '../lib/crawler/simple-crawler';

const testUrls = [
  'https://example.com',
  'https://www.wikipedia.org',
  'https://news.ycombinator.com',
  'https://www.github.com',
  'https://www.stackoverflow.com',
];

async function testSingleCrawl() {
  console.log('=== Testing Single Page Crawl ===\n');

  const url = 'https://example.com';
  console.log(`Crawling: ${url}`);

  const result = await crawlPage(url);

  if (result.success && result.data) {
    console.log('✅ Success!');
    console.log('Title:', result.data.title);
    console.log('Description:', result.data.metaDescription);
    console.log('Word Count:', result.data.wordCount);
    console.log('Links:', result.data.linkCount);
    console.log('Images:', result.data.imageCount);
    console.log('Response Time:', result.data.responseTime, 'ms');
    console.log('Status Code:', result.data.statusCode);
    console.log('H1 Tags:', result.data.h1);
  } else {
    console.log('❌ Failed:', result.error);
  }
}

async function testMultipleCrawl() {
  console.log('\n=== Testing Multiple Pages Crawl ===\n');

  const results = await crawlMultiplePages(
    testUrls,
    3, // 3 concurrent requests
    (url, index, total) => {
      console.log(`[${index}/${total}] Completed: ${url}`);
    }
  );

  console.log('\n=== Summary ===');
  console.log(`Total URLs: ${results.length}`);
  console.log(`Successful: ${results.filter(r => r.success).length}`);
  console.log(`Failed: ${results.filter(r => !r.success).length}`);

  console.log('\n=== Detailed Results ===');
  for (const result of results) {
    if (result.success && result.data) {
      console.log(`\n✅ ${result.url}`);
      console.log(`   Title: ${result.data.title}`);
      console.log(`   Words: ${result.data.wordCount}`);
      console.log(`   Links: ${result.data.linkCount}`);
      console.log(`   Response: ${result.data.responseTime}ms`);
    } else {
      console.log(`\n❌ ${result.url}`);
      console.log(`   Error: ${result.error}`);
    }
  }
}

async function main() {
  try {
    await testSingleCrawl();
    await testMultipleCrawl();
  } catch (error) {
    console.error('Test failed:', error);
  }
}

main();