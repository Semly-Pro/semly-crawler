import axios from 'axios';
import * as cheerio from 'cheerio';

export interface CrawlResult {
  url: string;
  success: boolean;
  error?: string;
  data?: {
    // Basic Info
    title: string | null;
    metaDescription: string | null;
    metaKeywords: string | null;

    // Headers
    h1: string[];
    h2: string[];

    // SEO
    canonical: string | null;
    robots: string | null;

    // Open Graph
    ogTitle: string | null;
    ogDescription: string | null;
    ogImage: string | null;

    // Content Metrics
    wordCount: number;
    linkCount: number;
    imageCount: number;

    // Technical
    responseTime: number;
    responseSize: number;
    contentType: string | null;
    statusCode: number;

    // Structured Data
    schemaMarkup: any[];
  };
}

export async function crawlPage(url: string): Promise<CrawlResult> {
  const startTime = Date.now();

  try {
    // Validate URL
    new URL(url);

    // Fetch the page
    const response = await axios.get(url, {
      timeout: 30000, // 30 seconds timeout
      maxRedirects: 5,
      headers: {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.5',
        'Accept-Encoding': 'gzip, deflate',
        'Cache-Control': 'no-cache',
        'Pragma': 'no-cache',
      },
      validateStatus: (status) => status < 500, // Accept 4xx errors
    });

    const responseTime = Date.now() - startTime;
    const $ = cheerio.load(response.data);

    // Extract all data points
    const data = {
      // Basic Info
      title: $('title').first().text().trim() || null,
      metaDescription: $('meta[name="description"]').attr('content')?.trim() || null,
      metaKeywords: $('meta[name="keywords"]').attr('content')?.trim() || null,

      // Headers
      h1: $('h1').map((_, el) => $(el).text().trim()).get().filter(Boolean),
      h2: $('h2').map((_, el) => $(el).text().trim()).get().filter(Boolean),

      // SEO
      canonical: $('link[rel="canonical"]').attr('href') || null,
      robots: $('meta[name="robots"]').attr('content') || null,

      // Open Graph
      ogTitle: $('meta[property="og:title"]').attr('content') || null,
      ogDescription: $('meta[property="og:description"]').attr('content') || null,
      ogImage: $('meta[property="og:image"]').attr('content') || null,

      // Content Metrics
      wordCount: $('body').text().split(/\s+/).filter(Boolean).length,
      linkCount: $('a[href]').length,
      imageCount: $('img').length,

      // Technical
      responseTime,
      responseSize: JSON.stringify(response.data).length,
      contentType: response.headers['content-type'] || null,
      statusCode: response.status,

      // Structured Data
      schemaMarkup: extractSchemaMarkup($),
    };

    return {
      url,
      success: true,
      data,
    };

  } catch (error: any) {
    return {
      url,
      success: false,
      error: error.message || 'Unknown error occurred',
    };
  }
}

function extractSchemaMarkup($: cheerio.CheerioAPI): any[] {
  const schemas: any[] = [];

  // Find all JSON-LD scripts
  $('script[type="application/ld+json"]').each((_, element) => {
    try {
      const content = $(element).html();
      if (content) {
        const parsed = JSON.parse(content);
        schemas.push(parsed);
      }
    } catch (e) {
      // Invalid JSON, skip
    }
  });

  return schemas;
}

// Batch crawl function
export async function crawlMultiplePages(
  urls: string[],
  concurrency: number = 5,
  onProgress?: (url: string, index: number, total: number) => void
): Promise<CrawlResult[]> {
  const results: CrawlResult[] = [];
  const queue = [...urls];
  const inProgress = new Map<string, Promise<CrawlResult>>();

  while (queue.length > 0 || inProgress.size > 0) {
    // Start new crawls up to concurrency limit
    while (inProgress.size < concurrency && queue.length > 0) {
      const url = queue.shift()!;
      const crawlPromise = crawlPage(url).then(result => {
        inProgress.delete(url);
        const index = urls.indexOf(url);
        onProgress?.(url, index + 1, urls.length);
        return result;
      });
      inProgress.set(url, crawlPromise);
    }

    // Wait for at least one to complete
    if (inProgress.size > 0) {
      const result = await Promise.race(inProgress.values());
      results.push(result);
    }
  }

  return results;
}