/**
 * Web Crawler Engine
 * High-performance web crawler that extracts SEO and content data
 */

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
    h3: string[];
    h4: string[];
    h5: string[];
    h6: string[];

    // SEO
    canonical: string | null;
    robots: string | null;
    lang: string | null;
    alternate: Array<{ lang: string; url: string }>;

    // Open Graph
    ogTitle: string | null;
    ogDescription: string | null;
    ogImage: string | null;
    ogUrl: string | null;
    ogType: string | null;

    // Twitter Card
    twitterCard: string | null;
    twitterTitle: string | null;
    twitterDescription: string | null;
    twitterImage: string | null;

    // Content Metrics
    wordCount: number;
    textLength: number;
    linkCount: number;
    internalLinkCount: number;
    externalLinkCount: number;
    imageCount: number;

    // Links
    links: {
      internal: Array<{ url: string; text: string; rel: string | null }>;
      external: Array<{ url: string; text: string; rel: string | null }>;
    };

    // Images
    images: Array<{
      src: string;
      alt: string | null;
      title: string | null;
    }>;

    // Technical
    responseTime: number;
    responseSize: number;
    contentType: string | null;
    statusCode: number;
    redirects: string[];

    // Structured Data
    schemaMarkup: any[];

    // Content
    textContent: string;
    htmlContent: string;
  };
}

export class CrawlerEngine {
  private userAgent = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 Semly-Crawler/1.0';
  private timeout = 30000;
  private maxRedirects = 5;

  async crawlPage(url: string): Promise<CrawlResult> {
    const startTime = Date.now();
    const redirects: string[] = [];

    try {
      // Validate URL
      new URL(url);

      // Fetch the page
      const response = await axios.get(url, {
        timeout: this.timeout,
        maxRedirects: this.maxRedirects,
        headers: {
          'User-Agent': this.userAgent,
          'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
          'Accept-Language': 'en-US,en;q=0.5',
          'Accept-Encoding': 'gzip, deflate, br',
          'Cache-Control': 'no-cache',
          'Pragma': 'no-cache',
        },
        validateStatus: (status) => status < 500,
      });

      const responseTime = Date.now() - startTime;
      const $ = cheerio.load(response.data);
      const baseUrl = new URL(url);

      // Extract all data
      const data = {
        // Basic Info
        title: this.extractTitle($),
        metaDescription: this.extractMetaTag($, 'description'),
        metaKeywords: this.extractMetaTag($, 'keywords'),

        // Headers
        h1: this.extractHeaders($, 'h1'),
        h2: this.extractHeaders($, 'h2'),
        h3: this.extractHeaders($, 'h3'),
        h4: this.extractHeaders($, 'h4'),
        h5: this.extractHeaders($, 'h5'),
        h6: this.extractHeaders($, 'h6'),

        // SEO
        canonical: this.extractCanonical($),
        robots: this.extractMetaTag($, 'robots'),
        lang: this.extractLanguage($),
        alternate: this.extractAlternateLinks($),

        // Open Graph
        ogTitle: this.extractMetaProperty($, 'og:title'),
        ogDescription: this.extractMetaProperty($, 'og:description'),
        ogImage: this.extractMetaProperty($, 'og:image'),
        ogUrl: this.extractMetaProperty($, 'og:url'),
        ogType: this.extractMetaProperty($, 'og:type'),

        // Twitter Card
        twitterCard: this.extractMetaName($, 'twitter:card'),
        twitterTitle: this.extractMetaName($, 'twitter:title'),
        twitterDescription: this.extractMetaName($, 'twitter:description'),
        twitterImage: this.extractMetaName($, 'twitter:image'),

        // Content Metrics & Links
        ...this.extractContentMetrics($, baseUrl),

        // Images
        images: this.extractImages($, baseUrl),

        // Technical
        responseTime,
        responseSize: JSON.stringify(response.data).length,
        contentType: response.headers['content-type'] || null,
        statusCode: response.status,
        redirects,

        // Structured Data
        schemaMarkup: this.extractSchemaMarkup($),

        // Content
        textContent: this.extractTextContent($),
        htmlContent: response.data,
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

  private extractTitle($: cheerio.CheerioAPI): string | null {
    return $('title').first().text().trim() || null;
  }

  private extractMetaTag($: cheerio.CheerioAPI, name: string): string | null {
    return $(`meta[name="${name}"]`).attr('content')?.trim() || null;
  }

  private extractMetaProperty($: cheerio.CheerioAPI, property: string): string | null {
    return $(`meta[property="${property}"]`).attr('content')?.trim() || null;
  }

  private extractMetaName($: cheerio.CheerioAPI, name: string): string | null {
    return $(`meta[name="${name}"]`).attr('content')?.trim() || null;
  }

  private extractHeaders($: cheerio.CheerioAPI, tag: string): string[] {
    return $(tag)
      .map((_, el) => $(el).text().trim())
      .get()
      .filter(Boolean);
  }

  private extractCanonical($: cheerio.CheerioAPI): string | null {
    return $('link[rel="canonical"]').attr('href') || null;
  }

  private extractLanguage($: cheerio.CheerioAPI): string | null {
    return $('html').attr('lang') || null;
  }

  private extractAlternateLinks($: cheerio.CheerioAPI): Array<{ lang: string; url: string }> {
    const alternates: Array<{ lang: string; url: string }> = [];
    $('link[rel="alternate"][hreflang]').each((_, el) => {
      const lang = $(el).attr('hreflang');
      const url = $(el).attr('href');
      if (lang && url) {
        alternates.push({ lang, url });
      }
    });
    return alternates;
  }

  private extractContentMetrics($: cheerio.CheerioAPI, baseUrl: URL) {
    const links = {
      internal: [] as Array<{ url: string; text: string; rel: string | null }>,
      external: [] as Array<{ url: string; text: string; rel: string | null }>,
    };

    let internalLinkCount = 0;
    let externalLinkCount = 0;

    $('a[href]').each((_, el) => {
      const href = $(el).attr('href');
      const text = $(el).text().trim();
      const rel = $(el).attr('rel') || null;

      if (href) {
        try {
          const linkUrl = new URL(href, baseUrl);
          const linkData = { url: linkUrl.href, text, rel };

          if (linkUrl.hostname === baseUrl.hostname) {
            links.internal.push(linkData);
            internalLinkCount++;
          } else {
            links.external.push(linkData);
            externalLinkCount++;
          }
        } catch {
          // Invalid URL, skip
        }
      }
    });

    const textContent = $('body').text();
    const words = textContent.split(/\s+/).filter(Boolean);

    return {
      wordCount: words.length,
      textLength: textContent.length,
      linkCount: internalLinkCount + externalLinkCount,
      internalLinkCount,
      externalLinkCount,
      imageCount: $('img').length,
      links,
    };
  }

  private extractImages($: cheerio.CheerioAPI, baseUrl: URL): Array<{ src: string; alt: string | null; title: string | null }> {
    const images: Array<{ src: string; alt: string | null; title: string | null }> = [];

    $('img').each((_, el) => {
      const src = $(el).attr('src');
      if (src) {
        try {
          const imgUrl = new URL(src, baseUrl);
          images.push({
            src: imgUrl.href,
            alt: $(el).attr('alt') || null,
            title: $(el).attr('title') || null,
          });
        } catch {
          // Invalid URL, use as is
          images.push({
            src,
            alt: $(el).attr('alt') || null,
            title: $(el).attr('title') || null,
          });
        }
      }
    });

    return images;
  }

  private extractSchemaMarkup($: cheerio.CheerioAPI): any[] {
    const schemas: any[] = [];

    $('script[type="application/ld+json"]').each((_, element) => {
      try {
        const content = $(element).html();
        if (content) {
          const parsed = JSON.parse(content);
          schemas.push(parsed);
        }
      } catch {
        // Invalid JSON, skip
      }
    });

    return schemas;
  }

  private extractTextContent($: cheerio.CheerioAPI): string {
    // Remove script and style elements
    $('script, style').remove();
    return $('body').text().replace(/\s+/g, ' ').trim();
  }
}

// Batch crawling with concurrency control
export async function crawlMultiplePages(
  urls: string[],
  concurrency: number = 5,
  onProgress?: (url: string, index: number, total: number) => void
): Promise<CrawlResult[]> {
  const crawler = new CrawlerEngine();
  const results: CrawlResult[] = [];
  const queue = [...urls];
  const inProgress = new Map<string, Promise<CrawlResult>>();

  while (queue.length > 0 || inProgress.size > 0) {
    // Start new crawls up to concurrency limit
    while (inProgress.size < concurrency && queue.length > 0) {
      const url = queue.shift()!;
      const crawlPromise = crawler.crawlPage(url).then(result => {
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