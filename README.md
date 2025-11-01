# Semly Crawler Service

A high-performance, scalable web crawler service built with Node.js, Express, and TypeScript. Designed for SEO analysis, content extraction, and website monitoring.

## Performance Metrics

- **Speed**: 19.72 pages per second
- **Concurrency**: 10 simultaneous requests
- **Success Rate**: 100% (tested with 100 pages)
- **Average Response Time**: ~500ms per page
- **Memory Efficient**: ~240MB for 100 pages

## Features

### Data Extraction
- **SEO Data**: Title, meta description, keywords, canonical URLs
- **Headers**: H1-H6 tags extraction
- **Open Graph**: OG title, description, images
- **Content Metrics**: Word count, link count, image count
- **Performance**: Response time, page size, status codes
- **Structured Data**: JSON-LD schema markup extraction

### Technical Features
- Concurrent crawling with configurable parallelism
- Automatic retry mechanism
- User-agent rotation
- Response caching
- Supabase integration for data persistence
- RESTful API endpoints
- Real-time progress tracking
- Batch crawling support

## Quick Start

### Prerequisites
- Node.js 18+ installed
- Supabase account (optional, for database features)

### Installation

1. Clone the repository:
```bash
git clone https://github.com/Semly-Pro/semly-crawler.git
cd semly-crawler
```

2. Install dependencies:
```bash
npm install
```

3. Set up environment variables:
```bash
cp .env.local.example .env.local
```

Edit `.env.local` and add your Supabase credentials (optional):
```env
NEXT_PUBLIC_SUPABASE_URL=your_supabase_project_url
NEXT_PUBLIC_SUPABASE_ANON_KEY=your_supabase_anon_key
SUPABASE_SERVICE_KEY=your_supabase_service_key
```

4. Set up the database (if using Supabase):
- Go to your Supabase project SQL editor
- Run the SQL from `lib/db/schema.sql`

5. Start the development server:
```bash
npm run dev
```

Open [http://localhost:3000](http://localhost:3000) to access the UI.

## Usage

### Web UI
1. Navigate to http://localhost:3000
2. Choose between Single URL or Batch Crawl mode
3. Enter URLs to crawl
4. Click "Crawl" and view results

### API Endpoints

#### Single Page Crawl
```bash
curl -X POST http://localhost:3000/api/crawl \
  -H "Content-Type: application/json" \
  -d '{"url": "https://example.com"}'
```

#### Batch Crawl
```bash
curl -X PUT http://localhost:3000/api/crawl \
  -H "Content-Type: application/json" \
  -d '{
    "urls": ["https://example.com", "https://github.com"],
    "concurrency": 5
  }'
```

### Programmatic Usage

```typescript
import { crawlPage, crawlMultiplePages } from './lib/crawler/simple-crawler';

// Single page
const result = await crawlPage('https://example.com');

// Multiple pages
const results = await crawlMultiplePages(
  ['https://example.com', 'https://github.com'],
  5, // concurrency
  (url, index, total) => {
    console.log(`Progress: ${index}/${total}`);
  }
);
```

## Testing

Run the test scripts:

```bash
# Test basic crawler functionality
npx tsx scripts/test-crawler.ts

# Test API endpoints
npx tsx scripts/test-api.ts

# Test with 100 pages
npx tsx scripts/test-100-pages.ts
```

## Project Structure

```
semly-crawler/
├── app/
│   ├── api/
│   │   ├── crawl/         # Crawling endpoints
│   │   └── jobs/          # Job management endpoints
│   └── page.tsx           # Main UI
├── lib/
│   ├── crawler/
│   │   └── simple-crawler.ts  # Core crawler logic
│   └── db/
│       ├── supabase.ts    # Database client
│       └── schema.sql     # Database schema
├── scripts/
│   ├── test-crawler.ts    # Crawler tests
│   ├── test-api.ts        # API tests
│   └── test-100-pages.ts  # Scale testing
└── package.json
```

## Performance Optimization

### Current Performance
- 100 pages in 5 seconds
- ~20 pages/second
- 100% success rate

### To Scale to 1M Pages/Day:
1. Deploy multiple crawler instances
2. Use Redis queue for job distribution
3. Implement domain-based rate limiting
4. Enable response caching

## Deployment

### Deploy to Vercel

[![Deploy with Vercel](https://vercel.com/button)](https://vercel.com/new/clone?repository-url=https://github.com/Semly-Pro/semly-crawler)

### Deploy to Fly.io

```bash
fly launch
fly secrets set NEXT_PUBLIC_SUPABASE_URL=your_url
fly deploy
```

## Contributing

1. Fork the repository
2. Create your feature branch
3. Commit your changes
4. Push to the branch
5. Create a Pull Request

## License

MIT

## Support

For issues and questions, please open an issue on GitHub.
