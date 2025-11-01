'use client';

import { useState } from 'react';

interface CrawlResult {
  url: string;
  success: boolean;
  error?: string;
  data?: any;
}

export default function Home() {
  const [url, setUrl] = useState('');
  const [urls, setUrls] = useState('');
  const [loading, setLoading] = useState(false);
  const [result, setResult] = useState<any>(null);
  const [mode, setMode] = useState<'single' | 'batch'>('single');

  const handleSingleCrawl = async () => {
    if (!url) return;

    setLoading(true);
    setResult(null);

    try {
      const response = await fetch('/api/crawl', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ url, saveToDb: false }),
      });

      const data = await response.json();
      setResult(data);
    } catch (error) {
      setResult({ error: 'Failed to crawl URL' });
    } finally {
      setLoading(false);
    }
  };

  const handleBatchCrawl = async () => {
    if (!urls) return;

    const urlList = urls.split('\n').filter(u => u.trim());
    if (urlList.length === 0) return;

    setLoading(true);
    setResult(null);

    try {
      const response = await fetch('/api/crawl', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          urls: urlList,
          concurrency: 3,
          createJob: false,
        }),
      });

      const data = await response.json();
      setResult(data);
    } catch (error) {
      setResult({ error: 'Failed to crawl URLs' });
    } finally {
      setLoading(false);
    }
  };

  return (
    <main className="min-h-screen p-8 max-w-6xl mx-auto">
      <div className="mb-8">
        <h1 className="text-4xl font-bold mb-2">Web Crawler</h1>
        <p className="text-gray-600">Extract SEO and content data from any website</p>
      </div>

      {/* Mode Selector */}
      <div className="flex gap-4 mb-6">
        <button
          onClick={() => setMode('single')}
          className={`px-4 py-2 rounded-lg font-medium transition-colors ${
            mode === 'single'
              ? 'bg-blue-500 text-white'
              : 'bg-gray-200 text-gray-700 hover:bg-gray-300'
          }`}
        >
          Single URL
        </button>
        <button
          onClick={() => setMode('batch')}
          className={`px-4 py-2 rounded-lg font-medium transition-colors ${
            mode === 'batch'
              ? 'bg-blue-500 text-white'
              : 'bg-gray-200 text-gray-700 hover:bg-gray-300'
          }`}
        >
          Batch Crawl
        </button>
      </div>

      {/* Input Section */}
      <div className="bg-white p-6 rounded-lg shadow-md mb-6">
        {mode === 'single' ? (
          <div>
            <label className="block text-sm font-medium text-gray-700 mb-2">
              Enter URL to crawl
            </label>
            <div className="flex gap-4">
              <input
                type="url"
                value={url}
                onChange={(e) => setUrl(e.target.value)}
                placeholder="https://example.com"
                className="flex-1 px-4 py-2 border border-gray-300 rounded-lg focus:ring-2 focus:ring-blue-500 focus:border-blue-500 outline-none"
                disabled={loading}
              />
              <button
                onClick={handleSingleCrawl}
                disabled={loading || !url}
                className="px-6 py-2 bg-blue-500 text-white rounded-lg hover:bg-blue-600 disabled:bg-gray-400 disabled:cursor-not-allowed transition-colors"
              >
                {loading ? 'Crawling...' : 'Crawl'}
              </button>
            </div>
          </div>
        ) : (
          <div>
            <label className="block text-sm font-medium text-gray-700 mb-2">
              Enter URLs (one per line)
            </label>
            <textarea
              value={urls}
              onChange={(e) => setUrls(e.target.value)}
              placeholder="https://example.com\nhttps://github.com\nhttps://stackoverflow.com"
              rows={5}
              className="w-full px-4 py-2 border border-gray-300 rounded-lg focus:ring-2 focus:ring-blue-500 focus:border-blue-500 outline-none mb-4"
              disabled={loading}
            />
            <button
              onClick={handleBatchCrawl}
              disabled={loading || !urls}
              className="px-6 py-2 bg-blue-500 text-white rounded-lg hover:bg-blue-600 disabled:bg-gray-400 disabled:cursor-not-allowed transition-colors"
            >
              {loading ? 'Crawling...' : 'Crawl All'}
            </button>
          </div>
        )}
      </div>

      {/* Results Section */}
      {result && (
        <div className="bg-white p-6 rounded-lg shadow-md">
          <h2 className="text-2xl font-bold mb-4">Results</h2>

          {result.error ? (
            <div className="p-4 bg-red-50 border border-red-200 rounded-lg text-red-700">
              Error: {result.error}
            </div>
          ) : mode === 'single' && result.result ? (
            <SingleResultDisplay result={result.result} />
          ) : mode === 'batch' && result.summary ? (
            <BatchResultDisplay data={result} />
          ) : null}
        </div>
      )}
    </main>
  );
}

function SingleResultDisplay({ result }: { result: CrawlResult }) {
  if (!result.success || !result.data) {
    return (
      <div className="p-4 bg-red-50 border border-red-200 rounded-lg text-red-700">
        Failed to crawl: {result.error || 'Unknown error'}
      </div>
    );
  }

  const { data } = result;

  return (
    <div className="space-y-4">
      {/* Basic Info */}
      <div className="border-b pb-4">
        <h3 className="font-semibold text-lg mb-2">Basic Information</h3>
        <div className="grid grid-cols-2 gap-4 text-sm">
          <div>
            <span className="font-medium">Title:</span> {data.title || 'N/A'}
          </div>
          <div>
            <span className="font-medium">Status:</span>{' '}
            <span className={`px-2 py-1 rounded text-xs font-medium ${
              data.statusCode === 200 ? 'bg-green-100 text-green-700' : 'bg-yellow-100 text-yellow-700'
            }`}>
              {data.statusCode}
            </span>
          </div>
          <div>
            <span className="font-medium">Response Time:</span> {data.responseTime}ms
          </div>
          <div>
            <span className="font-medium">Page Size:</span> {(data.responseSize / 1024).toFixed(2)}KB
          </div>
        </div>
      </div>

      {/* SEO Data */}
      <div className="border-b pb-4">
        <h3 className="font-semibold text-lg mb-2">SEO Data</h3>
        <div className="space-y-2 text-sm">
          <div>
            <span className="font-medium">Meta Description:</span>{' '}
            {data.metaDescription || 'Not found'}
          </div>
          <div>
            <span className="font-medium">Canonical URL:</span>{' '}
            {data.canonical || 'Not specified'}
          </div>
          <div>
            <span className="font-medium">H1 Tags ({data.h1.length}):</span>{' '}
            {data.h1.join(', ') || 'None'}
          </div>
        </div>
      </div>

      {/* Content Metrics */}
      <div className="border-b pb-4">
        <h3 className="font-semibold text-lg mb-2">Content Metrics</h3>
        <div className="grid grid-cols-3 gap-4 text-sm">
          <div className="text-center">
            <div className="text-2xl font-bold text-blue-500">{data.wordCount}</div>
            <div className="text-gray-600">Words</div>
          </div>
          <div className="text-center">
            <div className="text-2xl font-bold text-green-500">{data.linkCount}</div>
            <div className="text-gray-600">Links</div>
          </div>
          <div className="text-center">
            <div className="text-2xl font-bold text-purple-500">{data.imageCount}</div>
            <div className="text-gray-600">Images</div>
          </div>
        </div>
      </div>

      {/* Structured Data */}
      {data.schemaMarkup && data.schemaMarkup.length > 0 && (
        <div>
          <h3 className="font-semibold text-lg mb-2">
            Structured Data ({data.schemaMarkup.length} schemas found)
          </h3>
          <pre className="bg-gray-100 p-3 rounded text-xs overflow-x-auto">
            {JSON.stringify(data.schemaMarkup, null, 2)}
          </pre>
        </div>
      )}
    </div>
  );
}

function BatchResultDisplay({ data }: { data: any }) {
  const { summary, results } = data;

  return (
    <div className="space-y-4">
      {/* Summary */}
      <div className="bg-blue-50 p-4 rounded-lg">
        <h3 className="font-semibold text-lg mb-2">Summary</h3>
        <div className="grid grid-cols-4 gap-4 text-sm">
          <div>
            <span className="font-medium">Total:</span> {summary.total}
          </div>
          <div>
            <span className="font-medium text-green-600">Successful:</span> {summary.successful}
          </div>
          <div>
            <span className="font-medium text-red-600">Failed:</span> {summary.failed}
          </div>
          <div>
            <span className="font-medium">Avg Response:</span>{' '}
            {Math.round(summary.averageResponseTime)}ms
          </div>
        </div>
      </div>

      {/* Individual Results */}
      <div>
        <h3 className="font-semibold text-lg mb-2">Individual Results</h3>
        <div className="space-y-2">
          {results.map((result: CrawlResult, index: number) => (
            <div
              key={index}
              className={`p-3 rounded-lg border ${
                result.success ? 'bg-green-50 border-green-200' : 'bg-red-50 border-red-200'
              }`}
            >
              <div className="flex justify-between items-start">
                <div className="flex-1">
                  <div className="font-medium text-sm">{result.url}</div>
                  {result.success && result.data ? (
                    <div className="text-xs text-gray-600 mt-1">
                      {result.data.title || 'No title'} • {result.data.wordCount} words •{' '}
                      {result.data.responseTime}ms
                    </div>
                  ) : (
                    <div className="text-xs text-red-600 mt-1">{result.error}</div>
                  )}
                </div>
                <span
                  className={`px-2 py-1 rounded text-xs font-medium ${
                    result.success
                      ? 'bg-green-100 text-green-700'
                      : 'bg-red-100 text-red-700'
                  }`}
                >
                  {result.success ? 'Success' : 'Failed'}
                </span>
              </div>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
