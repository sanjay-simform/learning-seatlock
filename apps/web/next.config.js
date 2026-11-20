//@ts-check

// Telemetry ingest (Go, :3005) sets no CORS headers, so the browser posts same-origin to
// /telemetry/* and Next proxies it (also forwards the client IP via X-Forwarded-For).
const TELEMETRY_URL = process.env['TELEMETRY_URL'] ?? 'http://127.0.0.1:3005';

/** @type {import('next').NextConfig} */
const nextConfig = {
  async rewrites() {
    return [{ source: '/telemetry/:path*', destination: `${TELEMETRY_URL}/v1/:path*` }];
  },
};

module.exports = nextConfig;
