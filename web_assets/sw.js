// Minimal Service Worker enabling PWA installability without caching authenticated API endpoints
self.addEventListener('install', (event) => {
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  event.waitUntil(self.clients.claim());
});

self.addEventListener('fetch', (event) => {
  // Pure network passthrough (prevents stale state or cached SSE streams)
  return;
});
