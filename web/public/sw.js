/* Offline-first Service Worker for Gene Variant Identifier PWA (GVI-101 / GVI-208).
 * Caches same-origin static app shell assets only; never intercepts or transmits user data.
 */

const CACHE_NAME = "gvi-app-shell-v0.2.0";
// Populated at build time by vite.config.ts with all hashed /assets/* JS, CSS, and Worker chunks
const PRECACHE_ASSETS = [];
const APP_SHELL = [
  "/",
  "/index.html",
  "/manifest.webmanifest",
  "/icon.svg",
  "/icon-180.png",
  "/icon-192.png",
  "/icon-512.png",
  ...PRECACHE_ASSETS,
];

self.addEventListener("install", (event) => {
  event.waitUntil(
    caches.open(CACHE_NAME).then((cache) => cache.addAll(APP_SHELL)).catch(() => {}),
  );
});

self.addEventListener("activate", (event) => {
  event.waitUntil(
    caches
      .keys()
      .then((keys) =>
        Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k))),
      )
      .then(() => self.clients.claim()),
  );
});

self.addEventListener("fetch", (event) => {
  if (event.request.method !== "GET") return;
  const url = new URL(event.request.url);
  if (url.origin !== self.location.origin) return;

  // Network-first for HTML navigations so users receive updates while online,
  // falling back to cached app shell when offline.
  if (event.request.mode === "navigate") {
    event.respondWith(
      fetch(event.request)
        .then((resp) => {
          if (resp.ok && resp.type === "basic") {
            const clone = resp.clone();
            event.waitUntil(
              caches
                .open(CACHE_NAME)
                .then((cache) => cache.put(event.request, clone))
                .catch(() => {}),
            );
          }
          return resp;
        })
        .catch(() => caches.match("/index.html").then((r) => r ?? caches.match("/"))),
    );
    return;
  }

  // Cache-first for immutable hashed assets and icons.
  event.respondWith(
    caches.match(event.request).then((cached) => {
      if (cached) return cached;
      return fetch(event.request).then((resp) => {
        if (resp.ok && resp.type === "basic") {
          const clone = resp.clone();
          event.waitUntil(
            caches
              .open(CACHE_NAME)
              .then((cache) => cache.put(event.request, clone))
              .catch(() => {}),
          );
        }
        return resp;
      });
    }),
  );
});
