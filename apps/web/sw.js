const CACHE_NAME = "pension-data-web-ba59283ab672";
const OFFLINE_MARKER = "X-Pension-Data-Offline";
const MUTABLE_DATA_PREFIX = "/data/";
const MUTABLE_CONFIG_PREFIX = "/config/";
const MUTABLE_ARTIFACT_ROOTS = ["/artifacts", "/review/evidence"];

const CORE_ASSETS = [
  "./",
  "./index.html",
  "./tokens.css",
  "./components.css",
  "./styles.css",
  "./app.js",
  "./renderer-shell/app.js",
  "./vendor/plotly-2.35.2.min.js",
  "./manifest.webmanifest",
  "./icons/pension-data-mark.svg",
];

function isMutableRequest(url) {
  const { pathname } = url;
  if (pathname.startsWith(MUTABLE_DATA_PREFIX) || pathname.startsWith(MUTABLE_CONFIG_PREFIX)) {
    return true;
  }
  return MUTABLE_ARTIFACT_ROOTS.some(
    (root) => pathname === root || pathname.startsWith(`${root}/`)
  );
}

function responseNoStore(response) {
  const value = response.headers.get("Cache-Control") || "";
  return /\bno-store\b/i.test(value);
}

function offlineCachedResponse(cached) {
  const headers = new Headers(cached.headers);
  headers.set(OFFLINE_MARKER, "1");
  return new Response(cached.body, {
    status: cached.status,
    statusText: cached.statusText,
    headers,
  });
}

self.addEventListener("install", (event) => {
  event.waitUntil(
    caches.open(CACHE_NAME).then((cache) => cache.addAll(CORE_ASSETS)).then(() => self.skipWaiting())
  );
});

async function purgeMutableCacheEntries() {
  const keys = await caches.keys();
  await Promise.all(
    keys.map(async (key) => {
      const cache = await caches.open(key);
      const requests = await cache.keys();
      await Promise.all(
        requests
          .filter((request) => isMutableRequest(new URL(request.url)))
          .map((request) => cache.delete(request))
      );
    })
  );
}

self.addEventListener("activate", (event) => {
  event.waitUntil(
    purgeMutableCacheEntries()
      .then(() =>
        caches
          .keys()
          .then((cacheKeys) =>
            Promise.all(cacheKeys.filter((key) => key !== CACHE_NAME).map((key) => caches.delete(key)))
          )
      )
      .then(() => self.clients.claim())
  );
});

self.addEventListener("fetch", (event) => {
  if (event.request.method !== "GET") {
    return;
  }
  const requestUrl = new URL(event.request.url);
  if (requestUrl.origin !== self.location.origin) {
    return;
  }

  if (event.request.mode === "navigate") {
    event.respondWith(
      fetch(event.request)
        .then((response) => {
          if (response.ok && response.type === "basic") {
            const copy = response.clone();
            event.waitUntil(caches.open(CACHE_NAME).then((cache) => cache.put("./index.html", copy)));
          }
          return response;
        })
        .catch(() => caches.match("./index.html"))
    );
    return;
  }

  if (isMutableRequest(requestUrl)) {
    event.respondWith(
      fetch(event.request)
        .then((response) => {
          if (response.ok && response.type === "basic" && !responseNoStore(response)) {
            const copy = response.clone();
            event.waitUntil(caches.open(CACHE_NAME).then((cache) => cache.put(event.request, copy)));
          }
          return response;
        })
        .catch(() =>
          caches.match(event.request).then((cached) => {
            if (!cached) {
              throw new Error("offline with no cached mutable resource");
            }
            return offlineCachedResponse(cached);
          })
        )
    );
    return;
  }

  event.respondWith(
    caches.match(event.request).then((cached) => {
      if (cached) {
        return cached;
      }
      return fetch(event.request).then((response) => {
        if (response.ok && response.type === "basic") {
          const copy = response.clone();
          event.waitUntil(caches.open(CACHE_NAME).then((cache) => cache.put(event.request, copy)));
        }
        return response;
      });
    })
  );
});