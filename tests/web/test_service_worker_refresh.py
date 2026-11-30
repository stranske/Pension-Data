"""Service-worker network-first refresh coverage for mutable workspace paths."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
from tests.web.sw_core_assets import assert_mutable_paths_not_in_core_assets

ROOT = Path(__file__).resolve().parents[2]
SW_PATH = ROOT / "apps" / "web" / "sw.js"
APP_JS_PATH = ROOT / "packages" / "renderer-shell" / "app.js"
MATERIALIZED_APP_JS_PATH = ROOT / "apps" / "web" / "renderer-shell" / "app.js"


def _require_node() -> str:
    node = shutil.which("node")
    if node is None:
        pytest.fail("node is required for service worker refresh coverage")
    return node


def _bundle(label: str, *, artifact: str | None = None) -> dict[str, Any]:
    bundle: dict[str, Any] = {
        "contractVersion": "1.0.0",
        "data_origin": "generated",
        "datasets": [
            {
                "domain": "pension",
                "freshness": "generated",
                "id": label,
                "kind": "core_metrics",
                "lastUpdated": "2026-05-30",
                "name": f"Bundle {label}",
                "rows": [],
            }
        ],
    }
    if artifact is not None:
        bundle["artifact_marker"] = artifact
    return bundle


def _runtime_config(artifact_base_url: str = "/artifacts") -> dict[str, str]:
    return {
        "environment": "local",
        "apiBaseUrl": "",
        "artifactBaseUrl": artifact_base_url,
        "enableQueryOverrides": False,
    }


def _run_sw_harness(*, script_body: str) -> dict[str, Any]:
    sw_source = SW_PATH.read_text(encoding="utf-8")
    harness = f"""
const vm = require("vm");
const fs = require("fs");

function makeResponse(body, init = {{}}) {{
  const headers = new Map(Object.entries(init.headers || {{}}));
  return {{
    ok: (init.status || 200) >= 200 && (init.status || 200) < 300,
    status: init.status || 200,
    statusText: init.statusText || "OK",
    type: init.type || "basic",
    headers: {{
      get(name) {{
        return headers.get(name.toLowerCase()) ?? headers.get(name) ?? null;
      }},
    }},
    body: typeof body === "string" ? body : JSON.stringify(body),
    clone() {{
      return makeResponse(body, init);
    }},
  }};
}}

function makeRequest(url, init = {{}}) {{
  return {{
    url: String(url),
    method: init.method || "GET",
    mode: init.mode || "same-origin",
  }};
}}

class Headers {{
  constructor(source) {{
    this.map = new Map();
    this._source = null;
    if (!source) {{
      return;
    }}
    if (typeof source.get === "function") {{
      this._source = source;
      return;
    }}
    for (const [name, value] of Object.entries(source)) {{
      this.map.set(String(name).toLowerCase(), String(value));
    }}
  }}
  get(name) {{
    const key = String(name).toLowerCase();
    if (this._source) {{
      const current = this._source.get(name);
      if (current !== null && current !== undefined) {{
        return current;
      }}
    }}
    return this.map.get(key) ?? null;
  }}
  set(name, value) {{
    this._source = null;
    this.map.set(String(name).toLowerCase(), String(value));
  }}
}}

class Response {{
  constructor(body, init = {{}}) {{
    this.body = body;
    this.status = init.status || 200;
    this.statusText = init.statusText || "OK";
    this.type = init.type || "basic";
    this.headers = init.headers instanceof Headers ? init.headers : new Headers(init.headers);
    this.ok = this.status >= 200 && this.status < 300;
  }}
}}

globalThis.Headers = Headers;
globalThis.Response = Response;

class ListenerEvent {{
  constructor(type) {{
    this.type = type;
    this.request = null;
    this._respond = null;
    this._wait = [];
  }}
  respondWith(promise) {{
    this._respond = promise;
  }}
  waitUntil(promise) {{
    this._wait.push(promise);
  }}
  async settle() {{
    await Promise.all(this._wait);
    if (this._respond) {{
      return this._respond;
    }}
    return null;
  }}
}}

class MemoryCache {{
  constructor(name) {{
    this.name = name;
    this.store = new Map();
  }}
  async match(request) {{
    const key = typeof request === "string" ? request : request.url;
    return this.store.get(key) ?? undefined;
  }}
  async put(request, response) {{
    const key = typeof request === "string" ? request : request.url;
    this.store.set(key, response);
  }}
  async addAll(entries) {{
    for (const entry of entries) {{
      const url = new URL(entry, self.location.origin).href;
      const existing = networkStore.get(url);
      if (existing) {{
        await this.put(url, existing);
      }}
    }}
  }}
  async delete(request) {{
    const key = typeof request === "string" ? request : request.url;
    return this.store.delete(key);
  }}
  async keys() {{
    return [...this.store.keys()].map((url) => makeRequest(url));
  }}
}}

const cacheRegistry = new Map();
const networkStore = new Map();
let fetchCalls = 0;
let cachePuts = 0;
let networkShouldFail = false;
let networkResponses = new Map();

function configureNetwork(requestKey, response) {{
  networkResponses.set(requestKey, response);
}}

function setNetworkFailure(enabled) {{
  networkShouldFail = enabled;
}}

function fetch(request) {{
  fetchCalls += 1;
  if (networkShouldFail) {{
    return Promise.reject(new Error("network offline"));
  }}
  const url = typeof request === "string" ? request : request.url;
  if (networkResponses.has(url)) {{
    return Promise.resolve(networkResponses.get(url));
  }}
  if (networkStore.has(url)) {{
    return Promise.resolve(networkStore.get(url));
  }}
  return Promise.reject(new Error(`unexpected fetch: ${{url}}`));
}}

globalThis.fetch = fetch;

globalThis.caches = {{
  async open(name) {{
    if (!cacheRegistry.has(name)) {{
      cacheRegistry.set(name, new MemoryCache(name));
    }}
    return cacheRegistry.get(name);
  }},
  async keys() {{
    return [...cacheRegistry.keys()];
  }},
  async delete(name) {{
    return cacheRegistry.delete(name);
  }},
  async match(request) {{
    for (const cache of cacheRegistry.values()) {{
      const found = await cache.match(request);
      if (found) {{
        return found;
      }}
    }}
    return undefined;
  }},
}};

const listeners = new Map();
const self = {{
  location: {{ origin: "http://127.0.0.1:8766" }},
  addEventListener(type, handler) {{
  listeners.set(type, handler);
  }},
  clients: {{ claim() {{ return Promise.resolve(); }} }},
  skipWaiting() {{}},
}};

function dispatchFetch(request) {{
  const handler = listeners.get("fetch");
  const event = new ListenerEvent("fetch");
  event.request = request;
  handler(event);
  return event.settle();
}}

async function dispatchActivate() {{
  const handler = listeners.get("activate");
  const event = new ListenerEvent("activate");
  handler(event);
  await event.settle();
}}

async function dispatchInstall() {{
  const handler = listeners.get("install");
  const event = new ListenerEvent("install");
  handler(event);
  await event.settle();
}}

const originalPut = MemoryCache.prototype.put;
MemoryCache.prototype.put = async function put(request, response) {{
  cachePuts += 1;
  return originalPut.call(this, request, response);
}};

vm.runInThisContext({json.dumps(sw_source)}, {{ filename: "sw.js" }});

let result;
(async () => {{
  {script_body}
  const snapshot = {{
    fetchCalls,
    cachePuts,
    caches: Object.fromEntries(
      [...cacheRegistry.entries()].map(([name, cache]) => [name, [...cache.store.keys()]])
    ),
  }};
  result._snapshot = snapshot;
  process.stdout.write(JSON.stringify(result));
}})().catch((error) => {{
  console.error(error);
  process.exit(1);
}});
"""
    completed = subprocess.run(
        [_require_node(), "-e", harness],
        check=True,
        capture_output=True,
        text=True,
        cwd=ROOT,
    )
    return json.loads(completed.stdout)


def _run_renderer_offline_startup_label(app_js_path: Path) -> dict[str, str]:
    """Execute ``loadPackagedWorkspaceBundle`` + startup status from a renderer-shell ``app.js``."""
    workspace_bundle = json.dumps(_bundle("offline-marker-check"))
    harness = f"""
const fs = require("fs");
const vm = require("vm");
const messages = [];
const localStorage = {{
  store: new Map(),
  getItem(key) {{ return this.store.has(key) ? this.store.get(key) : null; }},
  setItem(key, value) {{ this.store.set(key, String(value)); }},
}};
const document = {{
  getElementById() {{ return null; }},
}};
const fetch = () =>
  Promise.resolve({{
    ok: true,
    headers: {{
      get(name) {{ return name === "X-Pension-Data-Offline" ? "1" : null; }},
    }},
    json: () => Promise.resolve({workspace_bundle}),
  }});
let source = fs.readFileSync({json.dumps(str(app_js_path))}, "utf8");
source = source.replace(/init\\(\\)\\.catch\\([\\s\\S]*$/, "");
source = source.replace(
  /function setBundleStatus\\(message, level = "ok"\\) \\{{[\\s\\S]*?\\n\\}}/,
  'function setBundleStatus(message, level = "ok") {{ messages.push({{ message, level }}); }}'
);
const context = {{
  console,
  document,
  localStorage,
  fetch,
  window: {{}},
  messages,
  setTimeout: () => 0,
  clearTimeout: () => {{}},
}};
vm.runInNewContext(source, context);
(async () => {{
  const {{ offline }} = await context.loadPackagedWorkspaceBundle();
  context.setBundleStatus(
    offline ? "Using offline cached workspace bundle." : "Using packaged workspace bundle.",
    offline ? "warn" : "ok"
  );
  process.stdout.write(JSON.stringify(messages[messages.length - 1]));
}})().catch((error) => {{
  console.error(error);
  process.exit(1);
}});
"""
    completed = subprocess.run(
        [_require_node(), "-e", harness],
        check=True,
        capture_output=True,
        text=True,
        cwd=ROOT,
    )
    return json.loads(completed.stdout)


def test_mutable_workspace_refreshes_from_network_without_caching_no_store() -> None:
    bundle_a = _bundle("bundle-a")
    bundle_b = _bundle("bundle-b")
    workspace_url = "http://127.0.0.1:8766/data/workspace.json"

    cache_name_match = __import__("re").search(
        r'const CACHE_NAME = "(pension-data-web-[0-9a-f]{12})";',
        SW_PATH.read_text(encoding="utf-8"),
    )
    assert cache_name_match is not None
    cache_name = cache_name_match.group(1)

    script = f"""
  const workspaceUrl = {json.dumps(workspace_url)};
  const cachedResponse = makeResponse({json.dumps(bundle_a)});
  const liveResponse = makeResponse({json.dumps(bundle_b)}, {{
    headers: {{ "Cache-Control": "no-store" }},
  }});
  const cache = await caches.open({json.dumps(cache_name)});
  await cache.put(workspaceUrl, cachedResponse);
  configureNetwork(workspaceUrl, liveResponse);
  await dispatchInstall();
  await dispatchActivate();
  const response = await dispatchFetch(makeRequest(workspaceUrl));
  const body = JSON.parse(response.body);
  result = {{
    bundleId: body.datasets[0].id,
    offline: response.headers.get("X-Pension-Data-Offline"),
  }};
"""
    outcome = _run_sw_harness(script_body=script)
    assert outcome["bundleId"] == "bundle-b"
    assert outcome["offline"] is None
    assert outcome["_snapshot"]["fetchCalls"] >= 1
    assert workspace_url not in outcome["_snapshot"]["caches"].get(cache_name, [])


def test_activate_purges_mutable_cache_entries_when_cache_name_unchanged() -> None:
    """Activate must drop stale workspace/config cache rows even when CACHE_NAME is stable."""
    cache_name_match = __import__("re").search(
        r'const CACHE_NAME = "(pension-data-web-[0-9a-f]{12})";',
        SW_PATH.read_text(encoding="utf-8"),
    )
    assert cache_name_match is not None
    cache_name = cache_name_match.group(1)
    workspace_url = "http://127.0.0.1:8766/data/workspace.json"
    default_url = "http://127.0.0.1:8766/config/default.json"
    bundle = _bundle("stale-precache")

    script = f"""
  const workspaceUrl = {json.dumps(workspace_url)};
  const defaultUrl = {json.dumps(default_url)};
  const cache = await caches.open({json.dumps(cache_name)});
  await cache.put(workspaceUrl, makeResponse({json.dumps(bundle)}));
  await cache.put(defaultUrl, makeResponse({json.dumps(_runtime_config())}));
  if ((await cache.match(workspaceUrl)) === undefined) {{
    throw new Error("expected stale workspace row before activate");
  }}
  await dispatchActivate();
  result = {{
    workspacePurged: (await cache.match(workspaceUrl)) === undefined,
    configPurged: (await cache.match(defaultUrl)) === undefined,
  }};
"""
    outcome = _run_sw_harness(script_body=script)
    assert outcome["workspacePurged"] is True
    assert outcome["configPurged"] is True


def test_default_config_refreshes_without_writing_no_store_to_cache() -> None:
    cache_name_match = __import__("re").search(
        r'const CACHE_NAME = "(pension-data-web-[0-9a-f]{12})";',
        SW_PATH.read_text(encoding="utf-8"),
    )
    assert cache_name_match is not None
    cache_name = cache_name_match.group(1)

    config_a = _runtime_config("/artifacts")
    config_b = _runtime_config("/review/evidence")
    default_url = "http://127.0.0.1:8766/config/default.json"

    script = f"""
  const defaultUrl = {json.dumps(default_url)};
  const cache = await caches.open({json.dumps(cache_name)});
  await cache.put(defaultUrl, makeResponse({json.dumps(config_a)}));
  configureNetwork(
    defaultUrl,
    makeResponse({json.dumps(config_b)}, {{
      headers: {{ "Cache-Control": "no-store" }},
    }})
  );
  await dispatchInstall();
  await dispatchActivate();
  const putsBefore = cachePuts;
  const response = await dispatchFetch(makeRequest(defaultUrl));
  const body = JSON.parse(response.body);
  result = {{
    artifactBaseUrl: body.artifactBaseUrl,
    putsDelta: cachePuts - putsBefore,
  }};
"""
    outcome = _run_sw_harness(script_body=script)
    assert outcome["artifactBaseUrl"] == "/review/evidence"
    assert outcome["_snapshot"]["fetchCalls"] >= 1
    assert outcome["putsDelta"] == 0
    assert default_url not in outcome["_snapshot"]["caches"].get(cache_name, [])


def test_mutable_artifact_path_refreshes_from_network_without_caching_no_store() -> None:
    """Configured artifact URL roots must follow the same network-first / no-store rules."""
    cache_name_match = __import__("re").search(
        r'const CACHE_NAME = "(pension-data-web-[0-9a-f]{12})";',
        SW_PATH.read_text(encoding="utf-8"),
    )
    assert cache_name_match is not None
    cache_name = cache_name_match.group(1)

    artifact_url = "http://127.0.0.1:8766/artifacts/documents/report.pdf"
    stale_body = "stale-evidence"
    fresh_body = "fresh-evidence"

    script = f"""
  const artifactUrl = {json.dumps(artifact_url)};
  const cache = await caches.open({json.dumps(cache_name)});
  await cache.put(artifactUrl, makeResponse({json.dumps(stale_body)}));
  configureNetwork(
    artifactUrl,
    makeResponse({json.dumps(fresh_body)}, {{
      headers: {{ "Cache-Control": "no-store" }},
    }})
  );
  await dispatchInstall();
  await dispatchActivate();
  const response = await dispatchFetch(makeRequest(artifactUrl));
  result = {{ body: response.body }};
"""
    outcome = _run_sw_harness(script_body=script)
    assert outcome["body"] == fresh_body
    assert outcome["_snapshot"]["fetchCalls"] >= 1
    assert artifact_url not in outcome["_snapshot"]["caches"].get(cache_name, [])


def test_runtime_config_refresh_and_artifact_base_url_path_is_mutable() -> None:
    cache_name_match = __import__("re").search(
        r'const CACHE_NAME = "(pension-data-web-[0-9a-f]{12})";',
        SW_PATH.read_text(encoding="utf-8"),
    )
    assert cache_name_match is not None
    cache_name = cache_name_match.group(1)

    config_a = _runtime_config("/artifacts")
    config_b = _runtime_config("/review/evidence")
    runtime_url = "http://127.0.0.1:8766/config/runtime.json"

    script = f"""
  const runtimeUrl = {json.dumps(runtime_url)};
  const cache = await caches.open({json.dumps(cache_name)});
  await cache.put(runtimeUrl, makeResponse({json.dumps(config_a)}));
  configureNetwork(runtimeUrl, makeResponse({json.dumps(config_b)}, {{
    headers: {{ "Cache-Control": "no-store" }},
  }}));
  const response = await dispatchFetch(makeRequest(runtimeUrl));
  const body = JSON.parse(response.body);
  result = {{ artifactBaseUrl: body.artifactBaseUrl }};
"""
    outcome = _run_sw_harness(script_body=script)
    assert outcome["artifactBaseUrl"] == "/review/evidence"
    assert outcome["_snapshot"]["fetchCalls"] >= 1


def test_offline_fallback_adds_marker_and_renderer_status_label() -> None:
    cache_name_match = __import__("re").search(
        r'const CACHE_NAME = "(pension-data-web-[0-9a-f]{12})";',
        SW_PATH.read_text(encoding="utf-8"),
    )
    assert cache_name_match is not None
    cache_name = cache_name_match.group(1)
    workspace_url = "http://127.0.0.1:8766/data/workspace.json"
    bundle = _bundle("cached-offline")

    sw_script = f"""
  const workspaceUrl = {json.dumps(workspace_url)};
  const cache = await caches.open({json.dumps(cache_name)});
  await cache.put(workspaceUrl, makeResponse({json.dumps(bundle)}));
  setNetworkFailure(true);
  const response = await dispatchFetch(makeRequest(workspaceUrl));
  result = {{
    bundleId: JSON.parse(response.body).datasets[0].id,
    offline: response.headers.get("X-Pension-Data-Offline"),
  }};
"""
    outcome = _run_sw_harness(script_body=sw_script)
    assert outcome["bundleId"] == "cached-offline"
    assert outcome["offline"] == "1"

    for app_path in (APP_JS_PATH, MATERIALIZED_APP_JS_PATH):
        app_source = app_path.read_text(encoding="utf-8")
        assert "Using offline cached workspace bundle." in app_source
        assert 'offline ? "warn" : "ok"' in app_source
        status = _run_renderer_offline_startup_label(app_path)
        assert status["message"] == "Using offline cached workspace bundle."
        assert status["level"] == "warn"


def test_no_store_mutable_fetch_never_writes_cache_storage() -> None:
    """Acceptance: Cache-Control no-store responses must not be persisted in CacheStorage."""
    cache_name_match = __import__("re").search(
        r'const CACHE_NAME = "(pension-data-web-[0-9a-f]{12})";',
        SW_PATH.read_text(encoding="utf-8"),
    )
    assert cache_name_match is not None
    cache_name = cache_name_match.group(1)
    workspace_url = "http://127.0.0.1:8766/data/workspace.json"
    bundle = _bundle("live-bundle")

    script = f"""
  const workspaceUrl = {json.dumps(workspace_url)};
  configureNetwork(
    workspaceUrl,
    makeResponse({json.dumps(bundle)}, {{
      headers: {{ "Cache-Control": "no-store" }},
    }})
  );
  await dispatchInstall();
  await dispatchActivate();
  const putsBefore = cachePuts;
  await dispatchFetch(makeRequest(workspaceUrl));
  const cache = await caches.open({json.dumps(cache_name)});
  result = {{
    putsDelta: cachePuts - putsBefore,
    cached: (await cache.match(workspaceUrl)) !== undefined,
  }};
"""
    outcome = _run_sw_harness(script_body=script)
    assert outcome["putsDelta"] == 0
    assert outcome["cached"] is False


def test_core_assets_exclude_mutable_workspace_and_default_config() -> None:
    """Acceptance mirror: ``rg`` must find no mutable JSON paths inside ``CORE_ASSETS``."""
    assert_mutable_paths_not_in_core_assets(SW_PATH)
