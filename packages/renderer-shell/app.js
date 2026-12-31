const DEFAULT_CONFIG_PATH = "./config/default.json";
const RUNTIME_CONFIG_PATH = "./config/runtime.json";
const WORKSPACE_DATA_PATH = "./data/workspace.json";
const SAVED_VIEWS_KEY = "pension-data.saved-views.v1";
const OFFLINE_WORKSPACE_KEY = "pension-data.offline-workspace.v1";
const OFFLINE_WORKSPACE_SOURCE_KEY = "pension-data.offline-workspace-source.v1";
const SERVICE_WORKER_PATH = "./sw.js";
const PLOTLY_VENDOR_PATH = "./vendor/plotly-2.35.2.min.js";
const PLOTLY_LOAD_ERROR_TEXT =
  "Chart rendering unavailable because the offline Plotly bundle did not load. Rebuild or re-serve the web bundle with apps/web/vendor/plotly-2.35.2.min.js included.";
const RUNTIME_CONTRACT_VERSION = "1.0.0";
const OFFLINE_RESPONSE_HEADER = "X-Pension-Data-Offline";
const REQUIRED_CONFIG_KEYS = ["environment", "apiBaseUrl", "artifactBaseUrl"];
const DATA_ORIGIN_LABELS = {
  fixture: "Demo data - not live",
  generated: "Generated artifact data",
  live: "Live data",
};
const ALLOWED_DATA_ORIGINS = Object.freeze(Object.keys(DATA_ORIGIN_LABELS));
const FIXTURE_SOURCE_SUFFIX = " (fixture demo)";

const state = {
  config: null,
  datasets: [],
  dataOrigin: "unknown",
  packagedWorkspace: null,
  workspaceSource: "unknown",
  selectedDatasetId: "",
  selectedRowIndex: null,
  storageWarningShown: false,
  currentChartSpec: null,
  chartRefreshTimer: null,
  deferredInstallPrompt: null,
  filters: {
    entity: "",
    period: "",
    family: "",
    source: "",
    severity: "all",
    minConfidence: 0,
  },
  savedViews: {},
};

function normalizeText(value) {
  return typeof value === "string" ? value.trim() : "";
}

function normalizeLower(value) {
  return normalizeText(value).toLowerCase();
}

function numeric(value) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : 0;
}

function formatMagnitude(n) {
  const abs = Math.abs(n);
  if (abs >= 1e9) return `$${(n / 1e9).toFixed(1)}B`;
  if (abs >= 1e6) return `$${(n / 1e6).toFixed(1)}M`;
  if (abs >= 1e3) return n.toLocaleString("en-US");
  return String(n);
}

function isRatioMetric(row) {
  const metric = normalizeLower(row && (row.metric ?? row.metric_name));
  return metric.includes("ratio") || metric.includes("rate");
}

// Column-aware display formatting (#640): raw values are kept in state/export; only
// the rendered cell is humanized. Ratios -> percent, large amounts -> $K/M/B or
// thousands separators, confidence -> percent.
function formatCellValue(column, value, row) {
  if (value === undefined || value === null || value === "") {
    return "";
  }
  const col = normalizeLower(column);
  const num = Number(value);
  if (col === "confidence" && Number.isFinite(num)) {
    return `${Math.round(num * 100)}%`;
  }
  if (col === "value" && Number.isFinite(num)) {
    if (isRatioMetric(row)) {
      const pct = num * 100;
      return `${Number.isInteger(pct) ? pct : Number(pct.toFixed(1))}%`;
    }
    if (Math.abs(num) >= 1000) {
      return formatMagnitude(num);
    }
  }
  return String(value);
}

function normalizeDataOrigin(value) {
  const origin = normalizeLower(value);
  if (!Object.hasOwn(DATA_ORIGIN_LABELS, origin)) {
    throw new Error(`workspace bundle requires data_origin of ${ALLOWED_DATA_ORIGINS.join(", ")}`);
  }
  return origin;
}

async function loadJson(path) {
  const response = await fetch(path, { cache: "no-store" });
  if (!response.ok) {
    throw new Error(`failed to load resource: ${path}`);
  }
  return response.json();
}

function assertConfig(config) {
  for (const key of REQUIRED_CONFIG_KEYS) {
    if (!(key in config) || typeof config[key] !== "string") {
      throw new Error(`missing required config key: ${key}`);
    }
  }
  for (const key of ["environment", "artifactBaseUrl"]) {
    if (!normalizeText(config[key])) {
      throw new Error(`missing required non-empty config key: ${key}`);
    }
  }
}

function applyQueryOverrides(config) {
  const isLocalHost = ["localhost", "127.0.0.1"].includes(window.location.hostname);
  const isLocalContext = window.location.protocol === "file:" || isLocalHost;
  const allowOverrides = config.enableQueryOverrides === true || isLocalContext;
  if (!allowOverrides) {
    return { ...config };
  }
  const params = new URLSearchParams(window.location.search);
  const next = { ...config };
  for (const key of REQUIRED_CONFIG_KEYS) {
    const override = normalizeText(params.get(key));
    if (override) {
      next[key] = override;
    }
  }
  return next;
}

function setBundleStatus(message, level = "ok") {
  const status = document.getElementById("local-bundle-status");
  if (!status) {
    return;
  }
  status.textContent = message;
  status.dataset.level = level;
}

function normalizeWorkspaceBundle(payload) {
  if (!payload || typeof payload !== "object") {
    throw new Error("workspace bundle must be a JSON object");
  }
  const contractVersion = normalizeText(payload.contractVersion);
  if (!contractVersion) {
    throw new Error("workspace bundle is missing contractVersion");
  }
  if (contractVersion !== RUNTIME_CONTRACT_VERSION) {
    // Reject (do not merely warn): a contractVersion mismatch means the bundle was
    // built against a different contract and may not match the renderer's assumptions.
    throw new Error(
      `workspace contractVersion '${contractVersion}' does not match expected '${RUNTIME_CONTRACT_VERSION}'`
    );
  }
  const dataOrigin = normalizeDataOrigin(payload.data_origin);
  const datasets = payload.datasets;
  if (!Array.isArray(datasets) || !datasets.length) {
    throw new Error("workspace bundle requires a non-empty datasets array");
  }
  datasets.forEach((dataset, index) => {
    if (!dataset || typeof dataset !== "object") {
      throw new Error(`dataset at index ${index} is not an object`);
    }
    if (!normalizeText(dataset.id)) {
      throw new Error(`dataset at index ${index} is missing id`);
    }
    if (!Array.isArray(dataset.rows)) {
      throw new Error(`dataset '${dataset.id}' is missing rows array`);
    }
  });
  return { ...payload, data_origin: dataOrigin };
}

function persistOfflineWorkspace(workspace, sourceLabel) {
  try {
    localStorage.setItem(OFFLINE_WORKSPACE_KEY, JSON.stringify(workspace));
    localStorage.setItem(OFFLINE_WORKSPACE_SOURCE_KEY, sourceLabel);
  } catch (error) {
    console.warn("Unable to persist offline workspace cache.", error);
  }
}

function loadOfflineWorkspace() {
  try {
    const raw = localStorage.getItem(OFFLINE_WORKSPACE_KEY);
    if (!raw) {
      return null;
    }
    const payload = normalizeWorkspaceBundle(JSON.parse(raw));
    const sourceLabel = normalizeText(localStorage.getItem(OFFLINE_WORKSPACE_SOURCE_KEY)) || "offline cache";
    return { payload, sourceLabel };
  } catch (error) {
    console.warn("Unable to load offline workspace cache.", error);
    return null;
  }
}

function updateWorkspaceSource(sourceLabel, dataOrigin) {
  const normalizedSource =
    dataOrigin === "fixture" && !normalizeLower(sourceLabel).includes("fixture")
      ? `${sourceLabel}${FIXTURE_SOURCE_SUFFIX}`
      : sourceLabel;
  state.workspaceSource = normalizedSource;
  state.dataOrigin = dataOrigin;
  const source = document.getElementById("workspace-source");
  if (source) {
    source.textContent = normalizedSource;
  }
  const origin = document.getElementById("data-origin-badge");
  const originValue = document.getElementById("workspace-origin");
  const originLabel = DATA_ORIGIN_LABELS[dataOrigin] ?? "Data origin unknown";
  if (originValue) {
    originValue.textContent = originLabel;
  }
  if (origin) {
    if (!originValue) {
      origin.textContent = originLabel;
    }
    origin.dataset.origin = dataOrigin;
  }
}

function applyWorkspaceBundle(payload, sourceLabel) {
  state.datasets = payload.datasets;
  state.dataOrigin = payload.data_origin;
  if (!state.datasets.length) {
    throw new Error("workspace dataset inventory is empty");
  }
  if (!state.selectedDatasetId || !state.datasets.some((dataset) => dataset.id === state.selectedDatasetId)) {
    state.selectedDatasetId = state.datasets[0].id;
  }
  state.selectedRowIndex = null;
  updateWorkspaceSource(sourceLabel, payload.data_origin);
  renderWorkspace();
  if (window.PensionDataApp) {
    window.PensionDataApp.datasetCount = state.datasets.length;
  }
}

async function loadPackagedWorkspaceBundle() {
  const response = await fetch(WORKSPACE_DATA_PATH, { cache: "no-store" });
  if (!response.ok) {
    throw new Error(`failed to load resource: ${WORKSPACE_DATA_PATH}`);
  }
  const offline = response.headers.get(OFFLINE_RESPONSE_HEADER) === "1";
  const payload = normalizeWorkspaceBundle(await response.json());
  state.packagedWorkspace = payload;
  if (!offline) {
    persistOfflineWorkspace(
      payload,
      payload.data_origin === "fixture" ? "packaged bundle (fixture demo)" : "packaged bundle"
    );
  }
  return { payload, offline };
}

function loadSavedViews() {
  const raw = localStorage.getItem(SAVED_VIEWS_KEY);
  if (!raw) {
    return {};
  }
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

function persistSavedViews() {
  try {
    localStorage.setItem(SAVED_VIEWS_KEY, JSON.stringify(state.savedViews));
    return true;
  } catch (error) {
    console.warn("Unable to persist saved views.", error);
    if (!state.storageWarningShown) {
      state.storageWarningShown = true;
      window.alert(
        "Unable to save views in local storage. Browser storage appears unavailable."
      );
    }
    return false;
  }
}

function selectedDataset() {
  return state.datasets.find((dataset) => dataset.id === state.selectedDatasetId) || null;
}

function filteredRows() {
  const dataset = selectedDataset();
  if (!dataset) {
    return [];
  }
  return dataset.rows.filter((row) => {
    const entity = normalizeLower(row.entity);
    const period = normalizeLower(row.plan_period);
    const family = normalizeLower(row.metric_family);
    const source = normalizeLower(row.provenance?.source_document);
    const confidence = Number(row.confidence || 0);

    if (state.filters.entity && !entity.includes(normalizeLower(state.filters.entity))) {
      return false;
    }
    if (state.filters.period && !period.includes(normalizeLower(state.filters.period))) {
      return false;
    }
    if (state.filters.family && !family.includes(normalizeLower(state.filters.family))) {
      return false;
    }
    if (state.filters.source && !source.includes(normalizeLower(state.filters.source))) {
      return false;
    }
    const severityFilter = normalizeLower(state.filters.severity);
    if (severityFilter && severityFilter !== "all") {
      const rowSeverity = normalizeLower(row.severity);
      if (rowSeverity && rowSeverity !== severityFilter) {
        return false;
      }
    }
    if (confidence < state.filters.minConfidence) {
      return false;
    }
    return true;
  });
}

function renderMeta() {
  const environment = document.querySelector("[data-testid='environment-badge']");
  const api = document.getElementById("api-endpoint");
  const artifact = document.getElementById("artifact-endpoint");
  const source = document.getElementById("workspace-source");
  const origin = document.getElementById("data-origin-badge");
  const originValue = document.getElementById("workspace-origin");
  const originLabel = DATA_ORIGIN_LABELS[state.dataOrigin] ?? "Data origin unknown";

  environment.textContent = `Environment: ${state.config.environment}`;
  api.textContent = state.config.apiBaseUrl;
  artifact.textContent = state.config.artifactBaseUrl;
  source.textContent = state.workspaceSource;
  if (originValue) {
    originValue.textContent = originLabel;
  }
  if (!originValue) {
    origin.textContent = originLabel;
  }
  origin.dataset.origin = state.dataOrigin;
}

function renderInventory() {
  const list = document.getElementById("inventory-list");
  const meta = document.getElementById("dataset-meta");
  list.textContent = "";

  for (const dataset of state.datasets) {
    const item = document.createElement("li");
    item.className = `inventory-item${dataset.id === state.selectedDatasetId ? " active" : ""}`;
    const button = document.createElement("button");
    button.type = "button";
    button.className = "inventory-button";

    const title = document.createElement("div");
    title.className = "inventory-title";
    title.textContent = String(dataset.name ?? "");

    const metaLine = document.createElement("div");
    metaLine.className = "inventory-meta";
    metaLine.textContent = `${String(dataset.domain ?? "")} · ${String(dataset.kind ?? "")}`;

    const countLine = document.createElement("div");
    countLine.className = "inventory-meta";
    countLine.textContent = `${dataset.rows.length} rows · ${String(dataset.freshness ?? "")}`;

    const selectDataset = () => {
      state.selectedDatasetId = dataset.id;
      state.selectedRowIndex = null;
      renderWorkspace();
    };

    button.addEventListener("click", selectDataset);
    button.append(title, metaLine, countLine);
    item.appendChild(button);
    list.appendChild(item);
  }

  const dataset = selectedDataset();
  if (!dataset) {
    meta.textContent = "No dataset selected.";
    return;
  }
  meta.textContent = `Selected: ${dataset.name} · last updated ${dataset.lastUpdated}`;
}

function currentColumns(rows) {
  if (!rows.length) {
    return ["entity", "plan_period", "metric_family", "metric", "value", "confidence"];
  }
  const preferred = ["entity", "plan_period", "metric_family", "metric", "value", "confidence"];
  return preferred.filter((column) => column in rows[0]);
}

function renderTable() {
  const rows = filteredRows();
  const columns = currentColumns(rows);
  const tableHead = document.getElementById("table-head");
  const tableBody = document.getElementById("table-body");
  const count = document.getElementById("result-count");

  tableHead.textContent = "";
  const headerRow = document.createElement("tr");
  for (const column of columns) {
    const th = document.createElement("th");
    th.textContent = column;
    headerRow.appendChild(th);
  }
  tableHead.appendChild(headerRow);
  tableBody.textContent = "";
  const totalRows = selectedDataset()?.rows.length ?? rows.length;
  count.textContent =
    rows.length === totalRows
      ? `${totalRows} records`
      : `Showing ${rows.length} of ${totalRows} records`;

  if (!rows.length) {
    const empty = document.createElement("tr");
    const cell = document.createElement("td");
    cell.colSpan = columns.length;
    cell.textContent = "No records match current filters.";
    empty.appendChild(cell);
    tableBody.appendChild(empty);
    return;
  }

  const activateRow = (index) => {
    state.selectedRowIndex = index;
    renderTable();
    renderDetail();
  };

  rows.forEach((row, index) => {
    const tr = document.createElement("tr");
    tr.tabIndex = 0;
    tr.setAttribute("role", "button");
    tr.setAttribute("aria-selected", state.selectedRowIndex === index ? "true" : "false");
    if (state.selectedRowIndex === index) {
      tr.classList.add("active-row");
    }
    for (const column of columns) {
      const td = document.createElement("td");
      td.textContent = formatCellValue(column, row[column], row);
      tr.appendChild(td);
    }
    tr.addEventListener("click", () => activateRow(index));
    tr.addEventListener("keydown", (event) => {
      if (event.key === "Enter" || event.key === " " || event.key === "Spacebar") {
        event.preventDefault();
        activateRow(index);
      }
    });
    tableBody.appendChild(tr);
  });
}

function normalizeReviewContext(rawContext) {
  const context = rawContext && typeof rawContext === "object" ? rawContext : {};
  const escalationRequired =
    typeof context.escalation_required === "boolean" ? context.escalation_required : null;
  const actionableFlags = Array.isArray(context.actionable_flags)
    ? context.actionable_flags.map((flag) => normalizeText(flag)).filter(Boolean)
    : [];
  const tier = normalizeText(context.source_authority_tier) || null;
  const status =
    normalizeText(context.source_authority_status) || (tier ? "declared" : "unknown");
  return {
    escalation_required: escalationRequired,
    actionable_flags: actionableFlags,
    source_authority_tier: tier,
    source_authority_status: status,
  };
}

function encodeArtifactPath(locator) {
  const normalized = normalizeText(locator);
  if (
    !normalized ||
    normalized.startsWith("/") ||
    normalized.endsWith("/") ||
    normalized.includes("\\") ||
    normalized.includes("\0") ||
    /^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(normalized)
  ) {
    return "";
  }
  const segments = normalized.split("/");
  if (segments.some((segment) => !segment || segment === "." || segment === "..")) {
    return "";
  }
  return segments.map((segment) => encodeURIComponent(segment)).join("/");
}

function formatEvidenceFragment(token) {
  const normalized = normalizeText(token);
  if (!normalized) {
    return "";
  }
  const pageMatch = normalized.match(
    /^(?:p(?:age)?(?:\.\s*|\s*=\s*|\s+)|p)([1-9]\d*)(?:$|[\s#:-].*)/i
  );
  if (pageMatch) {
    return `page=${pageMatch[1]}`;
  }
  return encodeURIComponent(normalized);
}

function renderDetail() {
  const detail = document.getElementById("detail-content");
  const rows = filteredRows();
  if (state.selectedRowIndex === null || !rows[state.selectedRowIndex]) {
    detail.textContent = "Select a row to inspect details.";
    return;
  }
  const row = rows[state.selectedRowIndex];
  const provenance = row.provenance || {};
  const reviewContext = normalizeReviewContext(row.review_context);
  const sourceDocument = normalizeText(provenance.source_document);
  const evidenceRefs = Array.isArray(provenance.evidence_refs) ? provenance.evidence_refs : [];
  detail.textContent = "";
  const list = document.createElement("ul");
  list.className = "detail-list";

  const addDetailItem = (label, valueContent) => {
    const item = document.createElement("li");
    const key = document.createElement("div");
    key.className = "detail-key";
    key.textContent = label;
    const value = document.createElement("div");
    value.className = "detail-value";
    if (typeof valueContent === "string") {
      value.textContent = valueContent;
    } else if (valueContent instanceof Node) {
      value.appendChild(valueContent);
    }
    item.append(key, value);
    list.appendChild(item);
  };

  const citations = Array.isArray(row.citations)
    ? row.citations.map((item) => normalizeText(item)).filter(Boolean)
    : [];
  const findingId = normalizeText(row.finding_id);
  const severity = normalizeText(row.severity);

  addDetailItem("Finding ID", findingId || "n/a");
  addDetailItem("Entity", String(row.entity ?? ""));
  addDetailItem("Plan Period", String(row.plan_period ?? ""));
  addDetailItem("Metric Family / Metric", `${String(row.metric_family ?? "")} / ${String(row.metric ?? "")}`);
  addDetailItem("Value / Confidence", `${String(row.value ?? "")} / ${String(row.confidence ?? "")}`);
  addDetailItem("Severity", severity || "n/a");
  addDetailItem("Source Document", sourceDocument || "n/a");
  addDetailItem("Citations", citations.length ? citations.join(" · ") : "n/a");
  addDetailItem(
    "Parser Escalation",
    reviewContext.escalation_required === null
      ? "unknown"
      : reviewContext.escalation_required
        ? "required (true)"
        : "not required (false)"
  );
  addDetailItem(
    "Actionable Flags",
    reviewContext.actionable_flags.length ? reviewContext.actionable_flags.join(" · ") : "none"
  );
  addDetailItem(
    "Source Authority",
    reviewContext.source_authority_tier
      ? `${reviewContext.source_authority_tier} (${reviewContext.source_authority_status})`
      : reviewContext.source_authority_status
  );

  const sourceLocator = normalizeText(provenance.source_locator);
  // Deliberate-break anchor: targeting `sourceDocument` (`pilot:...` logical ID)
  // instead of `sourceLocator || sourceDocument` causes citation links to request
  // `/artifacts/pilot%3A...` from `serve_local.py`, which returns 404.
  const artifactPath = encodeArtifactPath(sourceLocator || sourceDocument);
  const artifactBaseUrl = normalizeText(state.config?.artifactBaseUrl).replace(/\/+$/, "");
  const evidenceTokens = evidenceRefs.map((ref) => normalizeText(ref)).filter(Boolean);
  if (!evidenceTokens.length || !artifactPath || !artifactBaseUrl) {
    addDetailItem("Evidence References", evidenceTokens.join(" · ") || "n/a");
  } else {
    const fragment = document.createDocumentFragment();
    evidenceTokens.forEach((token, index) => {
      const link = document.createElement("a");
      link.href = `${artifactBaseUrl}/${artifactPath}#${formatEvidenceFragment(token)}`;
      link.target = "_blank";
      link.rel = "noreferrer";
      link.textContent = token;
      fragment.appendChild(link);
      if (index < evidenceTokens.length - 1) {
        fragment.appendChild(document.createTextNode(" · "));
      }
    });
    addDetailItem("Evidence References", fragment);
  }

  detail.appendChild(list);
}

function applyFilterInputs() {
  state.filters.entity = document.getElementById("filter-entity").value;
  state.filters.period = document.getElementById("filter-period").value;
  state.filters.family = document.getElementById("filter-family").value;
  state.filters.source = document.getElementById("filter-source").value;
  state.filters.severity = document.getElementById("filter-severity").value;
  state.filters.minConfidence = Number(document.getElementById("filter-confidence").value);
  document.getElementById("filter-confidence-value").textContent = state.filters.minConfidence.toFixed(2);
  state.selectedRowIndex = null;
  renderTable();
  renderDetail();
  scheduleChartRefresh();
}

function bindFilterHandlers() {
  const ids = ["filter-entity", "filter-period", "filter-family", "filter-source", "filter-confidence"];
  ids.forEach((id) => {
    document.getElementById(id).addEventListener("input", applyFilterInputs);
  });
  document.getElementById("filter-severity").addEventListener("change", applyFilterInputs);

  document.getElementById("clear-filters").addEventListener("click", () => {
    document.getElementById("filter-entity").value = "";
    document.getElementById("filter-period").value = "";
    document.getElementById("filter-family").value = "";
    document.getElementById("filter-source").value = "";
    document.getElementById("filter-severity").value = "all";
    document.getElementById("filter-confidence").value = "0";
    applyFilterInputs();
  });
}

function renderSavedViews() {
  const select = document.getElementById("saved-view-select");
  select.innerHTML = '<option value="">Select a saved view</option>';
  for (const name of Object.keys(state.savedViews).sort()) {
    const option = document.createElement("option");
    option.value = name;
    option.textContent = name;
    select.appendChild(option);
  }
}

function bindSavedViewHandlers() {
  const select = document.getElementById("saved-view-select");

  document.getElementById("save-view").addEventListener("click", () => {
    const name = normalizeText(window.prompt("Save current view as", "analyst-default"));
    if (!name) {
      return;
    }
    state.savedViews[name] = {
      datasetId: state.selectedDatasetId,
      filters: { ...state.filters },
    };
    persistSavedViews();
    renderSavedViews();
    select.value = name;
  });

  document.getElementById("load-view").addEventListener("click", () => {
    const selected = normalizeText(select.value);
    if (!selected || !state.savedViews[selected]) {
      return;
    }
    const view = state.savedViews[selected];
    state.selectedDatasetId = view.datasetId || state.datasets[0]?.id || "";
    state.filters = {
      entity: view.filters?.entity || "",
      period: view.filters?.period || "",
      family: view.filters?.family || "",
      source: view.filters?.source || "",
      severity: view.filters?.severity || "all",
      minConfidence: Number(view.filters?.minConfidence || 0),
    };

    document.getElementById("filter-entity").value = state.filters.entity;
    document.getElementById("filter-period").value = state.filters.period;
    document.getElementById("filter-family").value = state.filters.family;
    document.getElementById("filter-source").value = state.filters.source;
    document.getElementById("filter-severity").value = state.filters.severity;
    document.getElementById("filter-confidence").value = String(state.filters.minConfidence);

    renderWorkspace();
  });

  document.getElementById("delete-view").addEventListener("click", () => {
    const selected = normalizeText(select.value);
    if (!selected || !state.savedViews[selected]) {
      return;
    }
    delete state.savedViews[selected];
    persistSavedViews();
    renderSavedViews();
  });
}

function flattenRows(rows) {
  return rows.map((row) => {
    const provenance = row.provenance || {};
    const reviewContext = normalizeReviewContext(row.review_context);
    const citations = Array.isArray(row.citations)
      ? row.citations.map((item) => normalizeText(item)).filter(Boolean)
      : [];
    const provenanceRefs = Array.isArray(row.provenance_refs)
      ? row.provenance_refs.map((item) => normalizeText(item)).filter(Boolean)
      : [];
    return {
      finding_id: row.finding_id || "",
      entity: row.entity,
      plan_period: row.plan_period,
      metric_family: row.metric_family,
      metric: row.metric,
      value: row.value,
      confidence: row.confidence,
      severity: row.severity || "",
      source_document: provenance.source_document || "",
      evidence_refs: Array.isArray(provenance.evidence_refs)
        ? provenance.evidence_refs.join(" | ")
        : "",
      provenance_refs: provenanceRefs.join(" | "),
      citations: citations.join(" | "),
      escalation_required: reviewContext.escalation_required,
      actionable_flags: reviewContext.actionable_flags.join(" | "),
      source_authority_tier: reviewContext.source_authority_tier || "",
      source_authority_status: reviewContext.source_authority_status,
    };
  });
}

function buildCsv(rows) {
  if (!rows.length) {
    return "";
  }
  const columns = Object.keys(rows[0]);
  const escape = (value) => {
    const text = value === null || value === undefined ? "" : String(value);
    if (text.includes(",") || text.includes("\n") || text.includes('"')) {
      return `"${text.replace(/"/g, '""')}"`;
    }
    return text;
  };
  const lines = [columns.join(",")];
  for (const row of rows) {
    lines.push(columns.map((column) => escape(row[column])).join(","));
  }
  return `${lines.join("\n")}\n`;
}

function downloadFile(filename, content, mimeType) {
  const anchor = document.createElement("a");
  anchor.download = filename;
  let objectUrl = null;
  if (typeof content === "string" && content.startsWith("data:")) {
    anchor.href = content;
  } else {
    const blob = new Blob([content], { type: mimeType });
    objectUrl = URL.createObjectURL(blob);
    anchor.href = objectUrl;
  }
  anchor.click();
  if (objectUrl) {
    URL.revokeObjectURL(objectUrl);
  }
}

function bindExportHandlers() {
  document.getElementById("export-json").addEventListener("click", () => {
    const rows = flattenRows(filteredRows());
    downloadFile("pension-data-filtered.json", `${JSON.stringify(rows, null, 2)}\n`, "application/json");
  });

  document.getElementById("export-csv").addEventListener("click", () => {
    const rows = flattenRows(filteredRows());
    downloadFile("pension-data-filtered.csv", buildCsv(rows), "text/csv");
  });
}

async function handleLocalBundleLoad() {
  const input = document.getElementById("local-bundle-file");
  const file = input.files?.[0];
  if (!file) {
    setBundleStatus("Choose a JSON bundle file before loading.", "warn");
    return;
  }
  try {
    const payload = normalizeWorkspaceBundle(JSON.parse(await file.text()));
    persistOfflineWorkspace(payload, `local bundle: ${file.name}`);
    applyWorkspaceBundle(payload, `local bundle: ${file.name}`);
    setBundleStatus(`Loaded local bundle '${file.name}'.`, "ok");
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    setBundleStatus(`Local bundle load failed: ${message}`, "error");
  }
}

async function handleReloadPackagedBundle() {
  try {
    const { payload, offline } = await loadPackagedWorkspaceBundle();
    applyWorkspaceBundle(payload, offline ? "offline cache" : "packaged bundle");
    setBundleStatus(
      offline ? "Using offline cached workspace bundle." : "Reloaded packaged workspace bundle.",
      offline ? "warn" : "ok"
    );
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    setBundleStatus(`Could not reload packaged bundle: ${message}`, "error");
  }
}

function bindZeroInstallHandlers() {
  document.getElementById("load-local-bundle").addEventListener("click", () => {
    void handleLocalBundleLoad();
  });
  document.getElementById("reload-packaged-data").addEventListener("click", () => {
    void handleReloadPackagedBundle();
  });
}

function bindPwaInstallHandlers() {
  const installButton = document.getElementById("install-app");
  window.addEventListener("beforeinstallprompt", (event) => {
    event.preventDefault();
    state.deferredInstallPrompt = event;
    installButton.hidden = false;
  });
  window.addEventListener("appinstalled", () => {
    state.deferredInstallPrompt = null;
    installButton.hidden = true;
    setBundleStatus("App installed. Offline cache remains available for browser mode.", "ok");
  });
  installButton.addEventListener("click", async () => {
    if (!state.deferredInstallPrompt) {
      setBundleStatus("Install prompt is not available in this browser context.", "warn");
      return;
    }
    await state.deferredInstallPrompt.prompt();
    await state.deferredInstallPrompt.userChoice;
    state.deferredInstallPrompt = null;
    installButton.hidden = true;
  });
}

async function registerServiceWorker() {
  if (!("serviceWorker" in navigator)) {
    setBundleStatus("Service worker unavailable. Offline mode may be limited.", "warn");
    return;
  }
  try {
    await navigator.serviceWorker.register(SERVICE_WORKER_PATH);
  } catch (error) {
    console.warn("Service worker registration failed.", error);
    setBundleStatus("Offline cache setup failed. Browser mode is still available online.", "warn");
  }
}

function chartTitle(template) {
  const labels = {
    timeSeries: "Time Series",
    distribution: "Distribution",
    attribution: "Attribution",
    riskReturn: "Risk / Return Scatter",
    heatmap: "Heatmap",
  };
  return labels[template] || "Chart";
}

function chartTemplateSpec(template, rows) {
  if (!rows.length) {
    return {
      data: [],
      layout: {
        title: "No rows available for chart",
        paper_bgcolor: "rgba(0,0,0,0)",
        plot_bgcolor: "rgba(0,0,0,0)",
      },
    };
  }

  if (template === "distribution") {
    return {
      data: [
        {
          type: "histogram",
          x: rows.map((row) => numeric(row.value)),
          marker: { color: "#0f766e" },
        },
      ],
      layout: {
        title: `${chartTitle(template)} · ${rows.length} rows`,
        xaxis: { title: "Value" },
        yaxis: { title: "Count" },
      },
    };
  }

  if (template === "attribution") {
    const byEntity = {};
    rows.forEach((row) => {
      byEntity[row.entity] = (byEntity[row.entity] || 0) + numeric(row.value);
    });
    return {
      data: [
        {
          type: "bar",
          x: Object.keys(byEntity),
          y: Object.values(byEntity),
          marker: { color: "#f06f42" },
        },
      ],
      layout: {
        title: `${chartTitle(template)} · by Entity`,
        xaxis: { title: "Entity" },
        yaxis: { title: "Aggregate Value" },
      },
    };
  }

  if (template === "riskReturn") {
    return {
      data: [
        {
          type: "scatter",
          mode: "markers",
          x: rows.map((row) => numeric(row.confidence)),
          y: rows.map((row) => numeric(row.value)),
          text: rows.map((row) => `${row.entity} · ${row.metric}`),
          marker: {
            size: rows.map((row) => Math.max(8, numeric(row.confidence) * 22)),
            color: rows.map((row) => numeric(row.confidence)),
            colorscale: "Viridis",
          },
        },
      ],
      layout: {
        title: `${chartTitle(template)} · Confidence vs Value`,
        xaxis: { title: "Confidence" },
        yaxis: { title: "Value" },
      },
    };
  }

  if (template === "heatmap") {
    const entities = [...new Set(rows.map((row) => row.entity))];
    const families = [...new Set(rows.map((row) => row.metric_family))];
    const aggregates = new Map();
    rows.forEach((row) => {
      const key = `${row.entity}||${row.metric_family}`;
      const prior = aggregates.get(key);
      if (prior) {
        prior.sum += numeric(row.value);
        prior.count += 1;
        return;
      }
      aggregates.set(key, { sum: numeric(row.value), count: 1 });
    });
    const z = entities.map((entity) =>
      families.map((family) => {
        const aggregate = aggregates.get(`${entity}||${family}`);
        if (!aggregate) {
          return 0;
        }
        return aggregate.sum / aggregate.count;
      })
    );
    return {
      data: [
        {
          type: "heatmap",
          x: families,
          y: entities,
          z,
          colorscale: "YlGnBu",
        },
      ],
      layout: {
        title: `${chartTitle(template)} · Entity x Metric Family`,
      },
    };
  }

  if (template === "timeSeries") {
    const entityGroups = {};
    rows.forEach((row) => {
      const key = row.entity || "Unknown";
      if (!entityGroups[key]) {
        entityGroups[key] = [];
      }
      entityGroups[key].push(row);
    });
    const traces = Object.entries(entityGroups).map(([entity, values]) => {
      const sorted = [...values].sort((left, right) =>
        String(left.plan_period).localeCompare(String(right.plan_period))
      );
      return {
        type: "scatter",
        mode: "lines+markers",
        name: entity,
        x: sorted.map((row) => row.plan_period),
        y: sorted.map((row) => numeric(row.value)),
      };
    });
    return {
      data: traces,
      layout: {
        title: `${chartTitle(template)} · by Plan Period`,
        xaxis: { title: "Plan Period" },
        yaxis: { title: "Value" },
      },
    };
  }

  return { data: [], layout: { title: "Unsupported chart template" } };
}

function normalizeChartSpec(spec) {
  const baseLayout = {
    paper_bgcolor: "rgba(0,0,0,0)",
    plot_bgcolor: "rgba(0,0,0,0)",
    font: {
      family: "Space Grotesk, IBM Plex Sans, Segoe UI, sans-serif",
      color: "#122321",
    },
    margin: { l: 55, r: 24, t: 52, b: 52 },
  };
  return {
    data: Array.isArray(spec.data) ? spec.data : [],
    layout: { ...baseLayout, ...(spec.layout || {}) },
  };
}

function renderChartSpec(spec) {
  const normalized = normalizeChartSpec(spec);
  state.currentChartSpec = normalized;
  document.getElementById("chart-spec").value = `${JSON.stringify(normalized, null, 2)}\n`;
  if (!window.Plotly || typeof window.Plotly.react !== "function") {
    document.getElementById("chart-preview").textContent = PLOTLY_LOAD_ERROR_TEXT;
    return;
  }
  window.Plotly.react("chart-preview", normalized.data, normalized.layout, {
    responsive: true,
    displaylogo: false,
  });
}

function buildChartFromTemplate() {
  const template = document.getElementById("chart-template").value;
  renderChartSpec(chartTemplateSpec(template, filteredRows()));
}

function scheduleChartRefresh() {
  if (state.chartRefreshTimer !== null) {
    window.clearTimeout(state.chartRefreshTimer);
  }
  state.chartRefreshTimer = window.setTimeout(() => {
    state.chartRefreshTimer = null;
    buildChartFromTemplate();
  }, 180);
}

async function loadVendoredPlotlySource() {
  const response = await fetch(PLOTLY_VENDOR_PATH, { cache: "force-cache" });
  if (!response.ok) {
    throw new Error(`failed to load ${PLOTLY_VENDOR_PATH}`);
  }
  return response.text();
}

function escapeInlineScript(source) {
  return source
    .replace(/<\/script/gi, "<\\/script")
    .replace(/\u2028/g, "\\u2028")
    .replace(/\u2029/g, "\\u2029");
}

function bindChartStudio() {
  document.getElementById("chart-build").addEventListener("click", buildChartFromTemplate);
  document.getElementById("chart-template").addEventListener("change", buildChartFromTemplate);
  document.getElementById("chart-apply-spec").addEventListener("click", () => {
    const raw = document.getElementById("chart-spec").value;
    let spec;
    try {
      spec = JSON.parse(raw);
    } catch {
      window.alert("Could not parse chart spec JSON. Please fix the JSON and try again.");
      return;
    }
    renderChartSpec(spec);
  });
  document.getElementById("chart-export-json").addEventListener("click", () => {
    const spec = state.currentChartSpec || { data: [], layout: {} };
    downloadFile("pension-data-chart-spec.json", `${JSON.stringify(spec, null, 2)}\n`, "application/json");
  });
  document.getElementById("chart-export-png").addEventListener("click", async () => {
    if (!window.Plotly || typeof window.Plotly.toImage !== "function") {
      window.alert(PLOTLY_LOAD_ERROR_TEXT);
      return;
    }
    const dataUrl = await window.Plotly.toImage("chart-preview", {
      format: "png",
      width: 1400,
      height: 840,
      scale: 2,
    });
    downloadFile("pension-data-chart.png", dataUrl, "image/png");
  });
  document.getElementById("chart-export-svg").addEventListener("click", async () => {
    if (!window.Plotly || typeof window.Plotly.toImage !== "function") {
      window.alert(PLOTLY_LOAD_ERROR_TEXT);
      return;
    }
    const dataUrl = await window.Plotly.toImage("chart-preview", {
      format: "svg",
      width: 1400,
      height: 840,
    });
    downloadFile("pension-data-chart.svg", dataUrl, "image/svg+xml");
  });
  document.getElementById("chart-export-html").addEventListener("click", async () => {
    const spec = state.currentChartSpec || { data: [], layout: {} };
    const embeddedSpec = JSON.stringify(spec).replace(/</g, "\\u003c");
    let plotlySource;
    try {
      plotlySource = await loadVendoredPlotlySource();
    } catch {
      window.alert(PLOTLY_LOAD_ERROR_TEXT);
      return;
    }
    const html = `<!doctype html>
<html lang=\"en\">
  <head>
    <meta charset=\"UTF-8\" />
    <meta name=\"viewport\" content=\"width=device-width, initial-scale=1.0\" />
    <title>Pension-Data Chart Export</title>
    <script>${escapeInlineScript(plotlySource)}</script>
  </head>
  <body>
    <div id=\"chart\" style=\"width:100%;height:100vh;\"></div>
    <script>
      const spec = ${embeddedSpec};
      Plotly.newPlot(\"chart\", spec.data, spec.layout, { responsive: true });
    </script>
  </body>
</html>
`;
    downloadFile("pension-data-chart.html", html, "text/html");
  });
}

function renderWorkspace() {
  renderMeta();
  renderInventory();
  applyFilterInputs();
  renderSavedViews();
}

async function init() {
  const [defaultConfig, runtimeConfig] = await Promise.all([
    loadJson(DEFAULT_CONFIG_PATH),
    loadJson(RUNTIME_CONFIG_PATH).catch(() => ({})),
  ]);

  const config = applyQueryOverrides({ ...defaultConfig, ...runtimeConfig });
  assertConfig(config);

  state.config = config;
  state.savedViews = loadSavedViews();

  bindFilterHandlers();
  bindSavedViewHandlers();
  bindExportHandlers();
  bindZeroInstallHandlers();
  bindPwaInstallHandlers();
  bindChartStudio();
  await registerServiceWorker();

  let workspaceLoaded = false;
  try {
    const { payload, offline } = await loadPackagedWorkspaceBundle();
    applyWorkspaceBundle(payload, offline ? "offline cache" : "packaged bundle");
    setBundleStatus(
      offline ? "Using offline cached workspace bundle." : "Using packaged workspace bundle.",
      offline ? "warn" : "ok"
    );
    workspaceLoaded = true;
  } catch (error) {
    console.warn("Packaged workspace bundle unavailable.", error);
  }

  if (!workspaceLoaded) {
    const offlineWorkspace = loadOfflineWorkspace();
    if (!offlineWorkspace) {
      throw new Error("workspace bundle unavailable (packaged and offline cache missing)");
    }
    applyWorkspaceBundle(offlineWorkspace.payload, offlineWorkspace.sourceLabel);
    setBundleStatus("Using offline cached workspace bundle.", "warn");
  }

  window.PensionDataApp = {
    config: state.config,
    datasetCount: state.datasets.length,
    getFilteredRows: () => filteredRows(),
  };
}

init().catch((error) => {
  const badge = document.querySelector("[data-testid='environment-badge']");
  if (badge) {
    badge.textContent = `Initialization error: ${error.message}`;
  }
  throw error;
});
