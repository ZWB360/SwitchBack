"""Self-contained mobile-first Progressive Web App served by FastAPI."""

from __future__ import annotations

ICON_SVG = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128">
  <rect width="128" height="128" rx="28" fill="#0B1120"/>
  <rect x="6" y="6" width="116" height="116" rx="22" fill="#0F172A" stroke="#38BDF8" stroke-width="4"/>
  <path d="M 32 92 L 88 92 C 100 92, 100 64, 80 64 L 48 64 C 28 64, 28 36, 40 36 L 96 36"
        fill="none" stroke="#38BDF8" stroke-width="11" stroke-linecap="round" stroke-linejoin="round"/>
  <circle cx="96" cy="36" r="9" fill="#34D399"/>
</svg>
"""

MANIFEST_JSON: dict[str, object] = {
    "name": "SwitchBack — Theme Park Wait Intelligence",
    "short_name": "SwitchBack",
    "description": "Mobile-first posted wait tracker, live wait curves, Lightning Lane, GPS Near Me, and line timer.",
    "start_url": "/app",
    "scope": "/",
    "display": "standalone",
    "background_color": "#0B1120",
    "theme_color": "#0B1120",
    "icons": [
        {
            "src": "/icon.svg",
            "sizes": "any",
            "type": "image/svg+xml",
            "purpose": "any maskable",
        }
    ],
}

SERVICE_WORKER_JS = """const CACHE_NAME = "switchback-pwa-v3";
const SHELL_URLS = ["/app", "/manifest.webmanifest", "/icon.svg"];

self.addEventListener("install", (event) => {
  event.waitUntil(
    caches.open(CACHE_NAME).then((cache) => cache.addAll(SHELL_URLS)).then(() => self.skipWaiting())
  );
});

self.addEventListener("activate", (event) => {
  event.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener("fetch", (event) => {
  const req = event.request;
  if (req.method !== "GET") return;
  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;

  event.respondWith(
    fetch(req)
      .then((res) => {
        if (res.ok && (url.pathname.startsWith("/v1/") || SHELL_URLS.includes(url.pathname))) {
          const clone = res.clone();
          caches.open(CACHE_NAME).then((cache) => cache.put(req, clone)).catch(() => {});
        }
        return res;
      })
      .catch(() => caches.match(req))
  );
});
"""

MOBILE_APP_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover" />
  <meta name="theme-color" content="#0B1120" />
  <meta name="apple-mobile-web-app-capable" content="yes" />
  <meta name="apple-mobile-web-app-status-bar-style" content="black-translucent" />
  <meta name="apple-mobile-web-app-title" content="SwitchBack" />
  <link rel="manifest" href="/manifest.webmanifest" />
  <link rel="icon" type="image/svg+xml" href="/icon.svg" />
  <link rel="apple-touch-icon" href="/icon.svg" />
  <title>SwitchBack</title>
  <style>
    :root {
      --bg: #0b1120;
      --surface: #111c33;
      --surface-2: #172542;
      --border: #243452;
      --text: #f8fafc;
      --muted: #94a3b8;
      --accent: #38bdf8;
      --green: #34d399;
      --amber: #fbbf24;
      --rose: #fb7185;
      --violet: #a78bfa;
      --cyan: #22d3ee;
      --safe-bottom: env(safe-area-inset-bottom, 0px);
    }
    * { box-sizing: border-box; -webkit-tap-highlight-color: transparent; }
    html, body {
      margin: 0; padding: 0;
      background: var(--bg); color: var(--text);
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
      font-size: 15px; line-height: 1.35; min-height: 100%;
    }
    button, input, select { font: inherit; color: inherit; }
    .app-shell {
      max-width: 680px; margin: 0 auto;
      padding-bottom: calc(84px + var(--safe-bottom));
    }
    header {
      position: sticky; top: 0; z-index: 20;
      background: rgba(11, 17, 32, 0.94);
      backdrop-filter: blur(12px);
      border-bottom: 1px solid var(--border);
      padding: 10px 14px 8px;
    }
    .hdr-row { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
    .brand { display: flex; align-items: center; gap: 8px; font-weight: 800; letter-spacing: 0.4px; font-size: 16px; }
    .brand img { width: 26px; height: 26px; border-radius: 7px; }
    .hdr-right { display: flex; align-items: center; gap: 6px; }
    .status-pill {
      display: inline-flex; align-items: center; gap: 6px;
      font-size: 11.5px; color: var(--muted);
      background: var(--surface); border: 1px solid var(--border);
      border-radius: 999px; padding: 4px 9px; white-space: nowrap;
    }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--green); flex-shrink: 0; }
    .dot.stale { background: var(--amber); }
    .dot.offline { background: var(--rose); }
    .sync-btn {
      background: var(--surface); border: 1px solid var(--border);
      border-radius: 999px; padding: 4px 10px; font-size: 12px; font-weight: 600;
      cursor: pointer; white-space: nowrap;
    }
    .sync-btn:active { background: var(--surface-2); }

    .park-pills {
      display: flex; gap: 6px; overflow-x: auto; margin-top: 9px; padding-bottom: 2px;
      scrollbar-width: none; align-items: center;
    }
    .park-pills::-webkit-scrollbar { display: none; }
    .park-pill {
      border: 1px solid var(--border); background: var(--surface);
      color: var(--muted); border-radius: 999px; padding: 6px 12px;
      font-size: 12.5px; font-weight: 600; white-space: nowrap; cursor: pointer; flex-shrink: 0;
    }
    .park-pill.active {
      background: var(--accent); border-color: var(--accent); color: #07101f; font-weight: 700;
    }
    .park-more {
      background: var(--surface-2); border: 1px solid var(--border);
      color: var(--text); border-radius: 999px; padding: 5px 10px;
      font-size: 12px; font-weight: 600; max-width: 148px; flex-shrink: 0;
    }

    /* Active Line Stopwatch Banner */
    .timer-bar {
      display: none; align-items: center; justify-content: space-between; gap: 8px;
      background: rgba(56, 189, 248, 0.14); border-bottom: 1px solid var(--accent);
      padding: 8px 14px; font-size: 13px;
    }
    .timer-bar.show { display: flex; }
    .timer-info { min-width: 0; flex: 1; }
    .timer-ride { font-weight: 700; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .timer-clock { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-weight: 800; color: var(--accent); font-size: 14px; }
    .timer-board-btn {
      background: var(--green); color: #052e16; border: none; border-radius: 8px;
      padding: 6px 11px; font-weight: 800; font-size: 12.5px; cursor: pointer; white-space: nowrap;
    }
    .timer-cancel-btn {
      background: var(--surface-2); color: var(--muted); border: 1px solid var(--border);
      border-radius: 8px; padding: 6px 9px; font-size: 12px; font-weight: 700; cursor: pointer;
    }

    main { padding: 12px 14px; }
    .toast {
      position: fixed; bottom: calc(76px + env(safe-area-inset-bottom));
      left: 50%; transform: translateX(-50%);
      z-index: 50; width: calc(100% - 28px); max-width: 640px;
      background: #064e3b; border: 1px solid var(--green); color: #ecfdf5;
      border-radius: 12px; padding: 10px 14px; font-size: 13px; font-weight: 600;
      box-shadow: 0 10px 28px rgba(0, 0, 0, 0.45);
      display: none; align-items: center; justify-content: space-between; gap: 10px;
    }
    .toast.show { display: flex; }
    .toast button {
      background: rgba(255, 255, 255, 0.14); border: none; border-radius: 6px;
      padding: 4px 8px; font-size: 12px; cursor: pointer;
    }

    .banner {
      background: rgba(251, 191, 36, 0.12); border: 1px solid rgba(251, 191, 36, 0.4);
      color: var(--amber); border-radius: 10px; padding: 9px 12px;
      font-size: 12.5px; margin-bottom: 10px; display: none;
    }
    .banner.show { display: block; }

    .kpis { display: grid; grid-template-columns: repeat(4, 1fr); gap: 7px; margin-bottom: 11px; }
    .kpi {
      background: var(--surface); border: 1px solid var(--border);
      border-radius: 10px; padding: 8px 4px; text-align: center;
    }
    .kpi-v { font-size: 16.5px; font-weight: 800; color: var(--accent); }
    .kpi-l { font-size: 11px; color: var(--muted); margin-top: 2px; }

    .controls { display: flex; gap: 6px; margin-bottom: 9px; }
    .search-input {
      flex: 1; min-width: 0; background: var(--surface); border: 1px solid var(--border);
      border-radius: 10px; padding: 9px 11px; font-size: 14px; outline: none;
    }
    .sort-select {
      background: var(--surface); border: 1px solid var(--border);
      border-radius: 10px; padding: 8px 8px; font-size: 12.5px;
    }
    .gps-btn {
      background: var(--surface); border: 1px solid var(--border);
      border-radius: 10px; padding: 8px 10px; font-size: 13px; font-weight: 700;
      cursor: pointer; white-space: nowrap;
    }
    .gps-btn.active { border-color: var(--green); color: var(--green); background: rgba(52, 211, 153, 0.14); }

    .chips {
      display: flex; gap: 6px; overflow-x: auto; padding-bottom: 4px;
      margin-bottom: 8px; scrollbar-width: none;
    }
    .chips::-webkit-scrollbar { display: none; }
    .chip {
      border: 1px solid var(--border); background: var(--surface);
      color: var(--muted); border-radius: 999px; padding: 6px 12px;
      font-size: 12.5px; font-weight: 600; white-space: nowrap; cursor: pointer;
    }
    .chip.active {
      background: rgba(56, 189, 248, 0.16); border-color: var(--accent); color: var(--text);
    }

    .ride-list { display: flex; flex-direction: column; gap: 9px; }
    .ride-card {
      background: var(--surface); border: 1px solid var(--border);
      border-radius: 12px; padding: 11px;
      display: flex; align-items: center; gap: 10px; cursor: pointer;
    }
    .ride-card:active { background: var(--surface-2); }
    .ride-card.deal {
      border-color: var(--green);
      box-shadow: 0 0 0 1px rgba(52, 211, 153, 0.35), 0 0 16px rgba(52, 211, 153, 0.12);
    }
    .ride-card.down-card { border-color: rgba(251, 191, 36, 0.55); }
    .ride-card.done-card { opacity: 0.52; }
    .wait-box {
      min-width: 58px; height: 52px; border-radius: 10px;
      display: flex; flex-direction: column; align-items: center; justify-content: center;
      font-weight: 800; flex-shrink: 0; border: 1px solid transparent;
    }
    .wait-low { background: rgba(52, 211, 153, 0.14); color: var(--green); border-color: rgba(52, 211, 153, 0.35); }
    .wait-mid { background: rgba(251, 191, 36, 0.14); color: var(--amber); border-color: rgba(251, 191, 36, 0.35); }
    .wait-high { background: rgba(251, 113, 133, 0.15); color: var(--rose); border-color: rgba(251, 113, 133, 0.35); }
    .wait-broken { background: rgba(251, 191, 36, 0.18); color: var(--amber); border-color: rgba(251, 191, 36, 0.55); }
    .wait-down { background: rgba(148, 163, 184, 0.12); color: var(--muted); border-color: var(--border); }
    .wait-num { font-size: 19px; line-height: 1.05; }
    .wait-unit { font-size: 9.5px; font-weight: 700; opacity: 0.9; letter-spacing: 0.2px; }
    .ride-main { flex: 1; min-width: 0; }
    .ride-name { font-weight: 700; font-size: 14.5px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .ride-sub { font-size: 12px; color: var(--muted); margin-top: 2px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .ride-meta { display: flex; flex-wrap: wrap; gap: 5px; margin-top: 6px; }
    .badge {
      font-size: 11px; font-weight: 600; padding: 2px 7px;
      border-radius: 6px; background: var(--surface-2); color: var(--muted);
    }
    .badge.drop { color: var(--green); background: rgba(52, 211, 153, 0.14); }
    .badge.rise { color: var(--rose); background: rgba(251, 113, 133, 0.14); }
    .badge.fcst { color: var(--violet); background: rgba(167, 139, 250, 0.14); }
    .badge.stale { color: var(--amber); background: rgba(251, 191, 36, 0.14); }
    .badge.live { color: var(--accent); background: rgba(56, 189, 248, 0.14); }
    .badge.sr { color: var(--cyan); background: rgba(34, 211, 238, 0.14); }
    .badge.ll { color: #e9d5ff; background: rgba(139, 92, 246, 0.25); }
    .badge.dist { color: var(--green); background: rgba(16, 185, 129, 0.16); }

    .card-actions { display: flex; flex-direction: column; align-items: center; gap: 4px; flex-shrink: 0; }
    .mini-act {
      background: var(--surface-2); border: 1px solid var(--border);
      border-radius: 8px; padding: 4px 8px; font-size: 11.5px; font-weight: 700;
      cursor: pointer; color: var(--muted); min-width: 48px; text-align: center;
    }
    .mini-act.on { border-color: var(--accent); color: var(--accent); background: rgba(56, 189, 248, 0.14); }
    .mini-act.star-on { border-color: var(--amber); color: var(--amber); background: rgba(251, 191, 36, 0.14); }
    .mini-act.done-on { border-color: var(--green); color: var(--green); background: rgba(52, 211, 153, 0.14); }

    .empty {
      text-align: center; color: var(--muted); padding: 34px 18px;
      background: var(--surface); border: 1px dashed var(--border); border-radius: 12px; font-size: 14px;
    }

    nav.bottom-nav {
      position: fixed; left: 0; right: 0; bottom: 0; z-index: 25;
      background: rgba(11, 17, 32, 0.96); backdrop-filter: blur(12px);
      border-top: 1px solid var(--border);
      padding: 6px 8px calc(8px + var(--safe-bottom));
    }
    .nav-inner { max-width: 680px; margin: 0 auto; display: grid; grid-template-columns: repeat(4, 1fr); gap: 5px; }
    .nav-btn {
      position: relative; background: transparent; border: none; border-radius: 10px;
      padding: 7px 2px; cursor: pointer; color: var(--muted);
      display: flex; flex-direction: column; align-items: center; gap: 2px;
      font-size: 11px; font-weight: 600;
    }
    .nav-btn.active { color: var(--accent); background: rgba(56, 189, 248, 0.12); }
    .nav-ico { font-size: 16px; line-height: 1; }
    .alert-dot {
      position: absolute; top: 5px; right: 18%; width: 8px; height: 8px;
      border-radius: 50%; background: var(--green); display: none;
    }
    .alert-dot.show { display: block; }

    .sheet-backdrop {
      position: fixed; inset: 0; z-index: 40;
      background: rgba(2, 6, 23, 0.76); display: none; align-items: flex-end; justify-content: center;
    }
    .sheet-backdrop.open { display: flex; }
    .sheet {
      width: 100%; max-width: 680px;
      background: var(--surface); border-top: 1px solid var(--border);
      border-radius: 18px 18px 0 0; padding: 16px 16px calc(22px + var(--safe-bottom));
      max-height: 90vh; overflow-y: auto;
    }
    .sheet-hdr { display: flex; justify-content: space-between; align-items: flex-start; gap: 12px; margin-bottom: 10px; }
    .sheet-title { font-size: 17px; font-weight: 800; }
    .sheet-sub { font-size: 12.5px; color: var(--muted); margin-top: 2px; }
    .icon-btn {
      background: var(--surface-2); border: 1px solid var(--border);
      border-radius: 10px; padding: 7px 11px; cursor: pointer; font-size: 13px; font-weight: 700;
    }
    .chart-box {
      background: var(--bg); border: 1px solid var(--border);
      border-radius: 12px; padding: 10px 10px 8px; margin: 10px 0 12px;
    }
    .chart-hdr { display: flex; justify-content: space-between; align-items: center; font-size: 12px; margin-bottom: 6px; }
    .chart-readout { font-weight: 700; color: var(--accent); }
    .chart-wrap { width: 100%; touch-action: none; user-select: none; }

    .horizon-grid { display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; margin: 10px 0; }
    .h-card {
      background: var(--bg); border: 1px solid var(--border);
      border-radius: 10px; padding: 9px 6px; text-align: center;
    }
    .h-min { font-size: 11px; color: var(--muted); font-weight: 600; }
    .h-val { font-size: 19px; font-weight: 800; color: var(--violet); margin: 2px 0; }
    .h-rng { font-size: 10.5px; color: var(--muted); }

    .card-box {
      background: var(--surface); border: 1px solid var(--border);
      border-radius: 12px; padding: 13px; margin-bottom: 11px;
    }
    .card-box h3 { margin: 0 0 8px 0; font-size: 14px; }
    .kv { display: flex; justify-content: space-between; gap: 10px; padding: 5px 0; border-bottom: 1px solid rgba(36, 52, 82, 0.55); font-size: 13px; }
    .kv:last-child { border-bottom: none; }
    .kv span:first-child { color: var(--muted); }
    .btn-row { display: grid; grid-template-columns: 1fr 1fr; gap: 8px; margin-top: 10px; }
    .primary-btn {
      width: 100%; background: var(--accent); color: #07101f;
      border: none; border-radius: 10px; padding: 10px 12px;
      font-weight: 700; font-size: 13.5px; cursor: pointer;
    }
    .green-btn {
      width: 100%; background: var(--green); color: #052e16;
      border: none; border-radius: 10px; padding: 10px 12px;
      font-weight: 800; font-size: 13.5px; cursor: pointer; margin-top: 10px;
    }
    .secondary-btn {
      width: 100%; background: var(--surface-2); color: var(--text);
      border: 1px solid var(--border); border-radius: 10px; padding: 10px 12px;
      font-weight: 700; font-size: 13.5px; cursor: pointer;
    }
    .plan-toolbar { display: flex; gap: 6px; margin-bottom: 10px; flex-wrap: wrap; align-items: center; }
    .foot-note { text-align: center; font-size: 11.5px; color: var(--muted); margin-top: 16px; }
    .foot-note a { color: var(--accent); text-decoration: none; }
    .hidden { display: none !important; }
  </style>
</head>
<body>
  <div id="alert-toast" class="toast" role="status">
    <span id="toast-msg">Alert</span>
    <button id="toast-dismiss" type="button">OK</button>
  </div>

  <div class="app-shell">
    <header>
      <div class="hdr-row">
        <div class="brand">
          <img src="/icon.svg" alt="SwitchBack" />
          <span>SWITCHBACK</span>
        </div>
        <div class="hdr-right">
          <div class="status-pill" id="freshness-pill">
            <span class="dot" id="freshness-dot"></span>
            <span id="freshness-text">Syncing…</span>
          </div>
          <button id="refresh-btn" class="sync-btn" type="button">↻</button>
        </div>
      </div>
      <div class="park-pills" id="park-pills"></div>
    </header>

    <!-- Persistent Sticky Line Stopwatch Bar -->
    <div id="timer-bar" class="timer-bar">
      <div class="timer-info">
        <div class="timer-ride" id="timer-ride-name">⏱ Timing line…</div>
        <div class="timer-clock" id="timer-clock">00:00</div>
      </div>
      <button id="timer-boarded" class="timer-board-btn" type="button">Boarded!</button>
      <button id="timer-cancel" class="timer-cancel-btn" type="button">✕</button>
    </div>

    <main>
      <div id="status-banner" class="banner"></div>

      <!-- TAB 1: LIVE BOARD -->
      <section id="tab-live">
        <div class="kpis">
          <div class="kpi"><div class="kpi-v" id="kpi-open">—</div><div class="kpi-l">Open</div></div>
          <div class="kpi"><div class="kpi-v" id="kpi-med">—</div><div class="kpi-l">Median</div></div>
          <div class="kpi"><div class="kpi-v" id="kpi-short">—</div><div class="kpi-l">Shortest</div></div>
          <div class="kpi"><div class="kpi-v" id="kpi-peak">—</div><div class="kpi-l">Peak</div></div>
        </div>
        <div class="controls">
          <input id="ride-search" class="search-input" type="search" placeholder="Search rides or lands…" />
          <button id="gps-btn" class="gps-btn" type="button" title="Sort by distance near me">📍</button>
          <select id="ride-sort" class="sort-select" aria-label="Sort rides">
            <option value="wait_desc" selected>Wait ↓</option>
            <option value="wait_asc">Wait ↑</option>
            <option value="near_me">Near Me</option>
            <option value="name">A–Z</option>
          </select>
        </div>
        <div class="chips" id="filter-chips">
          <button class="chip active" data-filter="open" type="button">Open</button>
          <button class="chip" data-filter="short" type="button">≤ 30 min</button>
          <button class="chip" data-filter="dropping" type="button">Dropping</button>
          <button class="chip" data-filter="down" type="button">Down</button>
          <button class="chip" data-filter="shows" type="button">Shows</button>
          <button class="chip" data-filter="all" type="button">All rides</button>
        </div>
        <div id="ride-list" class="ride-list"></div>
      </section>

      <!-- TAB 2: MY PARK QUEUE PLANNER -->
      <section id="tab-plan" class="hidden">
        <div class="kpis" style="grid-template-columns: repeat(3, 1fr);">
          <div class="kpi"><div class="kpi-v" id="plan-left">0</div><div class="kpi-l">Remaining</div></div>
          <div class="kpi"><div class="kpi-v" id="plan-total">0m</div><div class="kpi-l">Est. Wait</div></div>
          <div class="kpi"><div class="kpi-v" id="plan-done">0</div><div class="kpi-l">Ridden ✓</div></div>
        </div>
        <div class="plan-toolbar" id="plan-strategies">
          <button class="chip active" data-strategy="smart" type="button">Smart Order</button>
          <button class="chip" data-strategy="shortest" type="button">Shortest First</button>
          <button class="chip" data-strategy="custom" type="button">Custom Order</button>
          <button class="chip" id="plan-reset-done" type="button" style="margin-left:auto;">Reset ✓</button>
        </div>
        <div id="plan-list" class="ride-list"></div>
      </section>

      <!-- TAB 3: WATCHLIST & ALERTS -->
      <section id="tab-watchlist" class="hidden">
        <div id="watchlist-content" class="ride-list"></div>
      </section>

      <!-- TAB 4: STATUS & SETTINGS -->
      <section id="tab-settings" class="hidden">
        <div class="card-box">
          <h3>Live Data Status</h3>
          <div class="kv"><span>Live feed source</span><span id="meta-source">—</span></div>
          <div class="kv"><span>ThemeParks.wiki enrichment</span><span id="meta-tp">—</span></div>
          <div class="kv"><span>Latest poll</span><span id="meta-live-obs">—</span></div>
          <div class="kv"><span>Warehouse snapshot</span><span id="meta-version">—</span></div>
          <div class="kv"><span>Tracked favorite parks</span><span id="meta-fav-count">—</span></div>
        </div>
        <div class="card-box">
          <h3>Friend Profile &amp; Stopwatch</h3>
          <div style="display:flex;gap:8px;margin-bottom:8px;">
            <input id="nickname-input" class="search-input" type="text" maxlength="40" placeholder="Your nickname (optional, for line logs)" />
            <button id="nickname-save" class="icon-btn" type="button">Save</button>
          </div>
          <div class="kv"><span>Pending offline timings</span><span id="meta-pending-timings">0</span></div>
        </div>
        <div class="card-box">
          <h3>Auto-Refresh &amp; Alerts</h3>
          <label style="display:flex;align-items:center;gap:10px;font-size:13.5px;margin-bottom:10px;cursor:pointer;">
            <input id="auto-refresh-toggle" type="checkbox" checked />
            <span>Auto-refresh live waits every 60 seconds</span>
          </label>
          <label style="display:flex;align-items:center;gap:10px;font-size:13.5px;cursor:pointer;">
            <input id="sound-alert-toggle" type="checkbox" checked />
            <span>Play chime on Watchlist drop or reopen</span>
          </label>
        </div>
        <div class="card-box" id="apikey-card">
          <h3>Access Key (X-API-Key)</h3>
          <p style="margin:0 0 8px 0;font-size:12.5px;color:var(--muted);">
            Stored on this device only. Required when <code>RQ_API_KEY</code> is enabled.
          </p>
          <div style="display:flex;gap:8px;">
            <input id="apikey-input" class="search-input" type="password" placeholder="Optional API key" />
            <button id="apikey-save" class="icon-btn" type="button">Save</button>
          </div>
        </div>
        <div class="card-box">
          <h3>Install on Phone</h3>
          <p style="margin:0;font-size:12.5px;color:var(--muted);line-height:1.45;">
            <strong>iPhone (Safari):</strong> Tap Share &rarr; <em>Add to Home Screen</em>.<br/>
            <strong>Android (Chrome):</strong> Tap Menu (&vellip;) &rarr; <em>Install app</em>.
          </p>
        </div>
      </section>

      <div class="foot-note" id="foot-attribution">
        Wait times powered by <a href="https://queue-times.com/" target="_blank" rel="noopener">Queue-Times.com</a>
      </div>
    </main>
  </div>

  <!-- Bottom 4-Tab Navigation -->
  <nav class="bottom-nav">
    <div class="nav-inner">
      <button class="nav-btn active" data-tab="live" type="button">
        <span class="nav-ico">⚡</span><span>Live</span>
      </button>
      <button class="nav-btn" data-tab="plan" type="button">
        <span class="nav-ico">🧭</span><span id="nav-plan-label">Plan</span>
      </button>
      <button class="nav-btn" data-tab="watchlist" type="button">
        <span class="alert-dot" id="watch-alert-dot"></span>
        <span class="nav-ico">★</span><span id="nav-watch-label">Watch</span>
      </button>
      <button class="nav-btn" data-tab="settings" type="button">
        <span class="nav-ico">⚙</span><span>Status</span>
      </button>
    </div>
  </nav>

  <!-- Ride Detail Slide-Up Sheet -->
  <div id="detail-backdrop" class="sheet-backdrop" role="dialog" aria-modal="true">
    <div class="sheet">
      <div class="sheet-hdr">
        <div>
          <div class="sheet-title" id="sh-name">Ride</div>
          <div class="sheet-sub" id="sh-sub">Land · Status</div>
        </div>
        <button id="sh-close" class="icon-btn" type="button">✕</button>
      </div>
      <div class="kv"><span>Status &amp; wait</span><span id="sh-wait">—</span></div>
      <div class="kv"><span>15m trend</span><span id="sh-change">—</span></div>
      <div class="kv" id="sh-ll-row" style="display:none;"><span>Lightning Lane</span><span id="sh-ll">—</span></div>
      <div class="kv" id="sh-sr-row" style="display:none;"><span>Single Rider</span><span id="sh-sr">—</span></div>
      <div class="kv" id="sh-actual-row" style="display:none;"><span>Friends actual wait</span><span id="sh-actual">—</span></div>
      <div class="kv"><span>Last update</span><span id="sh-age">—</span></div>

      <button id="sh-start-timer" class="green-btn" type="button">⏱ Entered Line — Start Stopwatch</button>

      <div class="chart-box">
        <div class="chart-hdr">
          <span style="font-weight:700;color:var(--muted);">TODAY&rsquo;S WAIT TREND (DRAG TO INSPECT)</span>
          <span class="chart-readout" id="chart-readout">Loading…</span>
        </div>
        <div class="chart-wrap" id="chart-wrap"></div>
      </div>

      <div style="font-size:12px;font-weight:700;color:var(--muted);">HORIZON FORECASTS</div>
      <div class="horizon-grid" id="sh-horizons"></div>

      <div class="card-box" style="margin-top:10px;background:var(--bg);margin-bottom:0;">
        <h3>Target Wait Alert</h3>
        <div style="display:flex;align-items:center;gap:10px;">
          <input id="sh-threshold" type="range" min="5" max="120" step="5" value="30" style="flex:1;" />
          <span id="sh-threshold-val" style="min-width:54px;text-align:right;font-weight:700;color:var(--green);">≤ 30m</span>
        </div>
        <div class="btn-row">
          <button id="sh-watch-toggle" class="primary-btn" type="button">★ Watch</button>
          <button id="sh-plan-toggle" class="secondary-btn" type="button">+ My Plan</button>
        </div>
      </div>
    </div>
  </div>

  <script>
    const LS_WATCH = "switchback_watchlist_v1";
    const LS_PLAN = "switchback_plan_v1";
    const LS_PARK = "switchback_selected_park_v1";
    const LS_API = "switchback_api_key_v1";
    const LS_PREFS = "switchback_prefs_v1";
    const LS_TIMER = "switchback_active_timer_v1";
    const LS_PENDING_TIMINGS = "switchback_pending_timings_v1";

    const SHORT_NAMES = {
      16: "Disneyland", 17: "DCA", 66: "Universal LA", 61: "Knott's",
      32: "Magic Mtn", 20: "SeaWorld SD", 279: "Legoland CA",
      50: "Cedar Point", 60: "Kings Island", 59: "Carowinds",
      15: "Hersheypark", 55: "Dollywood", 10: "Silver Dollar", 23: "Busch Wbg",
    };

    let appConfig = { requires_api_key: false, favorite_park_ids: [] };
    let allParks = [];
    let currentParkId = null;
    let currentRides = [];
    let currentShows = [];
    let currentFilter = "open";
    let currentTab = "live";
    let planStrategy = "smart";
    let lastMeta = {};
    let activeRide = null;
    let prevRideState = {};
    let parkRideCache = {};
    let userLocation = null;
    let autoRefreshTimer = null;
    let clockInterval = null;

    function loadJson(key, fallback) {
      try { return JSON.parse(localStorage.getItem(key) || "null") ?? fallback; }
      catch { return fallback; }
    }
    function getWatchlist() { return loadJson(LS_WATCH, {}); }
    function saveWatchlist(map) { localStorage.setItem(LS_WATCH, JSON.stringify(map)); updateNavCounts(); }
    function getPlan() { return loadJson(LS_PLAN, []); }
    function savePlan(arr) { localStorage.setItem(LS_PLAN, JSON.stringify(arr)); updateNavCounts(); }
    function getPrefs() { return loadJson(LS_PREFS, { autoRefresh: true, soundAlert: true, nickname: "" }); }
    function savePrefs(p) { localStorage.setItem(LS_PREFS, JSON.stringify(p)); }
    function getActiveTimer() { return loadJson(LS_TIMER, null); }
    function saveActiveTimer(t) {
      if (t) localStorage.setItem(LS_TIMER, JSON.stringify(t));
      else localStorage.removeItem(LS_TIMER);
      renderTimerBar();
    }
    function getPendingTimings() { return loadJson(LS_PENDING_TIMINGS, []); }
    function savePendingTimings(arr) {
      localStorage.setItem(LS_PENDING_TIMINGS, JSON.stringify(arr));
      const el = document.getElementById("meta-pending-timings");
      if (el) el.textContent = String(arr.length);
    }
    function rKey(parkId, rideId) { return `${parkId}:${rideId}`; }

    function updateNavCounts() {
      const wn = Object.keys(getWatchlist()).length;
      const pn = getPlan().filter((x) => !x.done).length;
      document.getElementById("nav-watch-label").textContent = wn ? `Watch (${wn})` : "Watch";
      document.getElementById("nav-plan-label").textContent = pn ? `Plan (${pn})` : "Plan";
    }

    function esc(s) {
      return String(s ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
    }

    function haversineMeters(lat1, lon1, lat2, lon2) {
      const R = 6371000;
      const toRad = (d) => (d * Math.PI) / 180;
      const dLat = toRad(lat2 - lat1);
      const dLon = toRad(lon2 - lon1);
      const a = Math.sin(dLat / 2) ** 2 + Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLon / 2) ** 2;
      return 2 * R * Math.atan2(Math.sqrt(a), Math.sqrt(Math.max(0, 1 - a)));
    }

    function rideDistanceMeters(r) {
      if (!userLocation || r.ride_lat == null || r.ride_lon == null) return null;
      return Math.round(haversineMeters(userLocation.lat, userLocation.lon, r.ride_lat, r.ride_lon));
    }

    function formatDist(meters) {
      if (meters == null) return null;
      const walkMin = Math.max(1, Math.round(meters / 75));
      const distStr = meters < 1000 ? `${meters}m` : `${(meters / 1000).toFixed(1)}km`;
      return `${distStr} · ~${walkMin}m walk`;
    }

    function playChime() {
      if (!getPrefs().soundAlert) return;
      try {
        const AudioCtx = window.AudioContext || window.webkitAudioContext;
        if (!AudioCtx) return;
        const ctx = new AudioCtx();
        const now = ctx.currentTime;
        [587.33, 880].forEach((freq, i) => {
          const osc = ctx.createOscillator();
          const gain = ctx.createGain();
          osc.type = "sine";
          osc.frequency.setValueAtTime(freq, now + i * 0.14);
          gain.gain.setValueAtTime(0.08, now + i * 0.14);
          gain.gain.exponentialRampToValueAtTime(0.001, now + i * 0.14 + 0.25);
          osc.connect(gain); gain.connect(ctx.destination);
          osc.start(now + i * 0.14); osc.stop(now + i * 0.14 + 0.26);
        });
      } catch {}
    }

    let toastTimer = null;
    function showToast(msg, markWatch = false) {
      document.getElementById("toast-msg").textContent = msg;
      const el = document.getElementById("alert-toast");
      el.classList.add("show");
      if (markWatch) document.getElementById("watch-alert-dot").classList.add("show");
      playChime();
      clearTimeout(toastTimer);
      toastTimer = setTimeout(() => el.classList.remove("show"), 4000);
    }

    function showBanner(msg) {
      const b = document.getElementById("status-banner");
      if (!msg) { b.classList.remove("show"); b.textContent = ""; return; }
      b.textContent = msg;
      b.classList.add("show");
    }

    async function apiFetch(path, options = {}) {
      const headers = { ...(options.headers || {}) };
      const key = localStorage.getItem(LS_API) || "";
      if (key) headers["X-API-Key"] = key;
      const res = await fetch(path, { ...options, headers });
      if (res.status === 401) {
        switchTab("settings");
        showBanner("API key required — enter the shared access key below.");
        throw new Error("Unauthorized");
      }
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      return res.json();
    }

    function formatAge(iso) {
      if (!iso) return "unknown";
      const mins = Math.max(0, Math.round((Date.now() - new Date(iso).getTime()) / 60000));
      if (mins < 1) return "just now";
      if (mins < 60) return `${mins}m ago`;
      const hrs = Math.round(mins / 60);
      if (hrs < 48) return `${hrs}h ago`;
      return `${Math.round(hrs / 24)}d ago`;
    }

    function formatTimeShort(iso) {
      if (!iso) return "";
      try { return new Date(iso).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" }); }
      catch { return ""; }
    }

    function setFreshness(obsIso, liveSource, offline) {
      const dot = document.getElementById("freshness-dot");
      const txt = document.getElementById("freshness-text");
      dot.className = "dot";
      if (offline) { dot.classList.add("offline"); txt.textContent = "Offline cache"; return; }
      if (!obsIso) { txt.textContent = "Ready"; return; }
      const mins = Math.max(0, Math.round((Date.now() - new Date(obsIso).getTime()) / 60000));
      if (mins > 20) dot.classList.add("stale");
      const tag = liveSource === "raw_tail" ? "Live" : "Snap";
      txt.textContent = `${tag} · ${formatAge(obsIso)}`;
    }

    /* Stopwatch Bar */
    function renderTimerBar() {
      const t = getActiveTimer();
      const bar = document.getElementById("timer-bar");
      if (clockInterval) { clearInterval(clockInterval); clockInterval = null; }
      if (!t) { bar.classList.remove("show"); return; }
      document.getElementById("timer-ride-name").textContent = `⏱ ${t.ride_name} (posted ${t.posted_minutes ?? "?"}m)`;
      const tick = () => {
        const secs = Math.max(0, Math.floor((Date.now() - new Date(t.entered_at).getTime()) / 1000));
        const mm = String(Math.floor(secs / 60)).padStart(2, "0");
        const ss = String(secs % 60).padStart(2, "0");
        document.getElementById("timer-clock").textContent = `${mm}:${ss}`;
      };
      tick();
      clockInterval = setInterval(tick, 1000);
      bar.classList.add("show");
    }

    async function flushPendingTimings() {
      const pending = getPendingTimings();
      if (!pending.length) return;
      const remaining = [];
      for (const item of pending) {
        try {
          await apiFetch("/v1/actual-waits", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(item),
          });
        } catch {
          remaining.push(item);
        }
      }
      savePendingTimings(remaining);
    }

    async function submitFinishedTimer() {
      const t = getActiveTimer();
      if (!t) return;
      const boardedAt = new Date();
      const actualMin = Math.round(((boardedAt.getTime() - new Date(t.entered_at).getTime()) / 60000) * 10) / 10;
      const payload = {
        park_id: t.park_id,
        ride_id: t.ride_id,
        ride_name: t.ride_name,
        entered_at: t.entered_at,
        boarded_at: boardedAt.toISOString(),
        actual_minutes: Math.min(360, Math.max(0, actualMin)),
        posted_minutes: t.posted_minutes,
        submitted_by: getPrefs().nickname || "",
        note: "",
      };
      saveActiveTimer(null);
      try {
        await apiFetch("/v1/actual-waits", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        const diff = payload.posted_minutes != null ? Math.round(payload.actual_minutes - payload.posted_minutes) : null;
        const diffTxt = diff != null ? ` (${diff > 0 ? "+" : ""}${diff}m vs posted)` : "";
        showToast(`Logged ${payload.actual_minutes}m actual on ${payload.ride_name}${diffTxt}!`);
        parkRideCache = {};
        loadParkRides(currentParkId, true);
      } catch {
        const pending = getPendingTimings();
        pending.push(payload);
        savePendingTimings(pending);
        showToast(`Saved ${payload.actual_minutes}m offline — will sync automatically.`);
      }
    }

    function renderParkPills() {
      const container = document.getElementById("park-pills");
      const favIds = appConfig.favorite_park_ids || [];
      const parkById = new Map(allParks.map((p) => [p.park_id, p]));
      const favParks = favIds.map((id) => parkById.get(id)).filter(Boolean);
      const otherParks = allParks.filter((p) => !favIds.includes(p.park_id));

      if (currentParkId == null) {
        const saved = Number(localStorage.getItem(LS_PARK));
        if (saved && parkById.has(saved)) currentParkId = saved;
        else if (favParks.length) currentParkId = favParks[0].park_id;
        else if (allParks.length) currentParkId = allParks[0].park_id;
      }

      let html = favParks.map((p) => {
        const label = SHORT_NAMES[p.park_id] || p.park_name;
        const active = p.park_id === currentParkId ? "active" : "";
        return `<button class="park-pill ${active}" data-pid="${p.park_id}" type="button">${esc(label)}</button>`;
      }).join("");

      if (otherParks.length) {
        const currentIsOther = otherParks.some((p) => p.park_id === currentParkId);
        html += `<select id="other-park-select" class="park-more" aria-label="All parks">
          <option value="">${currentIsOther ? "Switch park…" : `More (${otherParks.length}) ▾`}</option>
          ${otherParks.map((p) => `<option value="${p.park_id}" ${p.park_id === currentParkId ? "selected" : ""}>${esc(p.park_name)}</option>`).join("")}
        </select>`;
      }
      container.innerHTML = html;

      container.querySelectorAll("[data-pid]").forEach((btn) => {
        btn.addEventListener("click", () => loadParkRides(Number(btn.getAttribute("data-pid"))));
      });
      const moreSel = document.getElementById("other-park-select");
      if (moreSel) {
        moreSel.addEventListener("change", (e) => {
          if (e.target.value) loadParkRides(Number(e.target.value));
        });
      }
    }

    function waitClass(r) {
      const op = r.operating_status || (r.is_open ? "OPERATING" : "CLOSED");
      if (op === "DOWN") return "wait-broken";
      if (!r.is_open || r.wait_minutes == null) return "wait-down";
      if (r.wait_minutes <= 20) return "wait-low";
      if (r.wait_minutes <= 45) return "wait-mid";
      return "wait-high";
    }

    function formatLightningLane(ll) {
      if (!ll) return null;
      if (ll.state === "FINISHED" || ll.state === "SOLD_OUT") return "LL Sold Out";
      const start = formatTimeShort(ll.return_start);
      const price = ll.price_formatted ? ` (${ll.price_formatted})` : "";
      if (start) return `LL ${start}${price}`;
      return ll.state ? `LL ${ll.state}` : null;
    }

    function renderRideCard(r, opts = {}) {
      const wl = getWatchlist();
      const plan = getPlan();
      const k = rKey(r.park_id, r.ride_id);
      const wEntry = wl[k];
      const pEntry = plan.find((x) => x.key === k);
      const opStatus = r.operating_status || (r.is_open ? "OPERATING" : "CLOSED");
      const isDown = opStatus === "DOWN";
      const isRefurb = opStatus === "REFURBISHMENT";
      const isDeal = wEntry && r.is_open && r.wait_minutes != null && r.wait_minutes <= wEntry.threshold;
      const isDone = Boolean(opts.inPlan && pEntry && pEntry.done);

      const badges = [];
      if (isDown) badges.push(`<span class="badge stale">⚠ Temp Down</span>`);
      else if (isRefurb) badges.push(`<span class="badge">Refurb</span>`);
      if (r.wait_change_15m != null && r.wait_change_15m !== 0 && r.is_open) {
        const cls = r.wait_change_15m < 0 ? "drop" : "rise";
        const arrow = r.wait_change_15m < 0 ? "↓" : "↑";
        badges.push(`<span class="badge ${cls}">${arrow} ${Math.abs(r.wait_change_15m)}m / 15m</span>`);
      }
      if (r.single_rider_wait != null) {
        badges.push(`<span class="badge sr">SR ${r.single_rider_wait}m</span>`);
      }
      const llTxt = formatLightningLane(r.lightning_lane);
      if (llTxt) badges.push(`<span class="badge ll">${esc(llTxt)}</span>`);
      const distTxt = formatDist(rideDistanceMeters(r));
      if (distTxt) badges.push(`<span class="badge dist">📍 ${esc(distTxt)}</span>`);
      if (r.predicted_wait_30m != null && r.is_open) {
        badges.push(`<span class="badge fcst">30m est: ${Math.round(r.predicted_wait_30m)}m</span>`);
      }
      if (r.actual_wait_summary && r.actual_wait_summary.avg_bias_minutes != null) {
        const b = r.actual_wait_summary.avg_bias_minutes;
        const sign = b > 0 ? "+" : "";
        badges.push(`<span class="badge ${b <= 0 ? "drop" : "rise"}">⏱ ${sign}${b}m actual</span>`);
      }
      if (isDeal) badges.push(`<span class="badge drop">Target ≤ ${wEntry.threshold}m!</span>`);

      const waitNum = isDown ? "!" : (r.is_open ? (r.wait_minutes != null ? `${r.wait_minutes}` : "?") : "—");
      const waitUnit = isDown ? "DOWN" : (isRefurb ? "REFURB" : (r.is_open ? "MIN" : "CLOSED"));
      const subParts = [];
      if (opts.parkName) subParts.push(opts.parkName);
      if (r.land_name) subParts.push(r.land_name);
      if (r.ride_type && r.ride_type.toLowerCase() !== "unclassified") subParts.push(r.ride_type);

      let actionsHtml = "";
      if (opts.inPlan) {
        const reorder = planStrategy === "custom"
          ? `<div style="display:flex;gap:3px;">
               <button class="mini-act" style="min-width:26px;padding:3px 5px;" data-move="up" data-key="${k}" type="button">↑</button>
               <button class="mini-act" style="min-width:26px;padding:3px 5px;" data-move="down" data-key="${k}" type="button">↓</button>
             </div>`
          : "";
        actionsHtml = `<div class="card-actions">
          <button class="mini-act ${isDone ? "done-on" : ""}" data-done="${k}" type="button">${isDone ? "✓ Done" : "○ Ride"}</button>
          ${reorder}
          <button class="mini-act" data-plan="${k}" type="button">✕</button>
        </div>`;
      } else {
        actionsHtml = `<div class="card-actions">
          <button class="mini-act ${wEntry ? "star-on" : ""}" data-star="${k}" type="button">${wEntry ? "★" : "☆"}</button>
          <button class="mini-act ${pEntry ? "on" : ""}" data-plan="${k}" type="button">${pEntry ? "✓ Plan" : "+ Plan"}</button>
        </div>`;
      }

      return `<div class="ride-card ${isDeal ? "deal" : ""} ${isDown ? "down-card" : ""} ${isDone ? "done-card" : ""}" data-park="${r.park_id}" data-ride="${r.ride_id}">
        <div class="wait-box ${waitClass(r)}">
          <div class="wait-num">${esc(waitNum)}</div>
          <div class="wait-unit">${esc(waitUnit)}</div>
        </div>
        <div class="ride-main">
          <div class="ride-name">${esc(r.ride_name || `Ride ${r.ride_id}`)}</div>
          <div class="ride-sub">${esc(subParts.join(" · ") || "Attraction")}</div>
          ${badges.length ? `<div class="ride-meta">${badges.join("")}</div>` : ""}
        </div>
        ${actionsHtml}
      </div>`;
    }

    function renderShowsList() {
      const list = document.getElementById("ride-list");
      const q = document.getElementById("ride-search").value.trim().toLowerCase();
      const filtered = currentShows.filter((s) => !q || s.name.toLowerCase().includes(q));
      if (!filtered.length) {
        list.innerHTML = `<div class="empty">No live showtimes available for this park right now.</div>`;
        return;
      }
      list.innerHTML = filtered.map((s) => {
        const times = (s.showtimes || []).map(formatTimeShort).filter(Boolean).slice(0, 6);
        const dist = (userLocation && s.lat != null && s.lon != null)
          ? formatDist(Math.round(haversineMeters(userLocation.lat, userLocation.lon, s.lat, s.lon)))
          : null;
        return `<div class="ride-card" style="cursor:default;">
          <div class="wait-box wait-low" style="min-width:58px;"><div class="wait-num">🎭</div><div class="wait-unit">SHOW</div></div>
          <div class="ride-main">
            <div class="ride-name">${esc(s.name)}</div>
            <div class="ride-sub">${esc(s.status || "Scheduled")}${dist ? ` · 📍 ${esc(dist)}` : ""}</div>
            <div class="ride-meta">${times.length ? times.map((t) => `<span class="badge live">${esc(t)}</span>`).join("") : `<span class="badge">Check park guide</span>`}</div>
          </div>
        </div>`;
      }).join("");
    }

    function renderLive() {
      const openRides = currentRides.filter((r) => r.is_open && r.wait_minutes != null);
      const waits = openRides.map((r) => r.wait_minutes).sort((a, b) => a - b);
      document.getElementById("kpi-open").textContent = String(openRides.length);
      document.getElementById("kpi-med").textContent = waits.length ? `${waits[Math.floor(waits.length / 2)]}m` : "—";
      document.getElementById("kpi-short").textContent = waits.length ? `${waits[0]}m` : "—";
      document.getElementById("kpi-peak").textContent = waits.length ? `${waits[waits.length - 1]}m` : "—";

      if (currentFilter === "shows") { renderShowsList(); return; }

      const q = document.getElementById("ride-search").value.trim().toLowerCase();
      const sort = document.getElementById("ride-sort").value;
      let filtered = currentRides.filter((r) => {
        const op = r.operating_status || (r.is_open ? "OPERATING" : "CLOSED");
        if (currentFilter === "open" && !r.is_open) return false;
        if (currentFilter === "short" && (!r.is_open || r.wait_minutes == null || r.wait_minutes > 30)) return false;
        if (currentFilter === "dropping" && !(r.is_open && r.wait_change_15m != null && r.wait_change_15m < 0)) return false;
        if (currentFilter === "down" && op !== "DOWN") return false;
        if (q) {
          const hay = `${r.ride_name || ""} ${r.land_name || ""}`.toLowerCase();
          if (!hay.includes(q)) return false;
        }
        return true;
      });

      filtered.sort((a, b) => {
        if (sort === "name") return String(a.ride_name || "").localeCompare(String(b.ride_name || ""));
        if (sort === "near_me") {
          const da = rideDistanceMeters(a);
          const db = rideDistanceMeters(b);
          const sa = (a.is_open && a.wait_minutes != null ? a.wait_minutes : 999) + (da != null ? da / 75 : 500);
          const sb = (b.is_open && b.wait_minutes != null ? b.wait_minutes : 999) + (db != null ? db / 75 : 500);
          return sa - sb;
        }
        const aw = a.is_open && a.wait_minutes != null ? a.wait_minutes : (sort === "wait_asc" ? 9999 : -1);
        const bw = b.is_open && b.wait_minutes != null ? b.wait_minutes : (sort === "wait_asc" ? 9999 : -1);
        return sort === "wait_asc" ? aw - bw : bw - aw;
      });

      const list = document.getElementById("ride-list");
      if (!filtered.length) {
        list.innerHTML = `<div class="empty">No rides match this filter right now. Try <strong>All rides</strong> or switch parks above.</div>`;
        return;
      }
      list.innerHTML = filtered.map((r) => renderRideCard(r)).join("");
      bindCardEvents(list, currentRides);
    }

    function togglePlanItem(pid, rid, ridesPool) {
      const k = rKey(pid, rid);
      const plan = getPlan();
      const idx = plan.findIndex((x) => x.key === k);
      if (idx >= 0) plan.splice(idx, 1);
      else {
        const ride = ridesPool.find((x) => x.park_id === pid && x.ride_id === rid);
        const park = allParks.find((p) => p.park_id === pid);
        plan.push({
          key: k, park_id: pid, ride_id: rid,
          ride_name: ride?.ride_name || `Ride ${rid}`,
          park_name: SHORT_NAMES[pid] || park?.park_name || `Park ${pid}`,
          done: false,
        });
      }
      savePlan(plan);
    }

    function bindCardEvents(container, ridesPool) {
      container.querySelectorAll("[data-star]").forEach((btn) => {
        btn.addEventListener("click", (e) => {
          e.stopPropagation();
          const k = btn.getAttribute("data-star");
          const [pid, rid] = k.split(":").map(Number);
          const wl = getWatchlist();
          if (wl[k]) delete wl[k];
          else {
            const ride = ridesPool.find((x) => x.park_id === pid && x.ride_id === rid);
            const park = allParks.find((p) => p.park_id === pid);
            wl[k] = {
              park_id: pid, ride_id: rid,
              ride_name: ride?.ride_name || `Ride ${rid}`,
              park_name: SHORT_NAMES[pid] || park?.park_name || `Park ${pid}`,
              threshold: 30,
            };
          }
          saveWatchlist(wl);
          refreshActiveTabView();
        });
      });

      container.querySelectorAll("[data-plan]").forEach((btn) => {
        btn.addEventListener("click", (e) => {
          e.stopPropagation();
          const [pid, rid] = btn.getAttribute("data-plan").split(":").map(Number);
          togglePlanItem(pid, rid, ridesPool);
          refreshActiveTabView();
        });
      });

      container.querySelectorAll("[data-done]").forEach((btn) => {
        btn.addEventListener("click", (e) => {
          e.stopPropagation();
          const k = btn.getAttribute("data-done");
          const plan = getPlan();
          const item = plan.find((x) => x.key === k);
          if (item) { item.done = !item.done; savePlan(plan); renderPlan(); }
        });
      });

      container.querySelectorAll("[data-move]").forEach((btn) => {
        btn.addEventListener("click", (e) => {
          e.stopPropagation();
          const k = btn.getAttribute("data-key");
          const dir = btn.getAttribute("data-move");
          const plan = getPlan();
          const i = plan.findIndex((x) => x.key === k);
          const j = dir === "up" ? i - 1 : i + 1;
          if (i >= 0 && j >= 0 && j < plan.length) {
            [plan[i], plan[j]] = [plan[j], plan[i]];
            savePlan(plan);
            renderPlan();
          }
        });
      });

      container.querySelectorAll(".ride-card").forEach((card) => {
        card.addEventListener("click", () => {
          const pid = Number(card.getAttribute("data-park"));
          const rid = Number(card.getAttribute("data-ride"));
          const ride = ridesPool.find((x) => x.park_id === pid && x.ride_id === rid);
          if (ride) openDetailSheet(ride);
        });
      });
    }

    function renderInteractiveChart(points) {
      const wrap = document.getElementById("chart-wrap");
      const readout = document.getElementById("chart-readout");
      const openPts = points.filter((p) => p.is_open && p.wait_minutes != null);
      if (points.length < 2 || !openPts.length) {
        readout.textContent = "Not enough points yet";
        wrap.innerHTML = `<div style="text-align:center;color:var(--muted);font-size:12px;padding:18px 0;">Wait trend appears once 2+ open polls are collected today.</div>`;
        return;
      }

      const W = 560, H = 136, padL = 34, padR = 12, padT = 12, padB = 22;
      const plotW = W - padL - padR, plotH = H - padT - padB;
      const maxW = Math.max(20, ...openPts.map((p) => p.wait_minutes));
      const yMax = Math.ceil(maxW / 10) * 10;

      const coords = points.map((p, idx) => {
        const x = padL + (idx / (points.length - 1)) * plotW;
        const y = (p.is_open && p.wait_minutes != null)
          ? padT + plotH - (p.wait_minutes / yMax) * plotH
          : padT + plotH;
        return { x, y, ...p };
      });

      let lineD = "", areaD = "", started = false;
      coords.forEach((c) => {
        if (!c.is_open || c.wait_minutes == null) { started = false; return; }
        lineD += `${started ? "L" : "M"} ${c.x.toFixed(1)} ${c.y.toFixed(1)} `;
        started = true;
      });
      const firstOpen = coords.find((c) => c.is_open && c.wait_minutes != null);
      const lastOpen = [...coords].reverse().find((c) => c.is_open && c.wait_minutes != null);
      if (firstOpen && lastOpen) {
        areaD = `${lineD} L ${lastOpen.x.toFixed(1)} ${(padT + plotH).toFixed(1)} L ${firstOpen.x.toFixed(1)} ${(padT + plotH).toFixed(1)} Z`;
      }

      const latest = coords[coords.length - 1];
      readout.textContent = `${latest.is_open ? `${latest.wait_minutes ?? "?"}m` : "Closed"} · ${formatTimeShort(latest.observed_at)}`;

      wrap.innerHTML = `<svg id="trend-svg" viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;display:block;">
        <defs>
          <linearGradient id="cg" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stop-color="#38BDF8" stop-opacity="0.32" />
            <stop offset="100%" stop-color="#38BDF8" stop-opacity="0.02" />
          </linearGradient>
        </defs>
        <line x1="${padL}" y1="${padT}" x2="${W - padR}" y2="${padT}" stroke="#243452" stroke-dasharray="3 3" />
        <line x1="${padL}" y1="${padT + plotH / 2}" x2="${W - padR}" y2="${padT + plotH / 2}" stroke="#243452" stroke-dasharray="3 3" />
        <line x1="${padL}" y1="${padT + plotH}" x2="${W - padR}" y2="${padT + plotH}" stroke="#243452" />
        <text x="${padL - 5}" y="${padT + 4}" text-anchor="end" fill="#94a3b8" font-size="10">${yMax}m</text>
        <text x="${padL - 5}" y="${padT + plotH / 2 + 4}" text-anchor="end" fill="#94a3b8" font-size="10">${Math.round(yMax / 2)}m</text>
        <text x="${padL - 5}" y="${padT + plotH + 3}" text-anchor="end" fill="#94a3b8" font-size="10">0m</text>
        <text x="${padL}" y="${H - 4}" fill="#94a3b8" font-size="10">${esc(formatTimeShort(coords[0].observed_at))}</text>
        <text x="${W - padR}" y="${H - 4}" text-anchor="end" fill="#94a3b8" font-size="10">${esc(formatTimeShort(latest.observed_at))}</text>
        ${areaD ? `<path d="${areaD}" fill="url(#cg)" />` : ""}
        ${lineD ? `<path d="${lineD}" fill="none" stroke="#38BDF8" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round" />` : ""}
        <line id="scrub-line" x1="${latest.x}" y1="${padT}" x2="${latest.x}" y2="${padT + plotH}" stroke="#fbbf24" stroke-width="1.5" stroke-dasharray="3 2" />
        <circle id="scrub-dot" cx="${latest.x}" cy="${latest.y}" r="4.5" fill="#fbbf24" stroke="#0b1120" stroke-width="1.5" />
      </svg>`;

      const svg = document.getElementById("trend-svg");
      const sLine = document.getElementById("scrub-line");
      const sDot = document.getElementById("scrub-dot");
      const scrub = (clientX) => {
        const rect = svg.getBoundingClientRect();
        const relX = ((clientX - rect.left) / rect.width) * W;
        let best = coords[0], bestDist = Infinity;
        for (const c of coords) {
          const d = Math.abs(c.x - relX);
          if (d < bestDist) { bestDist = d; best = c; }
        }
        sLine.setAttribute("x1", best.x); sLine.setAttribute("x2", best.x);
        sDot.setAttribute("cx", best.x); sDot.setAttribute("cy", best.y);
        readout.textContent = `${best.is_open ? `${best.wait_minutes ?? "?"} min` : "Closed"} at ${formatTimeShort(best.observed_at)}`;
      };
      svg.addEventListener("pointermove", (e) => { if (e.buttons || e.pointerType === "touch") scrub(e.clientX); });
      svg.addEventListener("pointerdown", (e) => { scrub(e.clientX); });
    }

    async function openDetailSheet(ride) {
      activeRide = ride;
      const park = allParks.find((p) => p.park_id === ride.park_id);
      const opStatus = ride.operating_status || (ride.is_open ? "OPERATING" : "CLOSED");
      document.getElementById("sh-name").textContent = ride.ride_name || `Ride ${ride.ride_id}`;
      document.getElementById("sh-sub").textContent = `${park?.park_name || ""} · ${ride.land_name || "Attraction"}`;
      document.getElementById("sh-wait").textContent = ride.is_open ? `${ride.wait_minutes ?? "?"} min (${opStatus})` : opStatus;
      const ch = ride.wait_change_15m;
      document.getElementById("sh-change").textContent = ch == null ? "—" : `${ch > 0 ? "+" : ""}${ch} min`;
      document.getElementById("sh-age").textContent = ride.observed_at ? formatAge(ride.observed_at) : "—";

      const llTxt = formatLightningLane(ride.lightning_lane);
      document.getElementById("sh-ll-row").style.display = llTxt ? "flex" : "none";
      document.getElementById("sh-ll").textContent = llTxt || "—";

      document.getElementById("sh-sr-row").style.display = ride.single_rider_wait != null ? "flex" : "none";
      document.getElementById("sh-sr").textContent = ride.single_rider_wait != null ? `${ride.single_rider_wait} min` : "—";

      const act = ride.actual_wait_summary;
      document.getElementById("sh-actual-row").style.display = act ? "flex" : "none";
      if (act) {
        const b = act.avg_bias_minutes;
        const bStr = b != null ? ` (${b > 0 ? "+" : ""}${b}m vs posted)` : "";
        document.getElementById("sh-actual").textContent = `${act.avg_actual_minutes}m avg${bStr} · ${act.sample_count} logs`;
      }

      const wl = getWatchlist();
      const k = rKey(ride.park_id, ride.ride_id);
      const entry = wl[k];
      const inPlan = getPlan().some((x) => x.key === k);
      const slider = document.getElementById("sh-threshold");
      slider.value = String(entry ? entry.threshold : 30);
      document.getElementById("sh-threshold-val").textContent = `≤ ${slider.value}m`;
      document.getElementById("sh-watch-toggle").textContent = entry ? "★ Unwatch" : "★ Watch";
      document.getElementById("sh-plan-toggle").textContent = inPlan ? "✓ In My Plan" : "+ My Plan";

      document.getElementById("chart-readout").textContent = "Loading…";
      document.getElementById("chart-wrap").innerHTML = "";
      const hBox = document.getElementById("sh-horizons");
      hBox.innerHTML = `<div class="h-card"><div class="h-min">+15m</div><div class="h-val">…</div></div>
        <div class="h-card"><div class="h-min">+30m</div><div class="h-val">…</div></div>
        <div class="h-card"><div class="h-min">+60m</div><div class="h-val">…</div></div>`;
      document.getElementById("detail-backdrop").classList.add("open");

      apiFetch(`/v1/parks/${ride.park_id}/rides/${ride.ride_id}/today?hours=12`)
        .then((res) => renderInteractiveChart(res.data || []))
        .catch(() => renderInteractiveChart([]));

      try {
        const res = await apiFetch(`/v1/parks/${ride.park_id}/forecast-horizons?ride_id=${ride.ride_id}&limit=30`);
        const byH = {};
        (res.data || []).forEach((row) => {
          if (!byH[row.horizon_minutes] || row.model_name === "adaptive_seasonal") byH[row.horizon_minutes] = row;
        });
        hBox.innerHTML = [15, 30, 60].map((m) => {
          const r = byH[m];
          if (!r || r.predicted_wait_minutes == null) {
            return `<div class="h-card"><div class="h-min">+${m} min</div><div class="h-val">—</div><div class="h-rng">Pending</div></div>`;
          }
          const rng = (r.lower_wait_minutes != null && r.upper_wait_minutes != null)
            ? `${Math.round(r.lower_wait_minutes)}–${Math.round(r.upper_wait_minutes)}m`
            : (r.confidence_label || r.model_name);
          return `<div class="h-card"><div class="h-min">+${m} min</div><div class="h-val">${Math.round(r.predicted_wait_minutes)}m</div><div class="h-rng">${esc(rng)}</div></div>`;
        }).join("");
      } catch {
        hBox.innerHTML = `<div class="h-card" style="grid-column:span 3;"><div class="h-rng">Forecasts unavailable</div></div>`;
      }
    }

    async function ensureParksLoaded(parkIds) {
      const pool = [];
      for (const pid of parkIds) {
        if (parkRideCache[pid]) pool.push(...parkRideCache[pid]);
        else {
          try {
            const res = await apiFetch(`/v1/parks/${pid}/live`);
            parkRideCache[pid] = res.data || [];
            pool.push(...parkRideCache[pid]);
          } catch {}
        }
      }
      return pool;
    }

    async function renderPlan() {
      const box = document.getElementById("plan-list");
      const plan = getPlan();
      if (!plan.length) {
        document.getElementById("plan-left").textContent = "0";
        document.getElementById("plan-total").textContent = "0m";
        document.getElementById("plan-done").textContent = "0";
        box.innerHTML = `<div class="empty">Tap <strong>+ Plan</strong> on rides in the Live tab to build your park queue order.</div>`;
        return;
      }
      const pool = await ensureParksLoaded([...new Set(plan.map((x) => x.park_id))]);
      const items = plan.map((p, idx) => {
        const live = pool.find((r) => r.park_id === p.park_id && r.ride_id === p.ride_id) || {
          park_id: p.park_id, ride_id: p.ride_id, ride_name: p.ride_name, is_open: false, wait_minutes: null,
        };
        return { p, live, idx };
      });

      const remaining = items.filter((x) => !x.p.done);
      const totalWait = remaining.reduce((s, x) => s + (x.live.is_open && x.live.wait_minutes != null ? x.live.wait_minutes : 0), 0);
      document.getElementById("plan-left").textContent = String(remaining.length);
      document.getElementById("plan-total").textContent = `${totalWait}m`;
      document.getElementById("plan-done").textContent = String(items.length - remaining.length);

      const ordered = [...items].sort((a, b) => {
        if (a.p.done !== b.p.done) return a.p.done ? 1 : -1;
        if (planStrategy === "custom") return a.idx - b.idx;
        const aOpen = a.live.is_open && a.live.wait_minutes != null;
        const bOpen = b.live.is_open && b.live.wait_minutes != null;
        if (aOpen !== bOpen) return aOpen ? -1 : 1;
        if (!aOpen) return a.idx - b.idx;
        if (planStrategy === "shortest") return a.live.wait_minutes - b.live.wait_minutes;
        const score = (r) => {
          let s = r.wait_minutes;
          if (r.wait_change_15m != null && r.wait_change_15m < 0) s -= 10;
          if (r.predicted_wait_30m != null && r.wait_minutes < r.predicted_wait_30m) s -= 8;
          return s;
        };
        return score(a.live) - score(b.live);
      });

      box.innerHTML = ordered.map((x) => renderRideCard(x.live, { inPlan: true, parkName: x.p.park_name })).join("");
      bindCardEvents(box, ordered.map((x) => x.live));
    }

    async function renderWatchlist() {
      document.getElementById("watch-alert-dot").classList.remove("show");
      const box = document.getElementById("watchlist-content");
      const entries = Object.values(getWatchlist());
      if (!entries.length) {
        box.innerHTML = `<div class="empty">Tap <strong>☆</strong> on any ride to track wait drops and reopenings here.</div>`;
        return;
      }
      const pool = await ensureParksLoaded([...new Set(entries.map((e) => e.park_id))]);
      const cards = entries.map((e) => {
        const live = pool.find((r) => r.park_id === e.park_id && r.ride_id === e.ride_id) || {
          park_id: e.park_id, ride_id: e.ride_id, ride_name: e.ride_name, is_open: false, wait_minutes: null,
        };
        const isDeal = live.is_open && live.wait_minutes != null && live.wait_minutes <= e.threshold;
        return { live, parkName: e.park_name, isDeal };
      });
      cards.sort((a, b) => Number(b.isDeal) - Number(a.isDeal));
      box.innerHTML = cards.map((c) => renderRideCard(c.live, { parkName: c.parkName })).join("");
      bindCardEvents(box, cards.map((c) => c.live));
    }

    function checkWatchlistAlerts(rides) {
      const wl = getWatchlist();
      for (const r of rides) {
        const k = rKey(r.park_id, r.ride_id);
        const prev = prevRideState[k];
        prevRideState[k] = { is_open: r.is_open, wait: r.wait_minutes };
        const entry = wl[k];
        if (!entry || !prev) continue;
        if (!prev.is_open && r.is_open) {
          showToast(`${r.ride_name} just reopened (${r.wait_minutes ?? "?"} min)!`, true);
        } else if (
          r.is_open && r.wait_minutes != null && r.wait_minutes <= entry.threshold &&
          (prev.wait == null || prev.wait > entry.threshold)
        ) {
          showToast(`${r.ride_name} dropped to ${r.wait_minutes} min (target ≤ ${entry.threshold}m)!`, true);
        }
      }
    }

    async function loadParkRides(parkId, silent = false) {
      if (parkId == null) return;
      currentParkId = Number(parkId);
      localStorage.setItem(LS_PARK, String(currentParkId));
      renderParkPills();
      try {
        const res = await apiFetch(`/v1/parks/${currentParkId}/live`);
        currentRides = res.data || [];
        currentShows = res.shows || [];
        parkRideCache[currentParkId] = currentRides;
        lastMeta = res;
        checkWatchlistAlerts(currentRides);
        setFreshness(res.live_observed_at || res.built_at, res.live_source, false);
        showBanner("");
        updateMetaPanel();
        refreshActiveTabView();
        flushPendingTimings();
      } catch (err) {
        if (!silent && err.message !== "Unauthorized") {
          setFreshness(lastMeta.live_observed_at || lastMeta.built_at, lastMeta.live_source, true);
          showBanner("Could not reach server — showing cached waits if available.");
        }
      }
    }

    function updateMetaPanel() {
      document.getElementById("meta-source").textContent = lastMeta.live_source === "raw_tail" ? "Live Raw Tail (0–5m)" : "Published Warehouse";
      document.getElementById("meta-tp").textContent = lastMeta.themeparks_enriched ? "Active (Status, LL, SR, GPS)" : "Queue-Times only";
      document.getElementById("meta-live-obs").textContent = lastMeta.live_observed_at ? formatAge(lastMeta.live_observed_at) : "—";
      document.getElementById("meta-version").textContent = lastMeta.version || "—";
      document.getElementById("meta-fav-count").textContent = `${(appConfig.favorite_park_ids || []).length} parks`;
      document.getElementById("meta-pending-timings").textContent = String(getPendingTimings().length);
      document.getElementById("foot-attribution").innerHTML = lastMeta.themeparks_enriched
        ? `Powered by <a href="https://queue-times.com/" target="_blank" rel="noopener">Queue-Times.com</a> &amp; <a href="https://themeparks.wiki/" target="_blank" rel="noopener">ThemeParks.wiki</a>`
        : `Wait times powered by <a href="https://queue-times.com/" target="_blank" rel="noopener">Queue-Times.com</a>`;
    }

    function refreshActiveTabView() {
      if (currentTab === "live") renderLive();
      else if (currentTab === "plan") renderPlan();
      else if (currentTab === "watchlist") renderWatchlist();
      else if (currentTab === "settings") updateMetaPanel();
    }

    function switchTab(tab) {
      currentTab = tab;
      ["live", "plan", "watchlist", "settings"].forEach((t) => {
        document.getElementById(`tab-${t}`).classList.toggle("hidden", t !== tab);
      });
      document.querySelectorAll(".nav-btn").forEach((b) => {
        b.classList.toggle("active", b.getAttribute("data-tab") === tab);
      });
      refreshActiveTabView();
    }

    function scheduleAutoRefresh() {
      if (autoRefreshTimer) clearInterval(autoRefreshTimer);
      if (!getPrefs().autoRefresh) return;
      autoRefreshTimer = setInterval(() => {
        if (!document.hidden && currentParkId != null) {
          parkRideCache = {};
          loadParkRides(currentParkId, true);
        }
      }, 60000);
    }

    function requestGps() {
      if (!navigator.geolocation) {
        showBanner("GPS is not supported in this browser.");
        return;
      }
      navigator.geolocation.getCurrentPosition(
        (pos) => {
          userLocation = { lat: pos.coords.latitude, lon: pos.coords.longitude };
          document.getElementById("gps-btn").classList.add("active");
          document.getElementById("ride-sort").value = "near_me";
          showToast("GPS locked — sorting by closest short waits!");
          renderLive();
        },
        () => showBanner("Could not read GPS location — allow location access to use Near Me."),
        { enableHighAccuracy: true, timeout: 8000 }
      );
    }

    async function bootstrap() {
      updateNavCounts();
      renderTimerBar();
      const prefs = getPrefs();
      document.getElementById("auto-refresh-toggle").checked = prefs.autoRefresh;
      document.getElementById("sound-alert-toggle").checked = prefs.soundAlert;
      document.getElementById("nickname-input").value = prefs.nickname || "";
      document.getElementById("apikey-input").value = localStorage.getItem(LS_API) || "";
      try {
        const cfgRes = await fetch("/app/config");
        if (cfgRes.ok) appConfig = await cfgRes.json();
      } catch {}
      try {
        const res = await apiFetch("/v1/parks");
        allParks = res.data || [];
        lastMeta = res;
        renderParkPills();
        await loadParkRides(currentParkId);
        scheduleAutoRefresh();
      } catch (err) {
        if (err.message !== "Unauthorized") {
          setFreshness(null, "warehouse", true);
          showBanner("Waiting for warehouse publication or network connection.");
        }
      }
    }

    document.getElementById("refresh-btn").addEventListener("click", () => {
      parkRideCache = {};
      loadParkRides(currentParkId);
    });
    document.getElementById("gps-btn").addEventListener("click", requestGps);
    document.getElementById("toast-dismiss").addEventListener("click", () => {
      document.getElementById("alert-toast").classList.remove("show");
    });
    document.getElementById("timer-boarded").addEventListener("click", submitFinishedTimer);
    document.getElementById("timer-cancel").addEventListener("click", () => saveActiveTimer(null));
    document.getElementById("sh-start-timer").addEventListener("click", () => {
      if (!activeRide) return;
      saveActiveTimer({
        park_id: activeRide.park_id,
        ride_id: activeRide.ride_id,
        ride_name: activeRide.ride_name || `Ride ${activeRide.ride_id}`,
        posted_minutes: activeRide.is_open ? activeRide.wait_minutes : null,
        entered_at: new Date().toISOString(),
      });
      document.getElementById("detail-backdrop").classList.remove("open");
      showToast(`Stopwatch started for ${activeRide.ride_name}!`);
    });
    document.getElementById("ride-search").addEventListener("input", renderLive);
    document.getElementById("ride-sort").addEventListener("change", (e) => {
      if (e.target.value === "near_me" && !userLocation) requestGps();
      else renderLive();
    });
    document.getElementById("filter-chips").querySelectorAll(".chip").forEach((c) => {
      c.addEventListener("click", () => {
        currentFilter = c.getAttribute("data-filter");
        document.querySelectorAll("#filter-chips .chip").forEach((x) => x.classList.toggle("active", x === c));
        renderLive();
      });
    });
    document.getElementById("plan-strategies").querySelectorAll("[data-strategy]").forEach((c) => {
      c.addEventListener("click", () => {
        planStrategy = c.getAttribute("data-strategy");
        document.querySelectorAll("#plan-strategies [data-strategy]").forEach((x) => x.classList.toggle("active", x === c));
        renderPlan();
      });
    });
    document.getElementById("plan-reset-done").addEventListener("click", () => {
      savePlan(getPlan().map((x) => ({ ...x, done: false })));
      renderPlan();
    });
    document.querySelectorAll(".nav-btn").forEach((b) => {
      b.addEventListener("click", () => switchTab(b.getAttribute("data-tab")));
    });
    document.getElementById("auto-refresh-toggle").addEventListener("change", (e) => {
      const p = getPrefs(); p.autoRefresh = e.target.checked; savePrefs(p); scheduleAutoRefresh();
    });
    document.getElementById("sound-alert-toggle").addEventListener("change", (e) => {
      const p = getPrefs(); p.soundAlert = e.target.checked; savePrefs(p);
    });
    document.getElementById("nickname-save").addEventListener("click", () => {
      const p = getPrefs();
      p.nickname = document.getElementById("nickname-input").value.trim().slice(0, 40);
      savePrefs(p);
      showToast("Nickname saved for line timing logs.");
    });
    document.getElementById("apikey-save").addEventListener("click", () => {
      localStorage.setItem(LS_API, document.getElementById("apikey-input").value.trim());
      showBanner("");
      switchTab("live");
      bootstrap();
    });
    document.getElementById("sh-close").addEventListener("click", () => {
      document.getElementById("detail-backdrop").classList.remove("open");
    });
    document.getElementById("detail-backdrop").addEventListener("click", (e) => {
      if (e.target.id === "detail-backdrop") e.target.classList.remove("open");
    });
    document.getElementById("sh-threshold").addEventListener("input", (e) => {
      const val = Number(e.target.value);
      document.getElementById("sh-threshold-val").textContent = `≤ ${val}m`;
      if (!activeRide) return;
      const wl = getWatchlist();
      const k = rKey(activeRide.park_id, activeRide.ride_id);
      if (wl[k]) { wl[k].threshold = val; saveWatchlist(wl); }
    });
    document.getElementById("sh-watch-toggle").addEventListener("click", () => {
      if (!activeRide) return;
      const wl = getWatchlist();
      const k = rKey(activeRide.park_id, activeRide.ride_id);
      if (wl[k]) {
        delete wl[k];
        document.getElementById("sh-watch-toggle").textContent = "★ Watch";
      } else {
        const park = allParks.find((p) => p.park_id === activeRide.park_id);
        wl[k] = {
          park_id: activeRide.park_id, ride_id: activeRide.ride_id,
          ride_name: activeRide.ride_name || `Ride ${activeRide.ride_id}`,
          park_name: SHORT_NAMES[activeRide.park_id] || park?.park_name || `Park ${activeRide.park_id}`,
          threshold: Number(document.getElementById("sh-threshold").value),
        };
        document.getElementById("sh-watch-toggle").textContent = "★ Unwatch";
      }
      saveWatchlist(wl);
      refreshActiveTabView();
    });
    document.getElementById("sh-plan-toggle").addEventListener("click", () => {
      if (!activeRide) return;
      togglePlanItem(activeRide.park_id, activeRide.ride_id, currentRides);
      const k = rKey(activeRide.park_id, activeRide.ride_id);
      document.getElementById("sh-plan-toggle").textContent = getPlan().some((x) => x.key === k) ? "✓ In My Plan" : "+ My Plan";
      refreshActiveTabView();
    });

    if ("serviceWorker" in navigator) {
      navigator.serviceWorker.register("/sw.js").catch(() => {});
    }

    bootstrap();
  </script>
</body>
</html>
"""
