"""Self-contained mobile-first Progressive Web App served by FastAPI (Pocket Almanac v4)."""

from __future__ import annotations

ICON_SVG = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128">
  <rect width="128" height="128" rx="30" fill="#173328"/>
  <rect x="6" y="6" width="116" height="116" rx="24" fill="none" stroke="#E5C072" stroke-opacity="0.55" stroke-width="4"/>
  <path d="M 32 92 L 88 92 C 100 92, 100 64, 80 64 L 48 64 C 28 64, 28 36, 40 36 L 96 36"
        fill="none" stroke="#FBF6EB" stroke-width="11" stroke-linecap="round" stroke-linejoin="round"/>
  <circle cx="96" cy="36" r="9.5" fill="#E5C072"/>
</svg>
"""

MANIFEST_JSON: dict[str, object] = {
    "name": "SwitchBack — Theme Park Companion",
    "short_name": "SwitchBack",
    "description": "Pocket Almanac park wait tracker with Daylight & Lantern Night themes, live GPS park map, Lightning Lane, and line stopwatch.",
    "start_url": "/app",
    "scope": "/",
    "display": "standalone",
    "background_color": "#173328",
    "theme_color": "#173328",
    "icons": [
        {
            "src": "/icon.svg",
            "sizes": "any",
            "type": "image/svg+xml",
            "purpose": "any maskable",
        }
    ],
}

SERVICE_WORKER_JS = """const CACHE_NAME = "switchback-pwa-v14";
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
  if (url.pathname.startsWith("/v1/") || url.pathname === "/app/config") {
    event.respondWith(
      fetch(req).catch(() => caches.match(req))
    );
    return;
  }
  event.respondWith(
    fetch(req).then((resp) => {
      if (resp && resp.status === 200 && resp.type === "basic") {
        const copy = resp.clone();
        caches.open(CACHE_NAME).then((cache) => cache.put(req, copy));
      }
      return resp;
    }).catch(() => caches.match(req))
  );
});
"""

MOBILE_APP_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover" />
  <meta name="theme-color" content="#173328" id="meta-theme-color" />
  <meta name="apple-mobile-web-app-capable" content="yes" />
  <meta name="apple-mobile-web-app-status-bar-style" content="black-translucent" />
  <meta name="apple-mobile-web-app-title" content="SwitchBack" />
  <link rel="manifest" href="/manifest.webmanifest" />
  <link rel="icon" href="/icon.svg" type="image/svg+xml" />
  <link rel="apple-touch-icon" href="/icon.svg" />
  <link rel="preconnect" href="https://fonts.googleapis.com" />
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
  <link href="https://fonts.googleapis.com/css2?family=Bricolage+Grotesque:opsz,wght@12..96,400;12..96,500;12..96,600;12..96,700;12..96,800&display=swap" rel="stylesheet" />
  <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" crossorigin="" />
  <link rel="stylesheet" href="https://unpkg.com/leaflet.markercluster@1.5.3/dist/MarkerCluster.css" crossorigin="" />
  <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js" crossorigin=""></script>
  <script src="https://unpkg.com/leaflet.markercluster@1.5.3/dist/leaflet.markercluster.js" crossorigin=""></script>
  <title>SwitchBack — Park Almanac</title>
  <style>
    :root {
      /* Daylight Parchment — Red-Green Colorblind Safe (Teal / Ochre / Berry) */
      --paper: #F9F3E6;
      --paper-soft: #EFE7D6;
      --ink: #15261F;
      --pine: #17362A;
      --muted: #5C5447;
      --brass: #8C5E14;
      --rule: rgba(21, 38, 31, 0.13);
      --rule-strong: rgba(21, 38, 31, 0.22);

      /* R/G Colorblind-Safe Wait Tiers (Deuteranopia & Protanopia Tested) */
      --tier-low: #0B6B7C;       /* Deep Alpine Teal + Circle ● */
      --tier-low-bg: rgba(11, 107, 124, 0.11);
      --tier-mid: #A85E00;       /* High-Contrast Ochre + Diamond ◆ */
      --tier-mid-bg: rgba(168, 94, 0, 0.12);
      --tier-high: #962362;      /* Deep Berry Magenta + Triangle ▲ */
      --tier-high-bg: rgba(150, 35, 98, 0.11);
      --tier-down: #9A4A00;
      --tier-down-bg: rgba(168, 94, 0, 0.14);

      /* Metadata accents */
      --ll-color: #673282;
      --sr-color: #16549B;
      --drop-color: #0B6B7C;
      --rise-color: #962362;

      /* Chrome */
      --hero-bg: linear-gradient(155deg, #1E4435 0%, #122B21 100%);
      --dock-bg: rgba(23, 54, 42, 0.95);
      --dock-ink: rgba(251, 246, 235, 0.72);
      --dock-act-bg: #FBF6EB;
      --dock-act-fg: #17362A;
      --sheet-bg: #F9F3E6;
      --cta-bg: #17362A;
      --cta-fg: #FBF6EB;
      --cta-2-bg: #962362;
      --cta-2-fg: #FFFDF8;
      --chart-stroke: #0B6B7C;
      --chart-dot: #962362;
      --map-bg: radial-gradient(circle at 50% 45%, #F8F1E1 0%, #E9DFC6 100%);
      --map-path: #FDF9EE;
      --map-contour: #DDD0B2;
      --map-label: #7A6E5A;
      --timer-bg: #17362A;
      --timer-fg: #FBF6EB;
      --timer-clock: #F4CF7B;
      --toast-bg: #17362A;
      --toast-fg: #FBF6EB;
      --toast-border: #E5C072;
    }

    body.night {
      /* Lantern Night — Twilight Pine & Brass Glow (R/G Colorblind Safe) */
      --paper: #0D1B15;
      --paper-soft: #162920;
      --ink: #F6F0E2;
      --pine: #F6E6BF;
      --muted: #A2B2A4;
      --brass: #E8C06A;
      --rule: rgba(232, 192, 106, 0.17);
      --rule-strong: rgba(232, 192, 106, 0.30);

      --tier-low: #5CE1E6;       /* Bright Cerulean Cyan + Circle ● */
      --tier-low-bg: rgba(92, 225, 230, 0.14);
      --tier-mid: #F6C85F;       /* Warm Lantern Gold + Diamond ◆ */
      --tier-mid-bg: rgba(246, 200, 95, 0.15);
      --tier-high: #F48FB1;      /* Bright Berry Rose + Triangle ▲ */
      --tier-high-bg: rgba(244, 143, 177, 0.16);
      --tier-down: #FFB74D;
      --tier-down-bg: rgba(255, 183, 77, 0.16);

      --ll-color: #DFB7FF;
      --sr-color: #82CFFF;
      --drop-color: #5CE1E6;
      --rise-color: #F48FB1;

      --dock-bg: rgba(18, 36, 28, 0.93);
      --dock-ink: rgba(246, 240, 226, 0.68);
      --dock-act-bg: #E8C06A;
      --dock-act-fg: #0D1B15;
      --sheet-bg: #12231B;
      --cta-bg: #E8C06A;
      --cta-fg: #0D1B15;
      --cta-2-bg: #D45E8D;
      --cta-2-fg: #FFFDF8;
      --chart-stroke: #E8C06A;
      --chart-dot: #5CE1E6;
      --map-bg: radial-gradient(circle at 50% 45%, #162B22 0%, #0C1813 100%);
      --map-path: rgba(246, 240, 226, 0.14);
      --map-contour: rgba(232, 192, 106, 0.12);
      --map-label: rgba(232, 192, 106, 0.65);
      --timer-bg: #1B3328;
      --timer-fg: #F6F0E2;
      --timer-clock: #F6C85F;
      --toast-bg: #1B3328;
      --toast-fg: #F6F0E2;
      --toast-border: #E8C06A;
    }

    * { box-sizing: border-box; -webkit-tap-highlight-color: transparent; }
    html, body {
      margin: 0; padding: 0;
      background: var(--paper); color: var(--ink);
      font-family: "Bricolage Grotesque", system-ui, -apple-system, sans-serif;
      font-variant-numeric: tabular-nums;
      -webkit-font-smoothing: antialiased;
    }
    button, input, select { font-family: inherit; color: inherit; }
    svg.ico { width: 17px; height: 17px; display: block; flex-shrink: 0; }
    .hidden { display: none !important; }

    .app-shell {
      max-width: 640px; margin: 0 auto; min-height: 100vh;
      background: var(--paper); position: relative;
      padding-bottom: calc(92px + env(safe-area-inset-bottom));
    }

    /* Full-bleed Real Park Photo Masthead */
    .hero {
      position: relative; height: 224px; overflow: hidden;
      background: var(--hero-bg);
    }
    .hero-photo {
      position: absolute; inset: 0; width: 100%; height: 100%;
      object-fit: cover; object-position: center 35%;
      opacity: 0; transition: opacity 0.35s ease;
      filter: saturate(0.92) contrast(1.03);
    }
    .hero-photo.loaded { opacity: 1; }
    .hero-scrim {
      position: absolute; inset: 0;
      background: linear-gradient(180deg, rgba(16, 35, 28, 0.62) 0%, rgba(16, 35, 28, 0.18) 44%, rgba(16, 35, 28, 0.82) 100%);
    }
    body.night .hero-scrim {
      background: linear-gradient(180deg, rgba(13, 27, 21, 0.56) 0%, rgba(13, 27, 21, 0.22) 44%, rgba(13, 27, 21, 0.88) 84%, #0D1B15 100%);
    }
    .hero-top {
      position: relative; z-index: 2;
      padding: calc(14px + env(safe-area-inset-top)) 18px 0;
      display: flex; align-items: center; justify-content: space-between; gap: 10px;
    }
    .brand-lock { display: flex; align-items: center; gap: 9px; }
    .brand-lock img {
      width: 30px; height: 30px; border-radius: 8px;
      box-shadow: 0 2px 8px rgba(0, 0, 0, 0.32);
    }
    .brand-word {
      font-size: 11.5px; font-weight: 700; letter-spacing: 0.16em; text-transform: uppercase;
      color: #F6E6C2; text-shadow: 0 1px 6px rgba(0, 0, 0, 0.45);
    }
    .hero-actions { display: flex; align-items: center; gap: 7px; }
    .glass-btn {
      width: 34px; height: 34px; border-radius: 50%;
      background: rgba(16, 35, 28, 0.58); backdrop-filter: blur(10px);
      border: 1px solid rgba(244, 207, 123, 0.42); color: #F5DC9B;
      display: grid; place-items: center; cursor: pointer;
    }
    .glass-btn.active { background: #F5DC9B; color: #152B22; }
    .hero-bottom {
      position: relative; z-index: 2; padding: 62px 20px 0;
      display: flex; align-items: flex-end; justify-content: space-between; gap: 10px;
    }
    .park-trigger {
      background: none; border: none; padding: 0; cursor: pointer; text-align: left;
      display: inline-flex; align-items: center; gap: 6px; min-width: 0; max-width: 74%;
      font-size: 30px; font-weight: 800; color: #FBF6EB; line-height: 1.02;
      letter-spacing: -0.02em; text-shadow: 0 2px 14px rgba(0, 0, 0, 0.55);
    }
    .park-trigger span { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .park-trigger svg { width: 19px; height: 19px; color: #F0CC7A; flex-shrink: 0; }
    .live-stamp {
      background: none; border: none; padding: 0 0 5px 0; cursor: pointer;
      font-size: 11.5px; font-weight: 700; color: #F4DFB0; letter-spacing: 0.03em;
      display: inline-flex; align-items: center; gap: 5px; flex-shrink: 0;
      text-shadow: 0 1px 6px rgba(0, 0, 0, 0.55);
    }
    .live-dot { width: 7px; height: 7px; border-radius: 50%; background: #5CE1E6; display: inline-block; }
    .live-dot.stale { background: #F6C85F; }
    .live-dot.err { background: #F48FB1; }

    /* Sticky Line Stopwatch Ribbon */
    .timer-bar {
      display: none; position: sticky; top: 0; z-index: 22;
      align-items: center; justify-content: space-between; gap: 10px;
      background: var(--timer-bg); color: var(--timer-fg);
      padding: 9px 18px; border-bottom: 1.5px solid var(--brass);
    }
    .timer-bar.show { display: flex; }
    .timer-info { display: flex; align-items: center; gap: 8px; min-width: 0; flex: 1; }
    .timer-ride { font-size: 13px; font-weight: 700; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .timer-clock { font-size: 14px; font-weight: 800; color: var(--timer-clock); flex-shrink: 0; }
    .timer-board-btn {
      background: #5CE1E6; color: #092529; border: none; border-radius: 999px;
      padding: 6px 13px; font-weight: 800; font-size: 12px; cursor: pointer; white-space: nowrap;
    }
    .timer-cancel-btn {
      background: transparent; color: var(--timer-fg); opacity: 0.72;
      border: 1px solid rgba(255, 255, 255, 0.25); border-radius: 999px;
      width: 28px; height: 28px; display: grid; place-items: center; cursor: pointer;
    }

    /* Curved Folio Body (Zero Card Boxes!) */
    .folio {
      position: relative; z-index: 3; margin-top: -16px;
      background: var(--paper); border-radius: 22px 22px 0 0;
      padding: 16px 20px 18px;
    }
    body.night .folio { margin-top: -12px; border-radius: 0; padding-top: 8px; }
    .timer-bar.show + .folio { margin-top: 0 !important; border-radius: 0 !important; padding-top: 14px !important; }

    /* Inline Expandable Search Bar */
    .search-drawer {
      display: none; margin-bottom: 12px; padding-bottom: 10px; border-bottom: 1px solid var(--rule);
      align-items: center; gap: 8px;
    }
    .search-drawer.open { display: flex; }
    .search-input {
      flex: 1; min-width: 0; background: var(--paper-soft); border: 1px solid var(--rule);
      border-radius: 999px; padding: 9px 14px; font-size: 14px; font-weight: 500; outline: none;
    }
    .search-input:focus { border-color: var(--brass); }

    .banner {
      display: none; font-size: 12.5px; font-weight: 600; color: var(--tier-mid);
      padding: 8px 0 11px; border-bottom: 1px solid var(--rule); margin-bottom: 8px;
    }
    .banner.show { display: block; }

    /* Editorial Dispatch Summary */
    .dispatch {
      padding-bottom: 13px; border-bottom: 1px solid var(--rule);
      display: flex; align-items: center; justify-content: space-between; gap: 12px;
    }
    .d-line { font-size: 13px; color: var(--muted); line-height: 1.35; }
    .d-line strong { color: var(--pine); font-weight: 700; }
    .d-line.closed-state { font-size: 16px; line-height: 1.25; }
    .d-line.closed-state strong { font-size: 20px; font-weight: 800; color: var(--brass); letter-spacing: -0.015em; }
    .d-context {
      margin-top: 4px; font-size: 12.5px; font-weight: 600; color: var(--muted); line-height: 1.35;
    }
    .closed-hero {
      margin: 18px 0 8px; padding: 34px 22px; text-align: center;
      background: var(--paper-soft); border: 1px solid var(--rule-strong); border-radius: 18px;
    }
    .closed-kicker {
      font-size: 11px; font-weight: 800; letter-spacing: 0.14em; text-transform: uppercase;
      color: var(--brass); margin-bottom: 6px;
    }
    .closed-title {
      font-size: 26px; font-weight: 800; letter-spacing: -0.02em; color: var(--ink); line-height: 1.12;
    }
    .closed-sub {
      margin: 10px auto 0; max-width: 360px; font-size: 14px; color: var(--muted); line-height: 1.45;
    }
    .closed-btn {
      margin-top: 18px; background: var(--cta-bg); color: var(--cta-fg); border: none;
      border-radius: 999px; padding: 10px 20px; font-size: 13.5px; font-weight: 800; cursor: pointer;
    }
    .d-pick {
      margin-top: 4px; font-size: 13px; color: var(--tier-low); font-weight: 700;
      cursor: pointer;
    }
    .d-spark { width: 76px; height: 28px; flex-shrink: 0; }

    /* Accessibility Legend Strip (compact, subtle) */
    .legend {
      display: flex; align-items: center; gap: 12px; flex-wrap: wrap;
      padding: 8px 0; font-size: 11px; font-weight: 600; color: var(--muted);
      border-bottom: 1px solid var(--rule);
    }
    .lg-item { display: inline-flex; align-items: center; gap: 4px; }

    /* Brass-Underlined Editorial Filter Tabs */
    .tabs {
      display: flex; gap: 18px; overflow-x: auto; scrollbar-width: none;
      padding: 10px 0 0; border-bottom: 1px solid var(--rule); margin-bottom: 14px;
    }
    .tabs::-webkit-scrollbar { display: none; }
    .tab {
      background: none; border: none; padding: 0 0 9px 0; cursor: pointer;
      font-size: 13px; font-weight: 700; color: var(--muted); white-space: nowrap;
      border-bottom: 2.5px solid transparent; margin-bottom: -1px;
    }
    .tab.active { color: var(--pine); border-bottom-color: var(--brass); }

    /* Land Chapter Headings */
    .chapter { margin-bottom: 18px; }
    .land-hdr { display: flex; align-items: center; gap: 10px; margin-bottom: 4px; }
    .land-name {
      font-size: 11.5px; font-weight: 800; letter-spacing: 0.09em; text-transform: uppercase;
      color: var(--brass); white-space: nowrap;
    }
    .land-rule { flex: 1; height: 1px; background: var(--rule); }
    .land-walk { font-size: 11px; font-weight: 600; color: var(--muted); }

    /* Borderless Typographic Almanac Rows */
    .entry {
      display: flex; align-items: center; justify-content: space-between; gap: 12px;
      padding: 11px 0; border-bottom: 1px solid var(--rule); cursor: pointer;
    }
    .entry:last-child { border-bottom: none; }
    .entry:active { opacity: 0.72; }
    .entry.done-row { opacity: 0.5; }
    .e-left { min-width: 0; flex: 1; }
    .e-title {
      font-size: 16.5px; font-weight: 700; color: var(--ink); line-height: 1.22;
      white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
    }
    .e-meta {
      display: flex; flex-wrap: wrap; align-items: center; gap: 6px;
      margin-top: 3px; font-size: 12px; color: var(--muted); font-weight: 500;
    }
    .e-sep { opacity: 0.45; }
    .m-ll { color: var(--ll-color); font-weight: 700; }
    .m-sr { color: var(--sr-color); font-weight: 700; }
    .m-drop { color: var(--drop-color); font-weight: 700; }
    .m-rise { color: var(--rise-color); font-weight: 700; }
    .m-down { color: var(--tier-down); font-weight: 700; }
    .m-deal {
      color: var(--tier-low); background: var(--tier-low-bg);
      padding: 1px 6px; border-radius: 999px; font-weight: 700; font-size: 11px;
    }

    .e-right { display: flex; flex-direction: column; align-items: flex-end; flex-shrink: 0; }
    .w-pair { display: inline-flex; align-items: center; gap: 5px; }
    .tier-shape { width: 9px; height: 9px; display: inline-block; flex-shrink: 0; }
    .w-num { font-size: 24px; font-weight: 800; line-height: 1; letter-spacing: -0.02em; }
    .w-nowait { font-size: 15px; font-weight: 800; line-height: 1.1; letter-spacing: -0.01em; white-space: nowrap; }
    .w-low { color: var(--tier-low); }
    .w-mid { color: var(--tier-mid); }
    .w-high { color: var(--tier-high); }
    .w-u { font-size: 11.5px; font-weight: 600; color: var(--muted); margin-left: 1px; }
    .w-walk { font-size: 11px; font-weight: 600; color: var(--muted); margin-top: 2px; }
    .w-pill {
      font-size: 11px; font-weight: 800; letter-spacing: 0.06em; text-transform: uppercase;
      padding: 3px 8px; border-radius: 999px;
    }
    .w-pill.down { color: var(--tier-down); background: var(--tier-down-bg); border: 1px solid var(--tier-down); }
    .w-pill.closed { color: var(--muted); border: 1px solid var(--rule-strong); }

    /* Shows rows */
    .show-times { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 6px; }
    .show-chip {
      font-size: 12px; font-weight: 700; color: var(--tier-low); background: var(--tier-low-bg);
      padding: 3px 9px; border-radius: 999px;
    }

    /* Living Park Map Tab (Interactive Leaflet + OpenStreetMap / Satellite) */
    .map-wrap { margin: 0 -20px; }
    .map-canvas {
      position: relative; width: 100%; height: 410px;
      background: var(--map-bg); overflow: hidden;
      border-top: 1px solid var(--rule); border-bottom: 1.5px solid var(--brass);
    }
    .leaflet-map { width: 100%; height: 100%; background: var(--map-bg); z-index: 1; }
    .map-canvas.map-dark .leaflet-tile-pane {
      filter: invert(94%) hue-rotate(172deg) brightness(86%) contrast(94%) saturate(0.75);
    }
    .leaflet-control-attribution {
      font-size: 9px !important; background: rgba(13, 27, 21, 0.58) !important;
      color: rgba(247, 240, 224, 0.78) !important; padding: 1px 5px !important;
    }
    .leaflet-control-attribution a { color: var(--brass) !important; }
    .leaflet-control-zoom a {
      background: rgba(13, 27, 21, 0.82) !important; color: #FBF6EB !important;
      border-color: rgba(229, 192, 114, 0.32) !important;
    }
    .lf-pin-icon { background: none !important; border: none !important; overflow: visible !important; }
    .lf-pin-wrap {
      width: max-content;
      display: flex; align-items: center; justify-content: center;
      transform: translate(-50%, -50%); cursor: pointer;
    }
    .pin-bubble {
      min-width: 34px; height: 26px; padding: 0 8px; border-radius: 999px;
      display: inline-flex; align-items: center; justify-content: center; gap: 3px;
      font-family: 'Bricolage Grotesque', system-ui, sans-serif;
      font-size: 12px; font-weight: 800; color: #FFFDF8; white-space: nowrap;
      border: 2px solid var(--paper); box-shadow: 0 3px 10px rgba(0, 0, 0, 0.35);
      transition: transform 0.14s ease, border-color 0.14s ease;
    }
    .pin-dot {
      width: 14px; height: 14px; border-radius: 50%;
      background: var(--tier-low); border: 2px solid var(--paper);
      box-shadow: 0 2px 7px rgba(0, 0, 0, 0.35);
      transition: transform 0.14s ease, border-color 0.14s ease;
    }
    .lf-cluster-badge {
      min-width: 34px; height: 34px; padding: 0 8px; border-radius: 999px;
      background: #173328; color: #FBF6EB; border: 2px solid var(--brass);
      display: inline-flex; align-items: center; justify-content: center;
      font-family: 'Bricolage Grotesque', system-ui, sans-serif;
      font-size: 13px; font-weight: 800;
      box-shadow: 0 4px 12px rgba(0, 0, 0, 0.4);
      transform: translate(-50%, -50%);
    }
    .pin-bubble.low { background: var(--tier-low); }
    .pin-bubble.mid { background: var(--tier-mid); }
    .pin-bubble.high { background: var(--tier-high); }
    .pin-bubble.down { background: #4E463C; font-size: 9.5px; letter-spacing: 0.03em; }
    body.night .pin-bubble.low, body.night .pin-bubble.mid, body.night .pin-bubble.high { color: #0B1914; }
    .lf-pin-wrap.selected .pin-bubble { transform: scale(1.18); border-color: var(--brass); box-shadow: 0 0 0 3px rgba(229, 192, 114, 0.45), 0 5px 14px rgba(0, 0, 0, 0.45); }
    .lf-pin-wrap.selected .pin-dot { transform: scale(1.35); border-color: var(--brass); }
    .lf-tooltip {
      background: var(--pine) !important; color: #FBF6EB !important;
      border: 1px solid var(--brass) !important; border-radius: 8px !important;
      font-family: 'Bricolage Grotesque', system-ui, sans-serif !important;
      font-size: 12px !important; font-weight: 700 !important; padding: 4px 8px !important;
      box-shadow: 0 4px 12px rgba(0, 0, 0, 0.28) !important;
    }
    .lf-tooltip::before { border-top-color: var(--brass) !important; }
    .me-beacon-lf {
      width: 14px; height: 14px; border-radius: 50%; background: #1D6AE5;
      border: 2.5px solid #fff; box-shadow: 0 0 0 7px rgba(29, 106, 229, 0.28);
      transform: translate(-50%, -50%);
    }
    .map-style-seg {
      position: absolute; top: 10px; right: 10px; z-index: 450;
      display: inline-flex; background: rgba(13, 27, 21, 0.82); backdrop-filter: blur(8px);
      border: 1px solid rgba(229, 192, 114, 0.35); border-radius: 999px; padding: 2px; gap: 2px;
    }
    .map-style-btn {
      background: none; border: none; border-radius: 999px; padding: 5px 10px;
      font-size: 11.5px; font-weight: 700; color: rgba(251, 246, 235, 0.78); cursor: pointer;
    }
    .map-style-btn.active { background: var(--brass); color: #10241C; }
    .map-fab-row {
      position: absolute; right: 10px; bottom: 24px; z-index: 450;
      display: flex; gap: 6px;
    }
    .map-gps-float {
      background: var(--cta-bg); color: var(--cta-fg); border: none;
      border-radius: 999px; padding: 7px 12px; font-size: 12px; font-weight: 800;
      display: inline-flex; align-items: center; gap: 5px; cursor: pointer;
      box-shadow: 0 6px 16px rgba(0, 0, 0, 0.26);
    }
    .map-fit-float {
      background: rgba(13, 27, 21, 0.82); color: #FBF6EB;
      border: 1px solid rgba(229, 192, 114, 0.38); border-radius: 999px;
      padding: 7px 11px; font-size: 12px; font-weight: 700; cursor: pointer;
      backdrop-filter: blur(8px);
    }
    .map-empty-overlay {
      position: absolute; inset: 0; z-index: 440; display: flex; align-items: center;
      justify-content: center; padding: 24px; text-align: center;
      background: var(--map-bg); color: var(--muted); font-size: 13.5px;
    }
    .map-list-pane { padding: 14px 20px 8px; }

    /* Plan & Watch controls */
    .inline-actions { display: flex; align-items: center; gap: 6px; margin-left: 8px; }
    .mini-btn {
      background: none; border: 1px solid var(--rule-strong); border-radius: 999px;
      padding: 4px 9px; font-size: 11.5px; font-weight: 700; color: var(--muted); cursor: pointer;
    }
    .mini-btn.active { background: var(--tier-low-bg); color: var(--tier-low); border-color: var(--tier-low); }

    .empty { text-align: center; padding: 34px 12px; color: var(--muted); font-size: 13.5px; line-height: 1.5; }
    .foot-note { text-align: center; font-size: 11px; color: var(--muted); margin-top: 20px; }
    .foot-note a { color: var(--tier-low); text-decoration: none; font-weight: 600; }

    /* Floating Pine Pill Dock */
    .dock-wrap {
      position: fixed; bottom: calc(14px + env(safe-area-inset-bottom)); left: 0; right: 0;
      display: flex; justify-content: center; z-index: 25; pointer-events: none;
    }
    .dock {
      pointer-events: auto; display: flex; align-items: center; gap: 4px; padding: 6px 7px;
      background: var(--dock-bg); backdrop-filter: blur(16px);
      border-radius: 999px; border: 1px solid rgba(232, 192, 106, 0.34);
      box-shadow: 0 12px 32px rgba(10, 22, 16, 0.36);
    }
    .dk {
      position: relative; background: none; border: none; cursor: pointer;
      display: flex; align-items: center; gap: 6px; padding: 8px 14px; border-radius: 999px;
      font-size: 12.5px; font-weight: 700; color: var(--dock-ink);
    }
    .dk.active { background: var(--dock-act-bg); color: var(--dock-act-fg); }
    .dk .dk-lbl { display: none; }
    .dk.active .dk-lbl { display: inline; }
    .alert-dot {
      position: absolute; top: 5px; right: 8px; width: 7px; height: 7px;
      border-radius: 50%; background: #F48FB1; display: none;
    }
    .alert-dot.show { display: block; }

    /* Bottom Snackbar Toast (above dock, never covers header/stopwatch) */
    .toast {
      position: fixed; bottom: calc(78px + env(safe-area-inset-bottom));
      left: 50%; transform: translateX(-50%);
      z-index: 55; width: calc(100% - 32px); max-width: 580px;
      background: var(--toast-bg); border: 1.5px solid var(--toast-border); color: var(--toast-fg);
      border-radius: 14px; padding: 10px 14px; font-size: 13px; font-weight: 700;
      box-shadow: 0 12px 30px rgba(0, 0, 0, 0.42);
      display: none; align-items: center; justify-content: space-between; gap: 10px;
    }
    .toast.show { display: flex; }
    .toast button {
      background: rgba(255, 255, 255, 0.14); border: none; border-radius: 8px;
      padding: 4px 9px; font-size: 12px; font-weight: 700; cursor: pointer;
    }

    /* Borderless Editorial Bottom Sheets (Ride Detail, Park Picker, Settings) */
    .sheet-backdrop {
      position: fixed; inset: 0; background: rgba(10, 22, 16, 0.58); backdrop-filter: blur(4px);
      z-index: 45; display: none; align-items: flex-end; justify-content: center;
    }
    .sheet-backdrop.open { display: flex; }
    .sheet {
      width: 100%; max-width: 640px; max-height: 90vh; overflow-y: auto;
      background: var(--sheet-bg); border-top: 2.5px solid var(--brass);
      border-radius: 26px 26px 0 0; padding: 12px 22px calc(24px + env(safe-area-inset-bottom));
      box-shadow: 0 -14px 44px rgba(0, 0, 0, 0.35);
    }
    .grabber { width: 38px; height: 4px; border-radius: 99px; background: var(--rule-strong); margin: 0 auto 14px; }
    .sh-hero {
      position: relative; height: 128px; margin: 0 0 14px;
      overflow: hidden; border-radius: 14px; background: #142B21;
      border: 1px solid var(--rule);
    }
    .sh-hero img {
      width: 100%; height: 100%; object-fit: cover; object-position: center 42%; display: block;
    }
    .sh-hero-fade {
      position: absolute; inset: 0;
      background: linear-gradient(180deg, rgba(13, 27, 21, 0.14) 0%, rgba(13, 27, 21, 0.1) 45%, var(--sheet-bg) 100%);
    }
    .sh-top {
      display: flex; justify-content: space-between; align-items: flex-start; gap: 10px;
      padding-bottom: 14px; border-bottom: 1px solid var(--rule);
    }
    .sh-kicker { font-size: 11.5px; font-weight: 800; letter-spacing: 0.08em; text-transform: uppercase; color: var(--brass); }
    .sh-title { font-size: 24px; font-weight: 800; color: var(--pine); line-height: 1.1; margin-top: 3px; }
    .sh-sub { font-size: 12.5px; color: var(--muted); margin-top: 3px; }
    .sh-close {
      width: 32px; height: 32px; border-radius: 50%; background: none;
      border: 1px solid var(--rule-strong); color: var(--ink);
      display: grid; place-items: center; cursor: pointer; flex-shrink: 0;
    }
    .sh-metrics {
      display: flex; align-items: baseline; justify-content: space-between; gap: 12px;
      padding: 15px 0; border-bottom: 1px solid var(--rule);
    }
    .big-w { display: inline-flex; align-items: center; gap: 8px; font-size: 42px; font-weight: 800; line-height: 0.95; }
    .big-w .u { font-size: 16px; font-weight: 700; color: var(--muted); }
    .big-trend { font-size: 12.5px; font-weight: 700; margin-top: 5px; }
    .sh-kv-col { text-align: right; font-size: 12.5px; line-height: 1.65; color: var(--muted); }
    .sh-kv-col strong { color: var(--ink); font-weight: 700; margin-left: 6px; }
    .sh-bias {
      padding: 10px 0; border-bottom: 1px solid var(--rule);
      display: flex; justify-content: space-between; font-size: 12.5px; font-weight: 700; color: var(--tier-low);
    }
    .pill-cta {
      width: 100%; margin: 15px 0 16px; border: none; border-radius: 999px; padding: 13px 18px;
      background: var(--cta-bg); color: var(--cta-fg);
      font-size: 14px; font-weight: 800; cursor: pointer;
      display: flex; align-items: center; justify-content: center; gap: 8px;
    }
    .sec-hdr {
      display: flex; justify-content: space-between; align-items: center;
      font-size: 11px; font-weight: 800; letter-spacing: 0.08em; text-transform: uppercase;
      color: var(--muted); margin-bottom: 6px;
    }
    .chart-wrap { width: 100%; position: relative; touch-action: none; margin-bottom: 14px; }
    .chart-grid { display: flex; align-items: stretch; gap: 10px; height: 112px; }
    .chart-y {
      display: flex; flex-direction: column; justify-content: space-between;
      width: 34px; flex-shrink: 0; text-align: right; padding: 2px 0;
      font-size: 11.5px; font-weight: 600; color: var(--muted); line-height: 1;
    }
    .chart-svg-box { flex: 1; min-width: 0; height: 100%; position: relative; }
    .chart-svg-box svg { width: 100%; height: 100%; display: block; overflow: visible; }
    .chart-x {
      display: flex; justify-content: space-between; align-items: center;
      margin: 6px 0 0 44px; font-size: 11.5px; font-weight: 600; color: var(--muted);
    }
    .chart-bar {
      display: flex; align-items: center; justify-content: space-between; gap: 8px;
      margin: 12px 0 10px;
    }
    .chart-seg {
      display: inline-flex; background: var(--paper-soft); border: 1px solid var(--rule-strong);
      border-radius: 999px; padding: 2px; gap: 2px;
    }
    .chart-tab {
      background: none; border: none; border-radius: 999px; padding: 5px 12px;
      font-size: 12px; font-weight: 700; color: var(--muted); cursor: pointer;
    }
    .chart-tab.active { background: var(--cta-bg); color: var(--cta-fg); }
    .hist-strip {
      display: grid; grid-template-columns: repeat(auto-fit, minmax(74px, 1fr));
      gap: 8px; margin: 4px 0 14px;
    }
    .hist-day {
      background: var(--paper-soft); border: 1px solid var(--rule); border-radius: 12px;
      padding: 10px 8px; text-align: center;
    }
    .hist-day-lbl { font-size: 11.5px; font-weight: 700; color: var(--muted); }
    .hist-day-avg { font-size: 16px; font-weight: 800; margin-top: 4px; line-height: 1.15; }
    .hist-day-peak { font-size: 11px; font-weight: 600; color: var(--muted); margin-top: 3px; }
    .hist-note { font-size: 11.5px; color: var(--muted); margin: -6px 0 14px; line-height: 1.4; }
    .chart-wrap svg { width: 100%; height: 100%; display: block; }
    .fc-strip {
      display: grid; grid-template-columns: repeat(3, 1fr); margin: 14px 0 15px;
      border-top: 1px solid var(--rule); border-bottom: 1px solid var(--rule); padding: 11px 0;
    }
    .fc-col { text-align: center; border-right: 1px solid var(--rule); }
    .fc-col:last-child { border-right: none; }
    .fc-col span { font-size: 11px; color: var(--muted); font-weight: 600; display: block; }
    .fc-col strong { font-size: 21px; font-weight: 800; color: var(--pine); display: block; margin-top: 2px; }
    .fc-col small { font-size: 10px; color: var(--muted); }
    .threshold-row { display: flex; align-items: center; gap: 10px; margin-bottom: 13px; }
    .threshold-row input[type="range"] { flex: 1; accent-color: var(--brass); }
    .sh-foot { display: flex; gap: 10px; }
    .btn-accent {
      flex: 1; border: none; border-radius: 999px; padding: 11px 14px;
      background: var(--cta-2-bg); color: var(--cta-2-fg);
      font-size: 13px; font-weight: 800; cursor: pointer;
    }
    .btn-outline {
      flex: 1; background: none; border: 1.5px solid var(--rule-strong); border-radius: 999px;
      padding: 11px 14px; color: var(--ink); font-size: 13px; font-weight: 700; cursor: pointer;
    }
    .kv-line {
      display: flex; justify-content: space-between; align-items: center; gap: 10px;
      padding: 9px 0; border-bottom: 1px solid var(--rule); font-size: 13px;
    }
    .kv-line:last-child { border-bottom: none; }
    .kv-line span:first-child { color: var(--muted); }
    .kv-line span:last-child { font-weight: 700; text-align: right; }
    .field-row { display: flex; gap: 8px; margin: 10px 0; }
    .save-btn {
      background: var(--cta-bg); color: var(--cta-fg); border: none; border-radius: 999px;
      padding: 9px 16px; font-size: 13px; font-weight: 800; cursor: pointer; white-space: nowrap;
    }
    .theme-seg {
      display: grid; grid-template-columns: 1fr 1fr; gap: 8px; margin-top: 8px;
    }
    .theme-opt {
      display: inline-flex; align-items: center; justify-content: center; gap: 7px;
      background: var(--paper-soft); color: var(--muted);
      border: 1.5px solid var(--rule-strong); border-radius: 999px;
      padding: 10px 14px; font-size: 13.5px; font-weight: 700; cursor: pointer;
    }
    .theme-opt.active {
      background: var(--cta-bg); color: var(--cta-fg); border-color: var(--cta-bg);
    }
    .park-opt {
      display: flex; align-items: center; justify-content: space-between; gap: 10px;
      width: 100%; background: none; border: none; border-bottom: 1px solid var(--rule);
      padding: 12px 0; text-align: left; cursor: pointer;
    }
    .park-opt:last-child { border-bottom: none; }
    .park-opt strong { font-size: 15.5px; font-weight: 700; color: var(--ink); display: block; }
    .park-opt span { font-size: 12px; color: var(--muted); }
    .park-opt.active strong { color: var(--tier-low); }

    /* Wide-Screen Desktop Companion Layout (>= 960px): Pocket Almanac + Sticky Living Map */
    @media (min-width: 960px) {
      .app-shell { max-width: 1200px; padding-bottom: 104px; }
      .hero { height: 268px; border-radius: 0 0 24px 24px; }
      .hero-top { padding: 20px 30px 0; }
      .hero-bottom { padding: 86px 32px 0; }
      .park-trigger { font-size: 40px; }
      .folio { margin-top: 0; border-radius: 0; padding: 26px 32px 24px; }
      body.desktop-split .folio {
        display: grid;
        grid-template-columns: minmax(0, 1.15fr) minmax(380px, 0.85fr);
        column-gap: 36px;
        align-items: start;
      }
      body.desktop-split .search-drawer,
      body.desktop-split .banner,
      body.desktop-split .foot-note { grid-column: 1 / -1; }
      body.desktop-split #tab-live { grid-column: 1; }
      body.desktop-split #tab-map {
        display: block !important;
        grid-column: 2;
        position: sticky;
        top: 22px;
      }
      body.desktop-split #tab-map .map-wrap { margin: 0; }
      body.desktop-split #tab-map .map-canvas {
        height: 490px;
        border: 1px solid var(--rule);
        border-radius: 18px;
        box-shadow: 0 8px 26px rgba(10, 22, 16, 0.08);
      }
      body.desktop-split #tab-map .map-list-pane { padding: 14px 2px 0; }
      .sheet-backdrop { align-items: center; padding: 24px; }
      .sheet {
        max-width: 540px; max-height: 86vh;
        border-radius: 24px; border: 1.5px solid var(--brass);
        padding: 18px 26px 26px;
      }
      .grabber { display: none; }
      .dk .dk-lbl { display: inline; }
    }
  </style>
</head>
<body>
  <div id="alert-toast" class="toast" role="status">
    <span id="toast-msg">Alert</span>
    <button id="toast-dismiss" type="button">OK</button>
  </div>

  <div class="app-shell">
    <!-- Real Park Photography Masthead -->
    <header class="hero">
      <img id="hero-photo" class="hero-photo" alt="" referrerpolicy="no-referrer" />
      <div class="hero-scrim"></div>
      <div class="hero-top">
        <div class="brand-lock">
          <img src="/icon.svg" alt="SwitchBack" />
          <span class="brand-word">SWITCHBACK</span>
        </div>
        <div class="hero-actions">
          <button id="search-toggle" class="glass-btn" type="button" title="Search rides" aria-label="Search rides">
            <svg class="ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round"><circle cx="11" cy="11" r="7"/><line x1="21" y1="21" x2="16.65" y2="16.65"/></svg>
          </button>
          <button id="settings-btn" class="glass-btn" type="button" title="Settings" aria-label="Settings">
            <svg class="ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"/></svg>
          </button>
        </div>
      </div>
      <div class="hero-bottom">
        <button id="park-picker-btn" class="park-trigger" type="button">
          <span id="park-heading">Loading…</span>
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"><polyline points="6 9 12 15 18 9"/></svg>
        </button>
        <button id="refresh-btn" class="live-stamp" type="button" title="Refresh live waits">
          <span class="live-dot" id="freshness-dot"></span>
          <span id="freshness-text">Syncing…</span>
        </button>
      </div>
    </header>

    <!-- Persistent Sticky Line Stopwatch Bar -->
    <div id="timer-bar" class="timer-bar">
      <div class="timer-info">
        <svg class="ico" style="color:var(--timer-clock);" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><line x1="10" y1="2" x2="14" y2="2"/><line x1="12" y1="14" x2="15" y2="11"/><circle cx="12" cy="14" r="8"/></svg>
        <span class="timer-ride" id="timer-ride-name">Timing line…</span>
        <span class="timer-clock" id="timer-clock">00:00</span>
      </div>
      <button id="timer-boarded" class="timer-board-btn" type="button">Boarded!</button>
      <button id="timer-cancel" class="timer-cancel-btn" type="button" aria-label="Cancel timer">✕</button>
    </div>

    <main class="folio">
      <div id="search-drawer" class="search-drawer">
        <input id="ride-search" class="search-input" type="search" placeholder="Search rides or lands…" />
        <button id="search-clear" class="mini-btn" type="button">Done</button>
      </div>
      <div id="status-banner" class="banner"></div>

      <!-- TAB 1: GUIDE (POCKET ALMANAC) -->
      <section id="tab-live">
        <div class="dispatch">
          <div>
            <div class="d-line" id="dispatch-summary"><strong>Loading park…</strong></div>
            <div class="d-context hidden" id="dispatch-context"></div>
            <div class="d-pick" id="dispatch-pick"></div>
          </div>
          <svg id="dispatch-spark" class="d-spark" viewBox="0 0 76 28" aria-hidden="true"></svg>
        </div>

        <div class="legend" aria-label="Wait tier legend">
          <span class="lg-item" style="color:var(--tier-low)">
            <svg class="tier-shape" viewBox="0 0 10 10"><circle cx="5" cy="5" r="4" fill="currentColor"/></svg>≤20m
          </span>
          <span class="lg-item" style="color:var(--tier-mid)">
            <svg class="tier-shape" viewBox="0 0 10 10"><polygon points="5,0.8 9.2,5 5,9.2 0.8,5" fill="currentColor"/></svg>25–45m
          </span>
          <span class="lg-item" style="color:var(--tier-high)">
            <svg class="tier-shape" viewBox="0 0 10 10"><polygon points="5,1 9.5,9 0.5,9" fill="currentColor"/></svg>50m+
          </span>
        </div>

        <div class="tabs" id="filter-chips">
          <button class="tab active" data-filter="by_land" type="button">By Land</button>
          <button class="tab" data-filter="near_me" type="button">Near Me</button>
          <button class="tab" data-filter="short" type="button">≤ 20m</button>
          <button class="tab" data-filter="dropping" type="button">Dropping</button>
          <button class="tab" data-filter="down" type="button">Down</button>
          <button class="tab" data-filter="shows" type="button">Shows</button>
          <button class="tab" data-filter="all" type="button">All</button>
        </div>

        <div id="ride-list"></div>
      </section>

      <!-- TAB 2: LIVING PARK MAP -->
      <section id="tab-map" class="hidden">
        <div class="map-wrap">
          <div class="map-canvas" id="map-canvas">
            <div id="leaflet-map" class="leaflet-map"></div>
            <div id="map-empty" class="map-empty-overlay hidden">Per-ride GPS coordinates are not yet available for this park.</div>
            <div class="map-style-seg" role="group" aria-label="Map style">
              <button id="map-style-osm" class="map-style-btn active" type="button">Park Map</button>
              <button id="map-style-sat" class="map-style-btn" type="button">Satellite</button>
            </div>
            <div class="map-fab-row">
              <button id="map-fit-btn" class="map-fit-float" type="button" title="Fit park in view">Fit Park</button>
              <button id="map-gps-btn" class="map-gps-float" type="button">Locate Me</button>
            </div>
          </div>
          <div class="map-list-pane" id="map-list-pane"></div>
        </div>
      </section>

      <!-- TAB 3: MY PARK QUEUE PLANNER -->
      <section id="tab-plan" class="hidden">
        <div class="dispatch">
          <div>
            <div class="d-line"><strong id="plan-headline">0 rides remaining</strong></div>
            <div class="d-line" id="plan-subline">Est. wait 0m · 0 ridden</div>
          </div>
          <button class="mini-btn" id="plan-reset-done" type="button">Reset ✓</button>
        </div>
        <div class="tabs" id="plan-strategies">
          <button class="tab active" data-strategy="smart" type="button">Smart Order</button>
          <button class="tab" data-strategy="shortest" type="button">Shortest First</button>
          <button class="tab" data-strategy="custom" type="button">Custom Order</button>
        </div>
        <div id="plan-list"></div>
      </section>

      <!-- TAB 4: WATCHLIST & ALERTS -->
      <section id="tab-watchlist" class="hidden">
        <div class="dispatch">
          <div>
            <div class="d-line"><strong>Target Wait Watchlist</strong></div>
            <div class="d-line">Alerts trigger when a watched ride hits your target or reopens.</div>
          </div>
        </div>
        <div id="watchlist-content" style="margin-top:8px;"></div>
      </section>

      <div class="foot-note" id="foot-attribution">
        Powered by <a href="https://queue-times.com/" target="_blank" rel="noopener">Queue-Times.com</a>
      </div>
    </main>
  </div>

  <!-- Floating Pine Pill Dock -->
  <div class="dock-wrap">
    <nav class="dock" aria-label="Main navigation">
      <button class="dk active" data-tab="live" type="button">
        <svg class="ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4 19.5A2.5 2.5 0 0 1 6.5 17H20"/><path d="M6.5 2H20v20H6.5A2.5 2.5 0 0 1 4 19.5v-15A2.5 2.5 0 0 1 6.5 2z"/></svg>
        <span class="dk-lbl">Guide</span>
      </button>
      <button class="dk" data-tab="map" type="button">
        <svg class="ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polygon points="1 6 1 22 8 18 16 22 23 18 23 2 16 6 8 2 1 6"/><line x1="8" y1="2" x2="8" y2="18"/><line x1="16" y1="6" x2="16" y2="22"/></svg>
        <span class="dk-lbl">Map</span>
      </button>
      <button class="dk" data-tab="plan" type="button">
        <svg class="ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><polygon points="16.24 7.76 14.12 14.12 7.76 16.24 9.88 9.88 16.24 7.76"/></svg>
        <span class="dk-lbl" id="nav-plan-label">Plan</span>
      </button>
      <button class="dk" data-tab="watchlist" type="button">
        <span class="alert-dot" id="watch-alert-dot"></span>
        <svg class="ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polygon points="12 2 15.09 8.26 22 9.27 17 14.14 18.18 21.02 12 17.77 5.82 21.02 7 14.14 2 9.27 8.91 8.26 12 2"/></svg>
        <span class="dk-lbl" id="nav-watch-label">Watch</span>
      </button>
    </nav>
  </div>

  <!-- Park Picker Sheet -->
  <div id="park-backdrop" class="sheet-backdrop" role="dialog" aria-modal="true">
    <div class="sheet">
      <div class="grabber"></div>
      <div class="sh-top">
        <div>
          <div class="sh-kicker">Switch Park</div>
          <div class="sh-title">Select Destination</div>
        </div>
        <button id="park-close" class="sh-close" type="button">✕</button>
      </div>
      <div class="field-row">
        <input id="park-filter" class="search-input" type="search" placeholder="Filter parks…" />
      </div>
      <div id="park-picker-list"></div>
    </div>
  </div>

  <!-- Settings Sheet -->
  <div id="settings-backdrop" class="sheet-backdrop" role="dialog" aria-modal="true">
    <div class="sheet">
      <div class="grabber"></div>
      <div class="sh-top">
        <div>
          <div class="sh-kicker">SwitchBack</div>
          <div class="sh-title">Settings</div>
        </div>
        <button id="settings-close" class="sh-close" type="button">✕</button>
      </div>

      <div id="apikey-card" style="padding:12px 0;border-bottom:1px solid var(--rule);">
        <div class="sec-hdr"><span>Access Key (X-API-Key)</span></div>
        <div style="font-size:12px;color:var(--muted);margin-bottom:8px;">Stored on this device only. Required when server authentication is enabled.</div>
        <div class="field-row">
          <input id="apikey-input" class="search-input" type="password" placeholder="Enter API key" />
          <button id="apikey-save" class="save-btn" type="button">Save</button>
        </div>
      </div>

      <div style="padding:12px 0;border-bottom:1px solid var(--rule);">
        <div class="sec-hdr"><span>Appearance</span></div>
        <div class="theme-seg" role="group" aria-label="Color mode">
          <button id="theme-day-btn" class="theme-opt" type="button">
            <svg class="ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M6.34 17.66l-1.41 1.41M19.07 4.93l-1.41 1.41"/></svg>
            <span>Light</span>
          </button>
          <button id="theme-night-btn" class="theme-opt" type="button">
            <svg class="ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><path d="M9 4h6M12 2v2M7 8c0-2.2 2.2-4 5-4s5 1.8 5 4v7c0 2.2-2.2 4-5 4s-5-1.8-5-4V8zM7 11h10M9 21h6"/><circle cx="12" cy="13.5" r="1.4" fill="currentColor" stroke="none"/></svg>
            <span>Dark</span>
          </button>
        </div>
      </div>

      <div style="padding:12px 0 0;">
        <div class="sec-hdr"><span>Preferences</span></div>
        <label style="display:flex;align-items:center;gap:10px;font-size:13.5px;padding:6px 0;cursor:pointer;">
          <input id="auto-refresh-toggle" type="checkbox" checked />
          <span>Auto-refresh waits every 60 seconds</span>
        </label>
        <label style="display:flex;align-items:center;gap:10px;font-size:13.5px;padding:6px 0;cursor:pointer;">
          <input id="sound-alert-toggle" type="checkbox" checked />
          <span>Play chime on Watchlist drop or reopen</span>
        </label>
      </div>
    </div>
  </div>

  <!-- Borderless Editorial Ride Detail Sheet -->
  <div id="detail-backdrop" class="sheet-backdrop" role="dialog" aria-modal="true">
    <div class="sheet">
      <div class="grabber"></div>
      <div id="sh-hero-wrap" class="sh-hero hidden">
        <img id="sh-hero-img" alt="" referrerpolicy="no-referrer" />
        <div class="sh-hero-fade"></div>
      </div>
      <div class="sh-top">
        <div>
          <div class="sh-kicker" id="sh-kicker">Land</div>
          <div class="sh-title" id="sh-name">Ride</div>
          <div class="sh-sub" id="sh-sub">Park</div>
        </div>
        <button id="sh-close" class="sh-close" type="button">✕</button>
      </div>

      <div class="sh-metrics">
        <div>
          <div class="big-w" id="sh-wait">—</div>
          <div class="big-trend" id="sh-change"></div>
        </div>
        <div class="sh-kv-col">
          <div id="sh-usual-row" class="hidden">Usual now<strong id="sh-usual">—</strong></div>
          <div id="sh-ll-row" class="hidden">Lightning Lane<strong id="sh-ll" style="color:var(--ll-color)">—</strong></div>
          <div id="sh-sr-row" class="hidden">Single Rider<strong id="sh-sr" style="color:var(--sr-color)">—</strong></div>
          <div>Updated<strong id="sh-age">—</strong></div>
        </div>
      </div>

      <div class="sh-bias hidden" id="sh-actual-row">
        <span id="sh-actual-left">Friends timed avg</span>
        <span id="sh-actual-right"></span>
      </div>

      <button id="sh-start-timer" class="pill-cta" type="button">
        <svg class="ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><line x1="10" y1="2" x2="14" y2="2"/><line x1="12" y1="14" x2="15" y2="11"/><circle cx="12" cy="14" r="8"/></svg>
        <span>Entered Line — Start Stopwatch</span>
      </button>

      <div class="chart-bar">
        <div class="chart-seg" role="group" aria-label="Chart range">
          <button id="chart-mode-today" class="chart-tab active" type="button">Today</button>
          <button id="chart-mode-7d" class="chart-tab" type="button">7 Days</button>
        </div>
        <span id="chart-readout" style="font-size:12px;font-weight:700;color:var(--ink);">Loading…</span>
      </div>
      <div class="chart-wrap" id="chart-wrap"></div>
      <div id="history-daily-strip" class="hist-strip hidden"></div>
      <div id="history-note" class="hist-note hidden"></div>

      <div class="fc-strip" id="sh-horizons"></div>

      <div class="sec-hdr">
        <span>Target Wait Alert</span>
        <span id="sh-threshold-val" style="color:var(--tier-low);">≤ 30m</span>
      </div>
      <div class="threshold-row">
        <input id="sh-threshold" type="range" min="5" max="120" step="5" value="30" />
      </div>
      <div class="sh-foot">
        <button id="sh-watch-toggle" class="btn-accent" type="button">★ Watch</button>
        <button id="sh-plan-toggle" class="btn-outline" type="button">+ Add to Plan</button>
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
    const LS_THEME = "switchback_theme_v1";

    const SHORT_NAMES = {
      57: "Great America", 33: "Discovery Kingdom", 293: "Hurricane Harbor Concord",
      16: "Disneyland", 17: "California Adv.", 66: "Universal LA", 61: "Knott's",
      32: "Magic Mountain", 41: "Hurricane Harbor LA", 20: "SeaWorld SD", 279: "Legoland CA",
      50: "Cedar Point", 60: "Kings Island", 59: "Carowinds",
      15: "Hersheypark", 55: "Dollywood", 10: "Silver Dollar City", 23: "Busch Gardens",
      58: "Canada's Wonderland",
    };

    // Curated public-license Wikimedia Commons landscape hero photography by Queue-Times park_id
    const PARK_PHOTOS = {
      16: "https://upload.wikimedia.org/wikipedia/commons/thumb/b/bd/Sleeping_Beauty_Castle_-_February_2024.png/1280px-Sleeping_Beauty_Castle_-_February_2024.png",
      17: "https://upload.wikimedia.org/wikipedia/commons/thumb/2/24/Pixarpiersunset2019_%28cropped%29_%28cropped%29.jpg/1280px-Pixarpiersunset2019_%28cropped%29_%28cropped%29.jpg",
      66: "https://upload.wikimedia.org/wikipedia/commons/6/61/Universal_archway_2019.jpg",
      61: "https://upload.wikimedia.org/wikipedia/commons/thumb/f/fa/GhostRider_%28Knott%27s_Berry_Farm%29_1.jpg/1280px-GhostRider_%28Knott%27s_Berry_Farm%29_1.jpg",
      32: "https://upload.wikimedia.org/wikipedia/commons/thumb/5/58/Six_Flags_Magic_Mountain_Entrance_Plaza_April_2026.jpg/1280px-Six_Flags_Magic_Mountain_Entrance_Plaza_April_2026.jpg",
      20: "https://upload.wikimedia.org/wikipedia/commons/thumb/4/4f/Manta_%28SeaWorld_San_Diego%29_1.jpg/1280px-Manta_%28SeaWorld_San_Diego%29_1.jpg",
      279: "https://upload.wikimedia.org/wikipedia/commons/thumb/f/fa/Legolandcaliforniaentrance.JPG/1280px-Legolandcaliforniaentrance.JPG",
      50: "https://upload.wikimedia.org/wikipedia/commons/thumb/9/95/Gatekeeper_at_Cedar_Point_entrance_2025_%28cropped%29.jpg/1280px-Gatekeeper_at_Cedar_Point_entrance_2025_%28cropped%29.jpg",
      60: "https://upload.wikimedia.org/wikipedia/commons/thumb/e/ec/Kings_Island_Eiffel_Tower_and_Carousel_%282019%29.jpg/1280px-Kings_Island_Eiffel_Tower_and_Carousel_%282019%29.jpg",
      59: "https://upload.wikimedia.org/wikipedia/commons/thumb/c/c5/Carowinds_In_The_Evening_%2887182131%29.jpeg/1280px-Carowinds_In_The_Evening_%2887182131%29.jpeg",
      15: "https://upload.wikimedia.org/wikipedia/commons/thumb/2/29/Hersheypark_Entrance_10-2-2022.jpg/1280px-Hersheypark_Entrance_10-2-2022.jpg",
      55: "https://upload.wikimedia.org/wikipedia/commons/thumb/d/d9/Thunderhead_%28Dollywood%29_01.JPG/1280px-Thunderhead_%28Dollywood%29_01.JPG",
      10: "https://upload.wikimedia.org/wikipedia/commons/thumb/3/39/Time_Traveler_%28Silver_Dollar_City%29_10.jpg/1280px-Time_Traveler_%28Silver_Dollar_City%29_10.jpg",
      23: "https://upload.wikimedia.org/wikipedia/commons/thumb/6/64/Busch_Gardens_Williamsburg_Main_Gate.jpg/1280px-Busch_Gardens_Williamsburg_Main_Gate.jpg",
      58: "https://upload.wikimedia.org/wikipedia/commons/thumb/c/cf/Wonder_Mountain%2C_Canada%27s_Wonderland%2C_June_2018.jpg/1280px-Wonder_Mountain%2C_Canada%27s_Wonderland%2C_June_2018.jpg",
      57: "https://upload.wikimedia.org/wikipedia/commons/thumb/b/bc/California%27s_Great_America_2.JPG/1280px-California%27s_Great_America_2.JPG",
      33: "https://upload.wikimedia.org/wikipedia/commons/thumb/a/a9/Six_Flags_Discovery_Kingdom_%2826761737233%29.jpg/1280px-Six_Flags_Discovery_Kingdom_%2826761737233%29.jpg",
      293: "https://upload.wikimedia.org/wikipedia/commons/thumb/d/dc/Hurricane_Harbor_Great_America_-_Wikivoyage_Pagebanner.jpg/1280px-Hurricane_Harbor_Great_America_-_Wikivoyage_Pagebanner.jpg",
      41: "https://upload.wikimedia.org/wikipedia/commons/thumb/3/3e/Six_Flags_Hurricane_Harbor_LA_Entrance.jpg/1280px-Six_Flags_Hurricane_Harbor_LA_Entrance.jpg",
      6: "https://upload.wikimedia.org/wikipedia/commons/thumb/e/e6/Cinderella_Castle%2C_Magic_Kingdom_%282026%29.jpg/1280px-Cinderella_Castle%2C_Magic_Kingdom_%282026%29.jpg",
      5: "https://upload.wikimedia.org/wikipedia/commons/thumb/7/73/Spaceship_Earth%2C_EPCOT.jpg/1280px-Spaceship_Earth%2C_EPCOT.jpg",
      64: "https://upload.wikimedia.org/wikipedia/commons/thumb/b/b1/Universal_Islands_of_Adventure%2C_Orlando.jpg/1280px-Universal_Islands_of_Adventure%2C_Orlando.jpg",
      51: "https://upload.wikimedia.org/wikipedia/commons/thumb/7/71/Haupteingang_Europa-Park_Rust.jpg/1280px-Haupteingang_Europa-Park_Rust.jpg",
      160: "https://upload.wikimedia.org/wikipedia/commons/thumb/b/b9/Efteling_The_House_of_the_Five_Senses.jpg/1280px-Efteling_The_House_of_the_Five_Senses.jpg",
    };

    // Curated Disneyland (park_id = 16) flagship attraction photos (Wikimedia Commons, verified)
    const DISNEYLAND_RIDE_PHOTOS = {
      284: "https://upload.wikimedia.org/wikipedia/commons/thumb/d/d5/Space_Mountain%2C_Disneyland.jpg/960px-Space_Mountain%2C_Disneyland.jpg",
      279: "https://upload.wikimedia.org/wikipedia/commons/thumb/3/3d/Dlp_matterhorn.jpg/960px-Dlp_matterhorn.jpg",
      326: "https://upload.wikimedia.org/wikipedia/commons/thumb/4/4f/Disneyindytruck1.jpg/960px-Disneyindytruck1.jpg",
      325: "https://upload.wikimedia.org/wikipedia/commons/thumb/0/0e/Haunted_Mansion_Holiday_Exterior.JPG/960px-Haunted_Mansion_Holiday_Exterior.JPG",
      289: "https://upload.wikimedia.org/wikipedia/commons/thumb/0/05/DisneylandSept-132_%2843393987580%29.jpg/960px-DisneylandSept-132_%2843393987580%29.jpg",
      323: "https://upload.wikimedia.org/wikipedia/commons/thumb/1/1e/Big_Thunder_Mountain_Railroad_2.jpg/960px-Big_Thunder_Mountain_Railroad_2.jpg",
      6340: "https://upload.wikimedia.org/wikipedia/commons/thumb/0/0a/Rise_of_the_Resistance.jpg/960px-Rise_of_the_Resistance.jpg",
      6339: "https://upload.wikimedia.org/wikipedia/commons/thumb/7/7d/Galaxy%27s_Edge%2C_Disneyland.jpg/960px-Galaxy%27s_Edge%2C_Disneyland.jpg",
      10903: "https://upload.wikimedia.org/wikipedia/commons/thumb/7/7d/Galaxy%27s_Edge%2C_Disneyland.jpg/960px-Galaxy%27s_Edge%2C_Disneyland.jpg",
      14168: "https://upload.wikimedia.org/wikipedia/commons/thumb/0/01/Tiana%27s_Bayou_Adventure_at_Disneyland.jpg/960px-Tiana%27s_Bayou_Adventure_at_Disneyland.jpg",
      14326: "https://upload.wikimedia.org/wikipedia/commons/thumb/0/01/Tiana%27s_Bayou_Adventure_at_Disneyland.jpg/960px-Tiana%27s_Bayou_Adventure_at_Disneyland.jpg",
      5517: "https://upload.wikimedia.org/wikipedia/commons/thumb/7/7c/Disneyland_Small_World_Facade_From_Left_2013.JPG/960px-Disneyland_Small_World_Facade_From_Left_2013.JPG",
      296: "https://upload.wikimedia.org/wikipedia/commons/thumb/9/9c/Jungle_Cruise_at_Disneyland_July_2022_%285%29.jpg/960px-Jungle_Cruise_at_Disneyland_July_2022_%285%29.jpg",
      11526: "https://upload.wikimedia.org/wikipedia/commons/thumb/9/9a/Mickey_%26_Minnie%27s_Runaway_Railway_%28Disneyland%29_1.jpg/960px-Mickey_%26_Minnie%27s_Runaway_Railway_%28Disneyland%29_1.jpg",
      281: "https://upload.wikimedia.org/wikipedia/commons/thumb/1/15/Dlp_peter_pan.jpg/960px-Dlp_peter_pan.jpg",
      275: "https://upload.wikimedia.org/wikipedia/commons/thumb/6/61/Disneyland_-_40369338423.jpg/960px-Disneyland_-_40369338423.jpg",
      285: "https://upload.wikimedia.org/wikipedia/commons/thumb/9/9e/Alice_in_Wonderland_Dark_Ride.JPG/960px-Alice_in_Wonderland_Dark_Ride.JPG",
      283: "https://upload.wikimedia.org/wikipedia/commons/thumb/8/81/Snow_White%27s_Enchanted_Wish_%28Disneyland%29_1.jpg/960px-Snow_White%27s_Enchanted_Wish_%28Disneyland%29_1.jpg",
      286: "https://upload.wikimedia.org/wikipedia/commons/thumb/8/82/Star_Tours_%2828303076811%29.jpg/960px-Star_Tours_%2828303076811%29.jpg",
      273: "https://upload.wikimedia.org/wikipedia/commons/thumb/9/94/Buzz_Lightyear_Astro_Blasters_%2827766046223%29.jpg/960px-Buzz_Lightyear_Astro_Blasters_%2827766046223%29.jpg",
      276: "https://upload.wikimedia.org/wikipedia/commons/thumb/a/a5/Disneyland_2_2015-01-11.JPG/960px-Disneyland_2_2015-01-11.JPG",
      278: "https://upload.wikimedia.org/wikipedia/commons/8/80/TeacupsMadTeaParty_wb.jpg",
      317: "https://upload.wikimedia.org/wikipedia/commons/thumb/8/8a/Autopia_at_Disneyland%2C_Nov_2005_-_DL05_039.jpg/960px-Autopia_at_Disneyland%2C_Nov_2005_-_DL05_039.jpg",
      274: "https://upload.wikimedia.org/wikipedia/commons/0/0d/Disneyland_Mark_VII_Monorail_Red.jpg",
      456: "https://upload.wikimedia.org/wikipedia/commons/thumb/0/08/Mark_Twain_Riverboat%2C_Disneyland.jpg/960px-Mark_Twain_Riverboat%2C_Disneyland.jpg",
      288: "https://upload.wikimedia.org/wikipedia/commons/thumb/9/9e/Tiki_drummers_in_the_Tiki_Room_-_Adventureland_at_Disneyland_IMG_3858.jpg/960px-Tiki_drummers_in_the_Tiki_Room_-_Adventureland_at_Disneyland_IMG_3858.jpg",
      674: "https://upload.wikimedia.org/wikipedia/commons/thumb/6/6c/Main_Street_Railroad_Station_%2828303221551%29.jpg/960px-Main_Street_Railroad_Station_%2828303221551%29.jpg",
      675: "https://upload.wikimedia.org/wikipedia/commons/thumb/6/6c/Main_Street_Railroad_Station_%2828303221551%29.jpg/960px-Main_Street_Railroad_Station_%2828303221551%29.jpg",
      676: "https://upload.wikimedia.org/wikipedia/commons/thumb/6/6c/Main_Street_Railroad_Station_%2828303221551%29.jpg/960px-Main_Street_Railroad_Station_%2828303221551%29.jpg",
      692: "https://upload.wikimedia.org/wikipedia/commons/thumb/6/6c/Main_Street_Railroad_Station_%2828303221551%29.jpg/960px-Main_Street_Railroad_Station_%2828303221551%29.jpg",
      17954: "https://upload.wikimedia.org/wikipedia/commons/thumb/6/6c/Main_Street_Railroad_Station_%2828303221551%29.jpg/960px-Main_Street_Railroad_Station_%2828303221551%29.jpg",
    };

    const ICON_LANTERN = `<svg class="ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><path d="M9 4h6M12 2v2M7 8c0-2.2 2.2-4 5-4s5 1.8 5 4v7c0 2.2-2.2 4-5 4s-5-1.8-5-4V8zM7 11h10M9 21h6"/><circle cx="12" cy="13.5" r="1.4" fill="currentColor" stroke="none"/></svg>`;
    const ICON_SUN = `<svg class="ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M6.34 17.66l-1.41 1.41M19.07 4.93l-1.41 1.41"/></svg>`;

    let appConfig = { requires_api_key: false, tracked_park_ids: [], favorite_park_ids: [] };
    let allParks = [];
    let currentParkId = null;
    let currentRides = [];
    let currentShows = [];
    let currentFilter = "by_land";
    let currentTab = "live";
    let planStrategy = "smart";
    let lastMeta = {};
    let activeRide = null;
    let activeChartMode = "today";
    let rideTodayCache = {};
    let rideHistoryCache = {};
    let selectedMapRideId = null;
    let leafletMap = null;
    let leafletTileLayer = null;
    let leafletMarkerLayer = null;
    let leafletMeMarker = null;
    let mapStyle = "osm";
    let lastFittedParkId = null;
    let prevRideState = {};
    let parkRideCache = {};
    let userLocation = null;
    let autoRefreshTimer = null;
    let clockInterval = null;
    let toastTimer = null;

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
    function esc(s) {
      return String(s ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
    }

    function applyTheme(mode) {
      const isNight = mode === "night";
      document.body.classList.toggle("night", isNight);
      localStorage.setItem(LS_THEME, isNight ? "night" : "day");
      document.getElementById("theme-day-btn")?.classList.toggle("active", !isNight);
      document.getElementById("theme-night-btn")?.classList.toggle("active", isNight);
      document.getElementById("meta-theme-color").setAttribute("content", isNight ? "#0D1B15" : "#173328");
      syncMapAppearance();
    }

    function initTheme() {
      const saved = localStorage.getItem(LS_THEME);
      if (saved === "night" || saved === "day") { applyTheme(saved); return; }
      const prefersDark = window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches;
      applyTheme(prefersDark ? "night" : "day");
    }

    function updateNavCounts() {
      const wn = Object.keys(getWatchlist()).length;
      const pn = getPlan().filter((x) => !x.done).length;
      document.getElementById("nav-watch-label").textContent = wn ? `Watch (${wn})` : "Watch";
      document.getElementById("nav-plan-label").textContent = pn ? `Plan (${pn})` : "Plan";
    }

    function haversineMeters(lat1, lon1, lat2, lon2) {
      const R = 6371000;
      const toRad = (d) => d * Math.PI / 180;
      const dLat = toRad(lat2 - lat1), dLon = toRad(lon2 - lon1);
      const a = Math.sin(dLat / 2) ** 2 + Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLon / 2) ** 2;
      return 2 * R * Math.asin(Math.sqrt(a));
    }

    function rideDistanceMeters(r) {
      if (!userLocation || r.ride_lat == null || r.ride_lon == null) return null;
      return Math.round(haversineMeters(userLocation.lat, userLocation.lon, r.ride_lat, r.ride_lon));
    }

    function formatStroll(meters) {
      if (meters == null) return "";
      const walkMin = Math.max(1, Math.round(meters / 75));
      return `${walkMin}m stroll`;
    }

    function tierFor(wait) {
      if (wait == null) return "low";
      if (wait <= 20) return "low";
      if (wait <= 45) return "mid";
      return "high";
    }

    function tierShapeSvg(tier, size = 9) {
      if (tier === "low") {
        return `<svg class="tier-shape" style="width:${size}px;height:${size}px;color:var(--tier-low)" viewBox="0 0 10 10" aria-hidden="true"><circle cx="5" cy="5" r="4" fill="currentColor"/></svg>`;
      }
      if (tier === "mid") {
        return `<svg class="tier-shape" style="width:${size}px;height:${size}px;color:var(--tier-mid)" viewBox="0 0 10 10" aria-hidden="true"><polygon points="5,0.6 9.4,5 5,9.4 0.6,5" fill="currentColor"/></svg>`;
      }
      return `<svg class="tier-shape" style="width:${size}px;height:${size}px;color:var(--tier-high)" viewBox="0 0 10 10" aria-hidden="true"><polygon points="5,0.8 9.6,9.2 0.4,9.2" fill="currentColor"/></svg>`;
    }

    function pinShapeSvg(tier) {
      if (tier === "low") return `<svg style="width:7px;height:7px;" viewBox="0 0 10 10"><circle cx="5" cy="5" r="4" fill="currentColor"/></svg>`;
      if (tier === "mid") return `<svg style="width:7px;height:7px;" viewBox="0 0 10 10"><polygon points="5,0.6 9.4,5 5,9.4 0.6,5" fill="currentColor"/></svg>`;
      return `<svg style="width:7px;height:7px;" viewBox="0 0 10 10"><polygon points="5,0.8 9.6,9.2 0.4,9.2" fill="currentColor"/></svg>`;
    }

    function formatWaitShort(wait) {
      if (wait == null) return "—";
      return wait === 0 ? "No Wait" : `${wait}m`;
    }

    function waitDisplayHtml(wait, tier, fontSize = null) {
      if (wait === 0) {
        const sizeStyle = fontSize ? ` style="font-size:${Math.max(13, fontSize - 6)}px;"` : "";
        return `<div class="w-pair">${tierShapeSvg(tier)}<span class="w-nowait w-${tier}"${sizeStyle}>No Wait</span></div>`;
      }
      const sizeStyle = fontSize ? ` style="font-size:${fontSize}px;"` : "";
      return `<div class="w-pair">${tierShapeSvg(tier)}<span class="w-num w-${tier}"${sizeStyle}>${wait}</span><span class="w-u">m</span></div>`;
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
        openSettingsSheet();
        showBanner("API key required — enter your X-API-Key in Settings.");
        throw new Error("Unauthorized");
      }
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      return res.json();
    }

    function relativeAge(iso) {
      if (!iso) return "unknown";
      const diffSec = Math.max(0, Math.round((Date.now() - new Date(iso).getTime()) / 1000));
      if (diffSec < 60) return "just now";
      const mins = Math.round(diffSec / 60);
      if (mins < 60) return `${mins}m ago`;
      const hrs = Math.round(mins / 60);
      if (hrs < 48) return `${hrs}h ago`;
      return `${Math.round(hrs / 24)}d ago`;
    }

    function formatShortTime(iso) {
      if (!iso) return "";
      const d = new Date(iso);
      if (Number.isNaN(d.getTime())) return "";
      return d.toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
    }

    function formatLL(ll) {
      if (!ll) return null;
      const state = String(ll.state || "").toUpperCase();
      if (state === "FINISHED" || state === "CLOSED") return { text: "LL Sold Out", sold: true };
      const t = formatShortTime(ll.return_start);
      const price = ll.price_formatted ? ` (${ll.price_formatted})` : "";
      if (t) return { text: `LL ${t}${price}`, sold: false };
      if (state === "AVAILABLE") return { text: `LL Open${price}`, sold: false };
      return null;
    }

    function rideStatus(r) {
      return String(r.operating_status || (r.is_open ? "OPERATING" : "CLOSED")).toUpperCase();
    }

    function updateHeroPhoto(parkId) {
      const img = document.getElementById("hero-photo");
      const url = PARK_PHOTOS[parkId];
      img.classList.remove("loaded");
      if (!url) { img.removeAttribute("src"); return; }
      img.onload = () => img.classList.add("loaded");
      img.onerror = () => img.classList.remove("loaded");
      img.src = url;
    }

    // ---- Stopwatch & Offline Actual-Wait Queue ----
    function formatElapsed(sec) {
      const s = Math.max(0, Math.floor(sec));
      const m = Math.floor(s / 60), rem = s % 60;
      const h = Math.floor(m / 60), mm = m % 60;
      if (h > 0) return `${h}:${String(mm).padStart(2, "0")}:${String(rem).padStart(2, "0")}`;
      return `${String(mm).padStart(2, "0")}:${String(rem).padStart(2, "0")}`;
    }

    function renderTimerBar() {
      const t = getActiveTimer();
      const bar = document.getElementById("timer-bar");
      if (!t) {
        bar.classList.remove("show");
        if (clockInterval) { clearInterval(clockInterval); clockInterval = null; }
        return;
      }
      bar.classList.add("show");
      const postedStr = t.posted_minutes != null ? ` (posted ${t.posted_minutes}m)` : "";
      document.getElementById("timer-ride-name").textContent = `${t.ride_name}${postedStr}`;
      const tick = () => {
        const elapsed = (Date.now() - new Date(t.entered_at).getTime()) / 1000;
        document.getElementById("timer-clock").textContent = formatElapsed(elapsed);
      };
      tick();
      if (!clockInterval) clockInterval = setInterval(tick, 1000);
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

    async function completeActiveTimer() {
      const t = getActiveTimer();
      if (!t) return;
      const boarded = new Date();
      const actualMin = Math.max(0, Math.round(((boarded.getTime() - new Date(t.entered_at).getTime()) / 60000) * 10) / 10);
      const payload = {
        park_id: t.park_id,
        ride_id: t.ride_id,
        ride_name: t.ride_name,
        entered_at: t.entered_at,
        boarded_at: boarded.toISOString(),
        actual_minutes: Math.min(360, actualMin),
        posted_minutes: t.posted_minutes,
        submitted_by: getPrefs().nickname || "",
      };
      saveActiveTimer(null);
      try {
        const resp = await apiFetch("/v1/actual-waits", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        const bias = resp.data?.bias_minutes;
        const biasStr = bias != null ? ` (${bias > 0 ? "+" : ""}${bias}m vs posted)` : "";
        showToast(`Logged ${t.ride_name}: ${actualMin}m${biasStr}`);
        if (currentParkId === t.park_id) loadPark(currentParkId, false);
      } catch {
        const pending = getPendingTimings();
        pending.push(payload);
        savePendingTimings(pending);
        showToast(`Saved offline (${actualMin}m) — will sync automatically.`);
      }
    }

    function requestGps(silent = false) {
      if (!navigator.geolocation) {
        if (!silent) showToast("Geolocation is unavailable on this browser.");
        return;
      }
      navigator.geolocation.getCurrentPosition(
        (pos) => {
          userLocation = { lat: pos.coords.latitude, lon: pos.coords.longitude };
          if (!silent) showToast("GPS locked — showing walk times & nearby order.");
          renderLive();
          if (currentTab === "map") renderMap();
        },
        () => { if (!silent) showToast("Location permission denied or unavailable."); },
        { enableHighAccuracy: true, timeout: 10000, maximumAge: 60000 }
      );
    }

    function orderedParks() {
      const tracked = appConfig.tracked_park_ids || [];
      const byId = new Map(allParks.map((p) => [p.park_id, p]));
      if (appConfig.park_selection_mode === "yaml" && tracked.length) {
        return tracked.map((id) => byId.get(id)).filter(Boolean);
      }
      return allParks;
    }

    function openParkPicker() {
      renderParkPicker("");
      document.getElementById("park-filter").value = "";
      document.getElementById("park-backdrop").classList.add("open");
    }

    function renderParkPicker(q) {
      const needle = q.trim().toLowerCase();
      const list = orderedParks().filter((p) =>
        !needle || `${p.park_name} ${SHORT_NAMES[p.park_id] || ""} ${p.country || ""}`.toLowerCase().includes(needle)
      );
      document.getElementById("park-picker-list").innerHTML = list.slice(0, 60).map((p) => {
        const label = SHORT_NAMES[p.park_id] || p.park_name;
        const active = p.park_id === currentParkId ? "active" : "";
        const subParts = [];
        if (label !== p.park_name) subParts.push(p.park_name);
        if (p.country) subParts.push(p.country);
        const sub = subParts.join(" · ");
        return `<button class="park-opt ${active}" data-pid="${p.park_id}" type="button">
          <div><strong>${esc(label)}</strong>${sub ? `<span>${esc(sub)}</span>` : ""}</div>
          <span style="font-size:12px;font-weight:700;color:var(--brass);">${p.park_id === currentParkId ? "Active" : ""}</span>
        </button>`;
      }).join("") || `<div class="empty">No matching parks.</div>`;
    }

    function openSettingsSheet() {
      document.getElementById("settings-backdrop").classList.add("open");
    }

    function syncDesktopSplit() {
      const split = currentTab === "live" && window.innerWidth >= 960;
      document.body.classList.toggle("desktop-split", split);
      return split;
    }

    function setTab(tab) {
      currentTab = tab;
      document.querySelectorAll(".dk").forEach((b) => b.classList.toggle("active", b.dataset.tab === tab));
      document.getElementById("tab-live").classList.toggle("hidden", tab !== "live");
      document.getElementById("tab-map").classList.toggle("hidden", tab !== "map");
      document.getElementById("tab-plan").classList.toggle("hidden", tab !== "plan");
      document.getElementById("tab-watchlist").classList.toggle("hidden", tab !== "watchlist");
      const split = syncDesktopSplit();
      if (tab === "watchlist") {
        document.getElementById("watch-alert-dot").classList.remove("show");
        renderWatchlist();
      } else if (tab === "plan") {
        renderPlan();
      } else if (tab === "map") {
        renderMap();
      } else {
        renderLive();
        if (split) renderMap();
      }
    }

    function checkWatchlistAlerts(parkId, rides) {
      const wl = getWatchlist();
      for (const r of rides) {
        const key = rKey(parkId, r.ride_id);
        const prev = prevRideState[key];
        const cur = { open: Boolean(r.is_open), wait: r.wait_minutes };
        prevRideState[key] = cur;
        const w = wl[key];
        if (!w || !prev) continue;
        if (!prev.open && cur.open) {
          showToast(`${r.ride_name} just reopened (${cur.wait ?? "?"}m)`, true);
        } else if (cur.open && cur.wait != null && cur.wait <= w.threshold && (prev.wait == null || prev.wait > w.threshold)) {
          showToast(`${r.ride_name} dropped to ${cur.wait}m (≤ ${w.threshold}m)`, true);
        }
      }
    }

    function renderDispatchSparkline(waits) {
      const svg = document.getElementById("dispatch-spark");
      if (!waits.length) { svg.innerHTML = ""; return; }
      const sorted = [...waits].sort((a, b) => a - b);
      const buckets = 7;
      const pts = [];
      for (let i = 0; i < buckets; i++) {
        const idx = Math.min(sorted.length - 1, Math.floor((i / (buckets - 1)) * (sorted.length - 1)));
        pts.push(sorted[idx]);
      }
      const maxW = Math.max(60, ...pts);
      const coords = pts.map((w, i) => {
        const x = 4 + (i / (buckets - 1)) * 66;
        const y = 24 - (w / maxW) * 18;
        return [x, y];
      });
      const d = coords.map((p, i) => `${i === 0 ? "M" : "L"}${p[0].toFixed(1)},${p[1].toFixed(1)}`).join(" ");
      const last = coords[coords.length - 1];
      svg.innerHTML = `<path d="${d}" fill="none" stroke="var(--brass)" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round"/>
        <circle cx="${last[0].toFixed(1)}" cy="${last[1].toFixed(1)}" r="3.2" fill="var(--tier-low)"/>`;
    }

    function renderRideRow(r, showLand = true) {
      const st = rideStatus(r);
      const open = st === "OPERATING" || (r.is_open && st !== "DOWN" && st !== "REFURBISHMENT");
      const wait = r.wait_minutes;
      const tier = tierFor(wait);
      const wl = getWatchlist()[rKey(r.park_id, r.ride_id)];
      const isDeal = wl && open && wait != null && wait <= wl.threshold;
      const dist = rideDistanceMeters(r);
      const stroll = formatStroll(dist);

      const metaParts = [];
      if (showLand && r.land_name) metaParts.push(`<span>${esc(r.land_name)}</span>`);
      if (st === "DOWN") metaParts.push(`<span class="m-down">Temporarily Paused</span>`);
      else if (st === "REFURBISHMENT") metaParts.push(`<span>Refurbishment</span>`);
      if (isDeal) metaParts.push(`<span class="m-deal">★ Deal ≤ ${wl.threshold}m</span>`);
      if (open && r.typical_delta_minutes != null) {
        if (r.typical_delta_minutes <= -10) metaParts.push(`<span class="m-deal">${Math.abs(r.typical_delta_minutes)}m below usual</span>`);
        else if (r.typical_delta_minutes >= 15) metaParts.push(`<span class="m-rise">+${r.typical_delta_minutes}m above usual</span>`);
      }
      if (r.wait_change_15m != null && r.wait_change_15m <= -5) metaParts.push(`<span class="m-drop">↓ ${Math.abs(r.wait_change_15m)}m</span>`);
      else if (r.wait_change_15m != null && r.wait_change_15m >= 5) metaParts.push(`<span class="m-rise">↑ ${r.wait_change_15m}m</span>`);
      if (r.single_rider_wait != null) metaParts.push(`<span class="m-sr">SR ${formatWaitShort(r.single_rider_wait)}</span>`);
      const ll = formatLL(r.lightning_lane);
      if (ll) metaParts.push(`<span class="${ll.sold ? "" : "m-ll"}">${esc(ll.text)}</span>`);
      const aw = r.actual_wait_summary;
      if (aw && aw.sample_count > 0) metaParts.push(`<span>Friends avg ${aw.avg_actual_minutes}m</span>`);

      let rightHtml = "";
      if (st === "DOWN") {
        rightHtml = `<span class="w-pill down">Down</span>`;
      } else if (st === "REFURBISHMENT") {
        rightHtml = `<span class="w-pill closed">Refurb</span>`;
      } else if (!open) {
        rightHtml = `<span class="w-pill closed">Closed</span>`;
      } else if (wait != null) {
        rightHtml = waitDisplayHtml(wait, tier);
      } else {
        rightHtml = `<span class="w-pill closed">Open</span>`;
      }
      if (stroll) rightHtml += `<div class="w-walk">${esc(stroll)}</div>`;

      const metaHtml = metaParts.join(`<span class="e-sep">·</span>`) || "<span>Standby</span>";
      return `<div class="entry ride-card" data-ride="${r.ride_id}">
        <div class="e-left">
          <div class="e-title">${esc(r.ride_name || `Ride ${r.ride_id}`)}</div>
          <div class="e-meta">${metaHtml}</div>
        </div>
        <div class="e-right">${rightHtml}</div>
      </div>`;
    }

    function renderShows() {
      const list = document.getElementById("ride-list");
      const q = document.getElementById("ride-search").value.trim().toLowerCase();
      const shows = currentShows.filter((s) => !q || String(s.name || "").toLowerCase().includes(q));
      if (!shows.length) {
        list.innerHTML = `<div class="empty">No upcoming showtimes reported for this park right now.</div>`;
        return;
      }
      list.innerHTML = shows.map((s) => {
        const times = (s.showtimes || []).map(formatShortTime).filter(Boolean);
        const chips = times.map((t) => `<span class="show-chip">${esc(t)}</span>`).join("")
          || `<span style="font-size:12px;color:var(--muted);">No remaining times today</span>`;
        return `<div class="entry" style="cursor:default;align-items:flex-start;">
          <div class="e-left">
            <div class="e-title">${esc(s.name)}</div>
            <div class="e-meta"><span>${esc(s.status || "SHOW")}</span></div>
            <div class="show-times">${chips}</div>
          </div>
        </div>`;
      }).join("");
    }

    function renderLive() {
      const openRides = currentRides.filter((r) => rideStatus(r) === "OPERATING" || (r.is_open && rideStatus(r) !== "DOWN" && rideStatus(r) !== "REFURBISHMENT"));
      const waits = openRides.map((r) => r.wait_minutes).filter((w) => w != null).sort((a, b) => a - b);
      const med = waits.length ? waits[Math.floor(waits.length / 2)] : null;
      const isClosed = openRides.length === 0;
      const pctx = lastMeta?.park_context || {};
      const cb = pctx.crowd_baseline;
      let mood = isClosed ? "Park Closed" : med == null ? "Park open" : med <= 20 ? "Light crowds" : med <= 35 ? "Pleasant crowds" : med <= 50 ? "Busy midday" : "Peak crowds";
      if (!isClosed && cb && cb.delta_pct != null && cb.typical_days >= 2) {
        if (cb.delta_pct <= -15) mood = `Lighter than usual (${cb.delta_pct}%)`;
        else if (cb.delta_pct >= 15) mood = `Busier than usual (+${cb.delta_pct}%)`;
        else mood = "Typical crowds";
      }
      const summaryEl = document.getElementById("dispatch-summary");
      summaryEl.classList.toggle("closed-state", isClosed);
      summaryEl.innerHTML = isClosed
        ? `<strong>Park Closed</strong> · 0 rides open`
        : `<strong>${mood}</strong> · ${openRides.length} open${med != null ? ` · ${med === 0 ? "No Wait" : `${med}m`} med` : ""}`;

      const ctxParts = [];
      const hrs = pctx.hours;
      if (hrs) {
        if (!isClosed && hrs.today_label) ctxParts.push(`Open ${hrs.today_label}`);
        else if (hrs.next_open_label) ctxParts.push(hrs.next_open_label);
        else if (hrs.today_label) ctxParts.push(`Hours ${hrs.today_label}`);
      }
      const wx = pctx.weather;
      if (wx && wx.temp_f != null) {
        ctxParts.push(`${wx.temp_f}°F${wx.condition ? ` ${wx.condition}` : ""}`);
      }
      const ctxEl = document.getElementById("dispatch-context");
      if (ctxParts.length) {
        ctxEl.textContent = ctxParts.join(" · ");
        ctxEl.classList.remove("hidden");
      } else {
        ctxEl.textContent = "";
        ctxEl.classList.add("hidden");
      }
      renderDispatchSparkline(waits);

      // Best nearby / shortest pick (prefer real queued rides >= 5m over 0m walkthroughs)
      const queuedOpen = openRides.filter((r) => r.wait_minutes != null && r.wait_minutes >= 5);
      const pool = queuedOpen.length ? queuedOpen : openRides.filter((r) => r.wait_minutes != null);
      const bestCandidates = [...pool].sort((a, b) => {
        const scoreA = a.wait_minutes + (rideDistanceMeters(a) != null ? rideDistanceMeters(a) / 75 : 0);
        const scoreB = b.wait_minutes + (rideDistanceMeters(b) != null ? rideDistanceMeters(b) / 75 : 0);
        return scoreA - scoreB;
      });
      const pickEl = document.getElementById("dispatch-pick");
      if (bestCandidates.length) {
        const best = bestCandidates[0];
        const stroll = formatStroll(rideDistanceMeters(best));
        pickEl.textContent = `${userLocation ? "Best nearby" : "Shortest wait"}: ${best.ride_name} (${formatWaitShort(best.wait_minutes)}${stroll ? ", " + stroll : ""})`;
        pickEl.onclick = () => openRideSheet(best);
      } else {
        pickEl.textContent = "";
        pickEl.onclick = null;
      }

      if (currentFilter === "shows") { renderShows(); return; }

      const q = document.getElementById("ride-search").value.trim().toLowerCase();
      let list = currentRides.filter((r) => {
        if (q && !`${r.ride_name || ""} ${r.land_name || ""}`.toLowerCase().includes(q)) return false;
        const st = rideStatus(r);
        if (currentFilter === "by_land" || currentFilter === "near_me") return st === "OPERATING" || st === "DOWN" || r.is_open;
        if (currentFilter === "short") return st === "OPERATING" && r.wait_minutes != null && r.wait_minutes <= 20;
        if (currentFilter === "dropping") return st === "OPERATING" && r.wait_change_15m != null && r.wait_change_15m <= -5;
        if (currentFilter === "down") return st === "DOWN" || st === "REFURBISHMENT";
        return true;
      });

      const container = document.getElementById("ride-list");
      if (!list.length) {
        if (isClosed && !q && currentFilter !== "down") {
          container.innerHTML = `<div class="closed-hero">
            <div class="closed-kicker">Currently Closed</div>
            <div class="closed-title">Park is closed right now</div>
            <p class="closed-sub">${currentRides.length
              ? `All ${currentRides.length} tracked attractions are closed or off-season. You can still browse rides and historical wait trends.`
              : "No open attractions are reported for this park right now."}</p>
            ${currentRides.length ? `<button class="closed-btn" id="show-all-rides-btn" type="button">Browse all ${currentRides.length} rides</button>` : ""}
          </div>`;
          document.getElementById("show-all-rides-btn")?.addEventListener("click", () => {
            currentFilter = "all";
            document.querySelectorAll("#filter-chips .tab").forEach((c) => c.classList.toggle("active", c.dataset.filter === "all"));
            renderLive();
          });
        } else {
          container.innerHTML = `<div class="empty">No rides match this filter right now.</div>`;
        }
        return;
      }

      if (currentFilter === "by_land" && !q) {
        // Group rides cleanly by Land (Pocket Almanac style)
        const groups = new Map();
        for (const r of list) {
          const land = r.land_name || "Park Attractions";
          if (!groups.has(land)) groups.set(land, []);
          groups.get(land).push(r);
        }
        const sortedLands = Array.from(groups.entries()).sort((a, b) => {
          const dA = Math.min(...a[1].map((r) => rideDistanceMeters(r) ?? 999999));
          const dB = Math.min(...b[1].map((r) => rideDistanceMeters(r) ?? 999999));
          if (userLocation && dA !== dB) return dA - dB;
          return a[0].localeCompare(b[0]);
        });
        container.innerHTML = sortedLands.map(([land, items]) => {
          items.sort((a, b) => (a.wait_minutes ?? 999) - (b.wait_minutes ?? 999));
          const minD = Math.min(...items.map((r) => rideDistanceMeters(r) ?? 999999));
          const walkHdr = userLocation && minD < 999999 ? formatStroll(minD) : `${items.length} ride${items.length === 1 ? "" : "s"}`;
          return `<div class="chapter">
            <div class="land-hdr">
              <span class="land-name">${esc(land)}</span>
              <span class="land-rule"></span>
              <span class="land-walk">${esc(walkHdr)}</span>
            </div>
            ${items.map((r) => renderRideRow(r, false)).join("")}
          </div>`;
        }).join("");
      } else {
        list.sort((a, b) => {
          if (currentFilter === "near_me") {
            const sA = (a.wait_minutes ?? 999) + (rideDistanceMeters(a) != null ? rideDistanceMeters(a) / 75 : 500);
            const sB = (b.wait_minutes ?? 999) + (rideDistanceMeters(b) != null ? rideDistanceMeters(b) / 75 : 500);
            return sA - sB;
          }
          if (currentFilter === "dropping") return (a.wait_change_15m ?? 0) - (b.wait_change_15m ?? 0);
          return (a.wait_minutes ?? 999) - (b.wait_minutes ?? 999);
        });
        container.innerHTML = list.map((r) => renderRideRow(r, true)).join("");
      }
    }

    // ---- Interactive Park Map (Leaflet + Clean Esri Park Map / Satellite + MarkerCluster) ----
    function syncMapAppearance() {
      const canvas = document.getElementById("map-canvas");
      if (!canvas) return;
      const isNight = document.body.classList.contains("night");
      canvas.classList.toggle("map-dark", isNight && mapStyle === "osm");
      document.getElementById("map-style-osm")?.classList.toggle("active", mapStyle === "osm");
      document.getElementById("map-style-sat")?.classList.toggle("active", mapStyle === "sat");
      if (!leafletMap || typeof L === "undefined") return;
      if (leafletTileLayer) { leafletMap.removeLayer(leafletTileLayer); leafletTileLayer = null; }
      if (mapStyle === "sat") {
        leafletTileLayer = L.tileLayer(
          "https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}",
          { maxZoom: 19, attribution: "Esri World Imagery" }
        ).addTo(leafletMap);
      } else {
        leafletTileLayer = L.tileLayer(
          "https://server.arcgisonline.com/ArcGIS/rest/services/World_Street_Map/MapServer/tile/{z}/{y}/{x}",
          { maxZoom: 19, attribution: "Esri, TomTom, Garmin, OSM" }
        ).addTo(leafletMap);
      }
    }

    function ensureLeafletMap() {
      if (typeof L === "undefined") return null;
      if (!leafletMap) {
        leafletMap = L.map("leaflet-map", {
          maxZoom: 19,
          zoomControl: true,
          attributionControl: true,
          tap: false,
        }).setView([33.8121, -117.9190], 16);
        syncMapAppearance();
        try {
          if (typeof L.markerClusterGroup === "function") {
            leafletMarkerLayer = L.markerClusterGroup({
              maxClusterRadius: 28,
              disableClusteringAtZoom: 18,
              spiderfyOnMaxZoom: true,
              showCoverageOnHover: false,
              iconCreateFunction: (cluster) => L.divIcon({
                className: "lf-pin-icon",
                html: `<div class="lf-cluster-badge">${cluster.getChildCount()}</div>`,
                iconSize: [0, 0],
                iconAnchor: [0, 0],
              }),
            }).addTo(leafletMap);
          } else {
            leafletMarkerLayer = L.layerGroup().addTo(leafletMap);
          }
        } catch {
          leafletMarkerLayer = L.layerGroup().addTo(leafletMap);
        }
        leafletMap.on("zoomend", () => {
          if (currentRides.length) renderMap(false);
        });
      }
      return leafletMap;
    }

    function fitMapToPark(geoRides) {
      if (!leafletMap || !geoRides.length || typeof L === "undefined") return;
      const bounds = L.latLngBounds(geoRides.map((r) => [r.ride_lat, r.ride_lon]));
      leafletMap.fitBounds(bounds, { padding: [34, 34], maxZoom: 17, animate: false });
      lastFittedParkId = currentParkId;
    }

    function renderMap(forceFit = false) {
      const geoRides = currentRides.filter((r) => r.ride_lat != null && r.ride_lon != null);
      const emptyEl = document.getElementById("map-empty");
      const listPane = document.getElementById("map-list-pane");

      if (!geoRides.length) {
        emptyEl.classList.remove("hidden");
        listPane.innerHTML = "";
        return;
      }
      emptyEl.classList.add("hidden");

      const map = ensureLeafletMap();
      if (!map) {
        emptyEl.textContent = "Interactive map requires an internet connection.";
        emptyEl.classList.remove("hidden");
        return;
      }

      const visible = [...geoRides]
        .filter((r) => rideStatus(r) === "OPERATING" || rideStatus(r) === "DOWN")
        .sort((a, b) => (b.wait_minutes ?? -1) - (a.wait_minutes ?? -1));

      if (!selectedMapRideId && visible.length) selectedMapRideId = visible[0].ride_id;
      if (selectedMapRideId && !visible.some((r) => r.ride_id === selectedMapRideId)) {
        selectedMapRideId = visible[0]?.ride_id ?? null;
      }

      const zoom = map.getZoom();
      leafletMarkerLayer.clearLayers();
      for (const r of visible) {
        const st = rideStatus(r);
        const tier = st === "DOWN" ? "down" : tierFor(r.wait_minutes);
        const isSel = r.ride_id === selectedMapRideId;
        const compactDot = st !== "DOWN" && r.wait_minutes === 0 && !isSel && zoom < 18;
        const innerHtml = compactDot
          ? `<span class="pin-dot"></span>`
          : `<span class="pin-bubble ${tier}">${st === "DOWN" ? "DOWN" : `${pinShapeSvg(tier)}${r.wait_minutes === 0 ? "No Wait" : (r.wait_minutes ?? "?")}`}</span>`;
        const icon = L.divIcon({
          className: "lf-pin-icon",
          html: `<div class="lf-pin-wrap ${isSel ? "selected" : ""}">${innerHtml}</div>`,
          iconSize: [0, 0],
          iconAnchor: [0, 0],
        });
        const marker = L.marker([r.ride_lat, r.ride_lon], {
          icon,
          zIndexOffset: isSel ? 1000 : (r.wait_minutes ?? 0),
        });
        const tipWait = st === "DOWN" ? "Down" : formatWaitShort(r.wait_minutes);
        marker.bindTooltip(`${esc(r.ride_name)} · ${tipWait}`, {
          direction: "top",
          offset: [0, compactDot ? -8 : -14],
          className: "lf-tooltip",
        });
        marker.on("click", () => {
          if (selectedMapRideId === r.ride_id) {
            openRideSheet(r);
          } else {
            selectedMapRideId = r.ride_id;
            renderMap(false);
          }
        });
        marker.addTo(leafletMarkerLayer);
      }

      if (leafletMeMarker) { leafletMap.removeLayer(leafletMeMarker); leafletMeMarker = null; }
      if (userLocation) {
        leafletMeMarker = L.marker([userLocation.lat, userLocation.lon], {
          icon: L.divIcon({ className: "lf-pin-icon", html: `<div class="me-beacon-lf" title="You"></div>`, iconSize: [0, 0], iconAnchor: [0, 0] }),
          zIndexOffset: 1200,
          interactive: false,
        }).addTo(leafletMap);
      }

      setTimeout(() => {
        if (!leafletMap) return;
        leafletMap.invalidateSize();
        if (forceFit || lastFittedParkId !== currentParkId) {
          fitMapToPark(visible.length ? visible : geoRides);
        }
      }, 60);

      const selected = visible.find((r) => r.ride_id === selectedMapRideId) || visible[0];
      const others = visible.filter((r) => r.ride_id !== selected?.ride_id).slice(0, 5);
      listPane.innerHTML = (selected
        ? `<div class="land-hdr"><span class="land-name">Selected on Map</span><span class="land-rule"></span><span class="land-walk">Tap row for details</span></div>${renderRideRow(selected, true)}`
        : "")
        + (others.length
          ? `<div class="land-hdr" style="margin-top:12px;"><span class="land-name">Busiest Mapped Rides</span><span class="land-rule"></span></div>`
            + others.map((r) => renderRideRow(r, true)).join("")
          : "");
    }

    // ---- Plan Tab ----
    function togglePlanItem(parkId, rideId, ridesSource) {
      const plan = getPlan();
      const key = rKey(parkId, rideId);
      const idx = plan.findIndex((x) => x.key === key);
      if (idx >= 0) {
        plan.splice(idx, 1);
      } else {
        const r = (ridesSource || currentRides).find((x) => x.ride_id === rideId);
        const park = allParks.find((p) => p.park_id === parkId);
        plan.push({
          key, park_id: parkId, ride_id: rideId,
          ride_name: r?.ride_name || `Ride ${rideId}`,
          land_name: r?.land_name || "",
          park_name: SHORT_NAMES[parkId] || park?.park_name || `Park ${parkId}`,
          done: false,
        });
      }
      savePlan(plan);
    }

    function renderPlan() {
      const plan = getPlan();
      const lookup = {};
      Object.values(parkRideCache).forEach((arr) => arr.forEach((r) => { lookup[rKey(r.park_id, r.ride_id)] = r; }));
      currentRides.forEach((r) => { lookup[rKey(r.park_id, r.ride_id)] = r; });

      const enriched = plan.map((item, idx) => ({ ...item, idx, live: lookup[item.key] || null }));
      const remaining = enriched.filter((x) => !x.done);
      const done = enriched.filter((x) => x.done);
      const estWait = remaining.reduce((acc, x) => acc + (x.live?.is_open && x.live?.wait_minutes != null ? x.live.wait_minutes : 0), 0);
      document.getElementById("plan-headline").textContent = `${remaining.length} ride${remaining.length === 1 ? "" : "s"} remaining`;
      document.getElementById("plan-subline").textContent = `Est. standby ${estWait}m · ${done.length} ridden`;

      const listEl = document.getElementById("plan-list");
      if (!enriched.length) {
        listEl.innerHTML = `<div class="empty">Your queue route is empty. Tap any ride in Guide to add it to your plan.</div>`;
        return;
      }

      const sortRem = [...remaining];
      if (planStrategy === "shortest") {
        sortRem.sort((a, b) => (a.live?.wait_minutes ?? 999) - (b.live?.wait_minutes ?? 999));
      } else if (planStrategy === "smart") {
        sortRem.sort((a, b) => {
          const sA = (a.live?.wait_minutes ?? 999) - (a.live?.wait_change_15m && a.live.wait_change_15m < 0 ? 8 : 0);
          const sB = (b.live?.wait_minutes ?? 999) - (b.live?.wait_change_15m && b.live.wait_change_15m < 0 ? 8 : 0);
          return sA - sB;
        });
      }
      const ordered = [...sortRem, ...done];

      listEl.innerHTML = ordered.map((item) => {
        const w = item.live?.wait_minutes;
        const open = item.live?.is_open;
        const tier = tierFor(w);
        const waitHtml = open && w != null
          ? waitDisplayHtml(w, tier, 20)
          : `<span class="w-pill closed">${open ? "Open" : "Closed"}</span>`;
        return `<div class="entry ${item.done ? "done-row" : ""}" data-plan-inspect="${esc(item.key)}">
          <div class="e-left">
            <div class="e-title">${esc(item.ride_name)}</div>
            <div class="e-meta"><span>${esc(item.park_name)}</span>${item.land_name ? `<span class="e-sep">·</span><span>${esc(item.land_name)}</span>` : ""}</div>
          </div>
          <div class="e-right">${waitHtml}</div>
          <div class="inline-actions">
            <button class="mini-btn ${item.done ? "active" : ""}" data-plan-done="${esc(item.key)}" type="button">${item.done ? "✓" : "Done"}</button>
            <button class="mini-btn" data-plan-del="${esc(item.key)}" type="button">✕</button>
          </div>
        </div>`;
      }).join("");
    }

    // ---- Watchlist Tab ----
    function renderWatchlist() {
      const wl = getWatchlist();
      const keys = Object.keys(wl);
      const el = document.getElementById("watchlist-content");
      if (!keys.length) {
        el.innerHTML = `<div class="empty">No watched rides yet. Open any ride and set a target wait alert.</div>`;
        return;
      }
      const lookup = {};
      Object.values(parkRideCache).forEach((arr) => arr.forEach((r) => { lookup[rKey(r.park_id, r.ride_id)] = r; }));
      currentRides.forEach((r) => { lookup[rKey(r.park_id, r.ride_id)] = r; });

      el.innerHTML = keys.map((k) => {
        const w = wl[k];
        const live = lookup[k];
        const wait = live?.wait_minutes;
        const open = live?.is_open;
        const tier = tierFor(wait);
        const deal = open && wait != null && wait <= w.threshold;
        const waitHtml = open && wait != null
          ? waitDisplayHtml(wait, tier, 21)
          : `<span class="w-pill closed">${open ? "Open" : "Closed"}</span>`;
        return `<div class="entry" data-watch-inspect="${esc(k)}">
          <div class="e-left">
            <div class="e-title">${esc(w.ride_name)}</div>
            <div class="e-meta">
              <span>${esc(w.park_name)}</span><span class="e-sep">·</span>
              <span>Target ≤ ${w.threshold}m</span>
              ${deal ? `<span class="m-deal">Hit target</span>` : ""}
            </div>
          </div>
          <div class="e-right">${waitHtml}</div>
          <div class="inline-actions">
            <button class="mini-btn" data-watch-del="${esc(k)}" type="button">✕</button>
          </div>
        </div>`;
      }).join("");
    }

    // ---- Borderless Ride Detail Sheet & Interactive Queue Rhythm Chart ----
    function formatDayHour(iso) {
      try {
        return new Date(iso).toLocaleString([], { weekday: "short", hour: "numeric" });
      } catch { return ""; }
    }

    function formatShortDay(isoDate) {
      try {
        const d = new Date(`${String(isoDate).slice(0, 10)}T12:00:00`);
        return d.toLocaleDateString([], { weekday: "short", month: "numeric", day: "numeric" });
      } catch { return String(isoDate); }
    }

    function renderChart(points, isHistory = false) {
      const wrap = document.getElementById("chart-wrap");
      const readout = document.getElementById("chart-readout");
      if (!points || !points.length) {
        readout.textContent = isHistory ? "No 7-day history yet" : "No recent samples";
        wrap.innerHTML = `<div class="empty" style="padding:26px 0;font-size:12px;">${isHistory ? "Historical wait curves build as SwitchBack collects daily snapshots." : "Today&rsquo;s wait curve builds as polls arrive."}</div>`;
        return;
      }
      const W = 320, H = 100, padT = 8, padB = 8;
      const valid = points.filter((p) => p.wait_minutes != null);
      if (!valid.length) {
        readout.textContent = isHistory ? "Closed all week" : "Closed all day";
        wrap.innerHTML = `<div class="empty" style="padding:26px 0;font-size:12px;">No open wait times logged in this window.</div>`;
        return;
      }
      const maxW = Math.max(30, ...valid.map((p) => p.wait_minutes));
      const tMin = new Date(valid[0].observed_at).getTime();
      const tMax = Math.max(tMin + 60000, new Date(valid[valid.length - 1].observed_at).getTime());
      const xOf = (iso) => ((new Date(iso).getTime() - tMin) / (tMax - tMin)) * W;
      const yOf = (w) => padT + (1 - w / maxW) * (H - padT - padB);
      const coords = valid.map((p) => ({ x: xOf(p.observed_at), y: yOf(p.wait_minutes), p }));
      const pathD = coords.map((c, i) => `${i === 0 ? "M" : "L"}${c.x.toFixed(1)},${c.y.toFixed(1)}`).join(" ");
      const areaD = `${pathD} L${coords[coords.length - 1].x.toFixed(1)},${H - padB} L${coords[0].x.toFixed(1)},${H - padB} Z`;
      const last = coords[coords.length - 1];
      const fmtAxis = isHistory ? formatDayHour : formatShortTime;

      wrap.innerHTML = `<div class="chart-grid">
        <div class="chart-y"><span>${maxW}m</span><span>${Math.round(maxW / 2)}m</span><span>0</span></div>
        <div class="chart-svg-box" id="chart-svg-box">
          <svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none">
            <defs>
              <linearGradient id="areaGrad" x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stop-color="var(--chart-stroke)" stop-opacity="0.22"/>
                <stop offset="100%" stop-color="var(--chart-stroke)" stop-opacity="0"/>
              </linearGradient>
            </defs>
            <line x1="0" y1="${padT}" x2="${W}" y2="${padT}" stroke="var(--rule)" stroke-dasharray="3,3"/>
            <line x1="0" y1="${(padT + H - padB) / 2}" x2="${W}" y2="${(padT + H - padB) / 2}" stroke="var(--rule)" stroke-dasharray="3,3"/>
            <line x1="0" y1="${H - padB}" x2="${W}" y2="${H - padB}" stroke="var(--rule)"/>
            <path d="${areaD}" fill="url(#areaGrad)"/>
            <path d="${pathD}" fill="none" stroke="var(--chart-stroke)" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round" vector-effect="non-scaling-stroke"/>
            <line id="scrubber-line" x1="${last.x}" y1="${padT}" x2="${last.x}" y2="${H - padB}" stroke="var(--brass)" stroke-width="1.2" stroke-dasharray="2,2" vector-effect="non-scaling-stroke"/>
            <circle id="scrubber-dot" cx="${last.x}" cy="${last.y}" r="4.5" fill="var(--chart-dot)" stroke="var(--sheet-bg)" stroke-width="2" vector-effect="non-scaling-stroke"/>
          </svg>
        </div>
      </div>
      <div class="chart-x"><span>${esc(fmtAxis(valid[0].observed_at))}</span><span>${esc(fmtAxis(valid[valid.length - 1].observed_at))}</span></div>`;

      const setScrub = (c) => {
        const peakNote = isHistory && c.p.peak_minutes != null && c.p.peak_minutes !== c.p.wait_minutes
          ? ` (peak ${formatWaitShort(c.p.peak_minutes)})`
          : "";
        readout.textContent = `${formatWaitShort(c.p.wait_minutes)}${peakNote} · ${fmtAxis(c.p.observed_at)}`;
        const ln = document.getElementById("scrubber-line");
        const dt = document.getElementById("scrubber-dot");
        if (ln) { ln.setAttribute("x1", c.x); ln.setAttribute("x2", c.x); }
        if (dt) { dt.setAttribute("cx", c.x); dt.setAttribute("cy", c.y); }
      };
      setScrub(last);
      const svgBox = document.getElementById("chart-svg-box");
      const onPointer = (ev) => {
        const rect = svgBox.getBoundingClientRect();
        const xRatio = Math.max(0, Math.min(1, ((ev.touches ? ev.touches[0].clientX : ev.clientX) - rect.left) / rect.width));
        const targetX = xRatio * W;
        let nearest = coords[0], best = Infinity;
        for (const c of coords) {
          const d = Math.abs(c.x - targetX);
          if (d < best) { best = d; nearest = c; }
        }
        setScrub(nearest);
      };
      svgBox.onpointermove = (e) => { if (e.buttons || e.pointerType === "touch") onPointer(e); };
      svgBox.onclick = onPointer;
      svgBox.ontouchmove = onPointer;
    }

    function renderDailyHistoryStrip(daily) {
      const strip = document.getElementById("history-daily-strip");
      const note = document.getElementById("history-note");
      if (!daily || !daily.length) {
        strip.classList.add("hidden");
        note.classList.add("hidden");
        return;
      }
      strip.innerHTML = daily.map((d) => {
        const hasWait = d.avg_wait != null;
        const tier = hasWait ? tierFor(d.avg_wait) : "low";
        return `<div class="hist-day">
          <div class="hist-day-lbl">${esc(formatShortDay(d.local_date))}</div>
          <div class="hist-day-avg ${hasWait ? `w-${tier}` : ""}">${hasWait ? formatWaitShort(d.avg_wait) : "Closed"}</div>
          <div class="hist-day-peak">${d.peak_wait != null ? `Peak ${formatWaitShort(d.peak_wait)}` : "—"}</div>
        </div>`;
      }).join("");
      strip.classList.remove("hidden");
      if (daily.length < 7) {
        note.textContent = `Showing ${daily.length} of 7 days collected so far — fills in automatically each day.`;
        note.classList.remove("hidden");
      } else {
        note.classList.add("hidden");
      }
    }

    async function setRideChartMode(mode) {
      activeChartMode = mode;
      document.getElementById("chart-mode-today")?.classList.toggle("active", mode === "today");
      document.getElementById("chart-mode-7d")?.classList.toggle("active", mode === "7d");
      const strip = document.getElementById("history-daily-strip");
      const note = document.getElementById("history-note");
      if (!activeRide) return;
      const key = rKey(activeRide.park_id, activeRide.ride_id);
      if (mode === "today") {
        strip.classList.add("hidden");
        note.classList.add("hidden");
        renderChart(rideTodayCache[key] || [], false);
        return;
      }
      document.getElementById("chart-readout").textContent = "Loading 7-day history…";
      try {
        if (!rideHistoryCache[key]) {
          rideHistoryCache[key] = await apiFetch(`/v1/parks/${activeRide.park_id}/rides/${activeRide.ride_id}/history?days=7`);
        }
        if (activeChartMode !== "7d" || !activeRide || rKey(activeRide.park_id, activeRide.ride_id) !== key) return;
        const hist = rideHistoryCache[key];
        renderChart(hist.hourly || [], true);
        renderDailyHistoryStrip(hist.daily || []);
      } catch {
        strip.classList.add("hidden");
        note.classList.add("hidden");
        renderChart([], true);
      }
    }

    async function openRideSheet(ride) {
      activeRide = ride;
      const park = allParks.find((p) => p.park_id === ride.park_id);
      const parkName = SHORT_NAMES[ride.park_id] || park?.park_name || `Park ${ride.park_id}`;
      const st = rideStatus(ride);
      const dist = rideDistanceMeters(ride);
      const stroll = formatStroll(dist);

      document.getElementById("sh-kicker").textContent = `${ride.land_name || "Attraction"}${stroll ? ` · ${dist}m (${stroll})` : ""}`;
      document.getElementById("sh-name").textContent = ride.ride_name || `Ride ${ride.ride_id}`;
      document.getElementById("sh-sub").textContent = `${parkName} · ${st}`;

      const heroWrap = document.getElementById("sh-hero-wrap");
      const heroImg = document.getElementById("sh-hero-img");
      const ridePhoto = ride.park_id === 16 ? DISNEYLAND_RIDE_PHOTOS[ride.ride_id] : null;
      if (ridePhoto) {
        heroWrap.classList.remove("hidden");
        heroImg.onerror = () => heroWrap.classList.add("hidden");
        heroImg.src = ridePhoto;
      } else {
        heroWrap.classList.add("hidden");
        heroImg.removeAttribute("src");
      }

      const waitEl = document.getElementById("sh-wait");
      if (st === "DOWN") {
        waitEl.innerHTML = `<span class="w-pill down" style="font-size:16px;padding:6px 14px;">Temporarily Down</span>`;
      } else if (ride.wait_minutes != null && (st === "OPERATING" || ride.is_open)) {
        const tier = tierFor(ride.wait_minutes);
        waitEl.innerHTML = ride.wait_minutes === 0
          ? `${tierShapeSvg(tier, 14)}<span class="w-${tier}" style="font-size:32px;letter-spacing:-0.02em;">No Wait</span>`
          : `${tierShapeSvg(tier, 14)}<span class="w-${tier}">${ride.wait_minutes}</span><span class="u">min</span>`;
      } else {
        waitEl.innerHTML = `<span class="w-pill closed" style="font-size:15px;padding:6px 14px;">${esc(st)}</span>`;
      }

      const ch = ride.wait_change_15m;
      const chEl = document.getElementById("sh-change");
      if (ch != null && ch < 0) { chEl.textContent = `Dropping ↓ ${Math.abs(ch)}m in 15m`; chEl.style.color = "var(--drop-color)"; }
      else if (ch != null && ch > 0) { chEl.textContent = `Rising ↑ ${ch}m in 15m`; chEl.style.color = "var(--rise-color)"; }
      else { chEl.textContent = "Steady over last 15m"; chEl.style.color = "var(--muted)"; }

      const hasTypical = ride.typical_wait_minutes != null && (ride.typical_days || 0) >= 2;
      document.getElementById("sh-usual-row").classList.toggle("hidden", !hasTypical);
      if (hasTypical) {
        const d = ride.typical_delta_minutes;
        const deltaTxt = d != null && d <= -10 ? ` (${Math.abs(d)}m lower)` : d != null && d >= 15 ? ` (+${d}m higher)` : "";
        document.getElementById("sh-usual").textContent = `${formatWaitShort(ride.typical_wait_minutes)}${deltaTxt}`;
      }

      const ll = formatLL(ride.lightning_lane);
      document.getElementById("sh-ll-row").classList.toggle("hidden", !ll);
      if (ll) document.getElementById("sh-ll").textContent = ll.text;

      const hasSr = ride.single_rider_wait != null;
      document.getElementById("sh-sr-row").classList.toggle("hidden", !hasSr);
      if (hasSr) document.getElementById("sh-sr").textContent = ride.single_rider_wait === 0 ? "No Wait" : `${ride.single_rider_wait} min`;

      document.getElementById("sh-age").textContent = relativeAge(ride.observed_at);

      const aw = ride.actual_wait_summary;
      const hasAw = aw && aw.sample_count > 0;
      document.getElementById("sh-actual-row").classList.toggle("hidden", !hasAw);
      if (hasAw) {
        document.getElementById("sh-actual-left").textContent = `Friends timed avg: ${aw.avg_actual_minutes}m (${aw.sample_count} run${aw.sample_count === 1 ? "" : "s"})`;
        const b = aw.avg_bias_minutes;
        document.getElementById("sh-actual-right").textContent = b == null ? "" : (b < 0 ? `${Math.abs(b)}m faster than posted` : b > 0 ? `${b}m longer than posted` : "Matches posted");
      }

      const key = rKey(ride.park_id, ride.ride_id);
      const wl = getWatchlist();
      const existing = wl[key];
      const thresh = existing ? existing.threshold : Math.max(10, Math.min(60, Math.round((ride.wait_minutes || 30) / 5) * 5));
      document.getElementById("sh-threshold").value = String(thresh);
      document.getElementById("sh-threshold-val").textContent = `≤ ${thresh}m`;
      document.getElementById("sh-watch-toggle").textContent = existing ? "★ Watching" : "★ Watch";
      const inPlan = getPlan().some((x) => x.key === key);
      document.getElementById("sh-plan-toggle").textContent = inPlan ? "✓ In My Plan" : "+ Add to Plan";

      document.getElementById("sh-horizons").innerHTML = `<div class="fc-col" style="grid-column:1/-1;border:none;"><span>Loading forecasts…</span></div>`;
      document.getElementById("chart-wrap").innerHTML = "";
      document.getElementById("chart-readout").textContent = "Loading…";
      document.getElementById("history-daily-strip").classList.add("hidden");
      document.getElementById("history-note").classList.add("hidden");
      activeChartMode = "today";
      document.getElementById("chart-mode-today")?.classList.add("active");
      document.getElementById("chart-mode-7d")?.classList.remove("active");
      document.getElementById("detail-backdrop").classList.add("open");

      try {
        const [todayRes, fcstRes] = await Promise.all([
          apiFetch(`/v1/parks/${ride.park_id}/rides/${ride.ride_id}/today?hours=14`),
          apiFetch(`/v1/parks/${ride.park_id}/forecast-horizons?ride_id=${ride.ride_id}&limit=12`),
        ]);
        rideTodayCache[key] = todayRes.data || [];
        if (activeChartMode === "today") renderChart(rideTodayCache[key], false);
        const byH = new Map();
        for (const row of fcstRes.data || []) {
          if (!byH.has(row.horizon_minutes) || row.model_name === "adaptive_seasonal") byH.set(row.horizon_minutes, row);
        }
        const horizons = [15, 30, 60].map((h) => byH.get(h)).filter(Boolean);
        document.getElementById("sh-horizons").innerHTML = horizons.length
          ? horizons.map((h) => { const pred = Math.round(h.predicted_wait_minutes); return `<div class="fc-col"><span>In ${h.horizon_minutes}m</span><strong>${pred === 0 ? "No Wait" : `${pred}m`}</strong><small>${esc(h.model_name.replace("_", " "))}</small></div>`; }).join("")
          : `<div class="fc-col" style="grid-column:1/-1;border:none;"><span>Forecasts build after 3+ days of park history.</span></div>`;
      } catch {
        renderChart([]);
        document.getElementById("sh-horizons").innerHTML = "";
      }
    }

    async function loadPark(parkId, showToastOnDone = false) {
      currentParkId = parkId;
      selectedMapRideId = null;
      localStorage.setItem(LS_PARK, String(parkId));
      const park = allParks.find((p) => p.park_id === parkId);
      document.getElementById("park-heading").textContent = SHORT_NAMES[parkId] || park?.park_name || `Park ${parkId}`;
      updateHeroPhoto(parkId);

      const dot = document.getElementById("freshness-dot");
      const ft = document.getElementById("freshness-text");
      ft.textContent = "Syncing…";
      try {
        const res = await apiFetch(`/v1/parks/${parkId}/live`);
        currentRides = res.data || [];
        currentShows = res.shows || [];
        parkRideCache[parkId] = currentRides;
        lastMeta = res;
        checkWatchlistAlerts(parkId, currentRides);

        const obsIso = res.live_observed_at || res.built_at;
        const ageMin = obsIso ? (Date.now() - new Date(obsIso).getTime()) / 60000 : 999;
        dot.classList.remove("stale", "err");
        if (ageMin > 20) dot.classList.add("stale");
        ft.textContent = `${res.live_source === "raw_tail" ? "Live" : "Snapshot"} · ${relativeAge(obsIso)}`;

        document.getElementById("foot-attribution").innerHTML = res.themeparks_enriched
          ? `Powered by <a href="https://queue-times.com/" target="_blank" rel="noopener">Queue-Times.com</a> &amp; <a href="https://themeparks.wiki/" target="_blank" rel="noopener">ThemeParks.wiki</a>`
          : `Powered by <a href="https://queue-times.com/" target="_blank" rel="noopener">Queue-Times.com</a>`;

        showBanner(ageMin > 30 ? `Latest poll was ${relativeAge(obsIso)} — collector may be paused.` : "");
        const split = syncDesktopSplit();
        if (currentTab === "live") {
          renderLive();
          if (split) { try { renderMap(); } catch (mapErr) { console.error(mapErr); } }
        }
        else if (currentTab === "map") { try { renderMap(); } catch (mapErr) { console.error(mapErr); } }
        else if (currentTab === "plan") renderPlan();
        else if (currentTab === "watchlist") renderWatchlist();
        if (showToastOnDone) showToast("Live waits refreshed");
      } catch (err) {
        dot.classList.add("err");
        ft.textContent = "Offline";
        if (err.message !== "Unauthorized") showBanner("Could not reach SwitchBack API — check connection.");
      }
    }

    function scheduleAutoRefresh() {
      if (autoRefreshTimer) clearInterval(autoRefreshTimer);
      if (getPrefs().autoRefresh) {
        autoRefreshTimer = setInterval(() => {
          flushPendingTimings();
          if (currentParkId && document.visibilityState === "visible") loadPark(currentParkId, false);
        }, 60000);
      }
    }

    async function bootstrap() {
      initTheme();
      updateNavCounts();
      renderTimerBar();
      const prefs = getPrefs();
      document.getElementById("auto-refresh-toggle").checked = prefs.autoRefresh;
      document.getElementById("sound-alert-toggle").checked = prefs.soundAlert;
      document.getElementById("apikey-input").value = localStorage.getItem(LS_API) || "";

      try {
        const cfg = await fetch("/app/config").then((r) => r.json());
        appConfig = cfg;
        const parksRes = await apiFetch("/v1/parks");
        allParks = parksRes.data || [];
        const visibleParks = orderedParks();
        const saved = Number(localStorage.getItem(LS_PARK));
        const validIds = new Set(visibleParks.map((p) => p.park_id));
        const initial = validIds.has(saved) ? saved : visibleParks[0]?.park_id;
        if (initial) await loadPark(initial, false);
        flushPendingTimings();
        scheduleAutoRefresh();
      } catch (err) {
        if (err.message !== "Unauthorized") showBanner("Waiting for SwitchBack warehouse snapshot…");
      }
    }

    // ---- Event Wiring ----
    document.getElementById("theme-day-btn").addEventListener("click", () => applyTheme("day"));
    document.getElementById("theme-night-btn").addEventListener("click", () => applyTheme("night"));
    document.getElementById("search-toggle").addEventListener("click", () => {
      const dr = document.getElementById("search-drawer");
      dr.classList.toggle("open");
      if (dr.classList.contains("open")) {
        if (currentTab !== "live") setTab("live");
        document.getElementById("ride-search").focus();
      }
    });
    document.getElementById("search-clear").addEventListener("click", () => {
      document.getElementById("ride-search").value = "";
      document.getElementById("search-drawer").classList.remove("open");
      renderLive();
    });
    document.getElementById("ride-search").addEventListener("input", renderLive);

    document.getElementById("park-picker-btn").addEventListener("click", openParkPicker);
    document.getElementById("park-close").addEventListener("click", () => document.getElementById("park-backdrop").classList.remove("open"));
    document.getElementById("park-backdrop").addEventListener("click", (e) => { if (e.target.id === "park-backdrop") e.target.classList.remove("open"); });
    document.getElementById("park-filter").addEventListener("input", (e) => renderParkPicker(e.target.value));
    document.getElementById("park-picker-list").addEventListener("click", (e) => {
      const btn = e.target.closest("[data-pid]");
      if (!btn) return;
      document.getElementById("park-backdrop").classList.remove("open");
      loadPark(Number(btn.dataset.pid), false);
    });

    document.getElementById("settings-btn").addEventListener("click", openSettingsSheet);
    document.getElementById("settings-close").addEventListener("click", () => document.getElementById("settings-backdrop").classList.remove("open"));
    document.getElementById("settings-backdrop").addEventListener("click", (e) => { if (e.target.id === "settings-backdrop") e.target.classList.remove("open"); });

    document.getElementById("refresh-btn").addEventListener("click", () => { if (currentParkId) loadPark(currentParkId, true); });
    document.getElementById("toast-dismiss").addEventListener("click", () => document.getElementById("alert-toast").classList.remove("show"));

    document.querySelectorAll(".dk").forEach((b) => b.addEventListener("click", () => setTab(b.dataset.tab)));
    document.getElementById("filter-chips").addEventListener("click", (e) => {
      const t = e.target.closest(".tab");
      if (!t) return;
      currentFilter = t.dataset.filter;
      document.querySelectorAll("#filter-chips .tab").forEach((c) => c.classList.toggle("active", c === t));
      if (currentFilter === "near_me" && !userLocation) requestGps(false);
      renderLive();
    });

    document.getElementById("ride-list").addEventListener("click", (e) => {
      const card = e.target.closest("[data-ride]");
      if (!card) return;
      const ride = currentRides.find((r) => r.ride_id === Number(card.dataset.ride));
      if (ride) openRideSheet(ride);
    });

    document.getElementById("map-gps-btn").addEventListener("click", () => {
      requestGps(false);
      if (userLocation && leafletMap) leafletMap.setView([userLocation.lat, userLocation.lon], 17);
    });
    document.getElementById("map-fit-btn").addEventListener("click", () => {
      const geoRides = currentRides.filter((r) => r.ride_lat != null && r.ride_lon != null);
      const openGeo = geoRides.filter((r) => rideStatus(r) === "OPERATING" || rideStatus(r) === "DOWN");
      fitMapToPark(openGeo.length ? openGeo : geoRides);
    });
    document.getElementById("map-style-osm").addEventListener("click", () => { mapStyle = "osm"; syncMapAppearance(); });
    document.getElementById("map-style-sat").addEventListener("click", () => { mapStyle = "sat"; syncMapAppearance(); });
    document.getElementById("chart-mode-today").addEventListener("click", () => setRideChartMode("today"));
    document.getElementById("chart-mode-7d").addEventListener("click", () => setRideChartMode("7d"));
    document.getElementById("map-list-pane").addEventListener("click", (e) => {
      const card = e.target.closest("[data-ride]");
      if (!card) return;
      const ride = currentRides.find((r) => r.ride_id === Number(card.dataset.ride));
      if (ride) openRideSheet(ride);
    });

    document.getElementById("plan-strategies").addEventListener("click", (e) => {
      const t = e.target.closest("[data-strategy]");
      if (!t) return;
      planStrategy = t.dataset.strategy;
      document.querySelectorAll("#plan-strategies .tab").forEach((c) => c.classList.toggle("active", c === t));
      renderPlan();
    });
    document.getElementById("plan-reset-done").addEventListener("click", () => {
      savePlan(getPlan().map((x) => ({ ...x, done: false })));
      renderPlan();
    });
    document.getElementById("plan-list").addEventListener("click", (e) => {
      const doneBtn = e.target.closest("[data-plan-done]");
      if (doneBtn) {
        const plan = getPlan();
        const item = plan.find((x) => x.key === doneBtn.dataset.planDone);
        if (item) { item.done = !item.done; savePlan(plan); renderPlan(); }
        return;
      }
      const delBtn = e.target.closest("[data-plan-del]");
      if (delBtn) {
        savePlan(getPlan().filter((x) => x.key !== delBtn.dataset.planDel));
        renderPlan();
        return;
      }
      const row = e.target.closest("[data-plan-inspect]");
      if (row) {
        const [pid, rid] = row.dataset.planInspect.split(":").map(Number);
        const ride = (parkRideCache[pid] || currentRides).find((r) => r.ride_id === rid);
        if (ride) openRideSheet(ride);
      }
    });

    document.getElementById("watchlist-content").addEventListener("click", (e) => {
      const del = e.target.closest("[data-watch-del]");
      if (del) {
        const wl = getWatchlist();
        delete wl[del.dataset.watchDel];
        saveWatchlist(wl);
        renderWatchlist();
        return;
      }
      const row = e.target.closest("[data-watch-inspect]");
      if (row) {
        const [pid, rid] = row.dataset.watchInspect.split(":").map(Number);
        const ride = (parkRideCache[pid] || currentRides).find((r) => r.ride_id === rid);
        if (ride) openRideSheet(ride);
      }
    });

    document.getElementById("sh-start-timer").addEventListener("click", () => {
      if (!activeRide) return;
      saveActiveTimer({
        park_id: activeRide.park_id,
        ride_id: activeRide.ride_id,
        ride_name: activeRide.ride_name || `Ride ${activeRide.ride_id}`,
        posted_minutes: activeRide.wait_minutes ?? null,
        entered_at: new Date().toISOString(),
      });
      document.getElementById("detail-backdrop").classList.remove("open");
      showToast(`Stopwatch started for ${activeRide.ride_name}`);
    });
    document.getElementById("timer-boarded").addEventListener("click", completeActiveTimer);
    document.getElementById("timer-cancel").addEventListener("click", () => {
      saveActiveTimer(null);
      showToast("Stopwatch cancelled");
    });

    document.getElementById("sh-close").addEventListener("click", () => document.getElementById("detail-backdrop").classList.remove("open"));
    document.getElementById("detail-backdrop").addEventListener("click", (e) => { if (e.target.id === "detail-backdrop") e.target.classList.remove("open"); });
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
        document.getElementById("sh-watch-toggle").textContent = "★ Watching";
      }
      saveWatchlist(wl);
      if (currentTab === "live") renderLive();
      else if (currentTab === "watchlist") renderWatchlist();
    });
    document.getElementById("sh-plan-toggle").addEventListener("click", () => {
      if (!activeRide) return;
      togglePlanItem(activeRide.park_id, activeRide.ride_id, currentRides);
      const k = rKey(activeRide.park_id, activeRide.ride_id);
      document.getElementById("sh-plan-toggle").textContent = getPlan().some((x) => x.key === k) ? "✓ In My Plan" : "+ Add to Plan";
      if (currentTab === "plan") renderPlan();
    });

    document.getElementById("apikey-save").addEventListener("click", () => {
      localStorage.setItem(LS_API, document.getElementById("apikey-input").value.trim());
      document.getElementById("settings-backdrop").classList.remove("open");
      showBanner("");
      bootstrap();
    });
    document.getElementById("auto-refresh-toggle").addEventListener("change", (e) => {
      const p = getPrefs(); p.autoRefresh = e.target.checked; savePrefs(p); scheduleAutoRefresh();
    });
    document.getElementById("sound-alert-toggle").addEventListener("change", (e) => {
      const p = getPrefs(); p.soundAlert = e.target.checked; savePrefs(p);
    });

    window.addEventListener("resize", () => {
      if (syncDesktopSplit() && currentRides.length) renderMap();
    });

    if ("serviceWorker" in navigator) {
      navigator.serviceWorker.register("/sw.js").catch(() => {});
    }
    bootstrap();
  </script>
</body>
</html>
"""
