/**
 * MRStashDeviceAuth — MRStashDeviceAuth.js  v0.5.0
 *
 * Injected into Stash's web UI by the plugin system.
 *
 * What this does:
 *  1. Pings sidecar /health on every page load and every 15 s.
 *  2. If sidecar is down, fires runPluginTask("MRStashDeviceAuth", "Start Sidecar")
 *     via Stash's GraphQL — fully self-healing, no CLI needed.
 *  3. Injects a small status icon into Stash's existing top navbar
 *     (.navbar-buttons).
 *       • Green  = sidecar online  → clicking opens SIDECAR_BASE in a new tab
 *       • Amber  = sidecar starting
 *       • Red    = sidecar offline → clicking opens SIDECAR_BASE in a new tab
 *         (the sidecar UI page shows an "offline" state once it comes back up)
 *
 * Why a new tab instead of in-page routing:
 *   PluginApi.register.route() registers a sidebar entry and URL, but the
 *   component.mount() callback is not reliably invoked across Stash versions —
 *   resulting in a blank page at /plugin/MRStashDeviceAuth.  The sidecar already
 *   serves a fully-featured management UI at http://<host>:9997/ that works in
 *   any browser; opening it in a new tab is the simplest, most robust path.
 *
 * Stream URL format that the Unity VideoPlayer should use:
 *   http://<pi-host>:9997/stream/<sceneId>?token=<deviceToken>
 */

(function () {
    "use strict";

    const PLUGIN_ID    = "MRStashDeviceAuth";
    const DEFAULT_SIDECAR_PORT = 9997;
    let   SIDECAR_BASE = `http://${window.location.hostname}:${DEFAULT_SIDECAR_PORT}`;
    const HEALTH_INTERVAL_MS = 15_000;
    const TASK_NAME   = "Start Sidecar";
    const GQL_URL     = "/graphql";

    // -------------------------------------------------------------------------
    // Utilities
    // -------------------------------------------------------------------------

    async function gql(query, variables = {}) {
        const res = await fetch(GQL_URL, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ query, variables }),
        });
        if (!res.ok) throw new Error(`GraphQL HTTP ${res.status}`);
        return res.json();
    }

    const sidecar = (path, opts = {}) => fetch(`${SIDECAR_BASE}${path}`, opts);

    /** Read sidecar_port from Stash plugin settings and rebuild SIDECAR_BASE. */
    async function loadPort() {
        try {
            const data      = await gql(`query { configuration { plugins } }`);
            const pluginCfg = data?.data?.configuration?.plugins;
            const settings  = pluginCfg?.[PLUGIN_ID] || pluginCfg?.["MRStashDeviceAuth"] || {};
            const port      = parseInt(settings?.sidecar_port, 10);
            if (port && port > 0 && port < 65536) {
                SIDECAR_BASE = `http://${window.location.hostname}:${port}`;
                console.info(`[${PLUGIN_ID}] Sidecar base URL: ${SIDECAR_BASE}`);
            }
        } catch (err) {
            console.warn(`[${PLUGIN_ID}] Could not read port setting:`, err);
        }
    }

    // -------------------------------------------------------------------------
    // Self-healing health check
    // -------------------------------------------------------------------------

    let sidecarRunning      = false;
    let startInFlight       = false;
    let triggerBackoffUntil = 0;

    async function checkHealth() {
        try {
            const res  = await sidecar("/health", { signal: AbortSignal.timeout(2000) });
            sidecarRunning = res.ok;
        } catch {
            sidecarRunning = false;
        }

        if (!sidecarRunning && !startInFlight && Date.now() > triggerBackoffUntil) {
            console.info(`[${PLUGIN_ID}] Sidecar offline — triggering "${TASK_NAME}"`);
            triggerSidecarTask();
        }

        updateNavIcon();
    }

    async function triggerSidecarTask() {
        startInFlight = true;
        try {
            const data    = await gql(`query { plugins { id tasks { name } } }`);
            const plugins = data?.data?.plugins ?? [];
            const plugin  =
                plugins.find((p) => p.id === PLUGIN_ID) ||
                plugins.find((p) => p.name === "MRStashDeviceAuth");

            if (!plugin) {
                console.warn(`[${PLUGIN_ID}] Plugin not found.`);
                triggerBackoffUntil = Date.now() + 60_000;
                return;
            }
            if (!plugin.tasks?.some((t) => t.name === TASK_NAME)) {
                console.warn(`[${PLUGIN_ID}] Task "${TASK_NAME}" not found.`);
                triggerBackoffUntil = Date.now() + 60_000;
                return;
            }
            await gql(
                `mutation Run($pid: ID!, $task: String!) {
                   runPluginTask(plugin_id: $pid, task_name: $task)
                 }`,
                { pid: plugin.id, task: TASK_NAME }
            );
            console.info(`[${PLUGIN_ID}] "${TASK_NAME}" triggered.`);
            setTimeout(async () => { startInFlight = false; await checkHealth(); }, 5000);
        } catch (err) {
            console.error(`[${PLUGIN_ID}] Failed to trigger task:`, err);
            triggerBackoffUntil = Date.now() + 30_000;
            startInFlight = false;
        }
    }

    // -------------------------------------------------------------------------
    // Navbar icon
    //
    // Injected into .navbar-buttons (Stash's right-side utility button group).
    // A MutationObserver re-injects it after React re-renders the navbar on
    // route changes.
    //
    // Clicking always opens SIDECAR_BASE (e.g. http://terropox:9997/) in a
    // new tab — the sidecar's own management UI.  This avoids all SPA routing
    // and CSP issues.
    // -------------------------------------------------------------------------

    let navIcon = null;

    // Solid hexagon — matches the ⬡ motif used in previous versions.
    const ICON_SVG = `<svg xmlns="http://www.w3.org/2000/svg" width="18" height="18"
        viewBox="0 0 24 24" fill="currentColor" aria-hidden="true">
      <path d="M12 2 L21.66 7 L21.66 17 L12 22 L2.34 17 L2.34 7 Z"/>
    </svg>`;

    const BASE_STYLE = [
        "display:inline-flex", "align-items:center", "justify-content:center",
        "width:2rem", "height:2rem", "border-radius:50%", "border:none",
        "background:transparent", "cursor:pointer", "text-decoration:none",
        "transition:color .2s,background .15s", "margin-left:.25rem", "flex-shrink:0",
    ].join(";");

    function _iconColor() {
        if (sidecarRunning) return "#4ade80"; // green
        if (startInFlight)  return "#facc15"; // amber
        return "#f87171";                     // red
    }

    function _iconTitle() {
        const base = "DeviceAuth — click to open management UI";
        if (sidecarRunning) return `${base} (online)`;
        if (startInFlight)  return `${base} (starting…)`;
        return `${base} (offline)`;
    }

    function _applyState(el) {
        el.setAttribute("style", `${BASE_STYLE};color:${_iconColor()}`);
        el.setAttribute("title",      _iconTitle());
        el.setAttribute("aria-label", _iconTitle());
        // Keep href current so middle-click / open-in-new-tab also works.
        el.href = SIDECAR_BASE;
    }

    function createNavIcon() {
        const a     = document.createElement("a");
        a.id        = "sda-nav-icon";
        a.target    = "_blank";
        a.rel       = "noopener noreferrer";
        a.innerHTML = ICON_SVG;
        _applyState(a);

        // Left-click: open sidecar UI in a new tab.
        // We let the default <a target="_blank"> behaviour handle it — no JS
        // navigation needed, no SPA interference.
        a.addEventListener("mouseenter", () => { a.style.background = "rgba(255,255,255,.08)"; });
        a.addEventListener("mouseleave", () => { a.style.background = "transparent"; });

        return a;
    }

    function updateNavIcon() {
        if (navIcon && document.contains(navIcon)) {
            _applyState(navIcon);
        }
    }

    function ensureNavIcon() {
        if (navIcon && document.contains(navIcon)) {
            _applyState(navIcon);
            return;
        }

        const navButtons = document.querySelector(".navbar-buttons");
        if (!navButtons) return;

        document.getElementById("sda-nav-icon")?.remove();
        navIcon = createNavIcon();
        navButtons.prepend(navIcon);
    }

    function watchNavbar() {
        ensureNavIcon();
        new MutationObserver(ensureNavIcon).observe(document.body, {
            childList: true,
            subtree:   true,
        });
    }

    // -------------------------------------------------------------------------
    // Boot
    // -------------------------------------------------------------------------

    async function boot() {
        await loadPort();   // must run first so SIDECAR_BASE is correct before
                            // watchNavbar() bakes the href into the icon
        watchNavbar();
        await checkHealth();
        setInterval(checkHealth, HEALTH_INTERVAL_MS);
    }

    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", boot);
    } else {
        boot();
    }
})();