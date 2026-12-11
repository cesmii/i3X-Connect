# I3X Viz — Claude Context

## Project Purpose
A self-contained, single-file web visualization (`index.html`) for conference presentations explaining how the I3X API works. Target display: **1920×1080 fullscreen browser**. Layout uses CSS `vw/vh` units throughout so it scales to any screen.

## What It Is
An animated, step-reveal explainer (Space / Click / → to advance, ← to go back one step).
- **Left**: 4 pluggable data source nodes (cyan)
- **Center**: I3X orb (the standard/API nexus)
- **Right**: 5 API method nodes (green)
- SVG bezier paths with `<animateMotion>` particles show data flow
- Orb ripple (`#orb-ripple` / `rippleOut` keyframe) fires at key narrative moments

## Source API Project
`~/Projects/API` — Python / FastAPI / Pydantic v2, RFC 001 from CESMII.
Abstract `I3XDataSource` base class; pluggable backends; VQT data format; SSE subscriptions.

## Design System
- **Background**: `#080b12` (dark navy)
- **Green**: `#00c40a` — method side
- **Cyan**: `#02bbee` — backend/source side
- **Fonts**: Josefin Sans (headings), Lato (labels), Roboto (body) — Google Fonts
- **Orb icon**: `https://raw.githubusercontent.com/ace-technologies-inc/i3X-Explorer/refs/heads/main/build/icon-1024.png`

## Layout (vw/vh units)
### Backend nodes (LEFT) — `.backend-node`
- `left:3vw`, `width:22vw`, `height:15vh` → right edge at **25vw**
- tops: `16, 33, 50, 67 vh` → centers: `23.5, 40.5, 57.5, 74.5 vh`

### Method nodes (RIGHT) — `.method-node`
- `right:3vw`, `width:22vw`, `height:11vh` → left edge at **75vw**
- tops: `18, 31, 44, 57, 70 vh` → centers: `23.5, 36.5, 49.5, 62.5, 75.5 vh`

### Orb
- CSS: `left:50%; top:41vh`
- JS: `ORB = { x: W*0.50, y: H*0.48 }`, `ORB_R = H*0.07`

### JS layout (computed in `computeLayout()`)
```js
const BX = W * 0.25;  // backend right edges
BACKENDS = {
  mqtt:   { x:BX, y:H*0.235 },
  mock:   { x:BX, y:H*0.405 },
  opcua:  { x:BX, y:H*0.575 },
  custom: { x:BX, y:H*0.745 },
}
const MX = W * 0.75;  // method left edges
METHODS = {
  explore:   { x:MX, y:H*0.235 },
  query:     { x:MX, y:H*0.365 },
  history:   { x:MX, y:H*0.495 },
  subscribe: { x:MX, y:H*0.625 },
  update:    { x:MX, y:H*0.755 },
}
```

## Routing Table
```js
const ROUTING = {
  explore:   'opcua',   // CESMII Profiles in step 5
  query:     'custom',  // Streaming Adapter in step 5
  history:   'mock',    // At Rest Data
  subscribe: 'mqtt',
  update:    'mqtt',
};
```
`buildRouteHighlights()` creates bright SVG beam groups (`routeGroups[method]`) for each entry, hidden by default.

## Backend Node HTML Structure
```html
<div class="backend-node" id="b-mqtt" style="top:16vh">
  <div class="backend-main">
    <div class="backend-icon">📡</div>
    <div class="backend-text"><h3>MQTT Broker</h3><p>…</p></div>
  </div>
  <div class="spec-tags" id="tags-mqtt">
    <span class="spec-tag">…</span>
  </div>
</div>
```
Column flex layout; tags are normal-flow children inside the box.

## Step Sequence (10 steps, index 0–9)
Steps 3–5 are Scenario 1 (functional partitioning), step 6 is Scenario 2 (data distribution, a hybrid that keeps MQTT), step 7 is Scenario 3 (supply chain). Scenario names come from the companion deck and show in `#scene-label`.


| Step | What happens |
|------|-------------|
| 0 | Orb glows, nothing else |
| 1 | Backend nodes slide in → backend→orb lines appear → orb **ripple** |
| 2 | Method nodes slide in → orb→method lines appear |
| 3 | `setScene(1)`. MQTT-only scenario: dim all except MQTT (b-mqtt) and Subscribe/Update methods; bright routing beams for subscribe+update |
| 4 | At Rest Data (b-mock) un-dims → History (m-history) un-dims → routing beam mock→history |
| 5 | OPC UA → renames to **CESMII Profiles** (favicon-cesmii.png) → Explore lights up; then Your Platform → **Streaming Adapter** (favicon-litmus.ico) → Query lights up; **ripple** fires once after all sources lit |
| 6 | `setScene(2)`. Routing beams off; Historian / MES / EAM System replace b-mock / b-opcua / b-custom (MQTT stays). `#context-panel` shows "One contextual model" chips (Filler 2 → Job 4471 → Fill weight), each glowing its source node(s); **ripple** at end |
| 7 | `setScene(3)`. Label → "Partners"; b-custom hides; Supplier A/B/C replace b-mqtt/b-mock/b-opcua with shared-data tags; `#partner-boundary` (30.5vw) appears; "Shared Contract" paper icons (`.contract`, SM Profile) appear beside each supplier and the supplier lines are swapped for `contractGroups` lines that start at the contract (so nothing flows from the supplier itself); `#trusted-partner` box (amber, 57.5–67.5vw, centred on orb y) appears and method lines are swapped for `trustGroups` (orb → Trusted Partner trunk, then Trusted Partner → Explore/Query/History/Subscribe); Update dims (read-only across the boundary); panel shows "The customer's view"; **ripple** at end |
| 8 | Scene label and panel hide; closing callout (i3X 1.0 released June 2026 · 65+ vendors · working group on next version); **ripple** once |
| 9 | Finale: `body.finale` fades everything except the orb, which scales 1.25× and shows `#orb-cta` ("Learn more at www.i3x.dev" link); **ripple** once. Last step: advancing does nothing (no restart/loop) |

## Orb Ripple Strategy
- Step 1: after all backend lines appear
- Step 5: once, after Streaming Adapter's routing beam fires (all sources now lit)
- Steps 6 and 7: once after the context-panel chips finish
- Step 8: once 600ms after callout appears
- Step 9: once after the orb finishes growing

## Favicon Files (in project root)
highbyte / inductive / timebase / postgres favicons are no longer used (the vendor-swap finale was removed).
```
favicon-cesmii.png     → CESMII Profiles (b-opcua in step 5)
favicon-litmus.ico     → Streaming Adapter (b-custom in step 5)
```
All rendered via `IMG(src)` helper → `<img style="width:max(2.6vw,18px);height:max(2.6vw,18px);object-fit:contain">`.

## Mobile Support
- **Portrait**: `#rotate-prompt` overlay shown via `@media (orientation:portrait)` — animated SVG phone icon, hidden in landscape
- **Touch nav**: `touchend` handler — swipe left=advance, swipe right=retreat, tap=advance; `e.preventDefault()` suppresses synthetic click; click handler guards with 500ms timestamp
- **SVG resize**: `rebuildSVG()` snapshots group opacities, tears down and rebuilds all SVG paths for new viewport, restores state with `transition:none` then re-enables via `requestAnimationFrame`. Called on `window resize` with 150ms debounce.
- **Header subtitle** ("Industrial Information Interoperability eXchange") is hidden at ≤1024px so it doesn't collide with `#scene-label`
- **Font minimums**: `@media (max-width:1024px)` block uses `max(Xvw, Ypx)` on all text so nothing shrinks below readable size on phone landscape

## Deployment
- `viz/` is a plain folder in `cesmii/i3X-Connect` (no longer a submodule), served by GitHub Pages at https://www.i3x.dev/viz/
- Deploy = commit and push to `main` in the parent repo
- `sw.js` is network-first, so visitors get new versions without a cache bump

## Key JS Objects / Functions
- `backendGroups` / `methodGroups` — SVG `<g>` elements for base (dim) lines+particles
- `routeGroups` — SVG `<g>` elements for bright routing beams, revealed per-step
- `originalBackends` — captured at load time (icon innerHTML, title, desc, tagsHTML) for undo
- `STEP5_NODES` — intermediate names/icons for step 5 (opcua → CESMII Profiles, custom → Streaming Adapter); used by `UNDO[6]` (via `step5Content`) to restore step-5 state
- `SCENE2_NODES` / `SCENE3_NODES` — node content for scenarios 2 and 3; `step5Content(key)` / `originalContent(key)` rebuild earlier states for undo
- `setNode(key, c)` / `swapNode(key, c, delay)` — set node content instantly / with the fade-swap animation
- `PANELS` + `renderPanel(n, allOn)` / `revealPanel(n, start, gap)` — context panel chips under the orb
- `contractGroups` / `CONTRACT_X` / `CONTRACT_KEYS` — scenario-3 SVG lines from the shared-contract icons; `CONTRACT_X` must match `.contract` CSS left+width (26.2+2.6 = 28.8vw). Included in `rebuildSVG()` snapshot
- `trustGroups` / `TRUST_METHODS` / `L.TRUST` — scenario-3 lines routed through the Trusted Partner box; `L.TRUST.x1/x2` (0.575/0.675 W) must match `#trusted-partner` CSS left/width. Included in `rebuildSVG()` snapshot
- `setScene(n)` — scenario pill under the header (`SCENES`)
- `later(fn, ms)` / `flushPending()` — all step/undo timers go through `later`; `advance()`/`retreat()` flush pending timers first so fast clicks complete the previous step instead of racing it. Use `later`, not `setTimeout`, in any new step code
- `fireRipple()` — fires the orb ripple animation (restarts cleanly)
- `STEPS[n]()` — executes step n forward
- `UNDO[n]()` — reverses step n (returns to step n-1 state)
- `advance()` / `retreat()` — navigation; advance is a no-op on the last step

## CSS State Classes
| Class | Effect |
|-------|--------|
| `.visible` | Node slid in (opacity 1, translateX 0) |
| `.lit` | Cyan/green border glow (base connected state) |
| `.routed` | Bright white border + strong glow (active routing) |
| `.dimmed` | opacity 0.15 (used in steps 3–5 for non-active nodes) |
| `.swapping` | opacity 0 + slight translate (content-swap animation) |
| `.spec-tags.show` | Fade-in the capability tags inside a backend node |

## Navigation
- **Space / Click / →**: advance (no-op on the last step; clicking the www.i3x.dev link opens the site; the finale's `#start-over` button reloads the page)
- **←**: retreat one step (calls `UNDO[currentStep]()`)
- **Swipe left / tap**: advance; **swipe right**: retreat
- Hint text at bottom updates contextually

## Technical Notes
- Fully self-contained single HTML file — no build tools, no npm
- SVG `<animateMotion>` + `<mpath xlink:href>` for particles (xlink namespace required)
- JS layout coordinates derived from `window.innerWidth/innerHeight` — recomputed on resize via `rebuildSVG()`
- Dim effect on SVG line groups: set `g.style.opacity = '0.04'` — particles become invisible
- Google Fonts require internet; system sans-serif fallback is acceptable offline
