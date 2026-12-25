// ==============================================================================
// ROMAN URDU OVERVIEW (web/static/app.js):
// Yeh browser-side JavaScript client hai jo FastAPI + WebSocket backend
// (`web/server.py`) se live data le kar poora DV Routing Visualizer chalata hai.
//
// Is file ke main parts (viva ke liye):
// 1. WebSocket Live Observer (`connectWs`, `applyState`): Server se har event
//    aur har 0.7s par aane wala state snapshot receive karke graph, routing
//    tables, live costs editor, silence banner aur event log update karta hai.
// 2. Interactive SVG Topology Graph (`renderGraph`, `layoutNodes`): Routers ko
//    ellipse par arrange karta hai, UP/DOWN/SILENCE links draw karta hai, aur
//    kisi bhi link par click karke usay fail ya restore karne deta hai.
// 3. Heartbeat & DATA Animations (`spawnPulses`, `animateDot`, `animateDataPacket`):
//    2s periodic heartbeats (teal dots), table change par triggered bursts
//    (amber dots), aur DATA packet bhejne par hop-by-hop packet dot chalata hai.
// 4. 6s Silence Countdown Banner (`renderSilenceBanner`): Jab Silence Detection
//    ON ho to bacha hua countdown aur timeout warning banner live dikhata hai.
// 5. Live Costs Editor, Path Tracing & One-Click Demos (`renderCosts`,
//    `wireControls`): Memory mein link cost badalne, path highlight karne, aur
//    Failure/CTI demos chalane ke sab buttons wire karta hai.
// ==============================================================================

// Chhota helper jo bar-bar `document.getElementById(id)` likhne se bachata hai.
const $ = (id) => document.getElementById(id);

// Page ke sab important DOM elements aik hi `els` object mein cache kar lete hain.
const els = {
  conn: $("conn-pill"),
  msgs: $("msg-pill"),
  btnHeartbeats: $("btn-heartbeats"),
  graph: $("graph"),
  graphEmpty: $("graph-empty"),
  graphLoading: $("graph-loading"),
  silenceBanner: $("silence-banner"),
  silenceBannerText: $("silence-banner-text"),
  btnDismissSilence: $("btn-dismiss-silence"),
  tables: $("tables"),
  costsList: $("costs-list"),
  dataSrc: $("data-src"),
  dataDst: $("data-dst"),
  dataPayload: $("data-payload"),
  dataResult: $("data-result"),
  log: $("event-log"),
  topo: $("topo-select"),
  hint: $("action-hint"),
  err: $("action-error"),
  chkSh: $("chk-sh"),
  chkPr: $("chk-pr"),
  chkSilence: $("chk-silence"),
};

// Latest server state snapshot, active WebSocket handle, aur router SVG positions ka cache.
let state = null;
let ws = null;
let layoutCache = {};

// Heartbeat pulse animations ka state: toggle flag, 2s periodic timer aur table-change detection ke liye purana JSON.
let heartbeatsOn = false;
let heartbeatTimer = null;
let prevRoutersJson = "";

// Silence warning banner dismiss karne ka timestamp tracker taake user ka dismiss kiya hua purana alert wapis na aaye.
let lastDismissedAlertAt = 0;
let latestAlertAt = 0;

// Path tracing ya DATA send ke waqt highlight hone wali edges ("A-B") aur unka 5s auto-clear timer.
let highlightedEdges = new Set();
let highlightTimer = null;

// Signature caches taake har 0.7s WebSocket tick par Costs inputs aur DATA dropdowns reset na hon jab user type kar raha ho.
let lastCostsSignature = "";
let lastRoutersSignature = "";

// Do router names ko hamesha alphabetical key ("A-B") mein badalta hai taake A-B aur B-A aik hi edge maani jaye.
function edgeKey(a, b) {
  return a <= b ? `${a}-${b}` : `${b}-${a}`;
}

// Top error bar mein error message dikhata ya chhupata hai.
function showError(msg) {
  els.err.hidden = !msg;
  els.err.textContent = msg || "";
}

// Status hint bar mein user ko latest action ka feedback (e.g. "Failed A-B") dikhata hai.
function setHint(msg) {
  els.hint.textContent = msg || "";
}

// Backend ke kisi bhi POST `/api/...` endpoint ko JSON body bhejta hai aur error aaye to UI par show karta hai.
async function api(path, body) {
  showError("");
  const res = await fetch(path, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body || {}),
  });
  // Response ko safely JSON parse karte hain; agar HTTP status fail ho to user ko clear error dikha kar throw karte hain.
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    showError(data.error || `Request failed (${res.status})`);
    throw new Error(data.error || "request failed");
  }
  return data;
}

// FastAPI ke `/ws` WebSocket endpoint se live connection banata hai aur disconnect par 1.2s baad auto-reconnect karta hai.
function connectWs() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  ws = new WebSocket(`${proto}://${location.host}/ws`);

  // Connection khulte hi status pill "Live" (green) ho jata hai; band hone par "Reconnecting..." aur auto-retry.
  ws.onopen = () => {
    els.conn.textContent = "Live";
    els.conn.classList.remove("offline");
  };
  ws.onclose = () => {
    els.conn.textContent = "Reconnecting…";
    els.conn.classList.add("offline");
    setTimeout(connectWs, 1200);
  };
  ws.onerror = () => {
    els.conn.textContent = "Offline";
    els.conn.classList.add("offline");
  };
  // WebSocket se jab bhi naya `type: "state"` message aata hai, poora UI live update ho jata hai.
  ws.onmessage = (ev) => {
    try {
      const msg = JSON.parse(ev.data);
      if (msg.type === "state") applyState(msg.data);
    } catch (_) {
      // Invalid ya non-JSON frame ko safely ignore kar dete hain.
    }
  };
}

// Routers ko SVG viewBox ke andar aik clean circle/ellipse par evenly place karta hai aur coordinates cache kar leta hai.
function layoutNodes(names) {
  const key = names.slice().sort().join(",");
  if (layoutCache[key]) return layoutCache[key];

  // Center (320, 210) aur router count ke hisaab se radius set karke har router ka (x, y) angle se nikalte hain.
  const cx = 320;
  const cy = 210;
  const rx = names.length <= 3 ? 140 : 220;
  const ry = names.length <= 3 ? 110 : 150;
  const pos = {};
  names.forEach((n, i) => {
    const angle = -Math.PI / 2 + (2 * Math.PI * i) / names.length;
    pos[n] = {
      x: cx + rx * Math.cos(angle),
      y: cy + ry * Math.sin(angle),
    };
  });
  layoutCache[key] = pos;
  return pos;
}

// SVG ke andar alag `#pulse-layer` group ensure karta hai taake chalti hui animation dots graph ke upar rahein.
function ensurePulseLayer() {
  let layer = els.graph.querySelector("#pulse-layer");
  if (!layer) {
    layer = document.createElementNS("http://www.w3.org/2000/svg", "g");
    layer.setAttribute("id", "pulse-layer");
    els.graph.appendChild(layer);
  }
  return layer;
}

// Ek glowing SVG circle dot ko (x1, y1) se (x2, y2) tak smoothly `requestAnimationFrame` par chalata hai.
function animateDot(x1, y1, x2, y2, cls, durationMs, radius, onDone) {
  const layer = ensurePulseLayer();
  const dot = document.createElementNS("http://www.w3.org/2000/svg", "circle");
  dot.setAttribute("class", `pulse-dot ${cls}`);
  dot.setAttribute("r", String(radius));
  dot.setAttribute("cx", String(x1));
  dot.setAttribute("cy", String(y1));
  layer.appendChild(dot);

  // Har animation frame par progress `t` (0 se 1) ke hisaab se dot ki position interpolate karte hain.
  const start = performance.now();
  function frame(now) {
    const t = Math.min(1, (now - start) / durationMs);
    const x = x1 + (x2 - x1) * t;
    const y = y1 + (y2 - y1) * t;
    dot.setAttribute("cx", String(x));
    dot.setAttribute("cy", String(y));
    if (t < 1) {
      requestAnimationFrame(frame);
    } else {
      // Manzil par pahunchne ke baad dot remove karke optional `onDone` callback (next hop ke liye) chalate hain.
      dot.remove();
      if (onDone) onDone();
    }
  }
  requestAnimationFrame(frame);
}

// Sab UP (aur non-silenced) links par dono directions mein heartbeat ya triggered update pulse dots fire karta hai.
function spawnPulses(kind) {
  if (!state || !state.routers) return;
  const names = Object.keys(state.routers);
  if (!names.length) return;
  const pos = layoutNodes(names);
  // Jo links abhi 6s silence countdown mein hain un par heartbeat dot nahi bhejte (cable khamosh dikhani hai).
  const pendingSet = new Set(
    (state.silence_pending || []).map((p) => edgeKey(p.a, p.b))
  );
  // Triggered bursts (amber) thore tez aur bare hote hain; periodic heartbeats (teal) normal speed par chalte hain.
  const cls = kind === "triggered" ? "triggered" : "periodic";
  const dur = kind === "triggered" ? 500 : 650;
  const rad = kind === "triggered" ? 5.5 : 4.5;

  for (const link of state.links || []) {
    if (!link.up || pendingSet.has(edgeKey(link.a, link.b))) continue;
    const a = pos[link.a];
    const b = pos[link.b];
    if (!a || !b) continue;
    // Bidirectional DV advertisement dikhane ke liye A->B aur B->A dono taraf dots bhejte hain.
    animateDot(a.x, a.y, b.x, b.y, cls, dur, rad);
    animateDot(b.x, b.y, a.x, a.y, cls, dur, rad);
  }
}

// Send DATA click karne par aik bara packet dot `hops` array ke mutabiq aik router se agle router tak chala kar dikhata hai.
function animateDataPacket(hops) {
  if (!hops || hops.length < 2 || !state || !state.routers) return;
  const pos = layoutNodes(Object.keys(state.routers));
  let idx = 0;
  // Recursive `nextHop` callback har hop mukammal hone par agla hop start karta hai.
  function nextHop() {
    if (idx >= hops.length - 1) return;
    const a = pos[hops[idx]];
    const b = pos[hops[idx + 1]];
    idx += 1;
    if (!a || !b) {
      nextHop();
      return;
    }
    animateDot(a.x, a.y, b.x, b.y, "data-pkt", 550, 7, nextHop);
  }
  nextHop();
}

// Poora interactive SVG topology graph (links, costs, silence countdown labels, router circles) render karta hai.
function renderGraph(snap) {
  const svg = els.graph;
  const names = Object.keys(snap.routers || {});
  els.graphLoading.hidden = names.length > 0;
  els.graphEmpty.hidden = names.length > 0;
  if (!names.length) {
    svg.innerHTML = "";
    return;
  }

  // Node coordinates, active 6s silence countdown links aur timeout alert wale nodes ka map taiyar karte hain.
  const pos = layoutNodes(names);
  const pendingMap = {};
  for (const p of snap.silence_pending || []) {
    pendingMap[edgeKey(p.a, p.b)] = p;
  }
  const alertKeys = new Set(
    (snap.silence_alerts || []).map((al) => edgeKey(al.a, al.b))
  );
  // Silenced ya timed-out links ke dono endpoints ko yellow/silenced highlight dene ke liye collect karte hain.
  const silencedNodes = new Set();
  for (const k of [...Object.keys(pendingMap), ...alertKeys]) {
    const [n1, n2] = k.split("-");
    silencedNodes.add(n1);
    silencedNodes.add(n2);
  }

  // Har 0.7s re-render ke dauran pehle se udti hui pulse dots ko zinda rakhne ke liye `#pulse-layer` bacha lete hain.
  const existingPulseLayer = svg.querySelector("#pulse-layer");
  const parts = [];

  // Har link ke liye line, CSS classes (down / silenced / path-highlight) aur center cost/status label banate hain.
  for (const link of snap.links || []) {
    const a = pos[link.a];
    const b = pos[link.b];
    if (!a || !b) continue;
    const k = edgeKey(link.a, link.b);
    const pending = pendingMap[k];
    const isAlert = alertKeys.has(k);
    const midX = (a.x + b.x) / 2;
    const midY = (a.y + b.y) / 2;
    const classes = ["link-line"];
    if (!link.up) classes.push("down");
    if (pending || isAlert) classes.push("silenced");
    if (highlightedEdges.has(k)) classes.push("path-highlight");

    // Link label: normal mein cost, silence countdown mein "SILENCE Xs...", aur timeout ke baad "TIMEOUT (DOWN)".
    let label = link.up ? String(link.cost) : "DOWN";
    if (pending) {
      label = `SILENCE ${Math.ceil(pending.remaining)}s…`;
    } else if (isAlert && !link.up) {
      label = "TIMEOUT (DOWN)";
    }

    parts.push(
      `<line class="${classes.join(" ")}" data-a="${link.a}" data-b="${link.b}" x1="${a.x}" y1="${a.y}" x2="${b.x}" y2="${b.y}" />`
    );
    parts.push(
      `<text class="link-label" x="${midX + 6}" y="${midY - 6}">${label}</text>`
    );
  }

  // Har router ko circle aur naam ke sath draw karte hain (links ke upar aane ke liye baad mein push karte hain).
  for (const name of names) {
    const p = pos[name];
    const nodeCls = silencedNodes.has(name) ? "node-circle silenced" : "node-circle";
    parts.push(
      `<g class="node" data-name="${name}">
        <circle class="${nodeCls}" cx="${p.x}" cy="${p.y}" r="22" />
        <text class="node-label" x="${p.x}" y="${p.y}">${name}</text>
      </g>`
    );
  }

  // SVG update karne ke baad bachaya hua `#pulse-layer` dobara attach kar dete hain taake dots smoothly chalti rahein.
  svg.innerHTML = parts.join("");
  if (existingPulseLayer) {
    svg.appendChild(existingPulseLayer);
  } else {
    ensurePulseLayer();
  }

  // Har link line par click handler lagate hain: DOWN link par click karo to Restore, UP link par click karo to Fail.
  svg.querySelectorAll(".link-line").forEach((el) => {
    el.addEventListener("click", async () => {
      const a = el.dataset.a;
      const b = el.dataset.b;
      const isDown = el.classList.contains("down");
      try {
        if (isDown) {
          await api("/api/restore", { a, b });
          setHint(`Restored link ${a}–${b}`);
        } else {
          await api("/api/fail", { a, b });
          setHint(
            els.chkSilence && els.chkSilence.checked
              ? `Blocking ${a}–${b} — waiting for silence timeout…`
              : `Failed link ${a}–${b}`
          );
        }
      } catch (_) {
        // Error pehle hi `api()` ke andar `showError()` se UI par dikha diya jata hai.
      }
    });
  });
}

// Top yellow Silence Banner ko update karta hai: ya to active 6s countdown dikhata hai ya latest timeout warning.
function renderSilenceBanner(snap) {
  if (!els.silenceBanner || !els.silenceBannerText) return;
  const pending = snap.silence_pending || [];
  // Agar koi link abhi 6s silence countdown mein hai to bacha hua waqt live dikhao.
  if (pending.length > 0) {
    const p = pending[0];
    els.silenceBannerText.textContent = `⏳ Silence countdown on ${p.a}–${p.b}: ${Math.ceil(p.remaining)}s left until ${Math.round(p.timeout)}s timeout`;
    els.silenceBanner.hidden = false;
    return;
  }
  // Warna agar koi naya silence timeout alert aaya hai (jo user ne dismiss nahi kiya) to woh warning dikhao.
  const alerts = snap.silence_alerts || [];
  if (alerts.length > 0) {
    const latest = alerts[alerts.length - 1];
    latestAlertAt = latest.at;
    if (latest.at > lastDismissedAlertAt) {
      els.silenceBannerText.textContent = `⚠ ${latest.message}`;
      els.silenceBanner.hidden = false;
      return;
    }
  }
  els.silenceBanner.hidden = true;
}

// Live Link Costs editor panel render karta hai jahan se user kisi bhi link ka cost 1..15 ke beech badal sakta hai.
function renderCosts(snap) {
  if (!els.costsList) return;
  const links = snap.links || [];
  // Signature compare karte hain taake jab tak links/costs na badlein, DOM rebuild na ho (user input safe rahe).
  const sig = links.map((l) => `${l.a}-${l.b}:${l.cost}`).join("|");
  if (sig === lastCostsSignature) return;
  lastCostsSignature = sig;

  if (!links.length) {
    els.costsList.innerHTML = `<p class="muted">No links yet.</p>`;
    return;
  }

  // Har link ke liye number input aur "Set" button render karte hain.
  els.costsList.innerHTML = links
    .map(
      (l) => `<div class="cost-row">
        <span>${l.a}–${l.b}</span>
        <input class="cost-input" type="number" min="1" max="15" value="${l.cost}" data-a="${l.a}" data-b="${l.b}" />
        <button class="btn cost-btn" type="button" data-a="${l.a}" data-b="${l.b}">Set</button>
      </div>`
    )
    .join("");

  // Har "Set" button click par cost validate (1..15) karke `/api/cost` ko live update bhejte hain.
  els.costsList.querySelectorAll(".cost-btn").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const a = btn.dataset.a;
      const b = btn.dataset.b;
      const input = els.costsList.querySelector(
        `.cost-input[data-a="${a}"][data-b="${b}"]`
      );
      const cost = parseInt(input ? input.value : "", 10);
      if (Number.isNaN(cost) || cost < 1 || cost > 15) {
        showError("Cost must be an integer between 1 and 15.");
        return;
      }
      try {
        await api("/api/cost", { a, b, cost });
        setHint(`Updated link ${a}–${b} cost to ${cost}`);
      } catch (_) {}
    });
  });
}

// DATA / Path tracing section ke Source aur Destination dropdowns ko active routers ke naam se populate karta hai.
function renderRouterSelects(snap) {
  if (!els.dataSrc || !els.dataDst) return;
  const names = Object.keys(snap.routers || {});
  // Router list na badle to dropdown rebuild nahi karte taake user ki selection preserve rahe.
  const sig = names.join(",");
  if (sig === lastRoutersSignature || !names.length) return;
  lastRoutersSignature = sig;

  const prevSrc = els.dataSrc.value;
  const prevDst = els.dataDst.value;
  const optionsHtml = names.map((n) => `<option value="${n}">${n}</option>`).join("");
  els.dataSrc.innerHTML = optionsHtml;
  els.dataDst.innerHTML = optionsHtml;
  // Purani selection valid ho to wahi rakho, warna default A -> D (ya aakhri router) select kar do.
  els.dataSrc.value = names.includes(prevSrc) ? prevSrc : names[0];
  els.dataDst.value = names.includes(prevDst)
    ? prevDst
    : names[names.length > 3 ? 3 : names.length - 1];
}

// Har router ka alag Routing Table card (Dest | Next | Cost) render karta hai; cost 16/"INF" ko red INF badge milta hai.
function renderTables(snap) {
  const routers = snap.routers || {};
  const names = Object.keys(routers);
  if (!names.length) {
    els.tables.innerHTML = `<p class="muted">No routers yet.</p>`;
    return;
  }
  els.tables.innerHTML = names
    .map((name) => {
      const rows = Object.entries(routers[name])
        .map(([dest, row]) => {
          const cost =
            row.cost === "INF" || row.cost === 16
              ? `<span class="cost-inf">INF</span>`
              : row.cost;
          const hop = row.next_hop == null ? "—" : row.next_hop;
          return `<tr><td>${dest}</td><td>${hop}</td><td>${cost}</td></tr>`;
        })
        .join("");
      return `<div class="table-card">
        <h3>Router ${name}</h3>
        <table>
          <thead><tr><th>Dest</th><th>Next</th><th>Cost</th></tr></thead>
          <tbody>${rows}</tbody>
        </table>
      </div>`;
    })
    .join("");
}

// Simulation ka live Event Log ulte order (newest first) mein render karta hai.
function renderLog(snap) {
  const events = (snap.events || []).slice().reverse();
  els.log.innerHTML = events
    .map(
      (e) =>
        `<li><span class="k">${e.kind}</span> ${escapeHtml(e.message)}</li>`
    )
    .join("");
}

// Event log text ko HTML-safe banata hai taake koi `<` ya `&` character page layout na tode.
function escapeHtml(s) {
  return String(s)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");
}

// WebSocket ya `/api/state` se naya snapshot aane par saare UI components ko aik saath sync aur re-render karta hai.
function applyState(snap) {
  // Check karte hain ke pichle snapshot ke muqable mein kisi router ki table badli hai ya nahi (triggered bursts ke liye).
  const newRoutersJson = JSON.stringify(snap.routers || {});
  const tableChanged = prevRoutersJson && prevRoutersJson !== newRoutersJson;
  prevRoutersJson = newRoutersJson;

  // Global state, message counter aur Split Horizon / Poison Reverse / Silence checkboxes update karte hain.
  state = snap;
  els.graphLoading.hidden = true;
  els.msgs.textContent = `msgs ${snap.message_count ?? 0}`;
  els.chkSh.checked = !!snap.split_horizon;
  els.chkPr.checked = !!snap.poison_reverse;
  if (els.chkSilence) els.chkSilence.checked = !!snap.silence_mode;

  // Saare visual panels (silence banner, SVG graph, live costs, dropdowns, tables aur event log) refresh karte hain.
  renderSilenceBanner(snap);
  renderGraph(snap);
  renderCosts(snap);
  renderRouterSelects(snap);
  renderTables(snap);
  renderLog(snap);

  // Agar Heartbeats ON hon aur routing tables mein change aaya ho to amber triggered update bursts fire karo.
  if (heartbeatsOn && tableChanged) {
    spawnPulses("triggered");
  }
}

// Topology dropdown se nayi topology select karke `/api/load` call karta hai aur purane path highlights clear karta hai.
async function loadTopology() {
  els.graphLoading.hidden = false;
  highlightedEdges.clear();
  if (els.dataResult) els.dataResult.textContent = "";
  setHint("Loading topology…");
  try {
    const data = await api("/api/load", { topology: els.topo.value });
    setHint(`Loaded: ${data.topology}`);
  } catch (_) {
    els.graphLoading.hidden = true;
  }
}

// Trace kiye gaye path ke saare edges ko SVG graph par 5 seconds ke liye highlight karta hai.
function highlightHops(hops) {
  highlightedEdges.clear();
  if (highlightTimer) clearTimeout(highlightTimer);
  for (let i = 0; i < hops.length - 1; i += 1) {
    highlightedEdges.add(edgeKey(hops[i], hops[i + 1]));
  }
  if (state) renderGraph(state);
  // 5 seconds baad highlight khud hat jata hai taake graph dobara clean ho jaye.
  highlightTimer = setTimeout(() => {
    highlightedEdges.clear();
    if (state) renderGraph(state);
  }, 5000);
}

// Page ke sab buttons, checkboxes aur one-click viva demo controls ke event listeners bind karta hai.
function wireControls() {
  // Topology Load button wire karte hain.
  $("btn-load").addEventListener("click", loadTopology);

  // Heartbeats ON/OFF toggle: ON hone par har 2s periodic teal pulses + table changes par amber bursts chalte hain.
  if (els.btnHeartbeats) {
    els.btnHeartbeats.addEventListener("click", () => {
      heartbeatsOn = !heartbeatsOn;
      els.btnHeartbeats.textContent = heartbeatsOn ? "Heartbeats: ON" : "Heartbeats: OFF";
      els.btnHeartbeats.setAttribute("aria-pressed", String(heartbeatsOn));
      els.btnHeartbeats.classList.toggle("active", heartbeatsOn);
      if (heartbeatsOn) {
        spawnPulses("periodic");
        heartbeatTimer = setInterval(() => spawnPulses("periodic"), 2000);
        setHint("Showing 2s periodic heartbeats (teal) & triggered bursts (amber)");
      } else {
        if (heartbeatTimer) clearInterval(heartbeatTimer);
        heartbeatTimer = null;
        setHint("Heartbeat pulses hidden");
      }
    });
  }

  // Silence warning banner ka Dismiss button: latest alert ka timestamp save karke banner chhupa deta hai.
  if (els.btnDismissSilence) {
    els.btnDismissSilence.addEventListener("click", () => {
      lastDismissedAlertAt = latestAlertAt || lastDismissedAlertAt;
      els.silenceBanner.hidden = true;
    });
  }

  // Split Horizon, Poison Reverse aur Silence Detection checkboxes ko `/api/config` se sync karte hain.
  els.chkSh.addEventListener("change", async () => {
    try {
      await api("/api/config", { split_horizon: els.chkSh.checked });
      setHint(`Split horizon ${els.chkSh.checked ? "ON" : "OFF"}`);
    } catch (_) {}
  });
  els.chkPr.addEventListener("change", async () => {
    try {
      await api("/api/config", { poison_reverse: els.chkPr.checked });
      setHint(`Poison reverse ${els.chkPr.checked ? "ON" : "OFF"}`);
    } catch (_) {}
  });
  if (els.chkSilence) {
    els.chkSilence.addEventListener("change", async () => {
      try {
        await api("/api/config", { silence_mode: els.chkSilence.checked });
        setHint(
          els.chkSilence.checked
            ? "Silence detection ON (6s countdown before link invalidation)"
            : "Silence detection OFF (instant link failure in simulator)"
        );
      } catch (_) {}
    });
  }

  // Quick shortcut buttons: A-B aur B-C links ko aik click mein fail ya restore karne ke liye.
  $("btn-fail-ab").addEventListener("click", () =>
    api("/api/fail", { a: "A", b: "B" }).then(() => setHint("Failed A–B")).catch(() => {})
  );
  $("btn-restore-ab").addEventListener("click", () =>
    api("/api/restore", { a: "A", b: "B" }).then(() => setHint("Restored A–B")).catch(() => {})
  );
  $("btn-fail-bc").addEventListener("click", () =>
    api("/api/fail", { a: "B", b: "C" }).then(() => setHint("Failed B–C")).catch(() => {})
  );
  $("btn-restore-bc").addEventListener("click", () =>
    api("/api/restore", { a: "B", b: "C" }).then(() => setHint("Restored B–C")).catch(() => {})
  );

  // Show Path button: `/api/path` call karke hop-by-hop summary dikhata hai aur graph par path highlight karta hai.
  $("btn-show-path").addEventListener("click", async () => {
    try {
      const data = await api("/api/path", {
        src: els.dataSrc.value,
        dst: els.dataDst.value,
      });
      els.dataResult.textContent = `Path: ${data.summary}`;
      if (data.hops && data.hops.length > 1) {
        highlightHops(data.hops);
      }
    } catch (_) {}
  });

  // Send DATA button: `/api/send` par application packet bhej kar path highlight + hop-by-hop packet dot animate karta hai.
  $("btn-send-data").addEventListener("click", async () => {
    try {
      const data = await api("/api/send", {
        src: els.dataSrc.value,
        dst: els.dataDst.value,
        payload: els.dataPayload.value || "Hello",
      });
      els.dataResult.textContent = `${data.status}: ${(data.hops || []).join(" → ")}`;
      if (data.hops && data.hops.length > 1) {
        highlightHops(data.hops);
        animateDataPacket(data.hops);
      }
    } catch (_) {}
  });

  // One-click Failure & Recovery demo button: default mesh load karke A-B link todta hai.
  $("btn-demo-fail").addEventListener("click", async () => {
    els.graphLoading.hidden = false;
    if (els.dataResult) els.dataResult.textContent = "";
    try {
      const data = await api("/api/demo/failure-recovery", {});
      els.topo.value = "default";
      setHint(data.message);
    } catch (_) {
      els.graphLoading.hidden = true;
    }
  });

  // One-click CTI (Poison Reverse OFF) demo: A-B-C mein B-C fail karke slow step-by-step count-to-infinity dikhata hai.
  $("btn-demo-cti-off").addEventListener("click", async () => {
    els.graphLoading.hidden = false;
    if (els.dataResult) els.dataResult.textContent = "";
    try {
      const data = await api("/api/demo/count-to-infinity", { with_fix: false });
      els.topo.value = "count_to_infinity";
      setHint(data.message);
    } catch (_) {
      els.graphLoading.hidden = true;
    }
  });

  // One-click CTI (Poison Reverse ON) demo: B-C fail hone par Poison Reverse se loop 1 hi step mein rukta dikhata hai.
  $("btn-demo-cti-on").addEventListener("click", async () => {
    els.graphLoading.hidden = false;
    if (els.dataResult) els.dataResult.textContent = "";
    try {
      const data = await api("/api/demo/count-to-infinity", { with_fix: true });
      els.topo.value = "count_to_infinity";
      setHint(data.message);
    } catch (_) {
      els.graphLoading.hidden = true;
    }
  });
}

// Page load hote hi controls wire karta hai, WebSocket connect karta hai aur initial `/api/state` fetch kar leta hai.
async function bootstrap() {
  wireControls();
  connectWs();
  try {
    const res = await fetch("/api/state");
    if (res.ok) {
      applyState(await res.json());
    }
  } catch (_) {
    showError("Could not reach the simulation API.");
  }
}

// App initialization start karte hain.
bootstrap();
