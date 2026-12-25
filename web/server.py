#!/usr/bin/env python3
# ==============================================================================
# ROMAN URDU OVERVIEW (web/server.py):
# Yeh file FastAPI + WebSocket backend server hai jo browser aur DV routing
# network ke darmiyan bridge (middleman) ka kaam karti hai:
#   Browser <-- HTTP REST API / WebSocket (/ws) --> web/server.py <-- UDP --> Routers
#
# Is file ke main concepts (viva ke liye):
# 1. Multi-Source Live Observer (get_state): Yeh server 3 sources se live state
#    read kar sakta hai — (a) attached UDP NetworkLauncherController, (b) UI se
#    chalayi gayi in-memory Network simulation, ya (c) bahar terminal se chalaye
#    gaye UDP routers (ports 10001..10006 auto-discovery).
# 2. WebSocket Live Push (/ws + _ticker): Har event par aur har 0.7s mein sab
#    connected browsers ko fresh state snapshot push hota hai.
# 3. Interactive Controls API: Link fail/restore (/api/fail, /api/restore), live
#    link cost editor (/api/cost), Split Horizon / Poison Reverse / 6s Silence
#    Detection toggle (/api/config), DATA packet forwarding (/api/send) aur
#    hop-by-hop path tracing (/api/path).
# 4. Step-by-Step CTI Demo (/api/demo/count-to-infinity): Background threads ko
#    pause karke A <-> B ke beech deterministic steps chalata hai taake browser
#    par count-to-infinity (2 -> 3 -> 4 -> ... -> INF) saaf nazar aaye.
# ==============================================================================
"""FastAPI + WebSocket front-end for the DV routing simulation.

Bind to an uncommon port (default 8765). Serves a single-page UI that
shows the live topology graph, per-router tables, and interactive
fail / restore / split-horizon controls.

BEGINNER'S GUIDE TO THIS FILE
-----------------------------
The "visualizer" is a web page (web/static/index.html + JS + CSS) that draws
the routers as a graph and shows each router's routing table, updating live.
A web page cannot talk to UDP routers itself, so THIS file is the middle man:

    Browser  <--HTTP / WebSocket-->  this server (web/server.py)  <--UDP-->  routers

Key concepts:
* FastAPI - a Python web framework.  You write functions and attach them to
  URLs with decorators like @app.get("/api/state").  When the browser
  requests that URL, FastAPI calls the function and sends back the result.
* HTTP routes (/api/...) - request/response.  The browser asks once, the
  server answers once (e.g. "fail link A-B" -> {"ok": true}).
* WebSocket (/ws) - a connection that stays open so the SERVER can PUSH new
  data to the browser at any time.  We use it to send the latest network
  state without the page having to keep asking.
* asyncio - Python's cooperative multitasking.  `async def` functions can
  `await` slow things (network, sleep) without freezing the whole server.
  Blocking work (UDP queries) is moved to a worker thread with
  asyncio.to_thread so the server stays responsive.
* Three possible data sources for the page (see get_state):
  1. a NetworkLauncherController (real UDP router processes started by
     dv_routing/launcher.py) that was attached to this server,
  2. an in-memory simulation `Network` started from the page's buttons,
  3. external router processes that someone started separately on the
     default UDP ports 10001..10006 (auto-discovered).
* "Control queries" - small JSON CONTROL datagrams sent to routers over UDP
  (QUERY_TABLE, DROP_LINK, RESTORE_LINK) to read tables or break/fix links.

Run it with:  python -m web.server   then open http://127.0.0.1:8765
"""

# Type hints ko plain string ke taur par treat karne ke liye (forward references safe rehte hain).
from __future__ import annotations

# CLI flags (--host, --port), async event loop, JSON serialization aur path handling ke imports.
import argparse
import asyncio
import json
from pathlib import Path
# UDP sockets, Python import path adjustment, worker threads (CTI pause/resume) aur timers ke liye.
import socket
import sys
import threading
import time
from typing import Dict, List, Optional, Tuple

# FastAPI web app, WebSocket live channel, HTML/JSON responses aur static files (JS/CSS) serve karne ke liye.
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

# Project ka root folder nikal kar sys.path mein sabse pehle dalte hain taake `import dv_routing` har jagah chale.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

# Core DV routing engine, INF (16), DATA packet forwarder aur RouteEntry model import karte hain.
from dv_routing import INF, Network, NetworkLauncherController, load_topology  # noqa: E402
from dv_routing.forwarding import DataPacket, forward_data_packet  # noqa: E402
from dv_routing.router import RouteEntry  # noqa: E402

# Frontend assets (index.html, app.js, style.css) aur sample topology .txt files ke folder paths.
STATIC_DIR = Path(__file__).resolve().parent / "static"
TOPOLOGIES_DIR = ROOT / "topologies"

# Browser ke Topology dropdown mein dikhne wali built-in sample topologies ka dictionary map.
SAMPLE_TOPOLOGIES = {
    "default": {
        "label": "Default 6-router mesh",
        "path": TOPOLOGIES_DIR / "default.txt",
    },
    "count_to_infinity": {
        "label": "Count-to-infinity line (A–B–C)",
        "path": TOPOLOGIES_DIR / "count_to_infinity.txt",
    },
    "triangle": {
        "label": "Small triangle",
        "path": TOPOLOGIES_DIR / "triangle.txt",
    },
    "asymmetric": {
        "label": "Asymmetric multi-link (A–B–C–D)",
        "path": TOPOLOGIES_DIR / "asymmetric.txt",
    },
}

# FastAPI application banate hain aur `/static` URL par `web/static` folder mount kar dete hain.
app = FastAPI(title="DV Routing Visualizer")
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

# Server startup par main asyncio event loop yahan save hota hai taake sim threads safely WS broadcast kar sakein.
_main_loop: Optional[asyncio.AbstractEventLoop] = None

# Global runtime state: active in-memory Network, attached UDP controller, aur start/stop ke liye async lock.
_net: Optional[Network] = None
_controller: Optional[NetworkLauncherController] = None
_net_lock = asyncio.Lock()
# Connected browser WebSockets ka set, current topology key, manual sim mode flag aur CTI demo stepper task.
_ws_clients: set[WebSocket] = set()
_current_topo_key = "default"
_manual_sim_mode = False
_cti_task: Optional[asyncio.Task] = None
# 6-second Silence-based failure detection ka UI state (dono simulator aur live UDP modes mein kaam karta hai).
_silence_mode: bool = False
_silence_timeout: float = 6.0
_silence_pending: Dict[Tuple[str, str], float] = {}
_silence_tasks: Dict[Tuple[str, str], asyncio.Task] = {}
_silence_alerts: List[dict] = []
# Web UI se bheje jane wale DATA packets ka sequence counter (ui-pkt-1, ui-pkt-2, ...).
_web_pkt_seq: int = 0


# Agar koi step-by-step Count-to-Infinity demo task chal raha ho to usay cancel aur reset karta hai.
def _cancel_cti_task() -> None:
    """Cancel any in-flight count-to-infinity visual stepper task."""
    global _cti_task
    if _cti_task is not None and not _cti_task.done():
        _cti_task.cancel()
    _cti_task = None


# Link endpoints ko canonical alphabetical tuple banata hai taake (A, B) aur (B, A) aik hi timer share karein.
def _link_key(a: str, b: str) -> Tuple[str, str]:
    """Canonical sorted edge tuple so (A, B) and (B, A) share one timer."""
    return (a, b) if a <= b else (b, a)


# Nayi topology load ya network stop hone par sab pending 6s silence timers aur purane alerts clear karta hai.
def _cancel_all_silence_tasks() -> None:
    """Cancel all pending silence countdown timers and clear old alerts."""
    for task in list(_silence_tasks.values()):
        if not task.done():
            task.cancel()
    _silence_tasks.clear()
    _silence_pending.clear()
    _silence_alerts.clear()


# Har outgoing state snapshot ke saath live silence countdown (remaining seconds) aur recent alerts attach karta hai.
def _attach_ui_meta(state: dict) -> dict:
    """Attach silence-detection UI state onto any state snapshot without mutating core dicts."""
    # Monotonic clock se har pending silenced link ka bacha hua waqt calculate karte hain.
    now = time.monotonic()
    pending = []
    for (a, b), started in list(_silence_pending.items()):
        rem = max(0.0, _silence_timeout - (now - started))
        pending.append({"a": a, "b": b, "remaining": round(rem, 2), "timeout": _silence_timeout})
    # Browser UI ke banner aur checkbox ke liye silence metadata state dict mein jod dete hain.
    state["silence_mode"] = _silence_mode
    state["silence_timeout"] = _silence_timeout
    state["silence_pending"] = pending
    state["silence_alerts"] = list(_silence_alerts[-5:])
    return state


# Tests ya external callers ko main asyncio loop manually set karne deta hai.
def set_main_loop(loop: Optional[asyncio.AbstractEventLoop]) -> None:
    """Explicitly sets main event loop (useful in test setups)."""
    global _main_loop
    _main_loop = loop


# Active in-memory Network object return karta hai; agar simulation start nahi hui to RuntimeError deta hai.
def get_net() -> Network:
    """Returns active in-memory network instance or raises RuntimeError."""
    if _net is None:
        raise RuntimeError("Simulation not started")
    return _net


# External launcher/CLI se chala hua UDP NetworkLauncherController is web server ke saath attach karta hai.
def set_controller(controller: Optional[NetworkLauncherController]) -> None:
    """Sets an active UDP network controller."""
    global _controller
    _controller = controller


# Currently attached UDP controller return karta hai (ya None agar attach na ho).
def get_controller() -> Optional[NetworkLauncherController]:
    """Returns active UDP network controller if set."""
    return _controller


# Sab known UDP router ports par QUERY_TABLE bhej kar unki routing tables aur dropped links collect karta hai.
def query_router_tables_udp(
    router_ports: Dict[str, int],
    host: str = "127.0.0.1",
    timeout: float = 0.4,
) -> Tuple[Dict[str, dict], Dict[str, list[str]]]:
    """Queries router processes via UDP QUERY_TABLE."""
    # IPv4 UDP socket banate hain aur Windows ka ICMP connection-reset error suppress karte hain.
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except Exception:
            pass
    # Sab routers ko bhejne ke liye JSON CONTROL QUERY_TABLE packet encode karke fire karte hain.
    req = json.dumps({"type": "CONTROL", "action": "QUERY_TABLE"}).encode("utf-8")
    for port in router_ports.values():
        try:
            sock.sendto(req, (host, port))
        except Exception:
            pass

    # Replies store karne ke liye dicts aur total wait ke liye shared deadline set karte hain.
    tables: Dict[str, dict] = {}
    dropped_links_map: Dict[str, list[str]] = {}
    deadline = time.time() + timeout
    # Jab tak sab routers jawab na dein ya timeout poora na ho, UDP datagrams parhte rehte hain.
    while len(tables) < len(router_ports) and time.time() < deadline:
        rem = max(0.01, deadline - time.time())
        sock.settimeout(rem)
        try:
            data, _ = sock.recvfrom(65535)
        except (socket.timeout, TimeoutError):
            break
        except (ConnectionResetError, ConnectionRefusedError):
            continue
        except OSError:
            break
        # Aane wale bytes ko JSON mein parse karke TABLE_RESPONSE se table aur dropped_links nikalte hain.
        try:
            msg = json.loads(data.decode("utf-8"))
        except Exception:
            continue
        if msg.get("type") == "TABLE_RESPONSE":
            r_name = msg.get("router")
            if r_name:
                tables[r_name] = msg.get("table", {})
                dropped_links_map[r_name] = msg.get("dropped_links", [])
    # Socket close karke dono maps return kar dete hain.
    sock.close()
    return tables, dropped_links_map


# Alag terminal se chalaye gaye external UDP routers ko default ports (10001..10006) par auto-discover karta hai.
def discover_external_udp_routers(
    host: str = "127.0.0.1",
    base_port: int = 10001,
    count: int = 6,
    timeout: float = 0.35,
) -> Tuple[Dict[str, dict], Dict[str, list[str]], Dict[str, int]]:
    """Probes default UDP ports (10001..10006) for active router processes."""
    # UDP probe socket banate hain aur Windows ICMP reset error off karte hain.
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except Exception:
            pass
    # Humein router names pehle se nahi pata, isliye base_port se count tak har port par QUERY_TABLE bhejte hain.
    req = json.dumps({"type": "CONTROL", "action": "QUERY_TABLE"}).encode("utf-8")
    for p in range(base_port, base_port + count):
        try:
            sock.sendto(req, (host, p))
        except Exception:
            pass
    # Jo routers zinda honge woh reply karenge; unka naam, table, dropped_links aur source port save kar lenge.
    tables: Dict[str, dict] = {}
    dropped_links_map: Dict[str, list[str]] = {}
    ports_map: Dict[str, int] = {}
    deadline = time.time() + timeout
    while time.time() < deadline:
        rem = max(0.01, deadline - time.time())
        sock.settimeout(rem)
        try:
            # addr[1] se humein reply bhejne wale router ka exact UDP port mil jata hai.
            data, addr = sock.recvfrom(65535)
        except (socket.timeout, TimeoutError):
            break
        except (ConnectionResetError, ConnectionRefusedError):
            continue
        except OSError:
            break
        try:
            msg = json.loads(data.decode("utf-8"))
        except Exception:
            continue
        # Valid TABLE_RESPONSE milne par router ki table, dropped links aur port record kar lete hain.
        if msg.get("type") == "TABLE_RESPONSE":
            r_name = msg.get("router")
            if r_name:
                tables[r_name] = msg.get("table", {})
                dropped_links_map[r_name] = msg.get("dropped_links", [])
                ports_map[r_name] = addr[1]
    # Socket band karke router names ko alphabetical sort kar dete hain taake UI stable rahe.
    sock.close()
    sorted_tables = {r: tables[r] for r in sorted(tables)}
    return sorted_tables, dropped_links_map, ports_map


# External UDP routers ke names ko sample topologies se match karke original link edges aur costs guess karta hai.
def _infer_topology_links(router_names: set[str]) -> Optional[dict]:
    """Matches discovered router names against known sample topologies for link metadata."""
    # Har sample topology file check karte hain; jahan router set exact match kare uske links return kar dete hain.
    for entry in SAMPLE_TOPOLOGIES.values():
        try:
            topo = load_topology(entry["path"])
            if set(topo.routers) == router_names:
                return topo.links
        except Exception:
            continue
    # Match na mile to None return hota hai aur assemble_udp_state tables se edges infer kar leta hai.
    return None


# External UDP routers ko one-way CONTROL ya DATA JSON datagram bhejne ka helper function.
def _send_udp_control(host: str, port: int, payload: dict) -> None:
    """Sends a one-way UDP CONTROL datagram to a router port."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except Exception:
            pass
    try:
        # Payload dict ko UTF-8 JSON bytes mein convert karke UDP par bhejte hain.
        sock.sendto(json.dumps(payload).encode("utf-8"), (host, port))
    finally:
        sock.close()


# UDP routers se aayi raw tables ko wahi standard JSON snapshot format deta hai jo browser UI expect karta hai.
def assemble_udp_state(
    tables: Dict[str, dict],
    dropped_links_map: Dict[str, list[str]],
    topology_links: Optional[Dict[Tuple[str, str], int]] = None,
    split_horizon: bool = False,
    poison_reverse: bool = False,
    running: bool = True,
) -> dict:
    """Assembles a UI-compatible state snapshot from UDP router responses."""
    # Graph draw karne ke liye `links` list aur kati hui links ke liye `down_links` list banate hain.
    links = []
    down_links = []
    # Agar topology_links pata hon to wahi exact edges aur costs use karte hain.
    if topology_links:
        for edge, cost in topology_links.items():
            a, b = sorted(edge)
            # Agar dono mein se kisi bhi aik router ne link drop ki hai to link ko DOWN mark karte hain.
            is_down = (b in dropped_links_map.get(a, [])) or (a in dropped_links_map.get(b, []))
            links.append({"a": a, "b": b, "cost": cost, "up": not is_down})
            if is_down:
                down_links.append(f"{a}-{b}")
    # Warna routing tables ke entries se edges infer karte hain (duplicate edges se bachne ke liye seen_edges).
    else:
        seen_edges = set()
        for r_name, tbl in tables.items():
            for dest, row in tbl.items():
                if dest != r_name:
                    edge = tuple(sorted([r_name, dest]))
                    if edge not in seen_edges:
                        seen_edges.add(edge)
                        a, b = edge
                        is_down = (b in dropped_links_map.get(a, [])) or (a in dropped_links_map.get(b, []))
                        # Agar cost INF ya >= 16 ho to graph draw karne ke liye placeholder cost 1 rakhte hain.
                        cost = row.get("cost", 1)
                        if isinstance(cost, str) or cost >= 16:
                            cost = 1
                        links.append({"a": a, "b": b, "cost": cost, "up": not is_down})
                        if is_down:
                            down_links.append(f"{a}-{b}")

    # Browser ke app.js ke mutabiq complete UI state dictionary return karte hain.
    return {
        "running": running,
        "split_horizon": split_horizon,
        "poison_reverse": poison_reverse,
        "message_count": 0,
        "routers": tables,
        "links": links,
        "down_links": down_links,
        "events": [],
    }


# Priority order mein current network state nikalta hai: (1) UDP controller -> (2) Manual sim -> (3) External UDP -> (4) Fallback sim.
def get_state() -> dict:
    """Returns the current state snapshot in either simulation or UDP controller mode."""
    # Priority 1: Agar attached UDP NetworkLauncherController chal raha hai to uske sab routers ko UDP query karo.
    if _controller is not None and _controller.is_running():
        tables, dropped = query_router_tables_udp(
            _controller.router_ports,
            host=_controller.host,
            timeout=0.4,
        )
        # UDP replies ko UI format mein assemble karke silence metadata attach kar dete hain.
        return _attach_ui_meta(assemble_udp_state(
            tables={r: tables[r] for r in sorted(tables)},
            dropped_links_map=dropped,
            topology_links=_controller.topology.links if hasattr(_controller, "topology") else None,
            split_horizon=getattr(_controller, "split_horizon", False),
            poison_reverse=getattr(_controller, "poison_reverse", False),
            running=True,
        ))
    # Priority 2: Agar user ne web UI ke buttons se in-memory simulation start ki hai to uska live snapshot lo.
    if _manual_sim_mode and _net is not None and _net.is_running():
        return _attach_ui_meta(_net.snapshot())

    # Priority 3: Bahar terminal se chalaye gaye external UDP routers (10001..10006) ko auto-discover karo.
    tables, dropped, _ = discover_external_udp_routers()
    if tables:
        topo_links = _infer_topology_links(set(tables.keys()))
        return _attach_ui_meta(assemble_udp_state(
            tables=tables,
            dropped_links_map=dropped,
            topology_links=topo_links,
            running=True,
        ))

    # Priority 4: Fallback — agar koi default in-memory simulation maujood hai to usi ka snapshot return karo.
    if _net is not None:
        return _attach_ui_meta(_net.snapshot())

    # Agar kuch bhi nahi chal raha to RuntimeError raise hota hai (API routes isay HTTP 503 banate hain).
    raise RuntimeError("Simulation not started")


# Fresh state snapshot nikal kar sab connected browser WebSockets ko live push karta hai.
async def broadcast_state() -> None:
    # get_state() mein blocking UDP calls ho sakti hain isliye usay worker thread mein chalate hain.
    try:
        state = await asyncio.to_thread(get_state)
    except RuntimeError:
        return
    # JSON message wrap karke har active WebSocket client ko bhejte hain; toote hue sockets remove kar dete hain.
    payload = json.dumps({"type": "state", "data": state})
    dead: list[WebSocket] = []
    for ws in list(_ws_clients):
        try:
            await ws.send_text(payload)
        except Exception:  # noqa: BLE001
            dead.append(ws)
    for ws in dead:
        _ws_clients.discard(ws)


# In-memory simulation ke worker thread se aane wale events par safely main asyncio loop mein broadcast schedule karta hai.
def _on_sim_event(_ev) -> None:
    """Schedule a broadcast from the sim thread onto the captured asyncio loop."""
    global _main_loop
    if _main_loop is not None and _main_loop.is_running():
        asyncio.run_coroutine_threadsafe(broadcast_state(), _main_loop)


# Active in-memory simulation, CTI stepper aur silence countdown tasks ko event loop block kiye baghair band karta hai.
async def stop_network() -> None:
    """Safely stop in-memory simulation network without blocking the event loop."""
    # Pehle background UI tasks (CTI demo aur silence timers) cancel karte hain.
    _cancel_cti_task()
    _cancel_all_silence_tasks()
    global _net
    if _net is not None:
        # Global reference clear karke blocking net.stop() ko worker thread mein await karte hain.
        net = _net
        _net = None
        await asyncio.to_thread(net.stop)


# Nayi topology load karke in-memory DV simulation start (ya restart) karta hai aur browsers ko update push karta hai.
async def start_network(topo_key: str = "default", custom_path: Optional[str] = None) -> dict:
    global _net, _current_topo_key

    # Async lock ensure karta hai ke do concurrent requests aik saath simulation start/stop na karein.
    async with _net_lock:
        # Purane CTI/silence tasks aur purani simulation ko cleanly band karte hain.
        _cancel_cti_task()
        _cancel_all_silence_tasks()
        if _net is not None:
            await stop_network()

        # Agar custom file path diya ho to woh use karo, warna built-in SAMPLE_TOPOLOGIES se file path nikalo.
        if custom_path:
            path = Path(custom_path)
            _current_topo_key = "custom"
        else:
            if topo_key not in SAMPLE_TOPOLOGIES:
                raise ValueError(f"Unknown topology key: {topo_key}")
            path = SAMPLE_TOPOLOGIES[topo_key]["path"]
            _current_topo_key = topo_key

        # Topology file parse karke fast 0.4s advertise interval ke sath naya Network banate hain (demo tez converge ho).
        topo = load_topology(path)
        net = Network(
            topo,
            advertise_interval=0.4,
            split_horizon=False,
            poison_reverse=False,
            log=lambda _m: None,
        )
        # Har routing event par live WebSocket broadcast attach karke network start kar dete hain.
        net.on_event(lambda ev: _on_sim_event(ev))
        net.start()
        _net = net

    # Routers ko initial startup ka 0.3s waqt de kar fresh state sab browsers ko bhej dete hain.
    await asyncio.sleep(0.3)
    await broadcast_state()
    return {"ok": True, "topology": _current_topo_key, "summary": topo.summary()}


# FastAPI startup hook: event loop capture karta hai aur agar external UDP routers na hon to default sim chala deta hai.
@app.on_event("startup")
async def _startup() -> None:
    global _main_loop, _manual_sim_mode
    _main_loop = asyncio.get_running_loop()
    _manual_sim_mode = False
    # Check karte hain ke kahin terminal mein pehle se UDP routers to nahi chal rahe; warna default mesh start karo.
    ext_tables, _, _ = await asyncio.to_thread(discover_external_udp_routers)
    if not ext_tables:
        await start_network("default")


# FastAPI shutdown hook: server band hote waqt in-memory simulation aur attached UDP controller dono ko stop karta hai.
@app.on_event("shutdown")
async def _shutdown() -> None:
    await stop_network()
    global _controller
    if _controller is not None:
        controller = _controller
        _controller = None
        await asyncio.to_thread(controller.stop)


# GET / -> Browser ko main single-page visualizer HTML file (`web/static/index.html`) serve karta hai.
@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


# GET /api/state -> Initial page load ya polling ke liye current network state JSON return karta hai.
@app.get("/api/state")
async def api_state() -> JSONResponse:
    try:
        return JSONResponse(get_state())
    except RuntimeError as exc:
        return JSONResponse({"error": str(exc)}, status_code=503)


# GET /api/topologies -> Dropdown ke liye available sample topologies aur currently active topology batata hai.
@app.get("/api/topologies")
async def api_topologies() -> JSONResponse:
    return JSONResponse(
        {
            "current": _current_topo_key,
            "samples": {
                k: {"label": v["label"]} for k, v in SAMPLE_TOPOLOGIES.items()
            },
        }
    )


# POST /api/load -> User ki select ki hui topology load karke in-memory simulation ko manual mode mein start karta hai.
@app.post("/api/load")
async def api_load(body: dict) -> JSONResponse:
    global _manual_sim_mode
    key = body.get("topology", "default")
    custom = body.get("path")
    try:
        # Manual sim mode ON karke nayi topology launch karte hain.
        _manual_sim_mode = True
        result = await start_network(key, custom)
        return JSONResponse(result)
    except Exception as exc:  # noqa: BLE001
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)


# Externally launched UDP routers ke dono endpoints (a aur b) ko DROP_LINK ya RESTORE_LINK bhejta hai.
def _send_external_link_control(action: str, a: str, b: str, ports: Dict[str, int]) -> None:
    """Sends DROP_LINK or RESTORE_LINK to both external UDP router endpoints."""
    _send_udp_control("127.0.0.1", ports[a], {"type": "CONTROL", "action": action, "neighbor": b, "target": b, "endpoint": b})
    _send_udp_control("127.0.0.1", ports[b], {"type": "CONTROL", "action": action, "neighbor": a, "target": a, "endpoint": a})


# 6-second Silence Detection countdown chalata hai: har 0.25s UI update karta hai aur timeout par link invalidate + alert deta hai.
async def _run_silence_countdown(a: str, b: str, net_ref: Optional[Network], is_udp: bool) -> None:
    """Wait _silence_timeout seconds, emit yellow silence alert, and invalidate in sim mode."""
    # Canonical link key par start timestamp record karte hain taake _attach_ui_meta remaining time bhej sake.
    key = _link_key(a, b)
    _silence_pending[key] = time.monotonic()
    try:
        # Deadline poori hone tak har 0.25s browser ko live countdown push karte rehte hain.
        deadline = time.monotonic() + _silence_timeout
        while time.monotonic() < deadline:
            await broadcast_state()
            await asyncio.sleep(min(0.25, max(0.02, deadline - time.monotonic())))
        # Timeout poora ho gaya: pending se hatao, aur simulator mode mein ab asli link fail + log karo.
        _silence_pending.pop(key, None)
        if not is_udp and net_ref is not None and _net is net_ref:
            net_ref.fail_link(a, b)
            net_ref.log(
                "silence",
                f"{_silence_timeout:.0f}s silence timeout reached — link {a}–{b} invalidated (INF)",
            )
        # Yellow silence warning banner ke liye alert append karke final state broadcast karte hain.
        _silence_alerts.append(
            {
                "a": key[0],
                "b": key[1],
                "message": f"{_silence_timeout:.0f}s silence timeout reached — link {key[0]}–{key[1]} invalidated",
                "at": time.time(),
            }
        )
        await broadcast_state()
    # Agar countdown ke beech mein link restore ho jaye ya topology badle to pending state clean kar dete hain.
    except asyncio.CancelledError:
        if _silence_tasks.get(key) is asyncio.current_task():
            _silence_pending.pop(key, None)
        return
    finally:
        if _silence_tasks.get(key) is asyncio.current_task():
            _silence_tasks.pop(key, None)


# POST /api/fail -> Link a-b ko fail karta hai (ya agar Silence Mode ON ho to 6s silence countdown shuru karta hai).
@app.post("/api/fail")
async def api_fail(body: dict) -> JSONResponse:
    a, b = body.get("a"), body.get("b")
    if not a or not b:
        return JSONResponse({"error": "Need a and b"}, status_code=400)
    # Agar is link par koi purana silence timer chal raha tha to usay cancel karke fresh start karte hain.
    key = _link_key(a, b)
    old_task = _silence_tasks.pop(key, None)
    if old_task is not None and not old_task.done():
        old_task.cancel()
    # Priority 1: Attached UDP controller ko DROP_LINK bhejo (aur silence mode ON ho to visual countdown chalao).
    if _controller is not None and _controller.is_running():
        _controller.fail_link(a, b)
        if _silence_mode:
            _silence_tasks[key] = asyncio.create_task(_run_silence_countdown(a, b, None, is_udp=True))
    # Priority 2: Manual in-memory simulation mein silence mode par 6s wait karo, warna foran link fail karo.
    elif _manual_sim_mode and _net is not None:
        if _silence_mode:
            _net.log("silence", f"Silence started on {a}–{b} — waiting {_silence_timeout:.1f}s timeout")
            _silence_tasks[key] = asyncio.create_task(_run_silence_countdown(a, b, _net, is_udp=False))
        else:
            _net.fail_link(a, b)
    # Priority 3: External UDP routers discover karke DROP_LINK bhejo, warna fallback simulation par fail karo.
    else:
        _, _, ext_ports = await asyncio.to_thread(discover_external_udp_routers)
        if ext_ports and a in ext_ports and b in ext_ports:
            _send_external_link_control("DROP_LINK", a, b, ext_ports)
            if _silence_mode:
                _silence_tasks[key] = asyncio.create_task(_run_silence_countdown(a, b, None, is_udp=True))
        elif _net is not None:
            if _silence_mode:
                _net.log("silence", f"Silence started on {a}–{b} — waiting {_silence_timeout:.1f}s timeout")
                _silence_tasks[key] = asyncio.create_task(_run_silence_countdown(a, b, _net, is_udp=False))
            else:
                _net.fail_link(a, b)
        else:
            return JSONResponse({"error": "No simulation or controller running"}, status_code=503)
    # Naya state sab connected browsers ko push karke OK return karte hain.
    await broadcast_state()
    return JSONResponse({"ok": True})


# POST /api/restore -> Kati hui link a-b ko wapis UP karta hai aur uske silence timers/alerts clear kar deta hai.
@app.post("/api/restore")
async def api_restore(body: dict) -> JSONResponse:
    a, b = body.get("a"), body.get("b")
    if not a or not b:
        return JSONResponse({"error": "Need a and b"}, status_code=400)
    # Is link ka koi active silence countdown ya purana timeout alert ho to foran saaf kar dete hain.
    key = _link_key(a, b)
    old_task = _silence_tasks.pop(key, None)
    if old_task is not None and not old_task.done():
        old_task.cancel()
    _silence_pending.pop(key, None)
    _silence_alerts[:] = [x for x in _silence_alerts if _link_key(x["a"], x["b"]) != key]
    # Active backend (UDP controller / manual sim / external UDP / fallback sim) par link restore karte hain.
    if _controller is not None and _controller.is_running():
        _controller.restore_link(a, b)
    elif _manual_sim_mode and _net is not None:
        _net.restore_link(a, b)
    else:
        _, _, ext_ports = await asyncio.to_thread(discover_external_udp_routers)
        if ext_ports and a in ext_ports and b in ext_ports:
            _send_external_link_control("RESTORE_LINK", a, b, ext_ports)
        elif _net is not None:
            _net.restore_link(a, b)
        else:
            return JSONResponse({"error": "No simulation or controller running"}, status_code=503)
    await broadcast_state()
    return JSONResponse({"ok": True})


# POST /api/cost -> Live Costs API: kisi bhi link ka cost memory mein update karta hai (.txt topology file ko nahi chherta).
@app.post("/api/cost")
async def api_cost(body: dict) -> JSONResponse:
    """Update a link's cost live in memory (never edits .txt topology files)."""
    # Inputs validate karte hain: cost 1 se 15 (INF - 1) ke darmiyan valid integer hona chahiye.
    a, b = body.get("a"), body.get("b")
    try:
        cost = int(body.get("cost"))
    except (TypeError, ValueError):
        return JSONResponse({"error": "Cost must be a positive integer"}, status_code=400)
    if not a or not b or cost <= 0 or cost >= INF:
        return JSONResponse({"error": f"Need valid a, b and cost in 1..{INF - 1}"}, status_code=400)

    # Active backend (UDP controller / manual sim / external UDP SET_COST / fallback sim) par naya cost apply karte hain.
    if _controller is not None and _controller.is_running():
        _controller.set_link_cost(a, b, cost)
    elif _manual_sim_mode and _net is not None:
        _net.set_link_cost(a, b, cost)
    else:
        _, _, ext_ports = await asyncio.to_thread(discover_external_udp_routers)
        if ext_ports and a in ext_ports and b in ext_ports:
            _send_udp_control("127.0.0.1", ext_ports[a], {"type": "CONTROL", "action": "SET_COST", "neighbor": b, "target": b, "endpoint": b, "cost": cost})
            _send_udp_control("127.0.0.1", ext_ports[b], {"type": "CONTROL", "action": "SET_COST", "neighbor": a, "target": a, "endpoint": a, "cost": cost})
        elif _net is not None:
            _net.set_link_cost(a, b, cost)
        else:
            return JSONResponse({"error": "No simulation or controller running"}, status_code=503)

    # Updated state sab browsers ko bhej kar confirmation return karte hain.
    await broadcast_state()
    return JSONResponse({"ok": True, "a": a, "b": b, "cost": cost})


# Live routing tables ko follow karke src se dst tak hop-by-hop path trace karta hai (loop ya unreachable bhi pakarta hai).
def _trace_hops_from_tables(routers: Dict[str, dict], src: str, dst: str) -> dict:
    """Walk current routing tables hop-by-hop from src to dst."""
    # Basic checks: dono routers exist karte hon, aur agar src == dst ho to cost 0 par direct return.
    if src not in routers or dst not in routers:
        return {"reachable": False, "hops": [], "cost": "INF", "summary": f"Unknown router ({src} or {dst})"}
    if src == dst:
        return {"reachable": True, "hops": [src], "cost": 0, "summary": f"{src} (cost 0)"}

    # Source ki table se total advertised cost lete hain aur current router se dst tak next_hop walk shuru karte hain.
    src_entry = routers[src].get(dst, {})
    total_cost = src_entry.get("cost", "INF")
    hops = [src]
    cur = src
    seen = {src}
    while cur != dst:
        row = routers.get(cur, {}).get(dst)
        # Agar entry missing, INF ya next_hop None ho to rasta band (Unreachable) hai.
        if not row or row.get("cost") in ("INF", INF) or not row.get("next_hop"):
            return {"reachable": False, "hops": hops, "cost": "INF", "summary": f"Unreachable from {cur}"}
        nxt = row["next_hop"]
        # Agar koi router dobara visit ho jaye ya hops > INF hon to routing loop detect ho gaya!
        if nxt in seen or len(hops) > INF:
            return {"reachable": False, "hops": hops + [nxt], "cost": "INF", "summary": f"Routing loop detected at {nxt}"}
        seen.add(nxt)
        hops.append(nxt)
        cur = nxt
    # Destination mil gayi: complete hop list, cost aur human-readable arrow summary return karte hain.
    return {
        "reachable": True,
        "hops": hops,
        "cost": total_cost,
        "summary": f"{' → '.join(hops)} (cost {total_cost})",
    }


# POST /api/path -> Path tracing API: bina DATA packet bheje live routing tables se src -> dst path dikhata hai.
@app.post("/api/path")
async def api_path(body: dict) -> JSONResponse:
    """Trace the current hop-by-hop path from src to dst using live routing tables."""
    src, dst = body.get("src"), body.get("dst")
    if not src or not dst:
        return JSONResponse({"error": "Need src and dst"}, status_code=400)
    try:
        state = get_state()
    except RuntimeError as exc:
        return JSONResponse({"error": str(exc)}, status_code=503)
    # Current state ke routers dict par hop-by-hop trace chala kar result return karte hain.
    res = _trace_hops_from_tables(state.get("routers", {}), src, dst)
    return JSONResponse({"ok": True, **res})


# POST /api/send -> DATA packet forwarding API: src se dst tak application packet bhej kar uska hop-by-hop result deta hai.
@app.post("/api/send")
async def api_send(body: dict) -> JSONResponse:
    """Send a DATA packet from src to dst and return its hop-by-hop forwarding outcome."""
    global _web_pkt_seq
    # Request body se src, dst, payload aur hop_limit (TTL, default 16) safely parse karte hain.
    src, dst = body.get("src"), body.get("dst")
    payload = str(body.get("payload", "Hello from Web UI"))
    try:
        hop_limit = max(1, int(body.get("hop_limit", 16)))
    except (TypeError, ValueError):
        hop_limit = 16
    if not src or not dst:
        return JSONResponse({"error": "Need src and dst"}, status_code=400)

    # Har UI DATA packet ko unique ID (ui-pkt-1, ui-pkt-2, ...) assign karte hain.
    _web_pkt_seq += 1
    packet_id = f"ui-pkt-{_web_pkt_seq}"

    # Mode 1: Agar UDP controller active hai to asli UDP DATA packet inject karke live tables se hops trace karo.
    if _controller is not None and _controller.is_running():
        pid = _controller.send_data(src, dst, payload, hop_limit=hop_limit)
        state = get_state()
        trace = _trace_hops_from_tables(state.get("routers", {}), src, dst)
        return JSONResponse(
            {
                "ok": True,
                "packet_id": pid,
                "status": "DELIVERED" if trace["reachable"] else "DROPPED_UNREACHABLE",
                "hops": trace["hops"],
                "reason": trace["summary"],
            }
        )

    # Current state snapshot le kar verify karte hain ke src aur dst dono valid routers hain.
    try:
        state = get_state()
    except RuntimeError as exc:
        return JSONResponse({"error": str(exc)}, status_code=503)

    routers_snap = state.get("routers", {})
    if src not in routers_snap or dst not in routers_snap:
        return JSONResponse({"error": f"Unknown router {src} or {dst}"}, status_code=400)

    # Mode 2: Agar external UDP routers chal rahe hain to source router ke UDP port par DATA packet bhej do.
    if not _manual_sim_mode and _net is None:
        _, _, ext_ports = await asyncio.to_thread(discover_external_udp_routers)
        if ext_ports and src in ext_ports:
            pkt_dict = {
                "src": src,
                "dst": dst,
                "packet_id": packet_id,
                "hop_limit": hop_limit,
                "payload": payload,
                "hops": [],
            }
            _send_udp_control("127.0.0.1", ext_ports[src], {"type": "DATA", "sender": src, "packet": pkt_dict, **pkt_dict})
            trace = _trace_hops_from_tables(routers_snap, src, dst)
            return JSONResponse(
                {
                    "ok": True,
                    "packet_id": packet_id,
                    "status": "DELIVERED" if trace["reachable"] else "DROPPED_UNREACHABLE",
                    "hops": trace["hops"],
                    "reason": trace["summary"],
                }
            )

    # Mode 3 (In-memory simulation): DataPacket bana kar har hop par forward_data_packet() chalate hain.
    pkt = DataPacket(src=src, dst=dst, packet_id=packet_id, hop_limit=hop_limit, payload=payload, hops=[])
    cur = src
    result = None
    for _ in range(hop_limit + 2):
        # Current router ki JSON table ko RouteEntry objects mein convert karke forwarding decision lete hain.
        table_entries = {
            d: RouteEntry(
                next_hop=row.get("next_hop"),
                cost=INF if row.get("cost") in ("INF", None) else int(row["cost"]),
            )
            for d, row in routers_snap.get(cur, {}).items()
        }
        result = forward_data_packet(pkt, current_router=cur, routing_table=table_entries)
        if result.status != "FORWARD":
            break
        cur = result.next_hop

    # Forwarding outcome event log mein likh kar browsers ko update push karte hain aur final status return karte hain.
    if _net is not None and result is not None:
        _net.log("data", f"DATA {packet_id} ({src}→{dst}): {result.status} via {' → '.join(pkt.hops)}")
        await broadcast_state()

    return JSONResponse(
        {
            "ok": True,
            "packet_id": packet_id,
            "status": result.status if result else "DROPPED_UNREACHABLE",
            "hops": pkt.hops,
            "reason": result.reason if result else "",
        }
    )


# POST /api/config -> Split Horizon, Poison Reverse aur 6s Silence Detection toggles ko live update karta hai.
@app.post("/api/config")
async def api_config(body: dict) -> JSONResponse:
    global _silence_mode, _silence_timeout
    # Silence mode toggle aur optional timeout duration (minimum 0.05s) update karte hain.
    if "silence_mode" in body:
        _silence_mode = bool(body["silence_mode"])
    if "silence_timeout" in body:
        try:
            _silence_timeout = max(0.05, float(body["silence_timeout"]))
        except (TypeError, ValueError):
            pass
    # Agar UDP controller ya in-memory simulation active hai to split_horizon / poison_reverse flags apply karte hain.
    if _controller is not None and _controller.is_running():
        if "split_horizon" in body:
            _controller.split_horizon = bool(body["split_horizon"])
        if "poison_reverse" in body:
            _controller.poison_reverse = bool(body["poison_reverse"])
    elif _net is not None:
        if "split_horizon" in body:
            _net.set_split_horizon(bool(body["split_horizon"]))
        if "poison_reverse" in body:
            _net.set_poison_reverse(bool(body["poison_reverse"]))
    elif "silence_mode" not in body and "silence_timeout" not in body:
        return JSONResponse({"error": "No simulation running"}, status_code=503)
    # Sab browsers ko nayi config broadcast karke updated state return kar dete hain.
    await broadcast_state()
    return JSONResponse({"ok": True, "state": get_state()})


# CTI demo ke liye background router threads ko temporarily pause karta hai (jabke net._running True rehta hai).
def _pause_net_threads(net: Network) -> None:
    """Stop background router worker threads while keeping net._running True for UI snapshots."""
    net._stop.set()
    for t in list(net._threads):
        t.join(timeout=2.0)
    net._threads.clear()


# CTI demo khatam hone ke baad wahi Network instance par background router threads dobara chala deta hai.
def _resume_net_threads(net: Network) -> None:
    """Restart background router worker threads on an existing Network instance."""
    if not net._running or net._threads:
        return
    net._stop.clear()
    for name in sorted(net.routers):
        t = threading.Thread(
            target=net._router_loop,
            args=(name,),
            name=f"router-{name}",
            daemon=True,
        )
        t.start()
        net._threads.append(t)


# A <-> B ke beech baari-baari deterministic adverts bhejta hai taake browser mein CTI (2 -> 3 -> 4 -> ... -> INF) live dikhe.
async def _step_cti_loop(net: Network, step_delay: float) -> None:
    """Deterministically step A <-> B count-to-infinity bounces so the browser shows each cost."""
    pairs = [("A", "B"), ("B", "A")]
    try:
        # Har step par alternating sender -> receiver (A->B phir B->A) ka advert bhej kar cost barhte hue dikhate hain.
        for step in range(40):
            if _net is not net:
                return
            sender, receiver = pairs[step % 2]
            with net._lock:
                vector = net.routers[sender].build_advertisement(
                    receiver,
                    split_horizon=net.split_horizon,
                    poison_reverse=net.poison_reverse,
                )
                net.message_count += 1
            # Receiver ki table update karke A->C aur B->C ke naye costs log aur broadcast karte hain.
            changed = net.routers[receiver].update_from_advertisement(sender, vector)
            a_cost = net.route_cost("A", "C")
            b_cost = net.route_cost("B", "C")
            a_s = "INF" if a_cost >= INF else str(a_cost)
            b_s = "INF" if b_cost >= INF else str(b_cost)
            if changed:
                net.log(
                    "update",
                    f"{receiver} updated from {sender} — A→C={a_s}, B→C={b_s}",
                )
                await broadcast_state()
            # Jaise hi dono routers C ko INF mark kar dein, count-to-infinity complete — loop rok do.
            if a_cost >= INF and b_cost >= INF:
                break
            if step_delay > 0:
                await asyncio.sleep(step_delay)
    except asyncio.CancelledError:
        return
    # Demo khatam ya cancel hone par agar wahi network active hai to background threads dobara resume kar dete hain.
    finally:
        if _net is net:
            await asyncio.to_thread(_resume_net_threads, net)
            await broadcast_state()


# POST /api/demo/count-to-infinity -> One-click CTI viva demo: A-B-C load karo, converge karo, phir B-C fail karo.
@app.post("/api/demo/count-to-infinity")
async def api_demo_cti(body: dict) -> JSONResponse:
    """One-click: load A-B-C, converge, fail B-C, with or without PR."""
    global _manual_sim_mode, _cti_task
    # Purana CTI stepper band karke manual mode aur request options (with_fix, step_delay) parhte hain.
    _cancel_cti_task()
    _manual_sim_mode = True
    with_fix = bool(body.get("with_fix", False))
    try:
        step_delay = max(0.0, float(body.get("step_delay", 0.55)))
    except (TypeError, ValueError):
        step_delay = 0.55
    # 3-router line (A-B-C) start karke Poison Reverse set karte hain aur pehle initial convergence ka wait karte hain.
    await start_network("count_to_infinity")
    net = get_net()
    net.set_poison_reverse(with_fix)
    await asyncio.to_thread(net.wait_until_converged, 0.8, 15)
    await broadcast_state()
    if step_delay > 0:
        await asyncio.sleep(min(0.4, step_delay))
    # Poison Reverse ON ho to 1 step mein loop ruk jata hai; OFF ho to threads pause karke slow step-by-step CTI dikhate hain.
    if with_fix:
        net.fail_link("B", "C", triggered_advertise=True)
        await broadcast_state()
    else:
        await asyncio.to_thread(_pause_net_threads, net)
        net.fail_link("B", "C", triggered_advertise=False)
        await broadcast_state()
        _cti_task = asyncio.create_task(_step_cti_loop(net, step_delay))
    return JSONResponse(
        {
            "ok": True,
            "with_fix": with_fix,
            "message": (
                "Failed B–C with poison reverse ON — loop stopped in 1 step"
                if with_fix
                else "Failed B–C with poison reverse OFF — watch costs climb to INF"
            ),
        }
    )


# POST /api/demo/failure-recovery -> One-click demo: default 6-router mesh converge karke A-B link todta hai.
@app.post("/api/demo/failure-recovery")
async def api_demo_failure() -> JSONResponse:
    """One-click: default mesh, fail A-B, wait, restore A-B."""
    global _manual_sim_mode
    _manual_sim_mode = True
    # Default mesh start karo, converge hone do, aur phir A-B fail karke browsers ko live rerouting dikhao.
    await start_network("default")
    net = get_net()
    await asyncio.to_thread(net.wait_until_converged, 1.0, 20)
    await broadcast_state()
    net.fail_link("A", "B")
    await broadcast_state()
    return JSONResponse(
        {
            "ok": True,
            "message": "Failed A–B on default mesh. Watch tables, then Restore A–B.",
        }
    )


# WebSocket endpoint (/ws): Browser yahan persistent connection kholta hai taake server live state push kar sake.
@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    # Handshake accept karke is browser client ko _ws_clients set mein register kar lete hain.
    await ws.accept()
    _ws_clients.add(ws)
    try:
        # Connect hote hi foran current state snapshot bhej dete hain taake page khali na dikhe.
        try:
            state = get_state()
            await ws.send_text(json.dumps({"type": "state", "data": state}))
        except RuntimeError:
            pass
        # Lagatar browser ke messages (ping ya manual refresh) sunte rehte hain jab tak tab band na ho.
        while True:
            raw = await ws.receive_text()
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue
            # Keep-alive ping par pong bhejte hain, aur refresh request par fresh state snapshot.
            if msg.get("type") == "ping":
                await ws.send_text(json.dumps({"type": "pong"}))
            elif msg.get("type") == "refresh":
                try:
                    state = get_state()
                    await ws.send_text(json.dumps({"type": "state", "data": state}))
                except RuntimeError:
                    pass
    except WebSocketDisconnect:
        pass
    # Connection tootne par hamesha client ko _ws_clients se remove kar dete hain.
    finally:
        _ws_clients.discard(ws)


# Background ticker: har 0.7 seconds par sab connected browsers ko fresh state push karta rehta hai (UDP mode ke liye zaroori).
async def _ticker() -> None:
    while True:
        await asyncio.sleep(0.7)
        if _ws_clients:
            await broadcast_state()


# Server startup par _ticker() coroutine ko background task ke taur par launch karta hai.
@app.on_event("startup")
async def _start_ticker() -> None:
    asyncio.create_task(_ticker())


# Terminal se `python -m web.server` chalane ka entry point (default http://127.0.0.1:8765).
def main() -> None:
    # Command-line se --host aur --port options parse karte hain.
    parser = argparse.ArgumentParser(description="DV routing live visualizer")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()

    # Uvicorn ASGI server sirf direct launch par import aur start hota hai (reload=False taake sim reset na ho).
    import uvicorn

    uvicorn.run(
        "web.server:app",
        host=args.host,
        port=args.port,
        reload=False,
        log_level="info",
    )


# Sirf direct script execution par main() chalega, import hone par nahi.
if __name__ == "__main__":
    main()
