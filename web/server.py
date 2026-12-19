#!/usr/bin/env python3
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

# Makes type hints plain text (avoids evaluation-order problems).
from __future__ import annotations

# argparse: command-line options (--host, --port).
import argparse
# asyncio: Python's built-in async (cooperative multitasking) support.
import asyncio
# json: convert dicts <-> text for UDP messages and WebSocket messages.
import json
# Path: friendly file-path objects.
from pathlib import Path
# socket: raw UDP sockets used to talk to the routers.
import socket
# sys: used to adjust the module search path below.
import sys
# time: deadlines for UDP replies.
import time
# typing: type hints only; no effect at runtime.
from typing import Dict, List, Optional, Tuple

# FastAPI = the web framework; WebSocket = the live two-way connection;
# WebSocketDisconnect = error raised when a browser closes its connection.
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
# Response helpers: send a file (the HTML page) or JSON data.
from fastapi.responses import FileResponse, JSONResponse
# StaticFiles serves ordinary files (JS, CSS) from a folder.
from fastapi.staticfiles import StaticFiles

# Project root folder = parent of the `web` folder this file lives in.
ROOT = Path(__file__).resolve().parents[1]
# Put the project root first on the import path so `import dv_routing` works however we are started.
sys.path.insert(0, str(ROOT))

# Network = in-memory simulation; NetworkLauncherController = remote control for UDP router processes;
# load_topology = read a topology text file.  (noqa: E402 silences a lint warning about import position.)
from dv_routing import Network, NetworkLauncherController, load_topology  # noqa: E402

# Folder holding index.html, JS and CSS for the page.
STATIC_DIR = Path(__file__).resolve().parent / "static"
# Folder holding the sample topology text files.
TOPOLOGIES_DIR = ROOT / "topologies"

# Menu of built-in topologies shown in the page's dropdown: key -> label + file path.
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

# Create the web application object; all routes below attach to it.
app = FastAPI(title="DV Routing Visualizer")
# Serve everything in the static folder under the URL prefix /static.
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

# Module-level event loop reference captured at startup
# Module-level event loop reference captured at startup
# The asyncio event loop; simulation threads need it to schedule broadcasts safely.
_main_loop: Optional[asyncio.AbstractEventLoop] = None

# Global simulation handles (single session â€” fine for a viva demo).
# Global simulation handles (single session — fine for a viva demo).
# In-memory simulation currently running (or None).
_net: Optional[Network] = None
# UDP launcher controller attached to this server (or None).
_controller: Optional[NetworkLauncherController] = None
# Async lock so two requests cannot start/stop the network at the same moment.
_net_lock = asyncio.Lock()
# Set of currently connected browsers (WebSockets) to push updates to.
_ws_clients: set[WebSocket] = set()
# Which sample topology is loaded.
_current_topo_key = "default"
# True once the user clicked a button that started the in-memory simulation themselves.
_manual_sim_mode = False


# Tests (or other code) call this to tell us which event loop to use.
def set_main_loop(loop: Optional[asyncio.AbstractEventLoop]) -> None:
    # `global` lets this function assign to the module-level variable.
    """Explicitly sets main event loop (useful in test setups)."""
    global _main_loop
    _main_loop = loop


# Fetch the in-memory network, or complain if none exists.
def get_net() -> Network:
    # `-> Network` is just a type hint.
    """Returns active in-memory network instance or raises RuntimeError."""
    # None means not started yet.
    if _net is None:
        raise RuntimeError("Simulation not started")
    return _net


# Used by the launcher/CLI to hand a UDP controller to the web server.
def set_controller(controller: Optional[NetworkLauncherController]) -> None:
    """Sets an active UDP network controller."""
    global _controller
    _controller = controller


# Simple getter for the attached controller.
def get_controller() -> Optional[NetworkLauncherController]:
    """Returns active UDP network controller if set."""
    return _controller


# Ask every router process for its table over UDP and collect the answers.
def query_router_tables_udp(
    # router_ports maps router name -> UDP port.
    router_ports: Dict[str, int],
    host: str = "127.0.0.1",
    timeout: float = 0.4,
) -> Tuple[Dict[str, dict], Dict[str, list[str]]]:
    # QUERY_TABLE = a control query asking a router: 'send me your routing table'.
    """Queries router processes via UDP QUERY_TABLE."""
    # AF_INET=IPv4, SOCK_DGRAM=UDP.
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # Windows-only workaround so ICMP 'port unreachable' replies do not raise errors on later receives.
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except Exception:
            pass
    # Build the request message as JSON text, encoded to bytes for the network.
    req = json.dumps({"type": "CONTROL", "action": "QUERY_TABLE"}).encode("utf-8")
    # Send it to every router.
    for port in router_ports.values():
        # Failures are ignored: a dead router simply does not answer.
        try:
            sock.sendto(req, (host, port))
        except Exception:
            pass

    # tables: router -> routing table.
    tables: Dict[str, dict] = {}
    # dropped_links_map: router -> neighbours whose link it has been told to drop.
    dropped_links_map: Dict[str, list[str]] = {}
    # Stop waiting for replies after `timeout` seconds in total.
    deadline = time.time() + timeout
    # Loop until every router answered or time is up.
    while len(tables) < len(router_ports) and time.time() < deadline:
        # Time left (at least 10 ms).
        rem = max(0.01, deadline - time.time())
        # Limit how long recvfrom may block.
        sock.settimeout(rem)
        try:
            # Wait for one reply datagram (bytes, sender address).
            data, _ = sock.recvfrom(65535)
        # Timed out: we have everything we will get.
        except (socket.timeout, TimeoutError):
            break
        # A reset from a vanished router: ignore and keep reading.
        except (ConnectionResetError, ConnectionRefusedError):
            continue
        # Other socket error: give up.
        except OSError:
            break
        # Decode reply bytes -> JSON -> dict.
        try:
            msg = json.loads(data.decode("utf-8"))
        # Not valid JSON: ignore.
        except Exception:
            continue
        # Only TABLE_RESPONSE messages are answers to our query.
        if msg.get("type") == "TABLE_RESPONSE":
            # The reply names the router that sent it.
            r_name = msg.get("router")
            if r_name:
                tables[r_name] = msg.get("table", {})
                dropped_links_map[r_name] = msg.get("dropped_links", [])
    # Release the socket.
    sock.close()
    # Return both the tables and which links each router considers dropped.
    return tables, dropped_links_map


# Auto-detect routers started by hand in other terminals (default ports 10001, 10002, ...).
def discover_external_udp_routers(
    host: str = "127.0.0.1",
    base_port: int = 10001,
    count: int = 6,
    timeout: float = 0.35,
) -> Tuple[Dict[str, dict], Dict[str, list[str]], Dict[str, int]]:
    # Returns tables, dropped-link info and a map router -> port.
    """Probes default UDP ports (10001..10006) for active router processes."""
    # Same UDP socket setup as above.
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except Exception:
            pass
    # Same QUERY_TABLE request.
    req = json.dumps({"type": "CONTROL", "action": "QUERY_TABLE"}).encode("utf-8")
    # We do not know router names yet, so probe each port in the default range.
    for p in range(base_port, base_port + count):
        try:
            sock.sendto(req, (host, p))
        except Exception:
            pass
    tables: Dict[str, dict] = {}
    dropped_links_map: Dict[str, list[str]] = {}
    # router -> port that actually replied.
    ports_map: Dict[str, int] = {}
    deadline = time.time() + timeout
    while time.time() < deadline:
        rem = max(0.01, deadline - time.time())
        sock.settimeout(rem)
        try:
            # addr[1] is the sender's UDP port.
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
        if msg.get("type") == "TABLE_RESPONSE":
            r_name = msg.get("router")
            if r_name:
                tables[r_name] = msg.get("table", {})
                dropped_links_map[r_name] = msg.get("dropped_links", [])
                # Remember which port this router answered from.
                ports_map[r_name] = addr[1]
    sock.close()
    # Sort by router name so the UI is stable.
    sorted_tables = {r: tables[r] for r in sorted(tables)}
    return sorted_tables, dropped_links_map, ports_map


def _infer_topology_links(router_names: set[str]) -> Optional[dict]:
    # Guess link costs: find a sample topology with exactly these router names.
    """Matches discovered router names against known sample topologies for link metadata."""
    # Try each built-in topology file.
    for entry in SAMPLE_TOPOLOGIES.values():
        try:
            topo = load_topology(entry["path"])
            # Same set of routers => assume it is the same network.
            if set(topo.routers) == router_names:
                # links = {(routerA, routerB): cost}.
                return topo.links
        # Unreadable topology file: try the next one.
        except Exception:
            continue
    # No match; the UI will infer links from the tables instead.
    return None


def _send_udp_control(host: str, port: int, payload: dict) -> None:
    # Used for DROP_LINK / RESTORE_LINK commands; no reply is expected.
    """Sends a one-way UDP CONTROL datagram to a router port."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except Exception:
            pass
    try:
        # dict -> JSON text -> bytes, sent as a single UDP datagram.
        sock.sendto(json.dumps(payload).encode("utf-8"), (host, port))
    # Always close the socket.
    finally:
        sock.close()


def assemble_udp_state(
    # Convert raw UDP replies into the same JSON shape the browser already understands from the simulation.
    tables: Dict[str, dict],
    dropped_links_map: Dict[str, list[str]],
    topology_links: Optional[Dict[Tuple[str, str], int]] = None,
    split_horizon: bool = False,
    poison_reverse: bool = False,
    running: bool = True,
) -> dict:
    """Assembles a UI-compatible state snapshot from UDP router responses."""
    # `links` = list of edges for drawing; `down_links` = edges currently cut.
    links = []
    down_links = []
    # Preferred: use the known topology for link list and costs.
    if topology_links:
        # Each edge is a pair of router names with a cost.
        for edge, cost in topology_links.items():
            # sorted() gives a consistent order, e.g. ('A','B').
            a, b = sorted(edge)
            # Link is down if EITHER end was told to drop it.
            is_down = (b in dropped_links_map.get(a, [])) or (a in dropped_links_map.get(b, []))
            # One drawable link description for the front-end.
            links.append({"a": a, "b": b, "cost": cost, "up": not is_down})
            if is_down:
                down_links.append(f"{a}-{b}")
    # Otherwise guess edges from routing tables (any table entry other than itself implies a neighbourhood).
    else:
        # Avoid listing the same edge twice.
        seen_edges = set()
        for r_name, tbl in tables.items():
            for dest, row in tbl.items():
                if dest != r_name:
                    # Sort the pair so (A,B) and (B,A) are the same edge.
                    edge = tuple(sorted([r_name, dest]))
                    if edge not in seen_edges:
                        seen_edges.add(edge)
                        a, b = edge
                        is_down = (b in dropped_links_map.get(a, [])) or (a in dropped_links_map.get(b, []))
                        # Cost from the table row (default 1).
                        cost = row.get("cost", 1)
                        # A string (e.g. 'INF') or 16+ means unreachable, so draw it with a placeholder cost 1.
                        if isinstance(cost, str) or cost >= 16:
                            cost = 1
                        links.append({"a": a, "b": b, "cost": cost, "up": not is_down})
                        if is_down:
                            down_links.append(f"{a}-{b}")

    # The final dictionary sent to the browser as the network state.
    return {
        # Is the network running?
        "running": running,
        # Whether the split-horizon option is on.
        "split_horizon": split_horizon,
        # Whether poison reverse is on.
        "poison_reverse": poison_reverse,
        # UDP mode does not count messages here.
        "message_count": 0,
        # Per-router routing tables.
        "routers": tables,
        # Edges to draw.
        "links": links,
        # Names of cut links.
        "down_links": down_links,
        # No event log in UDP mode.
        "events": [],
    }


def get_state() -> dict:
    # Choose the data source in priority order (see module header).
    """Returns the current state snapshot in either simulation or UDP controller mode."""
    # 1) UDP controller attached and alive.
    if _controller is not None and _controller.is_running():
        # Ask every router for its table.
        tables, dropped = query_router_tables_udp(
            _controller.router_ports,
            host=_controller.host,
            timeout=0.4,
        )
        # Sort tables by router name for stable display.
        return assemble_udp_state(
            tables={r: tables[r] for r in sorted(tables)},
            dropped_links_map=dropped,
            # Use the controller's topology for edges if it has one.
            topology_links=_controller.topology.links if hasattr(_controller, "topology") else None,
            # getattr(..., default) safely reads attributes that may be missing.
            split_horizon=getattr(_controller, "split_horizon", False),
            poison_reverse=getattr(_controller, "poison_reverse", False),
            running=True,
        )
    # 2) In-memory simulation started from the page.
    if _manual_sim_mode and _net is not None and _net.is_running():
        # snapshot() returns the simulation's current state as a dict.
        return _net.snapshot()

    # Check external UDP router processes on default ports
    # Check external UDP router processes on default ports
    # 3) Routers started separately: probe the default ports.
    tables, dropped, _ = discover_external_udp_routers()
    # Non-empty = at least one router replied.
    if tables:
        topo_links = _infer_topology_links(set(tables.keys()))
        return assemble_udp_state(
            tables=tables,
            dropped_links_map=dropped,
            topology_links=topo_links,
            running=True,
        )

    # 4) Fall back to any simulation we have, even if not 'manual'.
    if _net is not None:
        return _net.snapshot()

    # Nothing available: callers translate this into HTTP 503 (service unavailable).
    raise RuntimeError("Simulation not started")


# Push the current state to every connected browser over WebSocket.
async def broadcast_state() -> None:
    # Get the state in a worker thread (UDP queries block) so the event loop stays free.
    try:
        state = await asyncio.to_thread(get_state)
    # No simulation yet: nothing to broadcast.
    except RuntimeError:
        return
    # Wrap as a message with a 'type' so JS knows what it is.
    payload = json.dumps({"type": "state", "data": state})
    # Sockets that fail will be removed afterwards.
    dead: list[WebSocket] = []
    # list(...) copies the set so we may change it safely while looping.
    for ws in list(_ws_clients):
        try:
            # Send the text to this browser.
            await ws.send_text(payload)
        # Browser gone or connection broken: remember to forget it.
        except Exception:  # noqa: BLE001
            dead.append(ws)
    # Remove dead connections.
    for ws in dead:
        _ws_clients.discard(ws)


def _on_sim_event(_ev) -> None:
    # The simulation runs in its own threads, but websockets belong to the asyncio loop,
    # so we use the thread-safe call run_coroutine_threadsafe to hop onto that loop.
    """Schedule a broadcast from the sim thread onto the captured asyncio loop."""
    global _main_loop
    # Only if the loop exists and is running.
    if _main_loop is not None and _main_loop.is_running():
        # Queue broadcast_state() to run on the event loop.
        asyncio.run_coroutine_threadsafe(broadcast_state(), _main_loop)


async def stop_network() -> None:
    # async def = coroutine; can be awaited.
    """Safely stop in-memory simulation network without blocking the event loop."""
    # We assign to the global _net.
    global _net
    if _net is not None:
        # Keep a local reference, then clear the global.
        net = _net
        _net = None
        # net.stop blocks, so run it in a thread; await lets other requests proceed meanwhile.
        await asyncio.to_thread(net.stop)


async def start_network(topo_key: str = "default", custom_path: Optional[str] = None) -> dict:
    # Start (or restart) the in-memory simulation with a chosen topology.
    global _net, _current_topo_key

    # `async with` holds the lock, preventing overlapping starts/stops.
    async with _net_lock:
        # Stop any previous simulation first.
        if _net is not None:
            await stop_network()

        # A custom file path from the user...
        if custom_path:
            path = Path(custom_path)
            # ...is labelled 'custom'.
            _current_topo_key = "custom"
        # ...otherwise use a built-in sample.
        else:
            if topo_key not in SAMPLE_TOPOLOGIES:
                # Unknown key -> error (the route handler turns it into HTTP 400).
                raise ValueError(f"Unknown topology key: {topo_key}")
            # Look up the file for this key.
            path = SAMPLE_TOPOLOGIES[topo_key]["path"]
            _current_topo_key = topo_key

        # Parse the topology file.
        topo = load_topology(path)
        # Build the simulated network.
        net = Network(
            topo,
            # Each router advertises every 0.4 s so the demo converges quickly.
            advertise_interval=0.4,
            split_horizon=False,
            poison_reverse=False,
            # Silence log output (a no-op lambda).
            log=lambda _m: None,
        )
        # Whenever the simulation emits an event, push new state to browsers.
        net.on_event(lambda ev: _on_sim_event(ev))
        # Launch the simulated routers.
        net.start()
        # Publish it as the current network.
        _net = net

    # Give routers a moment, then push state.
    await asyncio.sleep(0.3)
    await broadcast_state()
    # Reply to the caller with a summary of the topology.
    return {"ok": True, "topology": _current_topo_key, "summary": topo.summary()}


# Run this function once when the web server starts.
@app.on_event("startup")
async def _startup() -> None:
    # Assign to module-level variables.
    global _main_loop, _manual_sim_mode
    # Capture the running event loop so sim threads can use it.
    _main_loop = asyncio.get_running_loop()
    # Fresh start: no manual simulation yet.
    _manual_sim_mode = False
    # See whether external router processes are already running.
    ext_tables, _, _ = await asyncio.to_thread(discover_external_udp_routers)
    # If none, start the default in-memory simulation so the page has something to show.
    if not ext_tables:
        await start_network("default")


# Run once at server shutdown: clean up everything we started.
@app.on_event("shutdown")
# Stop the in-memory simulation.
async def _shutdown() -> None:
    await stop_network()
    global _controller
    # Also stop the UDP controller if one is attached.
    if _controller is not None:
        controller = _controller
        _controller = None
        await asyncio.to_thread(controller.stop)


# Serve the main web page when the browser opens '/'.
@app.get("/")
# Returns the HTML file.
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


# GET /api/state -> current network state as JSON.
@app.get("/api/state")
async def api_state() -> JSONResponse:
    # Success path.
    try:
        return JSONResponse(get_state())
    # No simulation: reply HTTP 503 with an error message.
    except RuntimeError as exc:
        return JSONResponse({"error": str(exc)}, status_code=503)


# GET /api/topologies -> list of built-in topologies for the dropdown.
@app.get("/api/topologies")
async def api_topologies() -> JSONResponse:
    # Build and return the JSON object.
    return JSONResponse(
        {
            "current": _current_topo_key,
            "samples": {
                k: {"label": v["label"]} for k, v in SAMPLE_TOPOLOGIES.items()
            },
        }
    )


# POST /api/load -> load a topology and start a simulation. `body` is the parsed JSON request.
@app.post("/api/load")
async def api_load(body: dict) -> JSONResponse:
    # Needed because we assign it below.
    global _manual_sim_mode
    # Topology key chosen by the user (default 'default').
    key = body.get("topology", "default")
    # Optional custom file path.
    custom = body.get("path")
    try:
        # From now on the page controls the simulation.
        _manual_sim_mode = True
        # Start it (await: this is an async operation).
        result = await start_network(key, custom)
        return JSONResponse(result)
    # Any failure -> HTTP 400 (bad request) with the message.
    except Exception as exc:  # noqa: BLE001
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)


# Cut or restore a link in routers we do not own (started externally).
def _send_external_link_control(action: str, a: str, b: str, ports: Dict[str, int]) -> None:
    """Sends DROP_LINK or RESTORE_LINK to both external UDP router endpoints."""
    # Tell router a about neighbour b...
    _send_udp_control("127.0.0.1", ports[a], {"type": "CONTROL", "action": action, "neighbor": b, "target": b, "endpoint": b})
    # ...and router b about neighbour a, so the link is dead/alive on both sides.
    _send_udp_control("127.0.0.1", ports[b], {"type": "CONTROL", "action": action, "neighbor": a, "target": a, "endpoint": a})


# POST /api/fail -> simulate a link failure between routers a and b.
@app.post("/api/fail")
async def api_fail(body: dict) -> JSONResponse:
    # Read both router names from the JSON body.
    a, b = body.get("a"), body.get("b")
    # Missing -> HTTP 400.
    if not a or not b:
        return JSONResponse({"error": "Need a and b"}, status_code=400)
    # Priority 1: UDP controller.
    if _controller is not None and _controller.is_running():
        _controller.fail_link(a, b)
    # Priority 2: in-memory simulation driven by the page.
    elif _manual_sim_mode and _net is not None:
        _net.fail_link(a, b)
    # Priority 3: externally launched routers (discover ports first).
    else:
        _, _, ext_ports = await asyncio.to_thread(discover_external_udp_routers)
        # Both routers must be known.
        if ext_ports and a in ext_ports and b in ext_ports:
            _send_external_link_control("DROP_LINK", a, b, ext_ports)
        # Fall back to the in-memory network.
        elif _net is not None:
            _net.fail_link(a, b)
        else:
            # Nothing is running.
            return JSONResponse({"error": "No simulation or controller running"}, status_code=503)
    # Tell all browsers the new state.
    await broadcast_state()
    # Acknowledge success.
    return JSONResponse({"ok": True})


# POST /api/restore -> bring a failed link back up (mirror image of /api/fail).
@app.post("/api/restore")
async def api_restore(body: dict) -> JSONResponse:
    a, b = body.get("a"), body.get("b")
    if not a or not b:
        return JSONResponse({"error": "Need a and b"}, status_code=400)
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


# POST /api/config -> toggle split horizon / poison reverse (the count-to-infinity fixes).
@app.post("/api/config")
async def api_config(body: dict) -> JSONResponse:
    # Controller mode: set the flags on the controller.
    if _controller is not None and _controller.is_running():
        if "split_horizon" in body:
            _controller.split_horizon = bool(body["split_horizon"])
        if "poison_reverse" in body:
            _controller.poison_reverse = bool(body["poison_reverse"])
    # Simulation mode: use its setter methods.
    elif _net is not None:
        if "split_horizon" in body:
            _net.set_split_horizon(bool(body["split_horizon"]))
        if "poison_reverse" in body:
            _net.set_poison_reverse(bool(body["poison_reverse"]))
    else:
        # Nothing running to configure.
        return JSONResponse({"error": "No simulation running"}, status_code=503)
    await broadcast_state()
    # Return fresh state with the acknowledgement.
    return JSONResponse({"ok": True, "state": get_state()})


# POST /api/demo/count-to-infinity -> one-click demo of the classic routing problem.
@app.post("/api/demo/count-to-infinity")
async def api_demo_cti(body: dict) -> JSONResponse:
    """One-click: load A-B-C, converge, fail B-C, with or without PR."""
    # We are driving the simulation ourselves now.
    global _manual_sim_mode
    _manual_sim_mode = True
    # with_fix=True turns on poison reverse.
    with_fix = bool(body.get("with_fix", False))
    # Load the 3-router line A-B-C.
    await start_network("count_to_infinity")
    # Fetch the running network.
    net = get_net()
    net.set_poison_reverse(with_fix)
    # Wait for converge in a thread so we don't block the event loop badly.
    await asyncio.to_thread(net.wait_until_converged, 0.8, 15)
    await broadcast_state()
    await asyncio.sleep(0.4)
    if with_fix:
        net.fail_link("B", "C", triggered_advertise=True)
    else:
        # Seed the classic loop: suppress immediate INF flood, then let A
        # push its stale route to B.
        net.fail_link("B", "C", triggered_advertise=False)
        await asyncio.sleep(0.05)
        net._advertise_from("A")
    await broadcast_state()
    return JSONResponse(
        {
            "ok": True,
            "with_fix": with_fix,
            "message": (
                "Failed B–C with poison reverse ON"
                if with_fix
                else "Failed B–C with poison reverse OFF — watch costs climb"
            ),
        }
    )


# POST /api/demo/failure-recovery -> one-click: break a link in the default mesh.
@app.post("/api/demo/failure-recovery")
async def api_demo_failure() -> JSONResponse:
    """One-click: default mesh, fail A-B, wait, restore A-B."""
    global _manual_sim_mode
    _manual_sim_mode = True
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


# WebSocket endpoint: the browser connects to ws://host/ws and keeps it open.
@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    # Complete the WebSocket handshake.
    await ws.accept()
    # Remember this browser so broadcast_state() can push to it.
    _ws_clients.add(ws)
    # try/finally ensures we always unregister.
    try:
        try:
            # Immediately send the current state to the newly connected browser.
            state = get_state()
            await ws.send_text(json.dumps({"type": "state", "data": state}))
        # Nothing running yet: skip.
        except RuntimeError:
            pass
        # Loop forever, waiting for messages from the browser.
        while True:
            # Client may send ping / commands; we also push on events.
            # Wait here (without blocking others) until the browser sends text.
            raw = await ws.receive_text()
            try:
                # Parse the JSON message.
                msg = json.loads(raw)
            except json.JSONDecodeError:
                # Ignore malformed messages.
                continue
            # 'ping' keep-alive: answer 'pong'.
            if msg.get("type") == "ping":
                await ws.send_text(json.dumps({"type": "pong"}))
            # 'refresh': send the latest state on request.
            elif msg.get("type") == "refresh":
                try:
                    state = get_state()
                    await ws.send_text(json.dumps({"type": "state", "data": state}))
                except RuntimeError:
                    pass
    # Browser closed the page.
    except WebSocketDisconnect:
        pass
    finally:
        # Forget this client.
        _ws_clients.discard(ws)


# Periodic state push so tables stay fresh even if no events fire.
# Periodic state push so tables stay fresh even if no events fire.
async def _ticker() -> None:
    # Endless loop in the background.
    while True:
        # Wait 0.7 s between pushes.
        await asyncio.sleep(0.7)
        # Only do the work if at least one browser is connected.
        if _ws_clients:
            await broadcast_state()


# Second startup hook: launch the ticker as a background task.
@app.on_event("startup")
async def _start_ticker() -> None:
    # create_task schedules it to run concurrently.
    asyncio.create_task(_ticker())


# Entry point for `python -m web.server`.
def main() -> None:
    # Parse command-line options.
    parser = argparse.ArgumentParser(description="DV routing live visualizer")
    # Default: only reachable from this computer.
    parser.add_argument("--host", default="127.0.0.1")
    # 8765 = uncommon port to avoid clashing with other programs.
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()

    # Imported here since it is only needed when actually launching the server.
    import uvicorn

    # uvicorn is the ASGI server that actually listens for HTTP/WebSocket connections.
    uvicorn.run(
        # Import string 'module:object' pointing at our `app`.
        "web.server:app",
        host=args.host,
        port=args.port,
        # No auto-reload (it would restart the simulation).
        reload=False,
        log_level="info",
    )


# Run only when executed as a script.
if __name__ == "__main__":
    main()
