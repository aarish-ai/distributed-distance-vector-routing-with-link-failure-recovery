# Distributed Distance-Vector Routing with Link-Failure Recovery

**Course:** EE 347 Computer Networks (BSAI-2, Fall 2026)  
**Group 5:** Aarish Muhammad (542859) · Muhammad Nouman Shakeel (546177) · Muhammad Ebrahim Imran (544119)

Python implementation of a **decentralized distributed Distance-Vector (DV) routing network** where independent virtual router processes communicate over IPv4 loopback **UDP sockets (`127.0.0.1:10001–10006`)** without any centralized route computation.

---

## Features

1. **Multi-Process UDP Control Plane (`dv_routing/launcher.py`, `dv_routing/router_process.py`, `dv_routing/udp_transport.py`):**
   - Spawns independent OS processes per router (`A–F` on UDP ports `10001–10006`), exchanging JSON `ADVERT`, `DATA`, and `CONTROL` datagrams.
2. **Decentralized Bellman-Ford & Route Expiry (`dv_routing/router.py`):**
   - Each router computes shortest paths strictly from local neighbor advertisements (`INF = 16`, self-route = `0`).
   - Silence-based failure detection expires unrefreshed neighbors after `3 × interval` (`6.0 s` at `interval=2.0s`) without deleting topology edges.
3. **Loop Mitigation & Bonus Extensions:**
   - Configurable **Split Horizon** (`--mitigation split-horizon`), **Poison Reverse** (`--mitigation poison-reverse`), or unmitigated (`--mitigation none`).
   - **Rate-Limited Triggered Updates** (`--no-triggered-updates`, `--min-triggered-interval <sec>`) to throttle update bursts and compare against periodic-only updates.
   - **Cross-Platform Synthetic Delay/Loss Injection** (`--packet-loss <0..1>`, `--packet-delay-ms <ms>`) for stress testing on Windows/Linux without kernel `tc/netem`.
4. **Application DATA Packet Forwarding (`dv_routing/forwarding.py`):**
   - Forwards simulated `DataPacket` messages (`src`, `dst`, `packet_id`, `hop_limit`, `payload`) hop-by-hop, decrementing `hop_limit` and dropping at `0` (`DROPPED_HOP_LIMIT`) or when unreachable (`DROPPED_UNREACHABLE`).
5. **Hybrid CLI (`cli.py`) & Passive Web Observer (`web/server.py`):**
   - One-shot Section 8 CLI commands (`send`, `link-fail`, `link-restore`, `link-cost`, `show path`, `tables`) plus interactive REPL (`process` or `sim` mode).
   - FastAPI + WebSocket visualizer (`http://127.0.0.1:8765`) that passively observes active UDP router processes or runs standalone interactive demos.
6. **Automated Evaluation Suite (`demos/run_evaluation_suite.py`) & Wireshark Evidence:**
   - Executes 5-trial benchmarks (`T1–T10`), exports CSVs to `logs/`, and generates PNG plots in `docs/graphs/`.

---

## Prerequisites & Setup

- **Python:** 3.10+ (tested on Python 3.14.5, Windows 11)
- **Optional (for packet capture):** Wireshark + Npcap (loopback capture enabled)

```bash
python -m venv .venv
# Windows:
.venv\Scripts\activate
# Linux/macOS:
source .venv/bin/activate

# Runtime dependencies (FastAPI, Uvicorn, WebSockets):
pip install -r requirements.txt

# Test & evaluation dependencies (pytest, httpx, matplotlib, reportlab):
pip install -r requirements-dev.txt
```

---

## Quick Start (Section 8 Viva Demonstration)

### 1. Launch the 6-Router Distributed UDP Network
```bash
python -m dv_routing.launcher --topology topologies/default.txt --interval 2.0 --mitigation split-horizon
```
Routers `A`–`F` bind to `127.0.0.1:10001`–`10006` and exchange periodic `ADVERT` datagrams every `2.0 s`.

### 2. Open the Live Web Observer (in a second terminal)
```bash
python -m web.server --host 127.0.0.1 --port 8765
```
Open **http://127.0.0.1:8765**. When external UDP router processes are running on `10001–10006`, the server automatically acts as a **passive UDP observer** (polling via `QUERY_TABLE` without computing routes).

### 3. Query Paths, Send DATA Packets, and Inject Failures (in a third terminal)
```bash
# Inspect all routing tables and trace hop-by-hop path A -> D
python cli.py tables
python cli.py show path A D

# Forward an application DATA packet from A to D
python cli.py send --src A --dst D --payload "Test Payload"

# Fail link A-B by packet drop (silence timeout = 6.0s -> reroutes via F at cost 7)
python cli.py link-fail --endpoint1 A --endpoint2 B
python cli.py show path A B

# Restore link A-B (direct route cost 1 returns)
python cli.py link-restore --endpoint1 A --endpoint2 B

# Change link cost at runtime
python cli.py link-cost --endpoint1 B --endpoint2 C --cost 5
```

### Interactive REPL Mode
```bash
python cli.py                  # Launches interactive REPL in UDP process mode
python cli.py interactive --mode sim --interval 0.25   # In-process threaded mode
```
REPL commands: `tables`, `send <src> <dst> [payload]`, `show path <src> <dst>`, `fail A-B`, `restore A-B`, `cost A-B <n>`, `wait`, `sh on|off`, `pr on|off`, `status`, `topo`, `help`, `quit`.

---

## Scripted Demos & Experiments

### Count-to-Infinity & Loop Mitigation
```bash
python demos/run_count_to_infinity.py --mitigation none
python demos/run_count_to_infinity.py --mitigation poison-reverse
python demos/run_count_to_infinity.py --mitigation split-horizon
```

### Single-Link Failure & Recovery
```bash
python demos/run_failure_recovery.py --mode process --fail A-B
```

### Full 5-Trial Benchmark Suite (T1–T10) & Graphs
```bash
python demos/run_evaluation_suite.py --trials 5
```
Generates `logs/t1_baseline.csv` through `logs/t10_asymmetric.csv` and PNG charts in `docs/graphs/`.

### Wireshark Control-Overhead Verification
Follow [`docs/captures/README_WIRESHARK.md`](docs/captures/README_WIRESHARK.md) using display filter `udp.port >= 10001 and udp.port <= 10006` on Npcap Loopback. Verified capture stored at [`docs/captures/control_overhead.pcapng`](docs/captures/control_overhead.pcapng).

### Automated Test Suite
```bash
python -m pytest -v
```

---

## Project Layout

```text
dv_routing/
  router.py            Core Distance-Vector routing table & Bellman-Ford engine
  router_process.py    Autonomous UDP router daemon, silence timers, rate limiting
  udp_transport.py     IPv4 UDP JSON datagram socket wrapper
  launcher.py          Multi-process network launcher & UDP controller
  forwarding.py        Hop-by-hop DATA packet forwarding & TTL drop logic
  network.py           In-process threaded fallback simulator
  topology.py          Text topology parser (ROUTER / LINK)
cli.py                 Hybrid Section 8 CLI & interactive REPL
web/                   FastAPI + WebSocket passive observer & standalone UI
demos/                 Failure recovery, count-to-infinity, and T1–T10 benchmark suite
topologies/            default.txt, count_to_infinity.txt, triangle.txt, asymmetric.txt
logs/                  5-trial benchmark CSV logs (t1_baseline.csv .. t10_asymmetric.csv)
docs/                  Graphs, screenshots, Wireshark capture & guide, presentation deck
tests/                 Automated pytest unit, integration, and E2E compliance suite
REPORT.md / REPORT.pdf Full Submission 2 technical report
```

---

## Known Limitations & Excluded Scope
- All router processes execute on IPv4 loopback (`127.0.0.1`) on a single host; timings reflect local OS scheduling rather than physical WAN propagation delays.
- Kernel IP routing tables are not modified; forwarding is application-level over UDP sockets.
- Cryptographic packet authentication and multi-user access control are outside the educational scope.

## External Components Attribution
- **FastAPI** (`fastapi`), **Uvicorn** (`uvicorn`), and **WebSockets** (`websockets`) for the local observer web server.
- **Matplotlib** (`matplotlib`) and **ReportLab** (`reportlab`) for benchmark graph and PDF report generation.
- **Pytest** (`pytest`), **pytest-asyncio**, and **HTTPX** (`httpx`) for automated testing.
- **Wireshark / tshark & Npcap** for loopback packet capture and overhead verification.
- Optional **Google Fonts** (`Space Grotesk`, `JetBrains Mono`) referenced in `web/static/index.html` with system font fallbacks.
