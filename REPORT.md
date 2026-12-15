# Technical Report: Distributed Distance-Vector Routing with Link-Failure Recovery

**Course:** EE 347 — Computer Networks (BSAI-2, Fall 2026)  
**Group:** Group 5  
**Repository:** `https://github.com/aarish-ai/distributed-distance-vector-routing-with-link-failure-recovery`

---

## Team & Individual Contributions

| Team Member | Reg. No. | Primary Responsibilities & Contributions |
| :--- | :--- | :--- |
| **Muhammad Nouman Shakeel** | 546177 | Core `Router` class (`dv_routing/router.py`), distributed Bellman-Ford update & direct-link fallback, routing table schema, Split Horizon & Poison Reverse loop mitigation (`build_advertisement`), and Scope Report v2 compilation. |
| **Aarish Muhammad** | 542859 | IPv4 UDP transport layer (`dv_routing/udp_transport.py`), autonomous `RouterProcess` daemon (`dv_routing/router_process.py`), multi-process `NetworkLauncherController` (`dv_routing/launcher.py`), silence-based route expiry timers (`3 × interval`), rate-limited triggered updates, and passive WebSocket observer alignment (`web/server.py`). |
| **Muhammad Ebrahim Imran** | 544119 | Application `DATA` forwarding engine (`dv_routing/forwarding.py`), hop-limit decrement & drop logic, hybrid CLI (`cli.py`), loopback Wireshark packet capture (`docs/captures/control_overhead.pcapng`), and T1–T10 benchmark evaluation & log analysis (`demos/run_evaluation_suite.py`). |

---

## 1. Problem Statement & Objectives

Static textbook diagrams of distance-vector routing obscure how asynchronous message passing, packet loss, link-cost changes, silence timeouts, and count-to-infinity loops unfold across independent routers. Our objective was to build an observable, verifiable, **decentralized** software-router network in Python where:
1. Six independent virtual router processes (`A–F`) communicate strictly over IPv4 loopback UDP sockets (`127.0.0.1:10001–10006`) with **no centralized route computation**.
2. Each router maintains an isolated routing table (`destination`, `next_hop`, `cost`, `last_updated`), with self-route `0` and `INF = 16`.
3. Routers detect link failure via **silence** (`3 × interval = 6.0 s` at `interval=2.0s`) without deleting topology edges, reroute over alternate paths (`A–F–E–B`, cost `7`), and recover direct paths (`A–B`, cost `1`) upon restoration.
4. Loop mitigation (**Split Horizon** and **Poison Reverse**) can be toggled and compared against unmitigated count-to-infinity on a 3-router line (`A–B–C`).
5. Application `DATA` packets (`src`, `dst`, `packet_id`, `hop_limit`, `payload`) are forwarded hop-by-hop and dropped when `hop_limit` reaches `0`.
6. **Bonus Extensions:** Rate-limited triggered updates vs. periodic-only updates (`T9`), asymmetric multi-link mitigation (`T10`), and cross-platform synthetic UDP packet delay/loss injection (`--packet-loss`, `--packet-delay-ms`).

---

## 2. Approved Scope & Requirements Compliance (R1–R12)

| ID | Requirement | Implementation & Verification |
| :--- | :--- | :--- |
| **R1** | Topology loading & 6-process UDP startup (`10001–10006`) | `dv_routing/topology.py`, `dv_routing/launcher.py`, `topologies/default.txt` |
| **R2** | Independent routing tables (`dest`, `next_hop`, `cost`, `last_updated`, `INF=16`) | `dv_routing/router.py` (`RouteEntry`, `Router`) |
| **R3** | Decentralized Bellman-Ford update | `Router.update_from_advertisement()` |
| **R4** | Periodic UDP advertisements (`2.0 s` default) | `RouterProcess._timer_loop()` + `UDPTransport` |
| **R5** | Neighbor & route expiry timeout (`3 × interval = 6.0 s`) | `RouterProcess._timer_loop()` + `Router.invalidate_via()` |
| **R6** | Silence-based failure & recovery without edge deletion | `RouterProcess._dropped_links` + `DROP_LINK` / `RESTORE_LINK` |
| **R7** | Runtime link cost change via CLI | `cli.py link-cost` + `SET_COST` + `Router.set_neighbor()` |
| **R8** | Loop mitigation toggles (`none`, `split-horizon`, `poison-reverse`) | `dv_routing.launcher --mitigation`, `cli.py interactive --mitigation` |
| **R9** | Application DATA forwarding & TTL drop at `0` | `dv_routing/forwarding.py` (`DataPacket`, `forward_data_packet`) |
| **R10** | Sequential hop-by-hop `show path src dst` | `cli.py show path A D` |
| **R11** | Passive observable telemetry (Web UI & CLI) | `web/server.py` (`http://127.0.0.1:8765`) & `cli.py tables` |
| **R12** | Reproducible demonstration & benchmark scripts | `demos/run_failure_recovery.py`, `run_count_to_infinity.py`, `run_evaluation_suite.py` |

---

## 3. Background & Architecture

### 3.1 Topologies
- **Default 6-Router Mesh (`topologies/default.txt`):** `A–B (1)`, `A–F (4)`, `B–C (1)`, `B–E (2)`, `C–D (3)`, `D–E (1)`, `E–F (1)`.
- **Count-to-Infinity Line (`topologies/count_to_infinity.txt`):** `A–B (1)`, `B–C (1)`.
- **Triangle (`topologies/triangle.txt`):** `X–Y (1)`, `Y–Z (2)`, `Z–X (4)`.
- **Asymmetric Multi-Link (`topologies/asymmetric.txt`):** `A–B (1)`, `B–C (1)`, `A–D (4)`, `B–D (5)`, `C–D (2)`.

### 3.2 Decentralized Control Plane & UDP Wire Protocol
Each router runs as an isolated OS process (`dv_routing/router_process.py`) binding an IPv4 `SOCK_DGRAM` socket (`dv_routing/udp_transport.py`) with `SO_EXCLUSIVEADDRUSE` on Windows to prevent silent port collisions. Routers exchange UTF-8 JSON datagrams:
- **`ADVERT`:** `{"type": "ADVERT", "sender": "A", "vector": {"A": 0, "B": 1, ...}}`
- **`DATA`:** `{"type": "DATA", "sender": "A", "packet": {"src": "A", "dst": "D", "packet_id": "pkt-A-1", "hop_limit": 16, "payload": "...", "hops": [...]}}`
- **`CONTROL`:** `DROP_LINK`, `RESTORE_LINK`, `SET_COST`, `QUERY_TABLE`, `QUERY_DATA`, `STOP`

### 3.3 Bellman-Ford, Silence Expiry & Loop Mitigation
For neighbor advertisement $N \to D$, router $R$ computes:
$$\text{candidate}(R \to D \text{ via } N) = \text{cost}(R, N) + \text{advertised}(N \to D)$$
Routes update when $\text{candidate} < \text{current}$, or when the incumbent next hop $N$ reports a changed cost (falling back to any cheaper direct neighbor link if available). If no `ADVERT` arrives from a neighbor for $3 \times \text{interval}$, routes via that neighbor expire to `INF = 16` and updated vectors propagate.
- **Split Horizon:** Omits routes whose `next_hop == to_neighbor`.
- **Poison Reverse:** Advertises those routes with cost `INF = 16`, breaking 2-node loops in a single update cycle.
- **Rate-Limited Triggered Updates (Bonus):** `RouterProcess._trigger_advertisement()` broadcasts immediate updates on table changes while coalescing bursts within `min_triggered_interval`.

### 3.4 Module Map

| Module / File | Responsibility |
| :--- | :--- |
| `dv_routing/router.py` | Routing table (`RouteEntry`), Bellman-Ford update, direct-link fallback, SH/PR vector builder |
| `dv_routing/router_process.py` | Autonomous UDP router daemon, silence timers, rate-limited triggered updates, synthetic delay/loss |
| `dv_routing/udp_transport.py` | IPv4 UDP socket wrapper, JSON datagram listener/sender |
| `dv_routing/launcher.py` | Multi-process `spawn` launcher & UDP controller (`NetworkLauncherController`) |
| `dv_routing/forwarding.py` | `DataPacket` & `forward_data_packet()` hop-limit decrement and drop logic |
| `dv_routing/network.py` | In-process threaded simulator fallback |
| `dv_routing/topology.py` | Text topology parser |
| `cli.py` | Section 8 CLI (`send`, `link-fail`, `link-restore`, `link-cost`, `show path`, `tables`, `interactive`) |
| `web/server.py`, `web/static/*` | FastAPI + WebSocket passive UDP observer & standalone UI (`127.0.0.1:8765`) |
| `demos/` | `run_failure_recovery.py`, `run_count_to_infinity.py`, `run_evaluation_suite.py` |

---

## 4. Test Environment & Methodology

- **Host OS & Runtime:** Windows 11 (`Windows 11` / `10.0.x`), Python `3.14.5`, IPv4 loopback `127.0.0.1`.
- **Automated Verification:** `pytest` suite covering unit, integration, WebSocket/REST observer, and end-to-end Section 8 compliance tests.
- **Benchmarking (`demos/run_evaluation_suite.py --trials 5`):**
  - 5 independent trials per scenario (`T1–T10`), subtracting the convergence stability window `stable_for` per Section 6.1.
  - Measures convergence time, DATA packet delivery ratio, control messages, and serialized JSON byte overhead.
- **Wireshark Capture (`docs/captures/control_overhead.pcapng`):**
  - Captured on `Npcap Loopback Adapter` (`udp.port >= 10001 and udp.port <= 10006`) running `default.txt` at `interval = 2.0 s`.

---

## 5. Results & Analysis

### Table A: Baseline Converged Routing Tables Across All Six Routers (`T1`, 5 Trials)
*(All 5 trials converged with `delivery_ratio = 1.0`, median convergence time `0.1556 s` [range `0.1541–0.1584 s`], mean `89.4` control messages / `8,314.2 B`.)*

| Router | To A | To B | To C | To D | To E | To F |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **A** | A (0) | B (1) | B (2) | B (4) | B (3) | F (4) |
| **B** | A (1) | B (0) | C (1) | E (3) | E (2) | E (3) |
| **C** | B (2) | B (1) | C (0) | D (3) | B (3) | B (4) |
| **D** | E (4) | E (3) | C (3) | D (0) | E (1) | E (2) |
| **E** | B (3) | B (2) | B (3) | D (1) | E (0) | F (1) |
| **F** | A (4) | E (3) | E (4) | E (2) | E (1) | F (0) |

### Table B: Route `A → B` Before, During, and After Link `A–B` Failure (`T2`, 5 Trials)

| Event | Route `A → B` Next Hop | Total Cost | Median Reroute Time (Range) | Delivery Ratio | Cumulative Control Overhead |
| :--- | :--- | :---: | :--- | :---: | :--- |
| **Baseline** | `B` (direct `A–B`) | `1` | `0.0000 s` | `1.0` | `90.6` msgs (`8,425.8 B`) |
| **Link `A–B` Failed** | `F` (`A–F–E–B`) | `7` | `0.3040 s` (`0.3026–0.4541 s`) | `1.0` | `164.4` msgs (`15,289.2 B`) |
| **Link `A–B` Restored** | `B` (direct `A–B`) | `1` | `0.1531 s` (`0.1526–0.1556 s`) | `1.0` | `222.0` msgs (`20,646.0 B`) |

### Table C: Count-to-Infinity Cost Escalation (`T3` vs. `T4` vs. `T5`, Trial 1)

| Step | `T3` No Mitigation (`t`, `A→C`, `B→C`) | `T4` Poison Reverse (`t`, `A→C`, `B→C`) | `T5` Split Horizon (`t`, `A→C`, `B→C`) |
| :---: | :--- | :--- | :--- |
| **0** | `0.000 s`: `2`, `1` | `0.000 s`: `2`, `1` | `0.000 s`: `2`, `1` |
| **1** | `0.041 s`: `2`, `3` | `0.000 s`: `2`, `INF` | `0.000 s`: `2`, `INF` |
| **2** | `0.121 s`: `6`, `5` | `0.051 s`: `INF`, `INF` *(stopped)* | `0.051 s`: `INF`, `INF` *(stopped)* |
| **3–5** | `0.202–0.363 s`: `6→10→14` | — | — |
| **6** | `0.443 s`: `INF`, `INF` *(reached 16)* | — | — |

### Table D: Control-Message Overhead Across Scenarios (`T1`, `T2`, `T6` Interval Sweep, 5 Trials)

| Scenario / Setting | Median Convergence Time (Range) | Mean Control Messages | Mean Serialized Bytes |
| :--- | :--- | :---: | :---: |
| **T1 Baseline** (`0.25 s`, PR) | `0.1556 s` (`0.1541–0.1584 s`) | `89.4` | `8,314.2 B` |
| **T2 Full Fail+Restore** (`0.25 s`) | `0.3040 s` fail / `0.1531 s` restore | `222.0` | `20,646.0 B` |
| **T6 Sweep `interval=1.0 s`** | `0.2554 s` (`0.2535–0.2569 s`) | `60.8` | `5,654.4 B` |
| **T6 Sweep `interval=2.0 s`** | `0.2076 s` (`0.2052–0.2083 s`) | `60.0` | `5,580.0 B` |
| **T6 Sweep `interval=5.0 s`** | `0.2080 s` (`0.2070–0.2164 s`) | `60.0` | `5,580.0 B` |

### Additional Required & Bonus Experiments (`T7–T10`, 5 Trials)
- **T7 Runtime Link-Cost Change (`B–C: 1 → 5`):** `A→C` updates from cost `2` to `6` (`A→B→C`, still cheaper than `A→B→E→D→C = 7`) in median `0.1528 s`.
- **T8 Repeated Transient Failure (5 Cycles):** All `25/25` fail/restore cycles across 5 trials reconverged cleanly without deadlocks or route leakage (median cycle time `1.2043 s`).
- **T9 Bonus — Real UDP Periodic vs. Triggered vs. Rate-Limited (`default.txt`, `interval=0.8s`, `rate_limit=0.35s`):**
  - `periodic_only`: `0.8360 s` median convergence, `42.0` UDP packets (`3,545.2 B`), `delivery_ratio = 1.0`.
  - `triggered_unthrottled`: `0.0019 s` median convergence (~440× faster), `47.6` UDP packets (`4,059.0 B`), `delivery_ratio = 1.0`.
  - `triggered_rate_limited`: `0.3684 s` median convergence, `44.0` UDP packets (`3,709.0 B`), balancing responsiveness with burst throttling.
- **T10 Bonus — Asymmetric Multi-Link (`asymmetric.txt`):** Splitting `B–C` converged to `A→C = 6` (`A–D–C`) in `0.2021 s` (`88.2` msgs) under Poison Reverse and `0.2024 s` (`88.2` msgs) under Split Horizon, vs. `0.2225 s` (`101.2` msgs) unmitigated.

### Graphs & Wireshark Verification

![Graph 1: Convergence Time by Scenario](docs/graphs/graph1_convergence_time.png)

![Graph 2: Count-to-Infinity Cost Escalation vs Mitigation](docs/graphs/graph2_count_to_infinity.png)

![Graph 3: Periodic vs Triggered vs Rate-Limited UDP](docs/graphs/graph3_triggered_vs_periodic.png)

**Wireshark Capture Analysis (`docs/captures/control_overhead.pcapng`):**
- **698** valid UTF-8 JSON `ADVERT` UDP frames captured strictly over `127.0.0.1` across ports `10001–10006` (`14` directed neighbor links, `0` non-neighbor leaks).
- Steady-state arrival rate: **`7.054 packets/sec`** vs. theoretical $\frac{14}{2.0\text{ s}} = 7.000\text{ packets/sec}$ ($+0.77\%$ timer variance); total wire volume `86,634 B` (`7.28 kbps`), mean frame `124.12 B` (`92.12 B` JSON payload + `32 B` loopback/IP/UDP headers).

---

## 6. Limitations, External Components & References

### Limitations
- Single-host loopback (`127.0.0.1`) execution means timings reflect OS process scheduling rather than physical WAN propagation latency.
- Application-level forwarding over UDP; host OS kernel routing tables are not modified.
- No cryptographic packet authentication or multi-user access control.

### External Components
- **FastAPI**, **Uvicorn**, **WebSockets** (web observer server), **Matplotlib** & **ReportLab** (plots & PDF generation), **Pytest** / **HTTPX** (testing), **Wireshark / Npcap** (packet capture).

### References
1. C. Hedrick, *"Routing Information Protocol,"* RFC 1058, IETF, June 1988.
2. G. Malkin, *"RIP Version 2,"* RFC 2453, IETF, November 1998.
3. J. F. Kurose and K. W. Ross, *Computer Networking: A Top-Down Approach*, Pearson.
4. Python Software Foundation, `socket` & `multiprocessing` Documentation.

---

## 7. Conclusion

The implemented system satisfies all 12 Scope Report requirements (`R1–R12`), all Course Handout Submission 2 deliverables, and the optional rate-limited triggered-update and asymmetric-topology extensions, backed by automated tests, 5-trial empirical CSV logs, plots, and Wireshark packet captures.
