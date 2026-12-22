# Viva Guide — Distributed Distance-Vector Routing with Link-Failure Recovery

> **Course:** EE 347 — Computer Networks (BSAI-2, Fall 2026) · **Group 5**  
> **Team:** Muhammad Nouman Shakeel (546177) · Aarish Muhammad (542859) · Muhammad Ebrahim Imran (544119)  
>
> **How to use this guide:** It starts from absolute zero and builds up to the full design, code walkthrough, benchmark results, and demo commands. Keep it open beside the code—every Python file in the project also has line-by-line beginner comments matching the terminology here. At the end, practice the **28 tiered viva questions (Easy → Medium → Complex)**.

---

## Part 0 — The 60-Second Pitch (Memorise This)

> "Our project implements a **distributed Distance-Vector routing network** with **6 autonomous virtual routers (A–F)**. Each router runs as its own **operating-system process** and exchanges JSON messages over **IPv4 loopback UDP sockets** (`127.0.0.1`, ports `10001–10006`). No router knows the full topology; each only sends its **distance vector** to its direct neighbours and runs the **Bellman-Ford** equation to pick the cheapest next hop. When a link fails, routers detect **silence** (3 missed intervals = 6 s at `interval=2.0 s`), invalidate affected routes to `INF = 16`, and reroute around the failure (e.g., `A→B` switches from direct cost `1` to `A–F–E–B` cost `7`). We also demonstrate **count-to-infinity**, mitigate it with **Split Horizon** and **Poison Reverse**, forward simulated application `DATA` packets with hop limits, add bonus extensions (**rate-limited triggered updates**, **synthetic loss/delay**, **asymmetric topology**), verify everything with **73 automated tests**, **T1–T10 benchmarks (5 trials each)**, a **CLI**, a **live WebSocket visualiser**, and a **Wireshark capture** (698 UDP `ADVERT` frames)."

---

## Part 1 — Fundamentals from Scratch

### 1.1 What is routing, and what is a router?
A **router** receives a packet and decides *which neighbour to hand it to next* so it moves closer to its destination. That decision is **routing**. Each router stores a **routing table** mapping every known destination to:
- **`next_hop`** — the immediate neighbour to forward the packet to.
- **`cost`** — the total estimated cost of reaching that destination.
- **`last_updated`** — timestamp of when the row was last updated/refreshed.

### 1.2 What is a link cost?
Every link has a positive integer **cost** (weight)—representing delay, distance, or expense. A router prefers the path with the **lowest total cost** (not necessarily the fewest hops).

### 1.3 Distance-Vector vs. Link-State Routing
| Feature | Link-State (e.g., OSPF) | **Distance-Vector (this project; e.g., RIP)** |
|---|---|---|
| What is shared | Each router floods *its own direct links* to the whole network | Each router tells **only direct neighbours** its *routing table* |
| Who knows the full map? | Every router | **Nobody** ("routing by rumour") |
| Algorithm | Dijkstra's shortest path | **Distributed Bellman-Ford** |
| Control overhead | Higher initial flooding, faster convergence | Simpler & lightweight, smaller state |
| Classic weakness | Higher CPU/memory | Slow convergence, **count-to-infinity** |

### 1.4 The Bellman-Ford Equation
When router $x$ receives an advertisement from direct neighbour $v$ claiming it can reach destination $y$ at cost $D_v(y)$:

$$D_x(y) = \min_{v \in \text{neighbours}(x)} \{\, c(x, v) + D_v(y) \,\}$$

In plain English: *"My cost to reach $y$ via neighbour $v$ is my direct link cost to $v$, plus whatever $v$ says its cost to $y$ is."*  
In code (`dv_routing/router.py`, `Router.update_from_advertisement`):
```python
candidate = link_cost + adv_cost
```

### 1.5 Core Vocabulary
- **Distance Vector (DV) / `ADVERT`:** A dictionary `{destination: cost}` sent to direct neighbours.
- **Convergence:** When every router's table stops changing and agrees on shortest paths.
- **`INF = 16` (Infinity):** Any cost `>= 16` means **unreachable** (classic RIP convention; small so count-to-infinity finishes quickly).
- **Periodic update:** Every router broadcasts its vector every `interval` seconds (default `2.0 s`).
- **Triggered update:** Broadcast immediately when a routing table changes (much faster convergence, slightly more traffic).
- **Rate-limited triggered update (Bonus):** Coalesces bursts of table changes inside `min_triggered_interval` so updates don't flood the network.
- **Hop limit (TTL):** A counter carried inside every `DATA` packet, decremented by 1 at each hop. If it hits `0`, the packet is dropped so it cannot loop forever.
- **Silence timeout:** If no `ADVERT` arrives from a neighbour for `3 × interval` (`6.0 s` by default), that neighbour is treated as dead.

### 1.6 Networking Building Blocks Used
- **UDP (`SOCK_DGRAM`):** Connectionless, no handshake, no retransmission overhead. Ideal for routing updates because the next periodic update naturally replaces a lost one (real RIP also uses UDP, port 520).
- **IPv4 Loopback (`127.0.0.1`) & Ports (`10001–10006`):** All 6 routers live on one computer, each listening on its own UDP port (`A=10001, B=10002, ..., F=10006`).
- **JSON over UTF-8:** Human-readable wire format, easy to inspect directly in Wireshark.
- **Processes vs. Threads:** Each router is its own OS process (`multiprocessing` with `spawn`). Inside each process, two threads run concurrently: a **UDP listener thread** and a **timer thread**, sharing the routing table safely via a `threading.RLock`.

---

## Part 2 — Worked Examples by Hand (Great for Whiteboard Questions)

### 2.1 Normal Convergence (`A —1— B —1— C`)
1. **Bootstrap:** `A` knows `{A:0, B:1}`, `B` knows `{A:1, B:0, C:1}`, `C` knows `{B:1, C:0}`.
2. **`B` advertises to `A`:** `{A:0, B:0, C:1}`. `A` computes `c(A,B) + D_B(C) = 1 + 1 = 2` → installs `C via B (cost 2)`.
3. **`B` advertises to `C`:** `C` learns `A via B (cost 2)`. Network is now **converged**.

### 2.2 Count-to-Infinity (Link `B–C` Fails, No Mitigation)
1. `B` detects `C` is gone → sets `B→C = INF (16)`.
2. Before `A` hears the bad news, `A` still advertises `C: 2`.
3. `B` thinks: *"A can reach C in 2, plus my link to A (1) = 3!"* → `B` installs `C via A (cost 3)`. **Bug:** `A`'s route actually goes *back through B* (a 2-node routing loop!).
4. `A` receives `B`'s `C: 3` and updates `A→C` to `4`. `B` updates to `5`.
5. Costs bounce upward (`2 → 3 → 4 → 5 → ... → 16 = INF`) until both finally realize `C` is unreachable.

### 2.3 How Split Horizon and Poison Reverse Break the Loop
- **Split Horizon:** Never advertise a route back to the neighbour you learned it from. (`A` learned `C` via `B`, so `A` *omits* `C` when advertising to `B`.)
- **Poison Reverse:** *Explicitly* advertise that route back with cost `INF = 16` ("do not use me to reach `C`"). Slightly larger packet, faster/more explicit loop cancellation.
- **Important caveat:** Both techniques completely eliminate **2-node loops**, *not* all 3+ node loops!

---

## Part 3 — Project Architecture

```text
  You (terminal) ──► cli.py ──────────────────┐
                     (send / link-fail / ...) │ UDP CONTROL
                                              ▼
                                      ┌──────────────────────────┐
                                      │ 6 Router Processes (A–F) │
                                      │ 127.0.0.1 : 10001–10006  │
                                      │  ADVERT ◄──► ADVERT      │
                                      │  DATA   ───► hop-by-hop  │
                                      └──────────────────────────┘
                                              ▲
  Browser UI ──────► web/server.py ───────────┘ UDP QUERY_TABLE / CONTROL
                     (FastAPI + WebSocket)
```
*All 6 router processes are launched deterministically by `dv_routing/launcher.py`.*

### 3.1 The Three UDP Message Types (`dv_routing/udp_transport.py`)
| `type` | Purpose | Example Payload |
|---|---|---|
| `ADVERT` | Routing update between direct neighbours | `{"type":"ADVERT","sender":"A","vector":{"A":0,"B":1,...}}` |
| `DATA` | Simulated application packet forwarded hop-by-hop | `{"type":"DATA","sender":"A","packet":{"src":"A","dst":"D","packet_id":"pkt-A-1","hop_limit":16,"payload":"...","hops":[...]}}` |
| `CONTROL` | Operator commands & queries (CLI / Web / Launcher) | `action`: `DROP_LINK`, `RESTORE_LINK`, `SET_COST`, `QUERY_TABLE`, `QUERY_DATA`, `STOP` |

### 3.2 Module-by-Module Map
| File | What It Does | Key Details |
|---|---|---|
| `dv_routing/router.py` | **Pure routing brain** (no sockets) | `INF=16`, `RouteEntry`, Bellman-Ford (`update_from_advertisement`), direct-link fallback, cost-delta propagation (`set_neighbor`), `invalidate_via`, Split Horizon / Poison Reverse (`build_advertisement`), `snapshot` / `fingerprint` |
| `dv_routing/udp_transport.py` | Thin IPv4 UDP socket wrapper | Background listener thread, JSON encode/decode, `SO_EXCLUSIVEADDRUSE` on Windows (prevents silent dual binds), suppresses `SIO_UDP_CONNRESET` |
| `dv_routing/forwarding.py` | Data-plane forwarding engine | `DataPacket`, `ForwardingResult`, `forward_data_packet()` returning `DELIVERED`, `FORWARD`, `DROPPED_HOP_LIMIT`, or `DROPPED_UNREACHABLE` |
| `dv_routing/router_process.py` | **One autonomous router daemon** | Combines `Router` + `UDPTransport` + `_timer_loop` thread; silence check (`3×interval`), `_dropped_links`, triggered updates with rate limiting, synthetic packet loss/delay, `CONTROL` handlers |
| `dv_routing/launcher.py` | Multi-process spawner & controller | `NetworkLauncherController` spawns child processes via `multiprocessing.get_context("spawn")`, assigns ports `10001+` in sorted router order |
| `dv_routing/network.py` | In-process threaded simulator | Each router is a thread with a `queue.Queue` inbox (no sockets); used as fast simulator & fallback |
| `dv_routing/topology.py` | Parses topology text files | Validates no self-loops, positive costs, declared routers |
| `cli.py` | Command-line tool & interactive REPL | Section 8 commands (`send`, `link-fail`, `link-restore`, `link-cost`, `show path`, `tables`, `interactive`); auto-discovers live routers via UDP |
| `web/server.py`, `web/static/*` | Live browser visualiser (FastAPI + WebSocket) | Observes external UDP routers if running (takes precedence over fallback simulator); relative API URLs; pushes live state over `/ws` |
| `demos/*.py` | Demos & evaluation benchmark suite | `run_failure_recovery.py`, `run_count_to_infinity.py`, `run_evaluation_suite.py` (`T1–T10`, 5 trials) |
| `tests/` | Automated test suite | **73 tests** across 9 test files (`pytest`) |

### 3.3 Topologies (`topologies/*.txt`)
**Default 6-router mesh (`default.txt`):**
```text
   A ----1---- B ----1---- C
   |           |           |
   4           2           3
   |           |           |
   F ----1---- E ----1---- D
```
- Links: `A–B (1)`, `B–C (1)`, `C–D (3)`, `D–E (1)`, `E–F (1)`, `F–A (4)`, `B–E (2)`.
- When `A–B` fails, the alternate path `A–F–E–B` costs `4 + 1 + 2 = 7`.

Other topologies:
- `count_to_infinity.txt`: 3-router line `A —1— B —1— C`.
- `triangle.txt`: `X–Y (1)`, `Y–Z (2)`, `Z–X (4)`.
- `asymmetric.txt` (Bonus): `A–B (1)`, `B–C (1)`, `A–D (4)`, `B–D (5)`, `C–D (2)`.

---

## Part 4 — Deep Dive: How the Code Actually Works

### 4.1 `Router` (`dv_routing/router.py`)
- **`self.neighbors`:** Only currently *up* direct links (`{neighbor: cost}`).
- **`self.table`:** `{dest: RouteEntry(next_hop, cost, last_updated)}`. Always contains `self` at cost `0`.
- **`set_neighbor(neighbor, cost)`:** Adds/updates a direct link and seeds its 1-hop route. If the cost changed, it also propagates the cost delta (`entry.cost - old_cost + cost`) to multi-hop routes currently using `neighbor`, falling back to a direct link if cheaper.
- **`update_from_advertisement(from_neighbor, advertisement)`:**
  - Ignores advertisements from neighbours not in `self.neighbors`.
  - Computes `candidate = INF` if `adv_cost >= INF`, else `min(INF, link_cost + adv_cost)`.
  - Installs if `dest` is new (and reachable), if `candidate < current.cost`, **or** if `current.next_hop == from_neighbor` (we *must* believe bad news from our current next hop!).
  - **Direct-link fallback:** If the incumbent next hop's cost got worse, check if we have a cheaper *direct* physical link to `dest` and fall back to it instead of marking it unreachable.
  - Updates `last_updated` even when cost is unchanged (keepalive).
- **`invalidate_via(dead_neighbor)`:** Sets `cost = INF` on every route whose `next_hop` was `dead_neighbor`.
- **`build_advertisement(to_neighbor, split_horizon, poison_reverse)`:** Builds the neighbour-specific distance vector, omitting routes (Split Horizon) or sending `INF` (Poison Reverse) when `entry.next_hop == to_neighbor`.
- **`fingerprint()`:** Sorted immutable tuple of `(dest, next_hop, cost)` used to detect convergence.

### 4.2 `RouterProcess` (`dv_routing/router_process.py`)
Two background threads share state guarded by `_state_lock` (and `router._lock`):
1. **UDP Listener Thread** → calls `_on_udp_message(data, addr)`:
   - Applies optional synthetic `packet_loss_prob` and `packet_delay_ms` to `ADVERT` and `DATA`.
   - For **`ADVERT`**: ignores if sender is in `_dropped_links`; updates `_last_heard[sender]`; if sender was previously down, restores its direct link cost (**recovery**); runs Bellman-Ford; triggers an immediate update (excluding sender) if table changed or link just came back.
   - For **`DATA`**: ignores if sender or previous hop is dropped; passes to `_process_and_forward_data`.
   - For **`CONTROL`**: executes `DROP_LINK`, `RESTORE_LINK`, `SET_COST` (validated `> 0`), `QUERY_TABLE` (returns table, dropped links, advert counts/bytes), `QUERY_DATA`, `STOP`.
2. **Timer Thread (`_timer_loop`)** — wakes every `min(interval / 4, 0.05)` seconds:
   - **Silence check:** if `now - last_heard >= 3 × interval` and neighbour is still active → `invalidate_via(nbr)`, `remove_neighbor(nbr)`, trigger update.
   - **Flush rate-limited triggered update** once `min_triggered_interval` cooldown expires.
   - **Periodic advertisement** every `interval` seconds.

**How link failure is simulated without deleting topology edges:** Both endpoints add each other to `_dropped_links`. Incoming and outgoing packets across that edge are silently dropped, so the link fails *naturally* via silence timeout (`3 × interval`), and restoring it simply removes the entry from `_dropped_links`.

### 4.3 `DATA` Forwarding (`dv_routing/forwarding.py`)
`forward_data_packet()` runs at every hop:
1. Append `current_router` to `packet.hops`.
2. If `current_router == packet.dst` → return `DELIVERED`.
3. If `packet.hop_limit <= 1` → set `hop_limit = 0`, return `DROPPED_HOP_LIMIT`.
4. Decrement `packet.hop_limit -= 1`.
5. Look up `packet.dst` in `routing_table`; if missing or unreachable → return `DROPPED_UNREACHABLE`.
6. Otherwise return `FORWARD` with `next_hop = entry.next_hop`.

`RouterProcess._process_and_forward_data()` copies the routing table under `router._lock`, calls `forward_data_packet`, and verifies the egress link isn't in `_dropped_links` (otherwise logs `DROPPED_UNREACHABLE`) before sending the UDP datagram to the next hop.

### 4.4 Subtle Bugs Fixed During Development (Good Talking Points!)
- **Direct-link amnesia:** Previously, when an indirect route degraded, routers could mark a direct neighbour unreachable instead of falling back to the physical link cost.
- **Windows `SO_REUSEADDR` collision:** On Windows, `SO_REUSEADDR` allows two UDP sockets to bind the same port silently; switched to `SO_EXCLUSIVEADDRUSE`.
- **Windows UDP `ConnectionResetError` in discovery:** Probing closed ports asynchronously raises `WSAECONNRESET`; `discover_routers()` now `continue`s instead of aborting, and `SIO_UDP_CONNRESET` is disabled on listener sockets.
- **WebSocket event-loop bug:** Worker threads called async broadcast without the main event loop; fixed by capturing `_main_loop = asyncio.get_running_loop()` on startup.

---

## Part 5 — Benchmark Results (`T1–T10`, 5 Trials Each) & Wireshark

Run with `python demos/run_evaluation_suite.py --trials 5` → outputs CSVs in `logs/` and charts in `docs/graphs/`.

| Test | Scenario | Key Result (from `REPORT.md`) |
|---|---|---|
| **T1** | Baseline convergence (`default.txt`, `0.25 s`, PR) | Median **`0.1556 s`**, `delivery_ratio = 1.0`, mean `89.4` msgs (`8,314.2 B`) |
| **T2** | Fail & restore link `A–B` | `A→B` cost `1` → **`7`** (`A–F–E–B`) in `0.3040 s`; restored to `1` in `0.1531 s` |
| **T3** | Count-to-infinity (no mitigation, `A–B–C`) | Escalated `2 → 3 → 5/6 → 10 → 14 → 16 (INF)` in `0.443 s` |
| **T4** | Poison Reverse (`A–B–C`) | Stopped loop in 1 step (`0.051 s`) |
| **T5** | Split Horizon (`A–B–C`) | Stopped loop in 1 step (`0.051 s`) |
| **T6** | Interval sweep (`1.0 s`, `2.0 s`, `5.0 s`) | Median `0.2554 s` / `0.2076 s` / `0.2080 s` (~60 msgs) |
| **T7** | Runtime link cost change (`B–C: 1 → 5`) | `A→C` updated `2 → 6` in `0.1528 s` (still cheaper than alt `7`) |
| **T8** | Repeated transient failures (5 cycles × 5 trials) | **`25/25`** cycles reconverged cleanly (median `1.2043 s`) |
| **T9 (Bonus)** | Real UDP Periodic vs. Triggered vs. Rate-Limited (`interval=0.8 s`, `rate_limit=0.35 s`) | Periodic: `0.8360 s` (`42.0` pkts) · Triggered: **`0.0019 s`** (`47.6` pkts, ~440× faster!) · Rate-limited: `0.3684 s` (`44.0` pkts) |
| **T10 (Bonus)** | Asymmetric topology (`asymmetric.txt`, split `B–C`) | `A→C = 6` (`A–D–C`): PR `0.2021 s` (`88.2` msgs), SH `0.2024 s` (`88.2` msgs), none `0.2225 s` (`101.2` msgs) |

**Wireshark Capture (`docs/captures/control_overhead.pcapng`):**
- Filter: `udp.port >= 10001 and udp.port <= 10006` on `Npcap Loopback Adapter`.
- **698** valid UTF-8 JSON `ADVERT` frames across `14` directed links (`0` non-neighbour leaks).
- Arrival rate: **`7.054 pkts/s`** vs. theoretical `14 / 2.0 s = 7.000 pkts/s` (`+0.77%` timer variance).
- Total wire volume: `86,634 B` (`7.28 kbps`), mean frame `124.12 B` (`92.12 B` JSON + `32 B` loopback/IP/UDP headers).

---

## Part 6 — Live Viva Demo Script

```powershell
# Terminal 1: Start all 6 autonomous UDP router processes
python -m dv_routing.launcher --topology topologies/default.txt --interval 2.0

# Terminal 2: Run Section 8 commands
python cli.py tables                                     # show all routing tables
python cli.py show path A D                              # trace hop-by-hop path
python cli.py send --src A --dst D --payload "hello"     # send real UDP DATA packet
python cli.py link-fail --endpoint1 A --endpoint2 B      # drop link A–B
# (wait ~6–8 s for 3 missed intervals = silence timeout)
python cli.py tables                                     # A->B now via F, cost 7
python cli.py link-restore --endpoint1 A --endpoint2 B   # restore A–B
python cli.py link-cost --endpoint1 B --endpoint2 C --cost 5

# Count-to-infinity demo
python demos/run_count_to_infinity.py --mitigation none
python demos/run_count_to_infinity.py --mitigation poison-reverse

# Web visualiser (passive UDP observer if routers are already running)
python -m web.server --host 127.0.0.1 --port 8765        # open http://127.0.0.1:8765

# Full automated test suite
python -m pytest -v                                      # 73 passed
```

---

## Part 7 — Viva Questions & Answers (Easy → Complex, 28 Questions)

### Tier 1: Easy — Fundamentals & Project Overview (Q1–Q9)

**Q1. What does your project do in one or two sentences?**  
It simulates a decentralized network of 6 virtual routers (`A–F`) running as separate OS processes that communicate over local UDP sockets. They use the Distance-Vector (Bellman-Ford) algorithm to compute shortest paths, detect link failures via silence timeouts, recover automatically, and forward simulated application data packets.

**Q2. What is the difference between routing and forwarding?**  
**Routing** (control plane) is building and maintaining the routing table via `ADVERT` messages and Bellman-Ford. **Forwarding** (data plane) is taking an incoming `DATA` packet, looking up its destination in the table, decrementing `hop_limit`, and sending it to `next_hop`.

**Q3. How is Distance-Vector routing different from Link-State routing?**  
In Distance-Vector (e.g., RIP), routers share *their distance tables* only with *direct neighbours* and run Bellman-Ford—no router knows the full graph. In Link-State (e.g., OSPF), every router floods *its own direct links* to *all routers*, and each runs Dijkstra on the full map.

**Q4. Why did you use UDP instead of TCP for router communication?**  
Routing updates are periodic and self-healing—if one `ADVERT` is lost, the next one replaces it automatically. TCP's connection setup, ordering, and retransmission overhead would waste resources and add head-of-line blocking. Real-world RIP also runs over UDP (port 520).

**Q5. Why is `INF` (infinity) set to `16` instead of a huge number like `1,000,000`?**  
It follows the RIP convention (RFC 1058/2453) and keeps count-to-infinity demos fast and observable. The trade-off is that valid network path costs must stay strictly below 16 (diameter limit of 15).

**Q6. Why are all 6 routers using `127.0.0.1` with ports `10001–10006`?**  
`127.0.0.1` is the IPv4 loopback address (this machine). Assigning each router process a unique UDP port lets 6 independent OS processes behave like 6 separate networked hosts on one laptop.

**Q7. Why are your messages formatted as JSON?**  
JSON is human-readable, self-describing, built into Python, and easy to inspect directly in Wireshark (`ADVERT`, `DATA`, `CONTROL`). The trade-off is higher byte overhead compared to a compact binary header like real RIP.

**Q8. What are the three message types in your UDP wire protocol?**  
1. `ADVERT` — distance-vector updates between neighbours.  
2. `DATA` — application payload packets forwarded hop-by-hop.  
3. `CONTROL` — operator commands and queries (`DROP_LINK`, `RESTORE_LINK`, `SET_COST`, `QUERY_TABLE`, `QUERY_DATA`, `STOP`).

**Q9. What is the purpose of `hop_limit` (TTL) on a `DATA` packet?**  
It prevents packets from circulating forever during transient routing loops. Every router decrements `hop_limit` by 1; if it reaches `0` before delivery, the router drops the packet with status `DROPPED_HOP_LIMIT`.

---

### Tier 2: Medium — Protocol Mechanics & Implementation (Q10–Q19)

**Q10. Where is the Bellman-Ford algorithm implemented in your code, and how does it work?**  
In `Router.update_from_advertisement()` (`dv_routing/router.py`). For each destination `dest` in a neighbour's vector, it computes `candidate = link_cost + adv_cost` (capped at `INF`). It updates the table if `dest` is new, if `candidate < current.cost`, or if the advertisement came from `current.next_hop` and the cost changed.

**Q11. Why must a router accept a *worse* cost from its current `next_hop`?**  
Because if you only ever accepted strictly smaller costs, a router would never learn that its current path got longer or broke—routes would stay stale forever and never converge after failures or cost increases.

**Q12. What is the count-to-infinity problem? Walk through an example.**  
In `A —1— B —1— C`, when link `B–C` fails, `B` sets `C = INF`, while `A` still believes `C` is reachable at cost `2` (through `B`!). `A` advertises `C: 2` to `B`; `B` thinks `A` has an independent route and installs `C via A` at cost `3`. Then `A` updates to `4`, `B` to `5`, and so on until both hit `16 (INF)`. In our `T3` benchmark, this took `0.443 s` across 6 escalation steps.

**Q13. What is the difference between Split Horizon and Poison Reverse?**  
- **Split Horizon** *omits* any route whose `next_hop` is the neighbour you're advertising to.  
- **Poison Reverse** *includes* that route, but lies and sets its cost to `INF = 16`, actively telling the neighbour "don't use me to reach that destination."  
Both are implemented in `Router.build_advertisement()`. Poison Reverse clears bad routes more explicitly at the cost of slightly larger advertisements.

**Q14. How do routers detect a failed link in your project?**  
By **silence**. Each `RouterProcess` records `_last_heard[neighbor]` whenever an `ADVERT` arrives. Its timer thread checks every `≤ 50 ms`; if `now - last_heard >= 3 × interval` (`6.0 s` at `interval=2.0 s`), it calls `router.invalidate_via(nbr)` (marking dependent routes `INF`), removes the adjacency, and triggers an update.

**Q15. How do you simulate link failure and recovery without killing router processes?**  
Both endpoints add each other to `_dropped_links`. Packets arriving from or going to that neighbour are silently dropped, while topology metadata stays in memory. That forces genuine silence-based failure detection and makes `link-restore` instantaneous once packets flow again.

**Q16. On the default mesh, why does route `A→B` jump from cost `1` to cost `7` when link `A–B` fails?**  
Because the cheapest remaining path is `A → F → E → B`: `cost(A,F) + cost(F,E) + cost(E,B) = 4 + 1 + 2 = 7`. Once `A–B` is restored, the direct link cost `1` beats `7` and `A` switches back immediately.

**Q17. What happens during `T7` when link `B–C` changes from cost `1` to cost `5`?**  
`A→C` updates from `2` (`1+1`) to `6` (`1+5`) via `A–B–C`. It does *not* switch to the alternate path `A–B–E–D–C` because that costs `1+2+1+3 = 7`, which is still more expensive than `6`.

**Q18. Why does `Router` use a `threading.RLock`, and what would break without it?**  
Inside each `RouterProcess`, two threads access the same routing table concurrently: the **UDP listener thread** (processing incoming `ADVERT`/`DATA`/`CONTROL`) and the **timer thread** (checking silence timeouts and sending periodic adverts). Without the re-entrant lock (`RLock`), race conditions could corrupt table reads/writes or raise dictionary-changed-during-iteration errors.

**Q19. Why do you have both `router_process.py` and `network.py`?**  
`router_process.py` is the real **multi-process UDP** router daemon used for demos, CLI, Wireshark captures, and Report compliance. `network.py` is an **in-process threaded simulator** (using `queue.Queue` inboxes instead of sockets) used for fast headless experiments and as a fallback in the web UI when no UDP processes are running.

---

### Tier 3: Complex — Deep Design, Edge Cases, Benchmarks & Trade-Offs (Q20–Q28)

**Q20. Do Split Horizon and Poison Reverse completely solve count-to-infinity?**  
**No.** They only prevent **2-node routing loops** (like `A ↔ B` after `B–C` fails). In networks with 3 or more nodes in a cycle (e.g., a triangle or mesh where `A`, `B`, and `C` form a loop), stale routes can still circulate until `INF`. Real protocols address larger loops with **hold-down timers**, **path-vector routing** (like BGP storing the full AS path), or switching to **Link-State** (OSPF).

**Q21. Explain the "direct-link amnesia" bug and the fix in `dv_routing/router.py`.**  
Suppose router `R` has a direct physical link to neighbour `D`, but previously reached `D` through a cheaper *indirect* path via `N`. If `N`'s advertised cost to `D` suddenly worsens or becomes `INF`, naive Bellman-Ford logic accepts the worse cost from `N` and can mark `D` unreachable—forgetting the live direct link! In `update_from_advertisement()`, when the incumbent next hop's cost increases, we explicitly check `if dest in self.neighbors and self.neighbors[dest] < candidate:` and fall back to the direct link cost.

**Q22. How does your rate-limited triggered update work, and what trade-off does `T9` prove?**  
In `RouterProcess._trigger_advertisement()`, if a change happens within `min_triggered_interval` of the last triggered broadcast, it does *not* send immediately; it sets `_pending_triggered = True` and records `_pending_exclude` (clearing it to `None` if multiple neighbours triggered changes so nobody misses updates). The timer thread flushes once the cooldown expires.  
In `T9` (`default.txt`, `interval=0.8 s`, `rate_limit=0.35 s`):
- **Periodic-only:** `0.8360 s` median convergence, `42.0` packets (`3,545.2 B`).
- **Triggered (unthrottled):** `0.0019 s` (~440× faster), `47.6` packets (`4,059.0 B`).
- **Triggered (rate-limited):** `0.3684 s` convergence, `44.0` packets (`3,709.0 B`)—trading a bit of speed to coalesce bursts and cap overhead.

**Q23. How do you ensure the theoretical packet rate matches your Wireshark capture?**  
In `default.txt` there are 7 undirected links = **14 directed neighbour pairs**. With `interval = 2.0 s`, each router sends 1 `ADVERT` per directed link every 2 seconds, so the theoretical steady-state rate is $14 / 2.0 = \mathbf{7.000\text{ packets/sec}}$. Our Wireshark capture (`control_overhead.pcapng`, 698 frames) measured **`7.054 packets/sec`**—within **`+0.77%`** of theory, with zero packets sent to non-neighbours.

**Q24. Why did you have to set `SO_EXCLUSIVEADDRUSE` and handle `SIO_UDP_CONNRESET` on Windows?**  
On Windows, `SO_REUSEADDR` actually allows two processes to bind the same UDP port simultaneously (stealing/splitting packets silently from stale runs), so we use `SO_EXCLUSIVEADDRUSE` to fail fast on port collisions. Also, Windows sends an ICMP Port Unreachable that surfaces asynchronously on UDP sockets as `WSAECONNRESET` (`ConnectionResetError`); disabling `SIO_UDP_CONNRESET` and continuing past it in `discover_routers()` prevents a single closed port from aborting discovery.

**Q25. How do you measure convergence time fairly without counting the stability check window?**  
Because routers don't know globally when the *entire* network has converged, our evaluator polls `fingerprint()` across all routers until nothing changes for a `stable_for` window. Following Section 6.1, it **subtracts `stable_for`** from the measured elapsed time so we report the actual convergence latency rather than the observer's waiting threshold.

**Q26. How does `web/server.py` avoid breaking the rule of "no centralized routing"?**  
When external UDP router processes are running on ports `10001–10006`, `web/server.py` acts purely as a **passive observer**: it sends `QUERY_TABLE` over UDP to read each router's independent table, infers link states from them, and pushes updates to the browser over a WebSocket (`/ws`). It never computes routes itself in that mode (the in-process `Network` simulator is only a fallback if you manually trigger it or no UDP routers are running).

**Q27. What happens if a `DATA` packet is sent *during* the 6-second window after `A–B` fails but before silence timeout expires?**  
`A` still believes `B` is reachable via direct link `A–B` and tries to forward along it. However, `RouterProcess._process_and_forward_data()` checks whether `next_hop` is in `_dropped_links` (and the receiver also drops packets from `_dropped_links`), so the packet is dropped and recorded as `DROPPED_UNREACHABLE`. Once silence timeout triggers and tables reconverge to `A–F–E–B`, new `DATA` packets deliver cleanly (`delivery_ratio = 1.0`).

**Q28. What are the real-world limitations of your implementation, and how would you scale it beyond 6 routers?**  
- **Limitations:** Runs on one host's loopback interface (so timings reflect OS scheduling, not WAN propagation delay), does not modify the OS kernel routing table, uses JSON (verbose vs. binary RIP), has no cryptographic authentication, and `INF = 16` limits network diameter to 15 hops.
- **Scaling:** For larger networks, Distance-Vector suffers from slow convergence, larger tables, and bigger loop risks. Real systems either use **dual-mode/path-vector** (like BGP, carrying the full path to prevent all loops), **DUAL** (like EIGRP), or **Link-State** (like OSPF/IS-IS) with hierarchical areas.

---

## Part 8 — Quick Glossary Cheat-Sheet
`ADVERT` distance-vector message · `Bellman-Ford` shortest-path relaxation equation · `Convergence` all tables stable & correct · `Count-to-infinity` stale-route loop climbing to `INF` · `DATA` simulated user payload packet · `DV` distance vector · `Hop limit` TTL counter · `INF` 16 = unreachable · `Poison reverse` advertise `INF` back to the learner · `RLock` re-entrant thread lock · `Silence timeout` `3 × interval` with no `ADVERT` = dead link · `Split horizon` omit route back to the learner · `Triggered update` immediate advert on table change.

---

## Part 9 — Recommended Code Reading Order
1. `dv_routing/router.py` — the Bellman-Ford brain (start here!)
2. `dv_routing/forwarding.py` & `dv_routing/topology.py` — small, self-contained
3. `dv_routing/udp_transport.py` — UDP socket & JSON layer
4. `dv_routing/router_process.py` — puts everything together with threads & timers
5. `dv_routing/launcher.py` & `cli.py` — how you start and control the network
6. `web/server.py` & `dv_routing/network.py` — observer UI & simulator fallback
7. `demos/` & `tests/` — live experiments and executable specifications
