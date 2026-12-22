# Viva Guide — Distributed Distance-Vector Routing with Link-Failure Recovery

> **Course:** EE 347 — Computer Networks (BSAI-2, Fall 2026) · **Group 5**  
> **Team:** Muhammad Nouman Shakeel (546177) · Aarish Muhammad (542859) · Muhammad Ebrahim Imran (544119)  
>
> **How to use this guide:** Imagine you know *zero* networking. Every concept below is explained **first** like 6 friends passing notes in a room (plain English, no jargon), and **then** mapped to what our code actually does. Read it once like a story, laugh at the slightly cheesy jokes, and you'll walk into the viva able to *visualize* every single packet.  
> At the end: **28 tiered viva questions (Easy → Medium → Complex)**.

---

## Part 0 — The 60-Second Pitch (Memorise This)

**In plain English (like explaining it to your mom):**
> "Imagine 6 friends named A, B, C, D, E, and F sitting in a room. Nobody has the full map of the room—each friend can only talk to the people sitting right next to them. Every 2 seconds, each friend yells to their neighbours: *'Here is how far I think everyone is from me!'* Using those guesses, everyone figures out the cheapest person to hand a message to. If two friends stop talking (a broken link), after 6 seconds of awkward silence the other friend assumes the connection is dead and finds a detour. We also show what happens when two friends accidentally fool each other in a silly loop (*count-to-infinity*), and how we stop them."

**The viva-ready version:**
> "Our project simulates a **decentralized Distance-Vector routing network** of **6 autonomous routers (A–F)**, each running as its own **OS process** and exchanging JSON messages over **IPv4 loopback UDP sockets** (`127.0.0.1`, ports `10001–10006`). Routers share distance vectors only with direct neighbours and run **Bellman-Ford** to compute shortest paths. When a link fails, routers detect **silence** (`3 × interval = 6 s` at `interval=2.0 s`), mark affected routes `INF = 16`, and reroute (e.g., `A→B` switches from direct cost `1` to `A–F–E–B` cost `7`). We demonstrate **count-to-infinity**, mitigate it with **Split Horizon** and **Poison Reverse**, forward `DATA` packets with hop limits, implement bonus features (**rate-limited triggered updates**, **synthetic loss/delay**, **asymmetric topology**), and verify everything with **73 tests**, **T1–T10 benchmarks (5 trials each)**, a **CLI**, a **live WebSocket visualiser**, and a **Wireshark capture** (698 UDP `ADVERT` frames)."

---

## Part 0.5 — The Complete Feature List (Everything Our Project Actually Does)

Before reading *how* anything works, here is **every single feature** we built—in plain English, with zero code needed:

- **6 Independent Routers (`A–F`):** Six separate mini-programs running side-by-side on your laptop (`127.0.0.1`, ports `10001–10006`). No central boss computes routes.
- **Sticky-Note Routing Tables:** Each router tracks every destination, who to hand packets to next (`next_hop`), total cost, and when it last heard an update. `INF = 16` means "unreachable."
- **Bellman-Ford Route Learning:** Every router figures out shortest paths purely from its direct neighbours' cost guesses.
- **Periodic Heartbeats (every `2.0 s` default):** Routers send their tables on a timer so neighbours know the link is still alive.
- **Triggered Updates (on by default):** When a table changes, the router shouts immediately instead of waiting for the timer.
- **Silence-Based Failure Detection (`3 × interval = 6.0 s`):** If a neighbour goes quiet for 3 missed intervals, routes through that neighbour are marked `INF = 16`.
- **Link Failure & Recovery *Without* Deleting Links:** Failing a link makes both ends drop each other's packets (`_dropped_links`); restoring removes the block and lets the protocol rediscover the direct path on its own.
- **Runtime Link-Cost Changes:** You can change any link's cost (e.g., `B–C: 1 → 5`) while the network is live and watch costs ripple across routers.
- **Loop Prevention Toggles:** Switch between `none` (shows count-to-infinity), `split-horizon`, and `poison-reverse`.
- **Real `DATA` Packet Forwarding + TTL:** Send actual user messages (`"hello"`) hop-by-hop across UDP with a `hop_limit` countdown that drops packets at `0`.
- **Hop-by-Hop Path Tracer (`show path A D`):** Walks each router's table one hop at a time to show the live path.
- **CLI + Interactive Viva Prompt (`cli.py`):** Run one-shot commands or stay in an interactive shell.
- **Live Web Visualiser (`web/server.py`):** Draws the network in real time in a browser over WebSocket (`/ws`) by passively polling the 6 routers.
- **Reproducible Demos & 5-Trial Benchmarks (`T1–T10`):** Generates CSV logs (`logs/`) and graphs (`docs/graphs/`), plus a real Wireshark capture (`docs/captures/control_overhead.pcapng`).
- **Bonus 1 — Rate-Limited Triggered Updates:** Coalesces rapid bursts of changes using `min_triggered_interval` (`T9`).
- **Bonus 2 — Synthetic Packet Loss & Delay:** Randomly drops or delays incoming `ADVERT`/`DATA` packets to mimic messy real-world links (`--packet-loss`, `--packet-delay-ms`).
- **Bonus 3 — Asymmetric Multi-Link Topology:** Extra 4-router map (`topologies/asymmetric.txt`) tested in `T10`.

---

## Part 1 — The Basics, With Zero Jargon

### 1.1 What is a router? What is a routing table?
- **In plain English:** A router is a **post-office worker** holding a sticky note. When a letter arrives for `D`, the worker doesn't draw a map—they just look at their sticky note: *"For `D`, hand it to `B` (total effort: 4)."*
- **What the code calls it:** `RouteEntry(next_hop, cost, last_updated)` stored inside `Router.table` in `dv_routing/router.py`.

### 1.2 What is a link cost?
- **In plain English:** It's the "annoyance score" of walking from one friend to the next. Cost `1` = sitting right next to them. Cost `4` = they're across the room and you have to climb over chairs. Everyone prefers the **smallest total score**, not necessarily the fewest friends in between.
- **What the code does:** Every `LINK` in `topologies/*.txt` is a positive integer cost.

### 1.3 Distance-Vector vs. Link-State (the two ways friends navigate)
| Question | Link-State (e.g., OSPF) | **Distance-Vector (our project; e.g., RIP)** |
|---|---|---|
| Plain English | Everyone sends a copy of their local map to the *entire room*, so everyone builds the full map. | Nobody sees the whole room. Everyone just whispers their sticky note to their *direct neighbours*. ("Routing by rumour.") |
| Algorithm | Dijkstra (big global map) | **Bellman-Ford** (local guesses) |
| Downside | More memory & thinking | Slower to hear bad news; can fall into **count-to-infinity** gossip loops |

> *Joke: Distance-Vector routing is basically university group-chat gossip. Nobody knows who actually cancelled the class, everyone just trusts the person sitting next to them.*

### 1.4 The Bellman-Ford Equation — One Sentence!
$$D_x(y) = \min_{v \in \text{neighbours}(x)} \{\, c(x, v) + D_v(y) \,\}$$

- **In plain English:** *"To reach `D`, my cost through neighbour `B` is: (how hard it is to reach `B`) + (how hard `B` says it is to reach `D`). If that's smaller than my current plan, I copy it!"*
- **Example:** `A` knows `A–B` costs `1`. `B` yells: *"I can reach `D` in `3`!"* `A` adds `1 + 3 = 4`. Done.
- **In code (`dv_routing/router.py`):** `candidate = link_cost + adv_cost`.

### 1.5 Core Vocabulary Translated to Normal Human Words
| Jargon | Plain-English One-Liner |
|---|---|
| **Distance Vector (`ADVERT`)** | A friend's sticky note sent to neighbours: *"Here's my cost to everyone."* |
| **Convergence** | Everyone has stopped scribbling on their sticky notes because every path is now settled. |
| **`INF = 16` (Infinity)** | Code word for *"Yeah, bro, that guy is basically on Mars—unreachable."* (RIP uses 16 too, so demos don't take all semester.) |
| **Periodic update** | Yelling your sticky note every `interval` seconds (default `2.0 s`), even if nothing changed—it also proves you're still alive. |
| **Triggered update** | Yelling **immediately** when something changes, instead of waiting for the 2-second timer. |
| **Rate-limited triggered update** | Yelling immediately, *but* taking a quick breath (`min_triggered_interval`) so you don't scream 10 times in a row. (Bonus!) |
| **Hop limit (TTL)** | A stamp on a parcel that counts down (`16 → 15 → ... → 0`) at each person. At `0`, they throw it in the bin so a lost parcel can't be passed around forever. |
| **Silence timeout** | Ghosting rule: if a neighbour doesn't text you for **`3 × interval` (`6.0 s`)**, you assume they're gone and cross out routes going through them. |

### 1.6 The Networking Tools (Translated)
- **UDP (`SOCK_DGRAM`):** Sending a postcard instead of making a phone call. No "hello, are you there?" handshake, no "did you get it?" receipt. Fast and cheap—and if one `ADVERT` postcard gets lost, another one shows up 2 seconds later anyway. *(Real RIP uses UDP port 520.)*
- **Loopback (`127.0.0.1`) & Ports (`10001–10006`):** All 6 friends live inside the **same laptop** (`127.0.0.1` = "me, myself, and I"), each sitting at their own numbered mailbox (`A=10001`, `B=10002`, …, `F=10006`).
- **JSON:** Plain readable text messages like `{"sender": "A", "vector": {"A": 0, "B": 1}}`. Bigger than compact binary, but when you open Wireshark at 2 AM before a viva, you'll be very glad you can actually read it.
- **Processes vs. Threads:** Each router (`A–F`) is its own separate mini-program (**OS process**, launched via `multiprocessing`). Inside each router, **two workers (threads)** run at the same time:
  1. **Ear thread (UDP listener):** Waits for incoming postcards.
  2. **Watch thread (timer loop):** Checks the clock for 6-second silences and 2-second broadcasts.
  They share the same sticky note safely using a lock (`threading.RLock`) so they don't scribble over each other.

> *Joke: Two threads editing the same routing table without a lock is like two chefs trying to flip the same pancake at the same time. Someone's going home hungry.*

---

## Part 2 — Watch It Happen in Your Head (Step-by-Step Story)

### 2.1 How the Network Learns (`A —1— B —1— C`)
1. **Wake up:** `A` only knows itself (`0`) and `B` (`1`). `B` knows `A` (`1`), itself (`0`), `C` (`1`). `C` knows `B` (`1`) and itself (`0`).
2. **`B` speaks to `A`:** *"Hey `A`, my sticky note says `{A:0, B:0, C:1}`."*  
   `A` checks `C`: *"Link to `B` (1) + `B`'s cost to `C` (1) = `2`. I didn't know `C`—writing down `C via B, cost 2`!"*
3. **`B` speaks to `C`:** Same thing! `C` writes down `A via B, cost 2`.
4. **Everyone knows everyone.** That's **convergence**.

### 2.2 What Goes Wrong When `B–C` Breaks (Count-to-Infinity)
Now someone cuts the hallway between `B` and `C`:
1. `B` waits 6 seconds. *Silence from `C`.* `B` says: *"Welp, `C` is gone (`INF = 16`)."*
2. **`A` does NOT hear silence!** `A` is talking to **`B`**, and `B` is still alive and texting `A` every 2 seconds!
3. Before `B` can warn `A`, **`A` sends its old sticky note to `B`**: *"Good news, `B`! I can reach `C` in `2`!"*
4. `B` has no global map—it trusts `A`: *"Oh nice! I'll go to `C` through `A`! Cost `2 + 1 = 3`!"*  
   **The tragic comedy:** `A`'s route to `C` was *going right back through `B`!* They're now pointing at each other like the Spider-Man meme.
5. `B` tells `A`: *"I reach `C` in `3`."* → `A` updates to `4`.  
   `A` tells `B`: *"I reach `C` in `4`."* → `B` updates to `5`.
6. They count up `2 → 3 → 4 → 5 → ... → 16 (INF)` until both finally give up and realize `C` is unreachable.

> *Joke: Count-to-infinity is when you ask your friend where the party is, they say "I'm following you," and you both end up driving until the gas light (`INF = 16`) turns on.*

### 2.3 The Two Fixes (And Why Neither Is Magic)
- **Split Horizon:** *"Don't tell someone about a route you learned FROM them."*  
  So `A` learned `C` from `B` → when `A` sends its sticky note to `B`, it simply **leaves `C` off the list**.
- **Poison Reverse:** *"Actually, DO mention `C`—just lie and say your cost is `INF = 16`."*  
  So `A` tells `B`: *"Don't even think about using me to get to `C`!"* (Slightly bigger message, cancels the bad route faster and more explicitly.)
- **Catch:** Both stop **2-person loops** (`A ↔ B`). With 3+ routers in a ring, a fancier loop can still sneak in (real-world networks fix that with hold-down timers, BGP path-vector lists, or OSPF link-state).

---

## Part 3 — Who Talks to Whom (Architecture Visualized)

```text
  YOU (typing commands) ──► cli.py ───────────────────┐
                            "drop link A–B!"          │ UDP CONTROL postcard
                            "send hello A→D!"         ▼
                                              ┌──────────────────────────┐
                                              │  6 Router People (A–F)   │
                                              │  127.0.0.1 : 10001–10006 │
                                              │   ADVERT ◄──► ADVERT     │
                                              │   DATA   ───► hop-by-hop │
                                              └──────────────────────────┘
                                                      ▲
  YOUR BROWSER ───────────► web/server.py ────────────┘ UDP QUERY_TABLE postcard
                            (just watches & draws!)
```
*Who wakes everyone up and assigns seats `10001–10006`? `dv_routing/launcher.py`!*

### 3.1 The Three Kinds of Postcard (`dv_routing/udp_transport.py`)
| Type | Who sends it to whom | What it actually says in plain English |
|---|---|---|
| **`ADVERT`** | Router → direct neighbour | *"Here's my latest sticky note: `{A:0, B:1, ...}`"* |
| **`DATA`** | Router → `next_hop` toward `dst` | *"Please pass this parcel `'hello'` from `A` to `D`. `hop_limit` left: `15`. Already visited: `['A']`."* |
| **`CONTROL`** | CLI / Web / Launcher → Router | *"Operator orders: `DROP_LINK`, `RESTORE_LINK`, `SET_COST`, `QUERY_TABLE`, `QUERY_DATA`, or `STOP`."* |

### 3.2 What Each File Does (Plain English First → Code Name)
| File | Plain English Role | Key Code Pieces |
|---|---|---|
| `dv_routing/router.py` | **The brain.** Doesn't know what Wi-Fi or UDP even is—just does the sticky-note math. | `INF=16`, `RouteEntry`, `update_from_advertisement`, `set_neighbor`, `invalidate_via`, `build_advertisement`, `snapshot`, `fingerprint` |
| `dv_routing/udp_transport.py` | **The mailbox.** Opens a UDP port, listens for JSON postcards in the background, and drops them in the brain's inbox. | `UDPTransport`, `SO_EXCLUSIVEADDRUSE`, `SIO_UDP_CONNRESET` |
| `dv_routing/forwarding.py` | **The parcel clerk.** Decides: deliver here, hand to `next_hop`, or throw it out (`DROPPED_HOP_LIMIT` / `DROPPED_UNREACHABLE`). | `DataPacket`, `ForwardingResult`, `forward_data_packet` |
| `dv_routing/router_process.py` | **One full living router.** Combines the brain + mailbox + wristwatch (timers), handles silence detection, blocked links, triggered updates, and fake loss/delay. | `RouterProcess`, `_on_udp_message`, `_timer_loop`, `_dropped_links`, `_trigger_advertisement` |
| `dv_routing/launcher.py` | **The event organizer.** Reads the room map, gives each router a port (`10001+`), spawns 6 separate OS processes, and gives Python a remote control. | `NetworkLauncherController`, `multiprocessing.get_context("spawn")` |
| `dv_routing/network.py` | **The stunt double (in-process simulator).** Same brain, but all 6 routers live as threads inside one Python script using `queue.Queue` inboxes—no real sockets. Fast for tests & fallback. | `Network` |
| `dv_routing/topology.py` | **The map reader.** Reads `ROUTER` and `LINK` lines and rejects silly mistakes (self-loops, negative costs, mystery routers). | `Topology` |
| `cli.py` | **Your walkie-talkie.** Lets you type commands (`send`, `link-fail`, `link-restore`, `link-cost`, `show path`, `tables`, `interactive`) that turn into UDP `CONTROL` postcards. | `discover_routers`, `trace_path` |
| `web/server.py` + `web/static/*` | **The TV scoreboard.** Watches the live routers via `QUERY_TABLE` and pushes updates over a WebSocket (`/ws`) to the browser. Never cheats by computing routes itself! | FastAPI app, relative API URLs |
| `demos/*.py` | **The lab experiments.** Scripted demos and the 5-trial benchmark runner that creates the CSVs in `logs/`. | `run_failure_recovery.py`, `run_count_to_infinity.py`, `run_evaluation_suite.py` |
| `tests/` | **The referee.** 73 automated tests making sure nothing is broken. | `pytest` (9 test files) |

### 3.3 The Room Map — Default 6-Router Mesh (`topologies/default.txt`)
```text
   A ----1---- B ----1---- C
   |           |           |
   4           2           3
   |           |           |
   F ----1---- E ----1---- D
```
- Notice the shortcut: **`A–B` costs only `1`**.
- When `A–B` is blocked, **`A` has to take the scenic route**: `A → F (4) → E (1) → B (2)` = total cost **`7`**.
- Other maps in `topologies/`:
  - `count_to_infinity.txt`: `A —1— B —1— C` (the classic loop demo).
  - `triangle.txt`: `X–Y (1)`, `Y–Z (2)`, `Z–X (4)`.
  - `asymmetric.txt` *(Bonus)*: `A–B (1)`, `B–C (1)`, `A–D (4)`, `B–D (5)`, `C–D (2)`.

---

## Part 4 — What Is Going Where & What Is Blocking What? (Every Scenario Visualized)

Forget the code for a minute—here are **6 moving pictures** of exactly what travels where across the whole project.

### 4.1 Startup: Who Wakes Up & Who Speaks First?
```text
launcher.py
  ├── spawns A (port 10001)  ──┐
  ├── spawns B (port 10002)    │  Each router immediately sends its
  ├── spawns C (port 10003)    ├─ initial ADVERT ONLY to its direct
  ├── spawns D (port 10004)    │  neighbours (never to non-neighbours!)
  ├── spawns E (port 10005)    │
  └── spawns F (port 10006)  ──┘
```
*Nobody knows the whole map at `t=0`. After a few rounds of neighbours passing sticky notes back and forth, every router knows how to reach everyone else.*

### 4.2 Link Failure (`A–B`): What Is Blocking What?
```text
YOU run: python cli.py link-fail --endpoint1 A --endpoint2 B
   │
   ├──► UDP CONTROL (DROP_LINK "B") ──► A adds B to its blocklist (_dropped_links)
   └──► UDP CONTROL (DROP_LINK "A") ──► B adds A to its blocklist (_dropped_links)

WHAT IS BLOCKED:    A  ──X──  B   (BOTH ADVERT and DATA between A and B are dropped!)
WHAT IS NOT BLOCKED: A–F, F–E, E–D, D–C, C–B, B–E all keep talking normally!

t = 0–6 s:   A and B keep trying, get silence; any DATA sent across A–B is dropped (DROPPED_UNREACHABLE).
t ≈ 6 s:     Silence timeout (3 × 2 s) fires on BOTH A and B → both mark routes via each other as INF (16).
t ≈ 6 s+:    Triggered ADVERTs spread around the healthy ring (A–F–E–B).
Result:      A now reaches B via F → E → B (cost 4 + 1 + 2 = 7).
On restore:  Blocklist cleared → first ADVERT crosses A–B → direct link (cost 1) wins again!
```

### 4.3 Runtime Cost Change (`B–C: 1 → 5`): How the Ripple Moves
```text
YOU run: python cli.py link-cost --endpoint1 B --endpoint2 C --cost 5
   ├──► B and C both update their direct link cost from 1 to 5
   ├──► B updates every multi-hop route going through C by +4
   └──► B immediately triggers an ADVERT → A hears C is now 6 (1+5), still cheaper than A–B–E–D–C (7), so A stays on B!
```

### 4.4 `DATA` Parcel Journey (`A` → `D`, payload `"hello"`)
```text
A creates parcel (hop_limit=16, hops=[])
  └─► A adds 'A', decrements to 15, looks up D→next_hop=B ──UDP DATA──► B (10002)
        └─► B adds 'B', decrements to 14, looks up D→next_hop=E ──UDP DATA──► E (10005)
              └─► E adds 'E', decrements to 13, looks up D→next_hop=D ──UDP DATA──► D (10004)
                    └─► D adds 'D' → "That's me!" → DELIVERED
```
*If a link along the way is blocked → `DROPPED_UNREACHABLE`. If `hop_limit` hits `0` → `DROPPED_HOP_LIMIT`.*

### 4.5 Bonus Features: Where They Sit in the Flow
- **Synthetic packet loss / delay:** Happens right at the **front door of the receiving router** before it reads an incoming `ADVERT` or `DATA` postcard (`packet_loss_prob` flips a coin to drop it; `packet_delay_ms` makes it wait briefly).
- **Rate-limited triggered updates:** Sits at the **front door of the sending router**—if a table change happens too soon after the last triggered broadcast (`< min_triggered_interval`), it holds back and sends one combined postcard when the cooldown ends.
- **Asymmetric topology (`asymmetric.txt`):** Just a different 4-router room map (`A–B 1, B–C 1, A–D 4, B–D 5, C–D 2`) fed into the exact same system (`T10`).

### 4.6 Web Visualiser: Who Decides vs. Who Only Watches?
```text
Browser ◄──WebSocket /ws── web/server.py ──UDP QUERY_TABLE──► A, B, C, D, E, F
                                         ◄─TABLE_RESPONSE──
```
*When the 6 router processes are running, `web/server.py` is **100% passive**—it just peeks at everyone's sticky notes and draws them. It only runs the in-process stunt double (`network.py`) if no real UDP routers are found or you switch modes manually.*

---

## Part 5 — How the Code Does It (Plain English First → Code Name)

### 5.1 When a Router Receives an `ADVERT` Postcard (`router.py`)
1. **What happens:** Neighbour `B` tells `A`: *"Here's my cost to every destination."* `A` checks each row:
   - *First check:* Is `B` even an active neighbour right now? If the link is down, ignore the postcard.
   - *Math:* `candidate = link_cost(A, B) + B's advertised cost` (capped at `INF = 16`).
   - *Rule 1 (new friend):* Never heard of this destination before (and it's reachable)? Add it!
   - *Rule 2 (cheaper shortcut):* Is `candidate < current.cost`? Switch to the cheaper path!
   - *Rule 3 (believe bad news):* Are we **currently going through `B`** to reach this destination, and `B`'s cost changed (even if it got *worse* or `INF`)? Update it! *(If you ignore bad news from your own guide, you'll follow a cliff forever.)*
   - *Safety net (direct-link fallback):* If the path got worse, check if we have a live **direct wire** to that destination that's cheaper—if yes, use the direct wire instead of forgetting it exists!
   - *Keepalive:* Same cost from same `next_hop`? Just refresh `last_updated`.
2. **Where in code:** `Router.update_from_advertisement()` inside `dv_routing/router.py`, protected by `self._lock` (`RLock`). Returns `True` if any row changed so the caller knows whether to yell a triggered update.

### 5.2 Silence Detection & Blocked Links (`router_process.py`)
- **What happens:** `DROP_LINK` / `RESTORE_LINK` add or remove neighbours from `_dropped_links`. Meanwhile, the watch thread checks every `≤ 50 ms` whether any neighbour has been silent for `3 × interval` seconds.
- **Where in code:** `RouterProcess._on_udp_message()` handles `CONTROL`, `_timer_loop()` runs the silence check and calls `router.invalidate_via(nbr)` + `router.remove_neighbor(nbr)` + `_trigger_advertisement(exclude=nbr)`.

### 5.3 Triggered Updates & Rate Limiting (`router_process.py`)
- **What happens:** On a table change, yell immediately—unless you just yelled within `min_triggered_interval`, in which case set a sticky note (`_pending_triggered = True`) and let the watch thread send one combined update once the cooldown ends.
- **Where in code:** `RouterProcess._trigger_advertisement()` and the flush block inside `_timer_loop()`.

### 5.4 Four Real Bugs We Actually Fixed (Great Viva Stories!)
- **Direct-link amnesia:** If an indirect route broke, a router could forget it had a working direct wire to that neighbour. Fixed by checking `self.neighbors[dest]` as a fallback.
- **Windows `SO_REUSEADDR` stealth collision:** On Windows, two routers could accidentally bind the *same* UDP port silently. Switched to `SO_EXCLUSIVEADDRUSE`.
- **Windows UDP `ConnectionResetError`:** Pinging a closed port throws `WSAECONNRESET` asynchronously on Windows. We disabled `SIO_UDP_CONNRESET` and made `discover_routers()` `continue` instead of quitting.
- **WebSocket thread crash:** Background threads tried to push async browser updates without the main event loop. Fixed by saving `_main_loop = asyncio.get_running_loop()` on startup.

---

## Part 6 — What Our Experiments Actually Proved (`T1–T10`, 5 Trials Each)

Run `python demos/run_evaluation_suite.py --trials 5` → saves CSVs in `logs/` and plots in `docs/graphs/`.

| Test | What we did in plain English | What happened (verified from `REPORT.md`) |
|---|---|---|
| **T1** | Turned on the 6-router mesh and timed how long until sticky notes settled (`interval=0.25 s`, PR) | Converged in **`0.1556 s`** median, `100%` delivery, mean `89.4` msgs (`8,314.2 B`) |
| **T2** | Cut `A–B`, waited, then healed `A–B` | `A→B` cost jumped `1 → 7` (`A–F–E–B`) in **`0.3040 s`**, then snapped back to `1` in **`0.1531 s`** |
| **T3** | Cut `B–C` on `A–B–C` with **no protection** | Classic circus: costs climbed `2 → 3 → 5/6 → 10 → 14 → 16 (INF)` in `0.443 s` |
| **T4** | Same cut, with **Poison Reverse** | Stopped dead in **1 step (`0.051 s`)** |
| **T5** | Same cut, with **Split Horizon** | Stopped dead in **1 step (`0.051 s`)** |
| **T6** | Tested `interval = 1.0 s`, `2.0 s`, `5.0 s` | Median `0.2554 s` / `0.2076 s` / `0.2080 s` (~60 msgs) |
| **T7** | Raised cost of `B–C` from `1` to `5` while running | `A→C` rose `2 → 6` in `0.1528 s` (still cheaper than the `A–B–E–D–C = 7` detour!) |
| **T8** | Flapped a link down/up **5 times** across 5 trials | **`25/25`** cycles recovered cleanly (median `1.2043 s`) |
| **T9 (Bonus)** | Compared Periodic vs. Triggered vs. Rate-Limited over **real UDP** (`interval=0.8 s`, `rate_limit=0.35 s`) | Periodic: `0.8360 s` (`42.0` pkts) · Triggered: **`0.0019 s`** (`47.6` pkts, **~440× faster!**) · Rate-limited: `0.3684 s` (`44.0` pkts) |
| **T10 (Bonus)** | Asymmetric map (`asymmetric.txt`), broke `B–C` | `A→C = 6` (`A–D–C`): PR `0.2021 s` (`88.2` msgs), SH `0.2024 s` (`88.2` msgs), none `0.2225 s` (`101.2` msgs) |

**Wireshark Capture (`docs/captures/control_overhead.pcapng`):**
- In plain English: We eavesdropped on the laptop's loopback (`udp.port >= 10001 and udp.port <= 10006`) while all 6 routers ran at `interval = 2.0 s`.
- Caught **`698`** valid JSON `ADVERT` postcards across `14` directed links (`0` leaks to non-neighbours!).
- Speed: **`7.054 pkts/s`** vs. exact textbook math `14 links ÷ 2.0 s = 7.000 pkts/s` (within **`+0.77%`**!).
- Size: `86,634 B` total (`7.28 kbps`), average frame `124.12 B` (`92.12 B` JSON + `32 B` loopback/IP/UDP headers).

---

## Part 7 — Live Viva Demo Script (Copy-Paste Ready)

```powershell
# Terminal 1: Wake up all 6 router processes (ports 10001–10006)
python -m dv_routing.launcher --topology topologies/default.txt --interval 2.0

# Terminal 2: Boss them around
python cli.py tables                                     # peek at all 6 sticky notes
python cli.py show path A D                              # trace A -> B -> E -> D
python cli.py send --src A --dst D --payload "hello"     # send a real UDP parcel
python cli.py link-fail --endpoint1 A --endpoint2 B      # block hallway A–B
# (wait ~6–8 s for 3 missed adverts = silence timeout)
python cli.py tables                                     # A->B is now via F, cost 7!
python cli.py link-restore --endpoint1 A --endpoint2 B   # reopen A–B (back to cost 1)
python cli.py link-cost --endpoint1 B --endpoint2 C --cost 5

# Count-to-infinity side-by-side
python demos/run_count_to_infinity.py --mitigation none
python demos/run_count_to_infinity.py --mitigation poison-reverse

# Web scoreboard (watches the live UDP routers passively)
python -m web.server --host 127.0.0.1 --port 8765        # open http://127.0.0.1:8765

# Run all 73 referee checks
python -m pytest -v
```

---

## Part 8 — 28 Viva Questions & Answers (Easy → Medium → Complex)

> *Tip: Answer in plain English first, then drop the exact file/function name. Professors love both clarity and proof you actually touched the code.*

### Tier 1: Easy — Fundamentals & Big Picture (Q1–Q9)

**Q1. What does your project do in two simple sentences?**  
We run 6 separate router programs on one laptop that talk over local UDP sockets and figure out shortest paths by sharing only with direct neighbours (Distance-Vector / Bellman-Ford). If a link breaks, they notice the silence, mark the bad route unreachable, find a detour, and keep delivering data packets.

**Q2. What's the difference between routing and forwarding?**  
**Routing** is making the sticky note (control plane: `ADVERT` messages + Bellman-Ford). **Forwarding** is actually passing a parcel using that sticky note (data plane: `DATA` packets, decrementing `hop_limit`, handing to `next_hop`).

**Q3. Distance-Vector vs. Link-State—in one breath?**  
Distance-Vector (RIP, our project) is *"whisper your table to direct neighbours and run Bellman-Ford"*—nobody knows the full map. Link-State (OSPF) is *"flood your direct links to everyone and run Dijkstra"*—everyone knows the full map.

**Q4. Why UDP instead of TCP?**  
Routing updates repeat every 2 seconds and replace old ones automatically, so TCP's handshake, ordering, and retransmission are unnecessary overhead. Real RIP also runs on UDP (port 520).

**Q5. Why is `INF` equal to `16` and not `1,000,000`?**  
Two reasons: it matches the RIP standard (RFC 1058/2453), and it keeps count-to-infinity demos fast instead of counting to a million while the examiner falls asleep. The trade-off is valid costs must stay under 16.

**Q6. Why are all 6 routers on `127.0.0.1` with ports `10001–10006`?**  
`127.0.0.1` is loopback ("this same computer"). Giving each router process its own port lets 6 isolated programs act like 6 separate hosts on one laptop.

**Q7. Why JSON instead of binary packets?**  
JSON is human-readable, built into Python, and effortless to inspect live in Wireshark. The trade-off is larger packets than compact binary headers.

**Q8. What are the 3 message types in your UDP protocol?**  
1. **`ADVERT`** — routing table updates between neighbours.  
2. **`DATA`** — simulated application packets forwarded hop-by-hop.  
3. **`CONTROL`** — operator commands & queries (`DROP_LINK`, `RESTORE_LINK`, `SET_COST`, `QUERY_TABLE`, `QUERY_DATA`, `STOP`).

**Q9. What does `hop_limit` (TTL) do?**  
It's a countdown on every `DATA` packet (`16 → 15 → ... → 0`). If a packet hits `0` before reaching its destination, the router throws it out (`DROPPED_HOP_LIMIT`) so it can never loop forever.

---

### Tier 2: Medium — Protocol Mechanics & Code (Q10–Q19)

**Q10. Where is Bellman-Ford in your code, and what does it do?**  
`Router.update_from_advertisement()` in `dv_routing/router.py`. It computes `candidate = link_cost + adv_cost` (capped at `INF`), then installs the route if the destination is new, if `candidate < current.cost`, or if the update came from `current.next_hop`.

**Q11. Why must a router accept a *worse* cost from its current `next_hop`?**  
Because you're depending on that neighbour for that path! If they say *"bad news, it now costs 7 (or broke = `INF`),"* ignoring them would leave you stuck believing a dead cost forever.

**Q12. Does your project use periodic updates or triggered updates?**  
**Both by default!** Periodic updates run every `interval` seconds (`2.0 s`) as a heartbeat so neighbours know the link is alive. Triggered updates fire *immediately* whenever a table changes so convergence is fast. You can disable or rate-limit triggered updates for experiments (see `T9`).

**Q13. Wait—if silence timeout (`3 × interval`) already removes dead links, why does count-to-infinity still happen?**  
Silence timeout only saves the router **directly touching** the dead link (`B` notices `C` is gone). Distant routers like **`A`** never hear silence because **`B` is still alive** and talking to `A`! So `A` feeds its stale `C: 2` route right back to `B`, tricking `B` into thinking `C` is reachable via `A` at cost `3`.

**Q14. Split Horizon vs. Poison Reverse—what's the difference?**  
- **Split Horizon:** *Omit* any route learned from that neighbour when sending your table back to them.  
- **Poison Reverse:** *Include* it, but set its cost to **`INF = 16`** so they explicitly know not to use you.  
Both live in `Router.build_advertisement()`. Poison Reverse cancels bad routes more explicitly with slightly larger messages.

**Q15. How do you simulate link failure without killing router processes?**  
Both endpoints add each other to `_dropped_links` and silently ignore packets across that edge while keeping topology info in memory. That forces genuine silence-timeout failure detection and instant recovery on `link-restore`.

**Q16. On the default mesh, why does `A→B` cost jump from `1` to `7` after `A–B` fails?**  
Because the cheapest detour is `A → F (4) → E (1) → B (2) = 7`. Once `A–B` heals, the direct link cost `1` wins again immediately.

**Q17. In `T7`, when link `B–C` rises from `1` to `5`, why doesn't `A→C` switch to another path?**  
`A→B→C` becomes `1 + 5 = 6`. The only detour (`A→B→E→D→C`) costs `1 + 2 + 1 + 3 = 7`, which is still more expensive than `6`.

**Q18. Why does `Router` use a `threading.RLock`?**  
Inside each `RouterProcess`, the UDP listener thread and timer thread both read/write `router.table` at the same time. The re-entrant lock (`RLock`) stops race conditions and dictionary-mutation crashes.

**Q19. Why do you have both `router_process.py` and `network.py`?**  
`router_process.py` is the real **multi-process UDP** daemon used for demos, CLI, Wireshark, and compliance. `network.py` is a fast **in-process threaded simulator** (`queue.Queue` inboxes, no sockets) used for quick experiments and as a fallback in the web UI.

---

### Tier 3: Complex — Deep Design, Edge Cases & Results (Q20–Q28)

**Q20. Do Split Horizon and Poison Reverse completely solve count-to-infinity?**  
**No!** They only stop **2-node loops** (`A ↔ B`). Loops of 3+ nodes can still bounce stale costs until `INF`. Real networks handle those with **hold-down timers**, **path-vector routing** (BGP carries the full path), or **Link-State** (OSPF).

**Q21. Explain the "direct-link amnesia" bug you fixed in `router.py`.**  
If router `R` reached direct neighbour `D` through a cheaper *indirect* route via `N`, and `N`'s path broke, naive Bellman-Ford accepted `N`'s worse cost and forgot the live physical link to `D`. In `update_from_advertisement()`, we now check `if dest in self.neighbors and self.neighbors[dest] < candidate:` and fall back to the direct link.

**Q22. How do rate-limited triggered updates work, and what did `T9` show?**  
In `RouterProcess._trigger_advertisement()`, if a change fires before `min_triggered_interval` expires, it sets `_pending_triggered = True` (merging bursts) and flushes when the timer thread sees the cooldown end.  
`T9` (`interval=0.8 s`, `rate_limit=0.35 s`):
- Periodic-only: `0.8360 s`, `42.0` pkts (`3,545.2 B`).
- Triggered (unthrottled): **`0.0019 s`** (~440× faster), `47.6` pkts (`4,059.0 B`).
- Triggered (rate-limited): `0.3684 s`, `44.0` pkts (`3,709.0 B`)—the middle ground between speed and burst control.

**Q23. How does your Wireshark capture prove your implementation matches theory?**  
`default.txt` has 7 undirected links = **14 directed pairs**. At `interval = 2.0 s`, theory predicts `14 / 2.0 = 7.000 pkts/s`. Our capture (`control_overhead.pcapng`, 698 frames) measured **`7.054 pkts/s`** (**`+0.77%`** timer variance) with zero packets sent to non-neighbours.

**Q24. Why did Windows need `SO_EXCLUSIVEADDRUSE` and `SIO_UDP_CONNRESET`?**  
On Windows, `SO_REUSEADDR` silently allows two processes to bind the same UDP port (splitting packets between them), so we switched to `SO_EXCLUSIVEADDRUSE`. Also, probing a closed port causes asynchronous `WSAECONNRESET` errors; disabling `SIO_UDP_CONNRESET` and continuing on `ConnectionResetError` keeps `discover_routers()` from aborting early.

**Q25. How do you measure convergence time fairly without counting the wait window?**  
Our evaluator polls `Router.fingerprint()` across all routers until tables stay unchanged for `stable_for` seconds, then **subtracts `stable_for`** from elapsed time (per Section 6.1) so we report real convergence speed, not the observer's patience.

**Q26. How does `web/server.py` stay faithful to "no centralized routing"?**  
When UDP routers are running on `10001–10006`, `web/server.py` acts purely as a **passive observer**: it sends `QUERY_TABLE` over UDP, reads each router's independent table, infers links for drawing, and pushes updates to the browser via WebSocket (`/ws`). It never calculates routes itself in that mode.

**Q27. What happens to a `DATA` packet sent *right after* `A–B` fails, during the 6-second silence wait?**  
`A` still thinks `A–B` is up and picks `B` as `next_hop`. But `RouterProcess._process_and_forward_data()` sees `B` is in `_dropped_links` (and `B` also drops packets from `A`), so the packet is dropped and recorded as `DROPPED_UNREACHABLE`. Once silence expires and routes reconverge to `A–F–E–B`, delivery returns to `100%`.

**Q28. What are your project's real-world limitations, and how would you scale it?**  
- **Limitations:** Runs on one host's loopback (OS scheduling, not real WAN delay), doesn't modify the OS kernel routing table, verbose JSON instead of binary, no authentication, and `INF = 16` caps network diameter at 15 hops.
- **Scaling:** Beyond small LANs, DV struggles with convergence time and loops. Large networks use **path-vector** (BGP), **DUAL** (EIGRP), or **Link-State** (OSPF/IS-IS) with hierarchical areas.

---

## Part 9 — One-Line Glossary
`ADVERT` sticky-note postcard · `Bellman-Ford` cheapest-neighbour math · `Convergence` everyone's notes settled · `Count-to-infinity` two friends fooling each other up to 16 · `DATA` user parcel · `DV` distance vector · `Hop limit` parcel countdown (TTL) · `INF` 16 = unreachable · `Poison reverse` advertise `INF` back to your guide · `RLock` safe lock for two threads sharing one note · `Silence timeout` 3 missed adverts = dead link · `Split horizon` don't repeat a route back to your guide · `Triggered update` yell immediately when your note changes.

---

## Part 10 — Best Order to Read the Code
1. `dv_routing/router.py` *(the brain — start here!)*
2. `dv_routing/forwarding.py` & `dv_routing/topology.py` *(short & sweet)*
3. `dv_routing/udp_transport.py` *(the mailbox)*
4. `dv_routing/router_process.py` *(brain + mailbox + wristwatch)*
5. `dv_routing/launcher.py` & `cli.py` *(starter & walkie-talkie)*
6. `web/server.py` & `dv_routing/network.py` *(TV scoreboard & stunt double)*
7. `demos/` & `tests/` *(experiments & referee)*
