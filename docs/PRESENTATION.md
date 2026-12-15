# Distributed Distance-Vector Routing with Link-Failure Recovery
**EE 347: Computer Networks (BSAI-2, Fall 2026) — Group 5**  
**Team:** Aarish Muhammad (542859) · Muhammad Nouman Shakeel (546177) · Muhammad Ebrahim Imran (544119)

---

## Slide 1 — Problem Statement & Objectives
- **Problem:** Textbook distance-vector diagrams hide dynamic distributed failures: packet drops, asynchronous updates, silence timeouts, and count-to-infinity loops.
- **Goal:** Build an observable, **truly decentralized** software-router network of independent OS processes communicating strictly over UDP sockets.
- **Key Objectives:**
  1. 6 autonomous router processes (`A–F`) on IPv4 loopback UDP ports `10001–10006` (no central route computation).
  2. Distributed Bellman-Ford (`INF = 16`, self-route `0`) with periodic & triggered UDP `ADVERT`s.
  3. Silence-based failure detection (`3 × interval = 6.0 s`) and automatic alternate-path recovery.
  4. Loop mitigation toggles (**Split Horizon** & **Poison Reverse**) + **Rate-Limited Triggered Updates** (Extension).
  5. Hop-by-hop application `DATA` packet forwarding with `packet_id` and `hop_limit` expiry.

---

## Slide 2 — System Architecture & Wire Protocol
- **Decentralized Control Plane:**
  - `dv_routing/launcher.py` spawns 6 `RouterProcess` instances (`dv_routing/router_process.py`).
  - Each router binds its own `UDPTransport` (`127.0.0.1:10001–10006`) and maintains an isolated `Router` table.
- **JSON-over-UDP Message Types:**
  - `ADVERT`: `{"type": "ADVERT", "sender": "A", "vector": {"A": 0, "B": 1, ...}}`
  - `DATA`: `{"type": "DATA", "src": "A", "dst": "D", "packet_id": "...", "hop_limit": 16, "hops": [...]}`
  - `CONTROL`: `DROP_LINK`, `RESTORE_LINK`, `SET_COST`, `QUERY_TABLE`, `QUERY_DATA`, `STOP`
- **Passive Observers:** `cli.py` and `web/server.py` (`127.0.0.1:8765`) query live UDP tables without computing routes.

---

## Slide 3 — Core Networking Mechanisms
- **Bellman-Ford Relaxation:**
  $$\text{candidate}(R \to D \text{ via } N) = \text{cost}(R, N) + \text{advertised}(N \to D)$$
  Updates if strictly lower, or if the incumbent next hop `N` reports a changed cost (with direct-link fallback).
- **Silence-Based Failure & Recovery:**
  - Failing `A–B` drops `ADVERT`/`DATA` datagrams between `A` and `B` without deleting topology edges.
  - After `3 × interval` silence, `A` and `B` invalidate dependent routes to `INF = 16` and reroute via `A–F–E–B` (cost `7`).
  - Restoring `A–B` immediately reinstates direct cost `1` on the next advertisement.
- **Loop Mitigation:**
  - **None:** `A–B–C` counts to `INF = 16` after `B–C` fails.
  - **Split Horizon:** Omits routes learned from `N` when advertising back to `N`.
  - **Poison Reverse:** Advertises learned routes back to `N` with cost `INF = 16`, halting loops in one cycle.

---

## Slide 4 — Evaluation & Wireshark Evidence
- **5-Trial Benchmark Suite (`T1–T10`):**
  - Baseline convergence (`T1`), single-link failure/recovery (`T2`), count-to-infinity vs. Poison Reverse & Split Horizon (`T3–T5`), interval sweep `1.0s / 2.0s / 5.0s` (`T6`), runtime link cost change (`T7`), 5-cycle transient failure (`T8`).
  - **Bonus Extensions:** Periodic vs. Triggered vs. Rate-Limited Triggered (`T9`) & Asymmetric multi-link mitigation (`T10`).
- **Wireshark Loopback Verification (`docs/captures/control_overhead.pcapng`):**
  - Filter: `udp.port >= 10001 and udp.port <= 10006`
  - **698** valid JSON `ADVERT` UDP frames captured over 95.2s (`7.054 pkt/s` vs. `7.000 pkt/s` theoretical, `86,634 B` wire volume / `7.28 kbps`).

---

## Slide 5 — Live Demonstration Plan & Key Takeaways
1. Launch 6 UDP router processes: `python -m dv_routing.launcher --topology topologies/default.txt --interval 2.0 --mitigation split-horizon`
2. Open passive Web Observer (`http://127.0.0.1:8765`) & inspect live tables (`python cli.py tables`).
3. Trace & forward DATA packet: `python cli.py show path A D` & `python cli.py send --src A --dst D --payload "Test Payload"`.
4. Inject silence failure: `python cli.py link-fail --endpoint1 A --endpoint2 B` → reroutes via `F` (cost `7`) after `6.0 s`.
5. Restore link: `python cli.py link-restore --endpoint1 A --endpoint2 B` → direct cost `1` restored.
6. Demonstrate loop mitigation: `python demos/run_count_to_infinity.py --mitigation none` vs. `--mitigation poison-reverse`.
