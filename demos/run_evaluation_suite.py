#!/usr/bin/env python3
"""Automated Evaluation Suite for Distributed Distance-Vector Routing.

Executes test scenarios T1 through T10 (Section 6.2 + Optional Bonus Extensions):
  * T1:  Baseline convergence (logs/t1_baseline.csv)
  * T2:  Single-link failure & recovery (logs/t2_failure.csv)
  * T3:  Count-to-infinity without fix (logs/t3_loop.csv)
  * T4:  Poison reverse enabled (logs/t4_poison.csv)
  * T5:  Split horizon enabled (logs/t5_split.csv)
  * T6:  Update interval sweep (logs/t6_sweep.csv)
  * T7:  Link cost change at runtime (logs/t7_cost_change.csv)
  * T8:  Repeated transient link failure (logs/t8_transient.csv)
  * T9:  Triggered vs rate-limited vs periodic-only UDP (logs/t9_triggered_vs_periodic.csv)
  * T10: Asymmetric multi-link split horizon vs poison reverse (logs/t10_asymmetric.csv)

Also generates Graphs 1–3 into docs/graphs/ using matplotlib.
"""

# ---------------------------------------------------------------------------
# IS FILE KA ROMAN URDU OVERVIEW (demos/run_evaluation_suite.py - Viva Guide)
# ---------------------------------------------------------------------------
# YEH SCRIPT KYA KARTI HAI?
#   Yeh poora automated benchmark suite hai jo Distance-Vector (DV) routing ke
#   10 experiments (T1 se T10 tak) chalata hai, har experiment ke measurements
#   CSV files (`logs/t1_baseline.csv` .. `logs/t10_asymmetric.csv`) mein save
#   karta hai, aur aakhir mein report/viva ke liye 3 PNG graphs (`docs/graphs/`)
#   generate karta hai.
#
# T1 SE T10 EXPERIMENTS KA KHULASA:
#   * T1  Baseline Convergence  : Default 6-router topology par cold start convergence time & delivery ratio.
#   * T2  Link Failure/Recovery : Link A-B fail kar ke reroute time aur restore kar ke recovery time measure karna.
#   * T3  Count-to-Infinity     : Bina kisi loop mitigation ke A-B-C par B-C fail karna (cost escalation to INF=16).
#   * T4  Poison Reverse        : Wahi B-C failure Poison Reverse ke sath (loop foran ruk jata hai).
#   * T5  Split Horizon         : Wahi B-C failure Split Horizon ke sath (loop foran ruk jata hai).
#   * T6  Interval Sweep        : Advertisement interval (1s, 2s, 5s) badal kar convergence speed vs messages dekhna.
#   * T7  Runtime Cost Change   : Link B-C ki cost 1 -> 5 badal kar adaptation time aur naya path check karna.
#   * T8  Transient Flapping    : Link A-B ko 5 dafa lagatar fail/restore kar ke stability verify karna.
#   * T9  UDP Update Strategies : Real UDP sockets par periodic-only vs triggered vs rate-limited triggered ka muqabla.
#   * T10 Asymmetric Topology   : Asymmetric multi-link graph par none vs split-horizon vs poison-reverse ka comparison.
#
# CHALANE KA TAREEQA:
#   Standard run : python demos/run_evaluation_suite.py --trials 5
#   Fast test    : python demos/run_evaluation_suite.py --trials 1 --fast
# ---------------------------------------------------------------------------
from __future__ import annotations

# CLI flags, CSV writing, JSON byte estimation, OS/Python metadata, statistics, aur path/time utilities import karte hain.
import argparse
import csv
import json
import platform
import statistics
import sys
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple

# Project root folder ko sys.path mein add karte hain taake dv_routing package har folder se import ho sake.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

# Core DV simulator, DATA packet forwarding verification, aur T9 ke real UDP launcher ko import karte hain.
from dv_routing import INF, Network, load_topology  # noqa: E402
from dv_routing.forwarding import DataPacket, forward_data_packet  # noqa: E402
from dv_routing.launcher import launch_network  # noqa: E402

# Reproducibility ke liye host OS aur Python version ko CSV rows mein record karte hain.
HOST_OS = f"{platform.system()} {platform.release()}"
PY_VER = platform.python_version()


# Helper: routing tables ke next_hop pointers follow kar ke src se dst tak ka readable path (e.g. 'A->B->C') banata hai (T7 ke liye).
def _get_path_string(net: Network, src: str, dst: str) -> str:
    """Traces current next-hop path from src to dst."""
    curr = src
    path = [curr]
    # Max 16 hops walk karte hain taake agar koi loop ho to infinite loop na bane.
    for _ in range(16):
        if curr == dst:
            break
        entry = net.routers[curr].table.get(dst)
        if not entry or entry.next_hop is None or entry.next_hop in path or entry.cost >= INF:
            break
        curr = entry.next_hop
        path.append(curr)
    return "->".join(path)


# Helper: aik sample ADVERT JSON packet ki byte length ko total message_count se multiply kar ke control traffic bytes estimate karta hai.
def _estimate_control_bytes(net: Network) -> int:
    """Estimates serialized ADVERT JSON byte volume from message_count and router count."""
    sample_payload = json.dumps({
        "type": "ADVERT",
        "sender": "A",
        "vector": {r: 1 for r in net.routers},
    }).encode("utf-8")
    return net.message_count * len(sample_payload)


# Helper: sab (src, dst) router pairs ke darmiyan simulated DATA packets bhej kar delivery ratio (0.0 .. 1.0) measure karta hai.
def _measure_delivery_ratio(net: Network, pairs: Optional[List[Tuple[str, str]]] = None) -> float:
    """Forwards simulated DATA packets across all (src, dst) pairs and returns delivery ratio."""
    # Agar specific pairs na diye hon to har distinct ordered pair (src != dst) test karte hain.
    routers = sorted(net.routers.keys())
    if pairs is None:
        pairs = [(s, d) for s in routers for d in routers if s != d]
    if not pairs:
        return 1.0
    delivered = 0
    # Har pair ke liye aik DataPacket (hop_limit=16) banate hain aur router-by-router forward kar ke delivery verify karte hain.
    for idx, (src, dst) in enumerate(pairs, 1):
        pkt = DataPacket(src=src, dst=dst, packet_id=f"eval-{idx}", hop_limit=16, payload="eval", hops=[])
        curr = src
        for _ in range(16):
            # Thread lock le kar router ka routing table safely copy karte hain aur forwarding decision lete hain.
            with net.routers[curr]._lock:
                tbl = dict(net.routers[curr].table)
            res = forward_data_packet(pkt, current_router=curr, routing_table=tbl)
            if res.status == "DELIVERED":
                delivered += 1
                break
            if res.status != "FORWARD" or res.next_hop is None:
                break
            curr = res.next_hop
    # Total delivered packets ko total pairs par divide kar ke 4 decimal places tak round karte hain.
    return round(delivered / len(pairs), 4)


# Helper: Section 6.1 ke mutabiq convergence time mein se `stable_for` waiting window minus karta hai taake sirf asli convergence time aaye.
def _subtract_stable(elapsed: float, stable_for: float, converged: bool) -> float:
    """Subtracts stability window from elapsed time per Section 6.1."""
    if not converged:
        return round(elapsed, 4)
    return round(max(0.0, elapsed - stable_for), 4)


# T1 (Baseline Convergence): default 6-router topology par cold start se full convergence time, delivery ratio, aur control overhead measure karta hai.
def run_t1_baseline(default_topo, output_dir: Path, trials: int, fast: bool) -> None:
    print("  [T1] Running Baseline Convergence...")
    # Fast mode mein chhote timers use karte hain taake quick test seconds mein mukammal ho jaye.
    interval = 0.04 if fast else 0.25
    stable_for = 0.1 if fast else 0.6
    timeout = 5.0 if fast else 15.0

    # `t1_baseline.csv` file open kar ke report ke required columns ka header likhte hain.
    csv_path = output_dir / "t1_baseline.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "trial", "timestamp", "router", "dest", "next_hop", "cost",
            "converged_time_sec", "delivery_ratio", "control_messages", "control_bytes",
            "os", "python_version", "mitigation",
        ])

        # Har trial ke liye fresh topology copy aur fresh Network bana kar independent measurement lete hain.
        for trial in range(1, trials + 1):
            from dv_routing.topology import Topology
            topo_copy = Topology(routers=list(default_topo.routers), links=dict(default_topo.links))
            net = Network(topo_copy, advertise_interval=interval, split_horizon=True, poison_reverse=True, log=lambda m: None)
            # Stopwatch start kar ke network chalate hain aur convergence complete hone par net convergence time nikalte hain.
            t0 = time.monotonic()
            now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            net.start()
            ok = net.wait_until_converged(stable_for=stable_for, timeout=timeout)
            conv_time = _subtract_stable(time.monotonic() - t0, stable_for, ok)
            # Convergence ke baad sab pairs par packet delivery ratio aur control messages/bytes record karte hain.
            ratio = _measure_delivery_ratio(net)
            msgs = net.message_count
            cbytes = _estimate_control_bytes(net)

            # Har router ke har destination entry ko CSV ki aik row ke taur par likhte hain.
            for r in sorted(net.routers):
                for dest, entry in sorted(net.routers[r].table.items()):
                    cost_val = entry.cost if entry.cost < INF else "INF"
                    writer.writerow([
                        trial, now_iso, r, dest, entry.next_hop, cost_val,
                        conv_time, ratio, msgs, cbytes, HOST_OS, PY_VER, "poison-reverse",
                    ])
            net.stop()


# T2 (Single-Link Failure & Recovery): link A-B ko fail aur phir restore kar ke reroute/recovery times aur A->B route changes CSV mein log karta hai.
def run_t2_failure(default_topo, output_dir: Path, trials: int, fast: bool) -> None:
    print("  [T2] Running Single-Link Failure & Recovery (A-B)...")
    interval = 0.04 if fast else 0.25
    stable_for = 0.1 if fast else 0.6
    timeout = 5.0 if fast else 15.0

    # `t2_failure.csv` mein baseline, link_fail, aur link_restore teeno events ke metrics record honge.
    csv_path = output_dir / "t2_failure.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "trial", "timestamp", "event", "route_a_to_b_cost", "route_a_to_b_next_hop",
            "reroute_time_sec", "delivery_ratio", "control_messages", "control_bytes",
        ])

        for trial in range(1, trials + 1):
            # Fresh topology copy par network start kar ke pehle initial convergence hasil karte hain.
            from dv_routing.topology import Topology
            topo_copy = Topology(routers=list(default_topo.routers), links=dict(default_topo.links))
            net = Network(topo_copy, advertise_interval=interval, split_horizon=True, poison_reverse=True, log=lambda m: None)
            net.start()
            net.wait_until_converged(stable_for=stable_for, timeout=timeout)

            # Event 1 (baseline): failure se pehle A se B ki direct cost aur next_hop record karte hain.
            entry_b = net.routers["A"].table.get("B")
            cost_b = entry_b.cost if entry_b and entry_b.cost < INF else "INF"
            hop_b = entry_b.next_hop if entry_b else "-"
            writer.writerow([
                trial, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "baseline",
                cost_b, hop_b, 0.0, _measure_delivery_ratio(net), net.message_count, _estimate_control_bytes(net),
            ])

            # Event 2 (link_fail): A-B link ko triggered update ke sath fail kar ke alternate route par reconvergence time measure karte hain.
            t_f0 = time.monotonic()
            net.fail_link("A", "B", triggered_advertise=True)
            ok_f = net.wait_until_converged(stable_for=stable_for, timeout=timeout)
            reroute_time = _subtract_stable(time.monotonic() - t_f0, stable_for, ok_f)
            entry_f = net.routers["A"].table.get("B")
            cost_f = entry_f.cost if entry_f and entry_f.cost < INF else "INF"
            hop_f = entry_f.next_hop if entry_f else "-"
            writer.writerow([
                trial, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "link_fail",
                cost_f, hop_f, reroute_time, _measure_delivery_ratio(net), net.message_count, _estimate_control_bytes(net),
            ])

            # Event 3 (link_restore): A-B link wapas restore kar ke original cheap route par recovery time measure karte hain.
            t_r0 = time.monotonic()
            net.restore_link("A", "B")
            ok_r = net.wait_until_converged(stable_for=stable_for, timeout=timeout)
            restore_time = _subtract_stable(time.monotonic() - t_r0, stable_for, ok_r)
            entry_r = net.routers["A"].table.get("B")
            cost_r = entry_r.cost if entry_r and entry_r.cost < INF else "INF"
            hop_r = entry_r.next_hop if entry_r else "-"
            writer.writerow([
                trial, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "link_restore",
                cost_r, hop_r, restore_time, _measure_delivery_ratio(net), net.message_count, _estimate_control_bytes(net),
            ])

            net.stop()


# T3 (Count-to-Infinity Without Fix): T3 mein bina kisi loop mitigation ke B-C link fail hota hai taake count-to-infinity escalation measure ho sake.
def run_t3_loop(cti_topo, output_dir: Path, trials: int, fast: bool) -> None:
    print("  [T3] Running Count-to-Infinity (No Mitigation)...")
    interval = 0.03 if fast else 0.2
    stable_for = 0.08 if fast else 0.5
    timeout = 4.0 if fast else 10.0

    # `t3_loop.csv` mein har step par time offset aur A->C / B->C ki barhti hui costs log hongi (Graph 2 ki red line).
    csv_path = output_dir / "t3_loop.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["trial", "step", "time_offset_sec", "cost_a_to_c", "cost_b_to_c"])

        for trial in range(1, trials + 1):
            # Split Horizon aur Poison Reverse dono OFF kar ke A-B-C line network start aur converge karte hain.
            net = Network(cti_topo, advertise_interval=interval, split_horizon=False, poison_reverse=False, log=lambda m: None)
            net.start()
            net.wait_until_converged(stable_for=stable_for, timeout=timeout)
            writer.writerow([trial, 0, 0.0, net.route_cost("A", "C"), net.route_cost("B", "C")])

            # B-C link bina triggered update ke fail karte hain aur A ka purana stale advert B ko bhej kar count-to-infinity loop seed karte hain.
            t0 = time.monotonic()
            net.fail_link("B", "C", triggered_advertise=False)
            time.sleep(interval / 2.0 if fast else 0.04)
            net._advertise_from("A")

            # Deadline tak lagatar A->C aur B->C ki cost sample karte hain aur har change ko CSV mein step-by-step likhte hain.
            step = 1
            last_snap = None
            deadline = t0 + (1.2 if fast else 3.5)
            poll_interval = 0.02 if fast else 0.08

            while time.monotonic() < deadline:
                now_offset = round(time.monotonic() - t0, 3)
                cost_a = net.route_cost("A", "C")
                cost_b = net.route_cost("B", "C")
                snap = (cost_a, cost_b)
                if snap != last_snap:
                    last_snap = snap
                    c_a_str = "INF" if cost_a >= INF else cost_a
                    c_b_str = "INF" if cost_b >= INF else cost_b
                    writer.writerow([trial, step, now_offset, c_a_str, c_b_str])
                    step += 1
                    # Jab dono routers INF (16) par pahunch jayein to count-to-infinity complete ho gaya — sampling rok dete hain.
                    if cost_a >= INF and cost_b >= INF:
                        break
                time.sleep(poll_interval)
            net.stop()


# Shared helper (T4 Poison Reverse aur T5 Split Horizon ke liye): mitigation ON kar ke B-C fail karta hai aur check karta hai ke loop foran ruka ya nahi.
def _run_cti_mitigated(cti_topo, csv_path: Path, trials: int, fast: bool, *, split_horizon: bool, poison_reverse: bool) -> None:
    interval = 0.03 if fast else 0.2
    stable_for = 0.08 if fast else 0.5
    timeout = 4.0 if fast else 10.0

    # Output CSV mein har cost change ke sath `loop_stopped` boolean column bhi record karte hain.
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["trial", "step", "time_offset_sec", "cost_a_to_c", "cost_b_to_c", "loop_stopped"])

        for trial in range(1, trials + 1):
            # Requested loop mitigation (Split Horizon ya Poison Reverse) enable kar ke A-B-C network converge karte hain.
            net = Network(
                cti_topo,
                advertise_interval=interval,
                split_horizon=split_horizon,
                poison_reverse=poison_reverse,
                log=lambda m: None,
            )
            net.start()
            net.wait_until_converged(stable_for=stable_for, timeout=timeout)
            writer.writerow([trial, 0, 0.0, net.route_cost("A", "C"), net.route_cost("B", "C"), False])

            # Triggered update ke sath B-C link fail karte hain taake INF foran propagate ho aur loop na bane.
            t0 = time.monotonic()
            net.fail_link("B", "C", triggered_advertise=True)

            step = 1
            last_snap = None
            deadline = t0 + (0.8 if fast else 2.0)
            poll_interval = 0.02 if fast else 0.05

            # Cost changes poll karte hain; jaise hi A aur B dono C ko INF mark kar dein (`stopped=True`), loop rukne ki tasdeeq ho jati hai.
            while time.monotonic() < deadline:
                now_offset = round(time.monotonic() - t0, 3)
                cost_a = net.route_cost("A", "C")
                cost_b = net.route_cost("B", "C")
                stopped = cost_a >= INF and cost_b >= INF
                snap = (cost_a, cost_b)
                if snap != last_snap:
                    last_snap = snap
                    c_a_str = "INF" if cost_a >= INF else cost_a
                    c_b_str = "INF" if cost_b >= INF else cost_b
                    writer.writerow([trial, step, now_offset, c_a_str, c_b_str, stopped])
                    step += 1
                    if stopped:
                        break
                time.sleep(poll_interval)
            net.stop()


# T4 (Poison Reverse): shared mitigated helper ko Split Horizon + Poison Reverse dono ON kar ke chalata hai (`t4_poison.csv`).
def run_t4_poison(cti_topo, output_dir: Path, trials: int, fast: bool) -> None:
    print("  [T4] Running Poison Reverse Mitigation...")
    _run_cti_mitigated(cti_topo, output_dir / "t4_poison.csv", trials, fast, split_horizon=True, poison_reverse=True)


# T5 (Split Horizon): shared mitigated helper ko sirf Split Horizon ON kar ke chalata hai (`t5_split.csv`).
def run_t5_split(cti_topo, output_dir: Path, trials: int, fast: bool) -> None:
    print("  [T5] Running Split Horizon Mitigation...")
    _run_cti_mitigated(cti_topo, output_dir / "t5_split.csv", trials, fast, split_horizon=True, poison_reverse=False)


# T6 (Update Interval Sweep): mukhtalif advertisement intervals (1s, 2s, 5s) par convergence time aur control message overhead ka trade-off measure karta hai.
def run_t6_sweep(default_topo, output_dir: Path, trials: int, fast: bool) -> None:
    print("  [T6] Running Update Interval Sweep...")
    intervals = [0.03, 0.06, 0.1] if fast else [1.0, 2.0, 5.0]

    # `t6_sweep.csv` mein har interval ke liye convergence time, message count, aur control bytes save honge.
    csv_path = output_dir / "t6_sweep.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["trial", "interval_sec", "convergence_time_sec", "message_count", "control_bytes"])

        for trial in range(1, trials + 1):
            for iv in intervals:
                # Stability window aur timeout ko advertisement interval ke mutabiq scale karte hain.
                stable_for = 0.06 if fast else min(iv * 0.5, 1.0)
                timeout = 4.0 if fast else max(15.0, iv * 3.0)
                net = Network(default_topo, advertise_interval=iv, split_horizon=True, poison_reverse=True, log=lambda m: None)
                # Network start kar ke convergence time measure karte hain aur CSV row likh kar network stop karte hain.
                t0 = time.monotonic()
                net.start()
                ok = net.wait_until_converged(stable_for=stable_for, timeout=timeout)
                conv_time = _subtract_stable(time.monotonic() - t0, stable_for, ok)
                writer.writerow([trial, iv, conv_time, net.message_count, _estimate_control_bytes(net)])
                net.stop()


# T7 (Runtime Link Cost Change): chalte hue network mein link B-C ki cost 1 se 5 badal kar A->C ka naya route aur adaptation time measure karta hai.
def run_t7_cost_change(default_topo, output_dir: Path, trials: int, fast: bool) -> None:
    print("  [T7] Running Link Cost Change at Runtime (B-C: 1 -> 5)...")
    interval = 0.04 if fast else 0.25
    stable_for = 0.1 if fast else 0.6
    timeout = 5.0 if fast else 15.0

    # `t7_cost_change.csv` mein purani/nayi cost, purana/naya path, aur adaptation time record hoga.
    csv_path = output_dir / "t7_cost_change.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["trial", "old_cost", "new_cost", "old_route", "new_route", "adaptation_time_sec"])

        for trial in range(1, trials + 1):
            # Fresh topology copy par network converge kar ke cost change se pehle A->C ki cost aur path note karte hain.
            from dv_routing.topology import Topology
            topo_copy = Topology(routers=list(default_topo.routers), links=dict(default_topo.links))
            net = Network(topo_copy, advertise_interval=interval, split_horizon=True, poison_reverse=True, log=lambda m: None)
            net.start()
            net.wait_until_converged(stable_for=stable_for, timeout=timeout)

            old_cost = net.route_cost("A", "C")
            old_route = _get_path_string(net, "A", "C")

            # Link B-C ki cost 5 set kar ke re-convergence time aur naya A->C path record karte hain.
            t0 = time.monotonic()
            net.set_link_cost("B", "C", 5)
            ok = net.wait_until_converged(stable_for=stable_for, timeout=timeout)
            adapt_time = _subtract_stable(time.monotonic() - t0, stable_for, ok)

            new_cost = net.route_cost("A", "C")
            new_route = _get_path_string(net, "A", "C")

            writer.writerow([trial, old_cost, new_cost, old_route, new_route, adapt_time])
            net.stop()


# T8 (Repeated Transient Link Failure): link A-B ko 5 cycles tak bar-bar fail aur restore kar ke flapping links ke neeche protocol ki stability check karta hai.
def run_t8_transient(default_topo, output_dir: Path, trials: int, fast: bool) -> None:
    print("  [T8] Running Repeated Transient Link Failure (5 Cycles)...")
    interval = 0.03 if fast else 0.2
    stable_for = 0.06 if fast else 0.4
    timeout = 4.0 if fast else 12.0

    # `t8_transient.csv` mein har cycle ke fail/restore reconvergence status aur total cycle time likhte hain.
    csv_path = output_dir / "t8_transient.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["trial", "cycle", "fail_reconverged", "restore_reconverged", "time_sec"])

        for trial in range(1, trials + 1):
            # Fresh network start kar ke initial convergence ke baad 5 fail/restore cycles chalate hain.
            from dv_routing.topology import Topology
            topo_copy = Topology(routers=list(default_topo.routers), links=dict(default_topo.links))
            net = Network(topo_copy, advertise_interval=interval, split_horizon=True, poison_reverse=True, log=lambda m: None)
            net.start()
            net.wait_until_converged(stable_for=stable_for, timeout=timeout)

            for cycle in range(1, 6):
                # Har cycle mein pehle A-B fail kar ke reconvergence check karte hain, phir restore kar ke dobara reconvergence verify karte hain.
                t_c0 = time.monotonic()
                net.fail_link("A", "B", triggered_advertise=True)
                fail_ok = net.wait_until_converged(stable_for=stable_for, timeout=timeout)

                net.restore_link("A", "B")
                rest_ok = net.wait_until_converged(stable_for=stable_for, timeout=timeout)
                cyc_time = round(time.monotonic() - t_c0, 4)

                writer.writerow([trial, cycle, fail_ok, rest_ok, cyc_time])
            net.stop()


# T9 (Bonus - Real UDP Update Strategies): asli UDP sockets par periodic-only, triggered (unthrottled), aur rate-limited triggered ka speed vs packet overhead compare karta hai.
def run_t9_triggered_vs_periodic(default_topo, output_dir: Path, trials: int, fast: bool) -> None:
    """Bonus Extension: Real UDP comparison of periodic-only vs triggered vs rate-limited triggered."""
    print("  [T9] Running Triggered vs Rate-Limited vs Periodic-Only (UDP)...")
    interval = 0.25 if fast else 0.8
    rate_limit = 0.1 if fast else 0.35
    # Teeno update modes ki config list: (mode_name, triggered_updates_enabled, min_triggered_interval).
    configs = [
        ("periodic_only", False, 0.0),
        ("triggered_unthrottled", True, 0.0),
        ("triggered_rate_limited", True, rate_limit),
    ]

    # `t9_triggered_vs_periodic.csv` mein convergence time aur real UDP advert packets/bytes record honge (Graph 3 ka data).
    csv_path = output_dir / "t9_triggered_vs_periodic.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["trial", "mode", "convergence_time_sec", "udp_advert_packets", "udp_advert_bytes", "delivery_ratio"])

        for trial in range(1, trials + 1):
            for idx, (mode_name, trig, min_trig) in enumerate(configs):
                # Har config ke liye alag UDP base_port range rakhte hain taake ports apas mein clash na karein.
                base_port = 19500 + (idx * 10)
                ctrl = launch_network(
                    topology_file=default_topo,
                    interval=interval,
                    mitigation="poison-reverse",
                    base_port=base_port,
                    mode="thread",
                    triggered_updates=trig,
                    min_triggered_interval=min_trig,
                )
                try:
                    # UDP tables poll karte hain jab tak sab 6 routers jawab na dein aur A->D ki known optimal cost (4) learn na ho jaye.
                    t0 = time.monotonic()
                    deadline = t0 + (interval * 6.0 + 2.0)
                    converged = False
                    while time.monotonic() < deadline:
                        tbls = ctrl.query_all_tables(timeout=0.3)
                        if len(tbls) == 6 and tbls.get("A", {}).get("D", {}).get("cost") == 4:
                            converged = True
                            break
                        time.sleep(0.05)
                    # Convergence time aur routers ke UDP control packet/byte counters query kar ke CSV mein likhte hain.
                    conv_time = round(time.monotonic() - t0, 4)
                    stats = ctrl.query_control_stats(timeout=0.4)
                    ratio = 1.0 if converged else 0.0
                    writer.writerow([
                        trial, mode_name, conv_time,
                        stats["total_packets"], stats["total_bytes"], ratio,
                    ])
                finally:
                    ctrl.stop()


# T10 (Bonus - Asymmetric Multi-Link Topology): asymmetric topology par none, split-horizon, aur poison-reverse ka comparison karta hai.
def run_t10_asymmetric(asym_topo, output_dir: Path, trials: int, fast: bool) -> None:
    """Bonus Extension: Comparative evaluation on asymmetric multi-link topology."""
    print("  [T10] Running Asymmetric Multi-Link Mitigation Comparison...")
    interval = 0.03 if fast else 0.2
    stable_for = 0.08 if fast else 0.4
    timeout = 4.0 if fast else 10.0

    # Teeno loop mitigation modes ko aik hi asymmetric topology par test karte hain.
    modes = [
        ("none", False, False),
        ("split-horizon", True, False),
        ("poison-reverse", True, True),
    ]

    csv_path = output_dir / "t10_asymmetric.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["trial", "mitigation", "convergence_time_sec", "message_count", "final_cost_a_to_c", "loop_stopped"])

        for trial in range(1, trials + 1):
            for mode_name, sh, pr in modes:
                # Asymmetric network start aur converge kar ke B-C link fail karte hain.
                net = Network(asym_topo, advertise_interval=interval, split_horizon=sh, poison_reverse=pr, log=lambda m: None)
                net.start()
                net.wait_until_converged(stable_for=stable_for, timeout=timeout)

                t0 = time.monotonic()
                net.fail_link("B", "C", triggered_advertise=(mode_name != "none"))
                # Agar mitigation OFF ho to A se stale advert bhej kar count-to-infinity seed karte hain.
                if mode_name == "none":
                    time.sleep(0.02)
                    net._advertise_from("A")
                # Convergence time, total messages, aur final A->C cost record kar ke network band karte hain.
                ok = net.wait_until_converged(stable_for=stable_for, timeout=timeout)
                conv_time = _subtract_stable(time.monotonic() - t0, stable_for, ok)
                cost_ac = net.route_cost("A", "C")
                writer.writerow([trial, mode_name, conv_time, net.message_count, cost_ac, ok])
                net.stop()


# Helper: kisi CSV file ko parh kar har row ko column-header keyed dictionary ki list mein return karta hai.
def _read_csv_rows(path: Path) -> List[Dict[str, str]]:
    with open(path, "r", encoding="utf-8") as f:
        return list(csv.DictReader(f))


# Evaluation CSV files se report/viva ke 3 PNG graphs (`graph1_convergence_time.png`, `graph2_count_to_infinity.png`, `graph3_triggered_vs_periodic.png`) banata hai.
def generate_plots(output_dir: Path, plots_dir: Path) -> None:
    """Generates Graphs 1–3 from CSV benchmark outputs using matplotlib."""
    # Headless 'Agg' backend use karte hain taake bina GUI window khole directly PNG files save hon.
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plots_dir.mkdir(parents=True, exist_ok=True)

    # --- GRAPH 1: T1, T2 (fail/restore), T7, aur T10 (PR) ke convergence times ka median & min-max bar chart ---
    # T1 CSV mein har trial ki multiple router rows hoti hain, is liye unique (trial, time) pairs nikalte hain.
    t1_rows = _read_csv_rows(output_dir / "t1_baseline.csv")
    t1_vals = sorted({(r["trial"], float(r["converged_time_sec"])) for r in t1_rows})
    t1_times = [v for _, v in t1_vals]

    # T2 CSV se link_fail aur link_restore ke reroute times alag-alag extract karte hain.
    t2_rows = _read_csv_rows(output_dir / "t2_failure.csv")
    t2_fail = [float(r["reroute_time_sec"]) for r in t2_rows if r["event"] == "link_fail"]
    t2_rest = [float(r["reroute_time_sec"]) for r in t2_rows if r["event"] == "link_restore"]

    # T7 (cost change) aur T10 (asymmetric poison-reverse) ke times load karte hain.
    t7_rows = _read_csv_rows(output_dir / "t7_cost_change.csv")
    t7_times = [float(r["adaptation_time_sec"]) for r in t7_rows]

    t10_rows = _read_csv_rows(output_dir / "t10_asymmetric.csv")
    t10_pr = [float(r["convergence_time_sec"]) for r in t10_rows if r["mitigation"] == "poison-reverse"]

    # Har scenario ka median aur error bars (median - min, max - median) calculate karte hain.
    labels = ["T1 Baseline", "T2 Fail (A-B)", "T2 Restore", "T7 Cost Δ", "T10 Asym PR"]
    series = [t1_times, t2_fail, t2_rest, t7_times, t10_pr]
    medians = [statistics.median(s) if s else 0.0 for s in series]
    lows = [m - (min(s) if s else 0.0) for m, s in zip(medians, series)]
    highs = [(max(s) if s else 0.0) - m for m, s in zip(medians, series)]

    # Bar chart draw kar ke labels/grid lagate hain aur Graph 1 ko PNG file mein save kar ke memory free karte hain.
    fig, ax = plt.subplots(figsize=(8, 4.5))
    x = list(range(len(labels)))
    ax.bar(x, medians, color="#2563eb", alpha=0.85, yerr=[lows, highs], capsize=5, ecolor="#1e293b")
    ax.set_xticks(x)
    ax.set_xticklabels(labels, rotation=15, ha="right")
    ax.set_ylabel("Convergence Time (s, stability window subtracted)")
    ax.set_title("Graph 1: Convergence Time by Scenario (Median & Range)")
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    fig.tight_layout()
    fig.savefig(plots_dir / "graph1_convergence_time.png", dpi=150)
    plt.close(fig)

    # --- GRAPH 2: Count-to-Infinity cost escalation (T3 red vs T4 green Poison Reverse vs T5 blue Split Horizon) ---
    # Nested helper jo trial 1 ke time_offset (x) aur cost_a_to_c (y) lists nikalta hai ("INF" ko integer 16 bana kar).
    def _parse_cost_series(rows: List[Dict[str, str]]) -> Tuple[List[float], List[int]]:
        t1 = [r for r in rows if r["trial"] == "1"]
        xs = [float(r["time_offset_sec"]) for r in t1]
        ys = [INF if r["cost_a_to_c"] == "INF" else int(r["cost_a_to_c"]) for r in t1]
        return xs, ys

    # T3, T4, aur T5 ki time-series data CSV files se read karte hain.
    t3_x, t3_y = _parse_cost_series(_read_csv_rows(output_dir / "t3_loop.csv"))
    t4_x, t4_y = _parse_cost_series(_read_csv_rows(output_dir / "t4_poison.csv"))
    t5_x, t5_y = _parse_cost_series(_read_csv_rows(output_dir / "t5_split.csv"))

    # Teeno curves aur INF=16 horizontal reference line plot kar ke Graph 2 save karte hain.
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.plot(t3_x, t3_y, marker="o", label="T3: No Mitigation (Loop to INF=16)", color="#dc2626", linewidth=2)
    ax.plot(t4_x, t4_y, marker="s", label="T4: Poison Reverse", color="#16a34a", linewidth=2)
    ax.plot(t5_x, t5_y, marker="^", label="T5: Split Horizon", color="#2563eb", linewidth=2, linestyle="--")
    ax.axhline(INF, color="#64748b", linestyle=":", label="INF = 16")
    ax.set_xlabel("Time Since B–C Link Failure (s)")
    ax.set_ylabel("Router A Advertised Cost to C")
    ax.set_title("Graph 2: Count-to-Infinity Cost Escalation vs. Loop Mitigation")
    ax.legend()
    ax.grid(True, linestyle="--", alpha=0.4)
    fig.tight_layout()
    fig.savefig(plots_dir / "graph2_count_to_infinity.png", dpi=150)
    plt.close(fig)

    # --- GRAPH 3: T9 UDP Update Strategies ka side-by-side comparison (Convergence Speed vs Control Packet Overhead) ---
    t9_rows = _read_csv_rows(output_dir / "t9_triggered_vs_periodic.csv")
    modes = ["periodic_only", "triggered_unthrottled", "triggered_rate_limited"]
    mode_labels = ["Periodic Only", "Triggered (Unthrottled)", "Triggered (Rate-Limited)"]
    conv_means = []
    pkt_means = []
    # Har mode ke sab trials ka average convergence time aur average UDP advert packet count nikalte hain.
    for m in modes:
        sub = [r for r in t9_rows if r["mode"] == m]
        conv_means.append(statistics.mean(float(r["convergence_time_sec"]) for r in sub) if sub else 0.0)
        pkt_means.append(statistics.mean(float(r["udp_advert_packets"]) for r in sub) if sub else 0.0)

    # Do side-by-side subplots banate hain: left par convergence speed aur right par UDP control packet overhead.
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9.5, 4.2))
    xm = list(range(len(modes)))
    ax1.bar(xm, conv_means, color=["#64748b", "#2563eb", "#0d9488"])
    ax1.set_xticks(xm)
    ax1.set_xticklabels(mode_labels, rotation=15, ha="right")
    ax1.set_ylabel("Mean Convergence Time (s)")
    ax1.set_title("UDP Convergence Speed")
    ax1.grid(axis="y", linestyle="--", alpha=0.4)

    # Right subplot par teeno modes ka mean UDP ADVERT packet count plot karte hain.
    ax2.bar(xm, pkt_means, color=["#64748b", "#2563eb", "#0d9488"])
    ax2.set_xticks(xm)
    ax2.set_xticklabels(mode_labels, rotation=15, ha="right")
    ax2.set_ylabel("Mean UDP ADVERT Packets")
    ax2.set_title("UDP Control Overhead")
    ax2.grid(axis="y", linestyle="--", alpha=0.4)

    # Overall title laga kar Graph 3 PNG save karte hain aur figure close kar dete hain.
    fig.suptitle("Graph 3 (Extension): Periodic vs. Triggered vs. Rate-Limited UDP Updates")
    fig.tight_layout()
    fig.savefig(plots_dir / "graph3_triggered_vs_periodic.png", dpi=150)
    plt.close(fig)


# CLI entry point: --output-dir, --plots-dir, --trials, aur --fast options parse kar ke T1..T10 + Graphs 1..3 chalata hai.
def main() -> None:
    parser = argparse.ArgumentParser(description="Automated Evaluation Suite (T1-T10)")
    parser.add_argument("--output-dir", default=str(ROOT / "logs"), help="Output directory for CSV files")
    parser.add_argument("--plots-dir", default=str(ROOT / "docs" / "graphs"), help="Output directory for PNG plots")
    parser.add_argument("--trials", type=int, default=5, help="Number of trials per scenario (default: 5)")
    parser.add_argument("--fast", action="store_true", help="Accelerated timing mode for rapid testing")
    args = parser.parse_args()

    # Output CSV aur PNG graphs ke folders ensure karte hain aur startup summary banner print karte hain.
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)
    plots_dir = Path(args.plots_dir)

    print("=" * 65)
    print("  Automated Evaluation Suite (Section 6.2 + Bonus Benchmarks)")
    print(f"  Trials: {args.trials} | Mode: {'FAST' if args.fast else 'STANDARD'}")
    print(f"  Output Directory: {out.resolve()}")
    print("=" * 65)

    # Teeno required topologies (default 6-router, A-B-C count-to-infinity, aur asymmetric multi-link) load karte hain.
    default_topo = load_topology(ROOT / "topologies" / "default.txt")
    cti_topo = load_topology(ROOT / "topologies" / "count_to_infinity.txt")
    asym_topo = load_topology(ROOT / "topologies" / "asymmetric.txt")

    t_start = time.monotonic()

    # T1 se T10 tak saare benchmarks sequence mein chalate hain aur phir unke CSVs se Graphs 1-3 generate karte hain.
    run_t1_baseline(default_topo, out, args.trials, args.fast)
    run_t2_failure(default_topo, out, args.trials, args.fast)
    run_t3_loop(cti_topo, out, args.trials, args.fast)
    run_t4_poison(cti_topo, out, args.trials, args.fast)
    run_t5_split(cti_topo, out, args.trials, args.fast)
    run_t6_sweep(default_topo, out, args.trials, args.fast)
    run_t7_cost_change(default_topo, out, args.trials, args.fast)
    run_t8_transient(default_topo, out, args.trials, args.fast)
    run_t9_triggered_vs_periodic(default_topo, out, args.trials, args.fast)
    run_t10_asymmetric(asym_topo, out, args.trials, args.fast)
    generate_plots(out, plots_dir)

    # Total execution time aur saved logs/plots paths print kar ke suite complete karte hain.
    total_sec = round(time.monotonic() - t_start, 2)
    print("=" * 65)
    print(f"  All scenarios complete in {total_sec}s.")
    print(f"  Benchmark logs saved to: {out.resolve()}")
    print(f"  Benchmark plots saved to: {plots_dir.resolve()}")
    print("=" * 65)


# Script ko directly run karne par hi main() chale, pytest/imports par nahi.
if __name__ == "__main__":
    main()
