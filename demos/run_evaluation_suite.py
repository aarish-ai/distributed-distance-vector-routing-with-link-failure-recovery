#!/usr/bin/env python3
# ^ Shebang: lets Linux/macOS run this file directly with python3 (ignored on Windows).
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
# BEGINNER'S GUIDE TO THIS FILE
# ---------------------------------------------------------------------------
# WHAT IS THIS? An automated "benchmark robot". Instead of you typing commands
# and eyeballing results, it runs 10 experiments (T1..T10) on the Distance-Vector
# (DV) routing simulator, writes the measurements to CSV files (spreadsheets as
# plain text) in logs/, and draws 3 graphs (PNG pictures) into docs/graphs/.
# These numbers are the evidence used in the project report / viva.
#
# QUICK DV RECAP: each router keeps a table (destination -> next hop, cost) and
# periodically sends it to neighbours ("advertisements"). Neighbours add the link
# cost and keep the cheapest route (Bellman-Ford). When tables stop changing the
# network has CONVERGED. INF (16, as in RIP) means "unreachable".
#
# COUNT-TO-INFINITY: on a line A--B--C, if B-C breaks, A still advertises "I reach
# C at cost 2" to B. B believes it (via A), says "C costs 3" to A, A says 4, ...
# the cost creeps up until it reaches INF. It is a slow routing loop.
#   * Split horizon  = never advertise a route back to the neighbour you learned it from.
#   * Poison reverse = advertise it back but with cost INF ("don't use me for this").
#
# THE BENCHMARKS:
#   T1  Baseline convergence time on the default topology.
#   T2  Fail link A-B, measure reroute time; restore it, measure again.
#   T3  Count-to-infinity with NO protection (shows the cost climbing).
#   T4  Same failure with poison reverse (loop dies immediately).
#   T5  Same failure with split horizon (loop dies).
#   T6  Sweep the advertisement interval (1s, 2s, 5s) vs. convergence time / messages.
#   T7  Change a link cost at runtime (B-C: 1 -> 5) and time the adaptation.
#   T8  Fail/restore A-B five times in a row (stability under flapping links).
#   T9  Real UDP sockets: periodic-only vs triggered vs rate-limited triggered updates.
#   T10 Asymmetric multi-link topology: none vs split horizon vs poison reverse.
#
# TERMS USED BELOW:
#   trial        = one repetition of an experiment (we repeat to see the spread).
#   fast mode    = --fast flag: much shorter timers so the suite runs quickly for testing.
#   stable_for   = how long tables must stay unchanged to call it "converged".
#                  That waiting time is later subtracted from the measured time
#                  (see _subtract_stable) so it is not counted as convergence time.
#   CLI/argparse = the standard library that reads options typed after the script
#                  name (e.g. --trials 3 --fast); see main() at the bottom.
# ---------------------------------------------------------------------------
# Typical usage:  python demos/run_evaluation_suite.py --trials 5
# Quick test:     python demos/run_evaluation_suite.py --trials 1 --fast
# ---------------------------------------------------------------------------
from __future__ import annotations

# argparse: reads command-line options such as --trials and --fast.
import argparse
# csv: writes the measurements as comma-separated rows (opens in Excel).
import csv
# json: used to estimate how many bytes an advertisement would occupy.
import json
# platform: reports the OS and Python version so results are reproducible.
import platform
# statistics: median/mean helpers used when drawing graphs.
import statistics
# sys: used to edit the module search path (sys.path).
import sys
# time: clocks (monotonic for measuring durations) and sleeping.
import time
# Path: portable file path objects.
from pathlib import Path
# Type hints only (they document what types functions take/return).
from typing import Dict, List, Optional, Tuple

# Project root folder: this file is in demos/, so go up one level.
ROOT = Path(__file__).resolve().parents[1]
# Make `import dv_routing` work no matter which folder you run from.
sys.path.insert(0, str(ROOT))

# INF = unreachable cost; Network = simulated routers; load_topology = file reader.
from dv_routing import INF, Network, load_topology  # noqa: E402
# DataPacket / forward_data_packet = simulate forwarding a data packet hop by hop.
from dv_routing.forwarding import DataPacket, forward_data_packet  # noqa: E402
# launch_network = start routers as real UDP endpoints (used by T9).
from dv_routing.launcher import launch_network  # noqa: E402

# Record OS name+version (e.g. 'Windows 11') into the CSVs for reproducibility.
HOST_OS = f"{platform.system()} {platform.release()}"
# Record the Python version too.
PY_VER = platform.python_version()


def _get_path_string(net: Network, src: str, dst: str) -> str:
    # (Helper) Follow next-hop pointers from src to dst and return e.g. 'A->B->C'.
    """Traces current next-hop path from src to dst."""
    # Start at the source router.
    curr = src
    # Remember the path so far.
    path = [curr]
    # At most 16 hops, so a routing loop cannot make us loop forever.
    for _ in range(16):
        # Arrived at the destination: stop.
        if curr == dst:
            break
        # Look up this router's table entry for the destination.
        entry = net.routers[curr].table.get(dst)
        # Stop if: no route, no next hop, next hop already on the path (a loop), or cost is INF.
        if not entry or entry.next_hop is None or entry.next_hop in path or entry.cost >= INF:
            break
        # Move to the next router.
        curr = entry.next_hop
        # Record it in the path.
        path.append(curr)
    # Join the router names with arrows into one printable string.
    return "->".join(path)


def _estimate_control_bytes(net: Network) -> int:
    # (Helper) Roughly estimate control traffic in bytes: messages x size of one sample advert.
    """Estimates serialized ADVERT JSON byte volume from message_count and router count."""
    # Build a sample ADVERT message exactly like the real ones (as JSON).
    sample_payload = json.dumps({
        "type": "ADVERT",
        "sender": "A",
        "vector": {r: 1 for r in net.routers},
    }).encode("utf-8")
    # Total bytes ~ number of messages sent x bytes in one sample message.
    return net.message_count * len(sample_payload)


def _measure_delivery_ratio(net: Network, pairs: Optional[List[Tuple[str, str]]] = None) -> float:
    # (Helper) Send a test packet between every router pair; return the fraction delivered.
    """Forwards simulated DATA packets across all (src, dst) pairs and returns delivery ratio."""
    # Sorted list of router names, for deterministic ordering.
    routers = sorted(net.routers.keys())
    # If the caller gave no specific pairs...
    if pairs is None:
        # ...test every ordered pair of different routers (src != dst).
        pairs = [(s, d) for s in routers for d in routers if s != d]
    # No pairs to test: report perfect delivery (avoids dividing by zero).
    if not pairs:
        return 1.0
    # Counter of packets that arrived.
    delivered = 0
    # Go through each pair; idx numbers them from 1 for unique packet IDs.
    for idx, (src, dst) in enumerate(pairs, 1):
        # Create a data packet with a hop limit of 16 (like TTL in IP).
        pkt = DataPacket(src=src, dst=dst, packet_id=f"eval-{idx}", hop_limit=16, payload="eval", hops=[])
        # The packet starts at the source router.
        curr = src
        # Forward it hop by hop, at most 16 times.
        for _ in range(16):
            # Lock the router's table so we read it while no other thread is changing it.
            with net.routers[curr]._lock:
                # Copy the table so we can use it after releasing the lock.
                tbl = dict(net.routers[curr].table)
            # Ask the forwarding logic what to do with the packet at this router.
            res = forward_data_packet(pkt, current_router=curr, routing_table=tbl)
            # DELIVERED = the packet reached its destination.
            if res.status == "DELIVERED":
                # Count the success.
                delivered += 1
                # Done with this packet.
                break
            # Any status other than FORWARD (or no next hop) = dropped, so give up on this packet.
            if res.status != "FORWARD" or res.next_hop is None:
                break
            # Otherwise move to the next router and repeat.
            curr = res.next_hop
    # Delivery ratio = delivered / total, rounded to 4 decimals (1.0 = 100%).
    return round(delivered / len(pairs), 4)


def _subtract_stable(elapsed: float, stable_for: float, converged: bool) -> float:
    # (Helper) Remove the 'stable_for' waiting window from the elapsed time.
    """Subtracts stability window from elapsed time per Section 6.1."""
    # If it never converged, report the raw elapsed time (it is the timeout).
    if not converged:
        return round(elapsed, 4)
    # Otherwise subtract the stability window; max(0, ...) prevents negative numbers.
    return round(max(0.0, elapsed - stable_for), 4)


def run_t1_baseline(default_topo, output_dir: Path, trials: int, fast: bool) -> None:
    # T1: measure how long the network takes to converge from a cold start.
    print("  [T1] Running Baseline Convergence...")
    # Advertisement interval: fast mode = 0.04 s, normal = 0.25 s.
    interval = 0.04 if fast else 0.25
    # Tables must stay unchanged this long to count as converged.
    stable_for = 0.1 if fast else 0.6
    # Give up waiting after this many seconds.
    timeout = 5.0 if fast else 15.0

    # Output file for T1's results.
    csv_path = output_dir / "t1_baseline.csv"
    # Open the CSV for writing (newline='' is what the csv module needs on Windows).
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        # csv.writer turns Python lists into CSV lines.
        writer = csv.writer(f)
        # First row = column headers.
        writer.writerow([
            "trial", "timestamp", "router", "dest", "next_hop", "cost",
            "converged_time_sec", "delivery_ratio", "control_messages", "control_bytes",
            "os", "python_version", "mitigation",
        ])

        # Repeat the experiment `trials` times.
        for trial in range(1, trials + 1):
            # Import here (inside the loop) because it is only needed for copying topologies.
            from dv_routing.topology import Topology
            # Copy the topology so one trial can never modify the shared original.
            topo_copy = Topology(routers=list(default_topo.routers), links=dict(default_topo.links))
            # Create the network with split horizon + poison reverse on; log=lambda does nothing (silence logs).
            net = Network(topo_copy, advertise_interval=interval, split_horizon=True, poison_reverse=True, log=lambda m: None)
            # Start the stopwatch.
            t0 = time.monotonic()
            # Timestamp in UTC (ISO-8601 format) for the CSV.
            now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            # Start the routers (threads begin exchanging adverts).
            net.start()
            # Wait until tables are stable; ok=False if it timed out.
            ok = net.wait_until_converged(stable_for=stable_for, timeout=timeout)
            # Convergence time = elapsed minus the stability window.
            conv_time = _subtract_stable(time.monotonic() - t0, stable_for, ok)
            # Check that data packets can actually be delivered between all pairs.
            ratio = _measure_delivery_ratio(net)
            # How many control messages were sent in total.
            msgs = net.message_count
            # Estimated control traffic in bytes.
            cbytes = _estimate_control_bytes(net)

            # For every router (alphabetical)...
            for r in sorted(net.routers):
                # ...and every destination in its table...
                for dest, entry in sorted(net.routers[r].table.items()):
                    # Use the word INF in the CSV when unreachable, otherwise the number.
                    cost_val = entry.cost if entry.cost < INF else "INF"
                    # Write one CSV row per (router, destination) table entry.
                    writer.writerow([
                        trial, now_iso, r, dest, entry.next_hop, cost_val,
                        conv_time, ratio, msgs, cbytes, HOST_OS, PY_VER, "poison-reverse",
                    ])
            # Stop all router threads before the next trial.
            net.stop()


def run_t2_failure(default_topo, output_dir: Path, trials: int, fast: bool) -> None:
    # T2: break link A-B, measure how long until routes settle, restore it, measure again.
    print("  [T2] Running Single-Link Failure & Recovery (A-B)...")
    # Timing parameters, same meaning as in T1.
    interval = 0.04 if fast else 0.25
    stable_for = 0.1 if fast else 0.6
    timeout = 5.0 if fast else 15.0

    # Output file for T2.
    csv_path = output_dir / "t2_failure.csv"
    # Open it for writing.
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        # Create the CSV writer.
        writer = csv.writer(f)
        # Header row.
        writer.writerow([
            "trial", "timestamp", "event", "route_a_to_b_cost", "route_a_to_b_next_hop",
            "reroute_time_sec", "delivery_ratio", "control_messages", "control_bytes",
        ])

        # Repeat for each trial.
        for trial in range(1, trials + 1):
            # (Local import used to copy the topology.)
            from dv_routing.topology import Topology
            # Private copy of the topology for this trial.
            topo_copy = Topology(routers=list(default_topo.routers), links=dict(default_topo.links))
            # Build the network with both loop-prevention features on.
            net = Network(topo_copy, advertise_interval=interval, split_horizon=True, poison_reverse=True, log=lambda m: None)
            # Start routers.
            net.start()
            # Wait for initial convergence (the 'before failure' state).
            net.wait_until_converged(stable_for=stable_for, timeout=timeout)

            # Look at what A currently believes about reaching B.
            entry_b = net.routers["A"].table.get("B")
            # Cost to B (or INF).
            cost_b = entry_b.cost if entry_b and entry_b.cost < INF else "INF"
            # Which neighbour A uses to reach B.
            hop_b = entry_b.next_hop if entry_b else "-"
            # Record the 'baseline' state before any failure.
            writer.writerow([
                trial, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "baseline",
                cost_b, hop_b, 0.0, _measure_delivery_ratio(net), net.message_count, _estimate_control_bytes(net),
            ])

            # Start the stopwatch for the failure.
            t_f0 = time.monotonic()
            # Cut link A-B; triggered_advertise=True = tell neighbours immediately.
            net.fail_link("A", "B", triggered_advertise=True)
            # Wait until routing settles again.
            ok_f = net.wait_until_converged(stable_for=stable_for, timeout=timeout)
            # Reroute time = elapsed minus stability window.
            reroute_time = _subtract_stable(time.monotonic() - t_f0, stable_for, ok_f)
            # What does A now think about reaching B (probably via another path)?
            entry_f = net.routers["A"].table.get("B")
            # Cost after failure.
            cost_f = entry_f.cost if entry_f and entry_f.cost < INF else "INF"
            # Next hop after failure.
            hop_f = entry_f.next_hop if entry_f else "-"
            # Record the 'link_fail' event.
            writer.writerow([
                trial, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "link_fail",
                cost_f, hop_f, reroute_time, _measure_delivery_ratio(net), net.message_count, _estimate_control_bytes(net),
            ])

            # Stopwatch for the recovery.
            t_r0 = time.monotonic()
            # Plug the link back in.
            net.restore_link("A", "B")
            # Wait for routes to settle again.
            ok_r = net.wait_until_converged(stable_for=stable_for, timeout=timeout)
            # Restore time.
            restore_time = _subtract_stable(time.monotonic() - t_r0, stable_for, ok_r)
            # A's table entry for B after recovery.
            entry_r = net.routers["A"].table.get("B")
            # Cost after recovery (should be back to the original).
            cost_r = entry_r.cost if entry_r and entry_r.cost < INF else "INF"
            # Next hop after recovery.
            hop_r = entry_r.next_hop if entry_r else "-"
            # Record the 'link_restore' event.
            writer.writerow([
                trial, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "link_restore",
                cost_r, hop_r, restore_time, _measure_delivery_ratio(net), net.message_count, _estimate_control_bytes(net),
            ])

            # Stop the network for this trial.
            net.stop()


def run_t3_loop(cti_topo, output_dir: Path, trials: int, fast: bool) -> None:
    # T3: count-to-infinity with NO split horizon / poison reverse on the A-B-C line.
    print("  [T3] Running Count-to-Infinity (No Mitigation)...")
    # Fast advert interval so the loop plays out quickly.
    interval = 0.03 if fast else 0.2
    # Stability window.
    stable_for = 0.08 if fast else 0.5
    # Timeout.
    timeout = 4.0 if fast else 10.0

    # Output file for T3.
    csv_path = output_dir / "t3_loop.csv"
    # Open for writing.
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        # CSV writer.
        writer = csv.writer(f)
        # Header: step number, time since failure, and A's / B's cost to C.
        writer.writerow(["trial", "step", "time_offset_sec", "cost_a_to_c", "cost_b_to_c"])

        # Each trial.
        for trial in range(1, trials + 1):
            # Network with BOTH protections off (this is the broken baseline).
            net = Network(cti_topo, advertise_interval=interval, split_horizon=False, poison_reverse=False, log=lambda m: None)
            # Start the routers.
            net.start()
            # Let them converge before failing anything.
            net.wait_until_converged(stable_for=stable_for, timeout=timeout)
            # Row for step 0: costs before the failure.
            writer.writerow([trial, 0, 0.0, net.route_cost("A", "C"), net.route_cost("B", "C")])

            # Stopwatch starts at the moment of failure.
            t0 = time.monotonic()
            # Break B-C WITHOUT telling neighbours at once (so stale info can circulate).
            net.fail_link("B", "C", triggered_advertise=False)
            # Brief pause so the failure registers.
            time.sleep(interval / 2.0 if fast else 0.04)
            # Force A to advertise its stale 'C costs 2' route to B; this seeds the loop.
            net._advertise_from("A")

            # Step counter for CSV rows.
            step = 1
            # Previous (cost_a, cost_b) reading; used to log only changes.
            last_snap = None
            # Observe for 1.2 s (fast) or 3.5 s (normal).
            deadline = t0 + (1.2 if fast else 3.5)
            # How often we sample the costs.
            poll_interval = 0.02 if fast else 0.08

            # Sample until the deadline.
            while time.monotonic() < deadline:
                # Seconds since failure.
                now_offset = round(time.monotonic() - t0, 3)
                # A's current cost to C.
                cost_a = net.route_cost("A", "C")
                # B's current cost to C.
                cost_b = net.route_cost("B", "C")
                # Combine into one reading.
                snap = (cost_a, cost_b)
                # Only log when something changed.
                if snap != last_snap:
                    # Remember this reading.
                    last_snap = snap
                    # Write INF instead of a big number.
                    c_a_str = "INF" if cost_a >= INF else cost_a
                    # Same for B.
                    c_b_str = "INF" if cost_b >= INF else cost_b
                    # Add the row to the CSV.
                    writer.writerow([trial, step, now_offset, c_a_str, c_b_str])
                    # Next step number.
                    step += 1
                    # Both costs reached INF: counting to infinity is finished.
                    if cost_a >= INF and cost_b >= INF:
                        # Stop watching.
                        break
                # Wait before the next sample.
                time.sleep(poll_interval)
            # Stop the network.
            net.stop()


def _run_cti_mitigated(cti_topo, csv_path: Path, trials: int, fast: bool, *, split_horizon: bool, poison_reverse: bool) -> None:
    # (Helper shared by T4 and T5) failure test with a mitigation switched on.
    interval = 0.03 if fast else 0.2
    # Stability window.
    stable_for = 0.08 if fast else 0.5
    # Timeout.
    timeout = 4.0 if fast else 10.0

    # Open the output CSV (path supplied by caller).
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        # CSV writer.
        writer = csv.writer(f)
        # Header; loop_stopped=True once both A and B see C as INF.
        writer.writerow(["trial", "step", "time_offset_sec", "cost_a_to_c", "cost_b_to_c", "loop_stopped"])

        # Each trial.
        for trial in range(1, trials + 1):
            # Network configured with the requested mitigation flags.
            net = Network(
                cti_topo,
                advertise_interval=interval,
                split_horizon=split_horizon,
                poison_reverse=poison_reverse,
                log=lambda m: None,
            )
            # Start routers.
            net.start()
            # Wait for initial convergence.
            net.wait_until_converged(stable_for=stable_for, timeout=timeout)
            # Step 0: costs before failure; loop_stopped is False.
            writer.writerow([trial, 0, 0.0, net.route_cost("A", "C"), net.route_cost("B", "C"), False])

            # Stopwatch at failure.
            t0 = time.monotonic()
            # Break B-C and advertise the failure immediately (triggered update).
            net.fail_link("B", "C", triggered_advertise=True)

            # Step counter.
            step = 1
            # Previous reading.
            last_snap = None
            # Observation window (shorter than T3: the loop should die quickly).
            deadline = t0 + (0.8 if fast else 2.0)
            # Sampling period.
            poll_interval = 0.02 if fast else 0.05

            # Sample until the deadline.
            while time.monotonic() < deadline:
                # Seconds since failure.
                now_offset = round(time.monotonic() - t0, 3)
                # A's cost to C.
                cost_a = net.route_cost("A", "C")
                # B's cost to C.
                cost_b = net.route_cost("B", "C")
                # True when both routers know C is unreachable: the loop is stopped.
                stopped = cost_a >= INF and cost_b >= INF
                # Reading to compare with the previous one.
                snap = (cost_a, cost_b)
                # Log only changes.
                if snap != last_snap:
                    # Remember the reading.
                    last_snap = snap
                    # INF as text in the CSV.
                    c_a_str = "INF" if cost_a >= INF else cost_a
                    # Same for B.
                    c_b_str = "INF" if cost_b >= INF else cost_b
                    # Write a row including the loop_stopped flag.
                    writer.writerow([trial, step, now_offset, c_a_str, c_b_str, stopped])
                    # Next step.
                    step += 1
                    # Stop observing once the loop has stopped.
                    if stopped:
                        break
                # Wait before sampling again.
                time.sleep(poll_interval)
            # Stop the network.
            net.stop()


def run_t4_poison(cti_topo, output_dir: Path, trials: int, fast: bool) -> None:
    # T4: run the shared helper with split horizon AND poison reverse on.
    print("  [T4] Running Poison Reverse Mitigation...")
    # Results go to t4_poison.csv.
    _run_cti_mitigated(cti_topo, output_dir / "t4_poison.csv", trials, fast, split_horizon=True, poison_reverse=True)


def run_t5_split(cti_topo, output_dir: Path, trials: int, fast: bool) -> None:
    # T5: run the shared helper with split horizon only.
    print("  [T5] Running Split Horizon Mitigation...")
    # Results go to t5_split.csv.
    _run_cti_mitigated(cti_topo, output_dir / "t5_split.csv", trials, fast, split_horizon=True, poison_reverse=False)


def run_t6_sweep(default_topo, output_dir: Path, trials: int, fast: bool) -> None:
    # T6: how does the advertisement interval affect convergence time and message count?
    print("  [T6] Running Update Interval Sweep...")
    # Intervals to test (fast mode uses tiny ones so tests finish quickly).
    intervals = [0.03, 0.06, 0.1] if fast else [1.0, 2.0, 5.0]

    # Output file for T6.
    csv_path = output_dir / "t6_sweep.csv"
    # Open for writing.
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        # CSV writer.
        writer = csv.writer(f)
        # Header row.
        writer.writerow(["trial", "interval_sec", "convergence_time_sec", "message_count", "control_bytes"])

        # Each trial...
        for trial in range(1, trials + 1):
            # ...and each interval value.
            for iv in intervals:
                # Stability window scales with the interval (but never more than 1 s).
                stable_for = 0.06 if fast else min(iv * 0.5, 1.0)
                # Timeout scales with the interval too.
                timeout = 4.0 if fast else max(15.0, iv * 3.0)
                # Fresh network using this interval.
                net = Network(default_topo, advertise_interval=iv, split_horizon=True, poison_reverse=True, log=lambda m: None)
                # Start the stopwatch.
                t0 = time.monotonic()
                # Start routers.
                net.start()
                # Wait for convergence.
                ok = net.wait_until_converged(stable_for=stable_for, timeout=timeout)
                # Convergence time minus stability window.
                conv_time = _subtract_stable(time.monotonic() - t0, stable_for, ok)
                # Record interval, time, messages sent and estimated bytes.
                writer.writerow([trial, iv, conv_time, net.message_count, _estimate_control_bytes(net)])
                # Stop the network.
                net.stop()


def run_t7_cost_change(default_topo, output_dir: Path, trials: int, fast: bool) -> None:
    # T7: change the cost of link B-C from 1 to 5 at runtime; routes should adapt.
    print("  [T7] Running Link Cost Change at Runtime (B-C: 1 -> 5)...")
    # Timing parameters.
    interval = 0.04 if fast else 0.25
    stable_for = 0.1 if fast else 0.6
    timeout = 5.0 if fast else 15.0

    # Output file for T7.
    csv_path = output_dir / "t7_cost_change.csv"
    # Open for writing.
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        # CSV writer.
        writer = csv.writer(f)
        # Header row.
        writer.writerow(["trial", "old_cost", "new_cost", "old_route", "new_route", "adaptation_time_sec"])

        # Each trial.
        for trial in range(1, trials + 1):
            # (Local import.)
            from dv_routing.topology import Topology
            # Private topology copy.
            topo_copy = Topology(routers=list(default_topo.routers), links=dict(default_topo.links))
            # Network with protections on.
            net = Network(topo_copy, advertise_interval=interval, split_horizon=True, poison_reverse=True, log=lambda m: None)
            # Start routers.
            net.start()
            # Wait for initial convergence.
            net.wait_until_converged(stable_for=stable_for, timeout=timeout)

            # A's cost to C before the change.
            old_cost = net.route_cost("A", "C")
            # Path A uses to reach C before the change.
            old_route = _get_path_string(net, "A", "C")

            # Stopwatch.
            t0 = time.monotonic()
            # Make link B-C cost 5 instead of 1.
            net.set_link_cost("B", "C", 5)
            # Wait until the tables settle again.
            ok = net.wait_until_converged(stable_for=stable_for, timeout=timeout)
            # Adaptation time.
            adapt_time = _subtract_stable(time.monotonic() - t0, stable_for, ok)

            # A's cost to C after the change.
            new_cost = net.route_cost("A", "C")
            # New path (it might now avoid B-C).
            new_route = _get_path_string(net, "A", "C")

            # Write one row per trial.
            writer.writerow([trial, old_cost, new_cost, old_route, new_route, adapt_time])
            # Stop the network.
            net.stop()


def run_t8_transient(default_topo, output_dir: Path, trials: int, fast: bool) -> None:
    # T8: flap link A-B (fail then restore) five times in a row; check stability.
    print("  [T8] Running Repeated Transient Link Failure (5 Cycles)...")
    # Timing parameters.
    interval = 0.03 if fast else 0.2
    stable_for = 0.06 if fast else 0.4
    timeout = 4.0 if fast else 12.0

    # Output file for T8.
    csv_path = output_dir / "t8_transient.csv"
    # Open for writing.
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        # CSV writer.
        writer = csv.writer(f)
        # Header row; the *_reconverged columns say whether the network settled each time.
        writer.writerow(["trial", "cycle", "fail_reconverged", "restore_reconverged", "time_sec"])

        # Each trial.
        for trial in range(1, trials + 1):
            # (Local import.)
            from dv_routing.topology import Topology
            # Private topology copy.
            topo_copy = Topology(routers=list(default_topo.routers), links=dict(default_topo.links))
            # Network with protections on.
            net = Network(topo_copy, advertise_interval=interval, split_horizon=True, poison_reverse=True, log=lambda m: None)
            # Start routers.
            net.start()
            # Initial convergence.
            net.wait_until_converged(stable_for=stable_for, timeout=timeout)

            # Five fail/restore cycles.
            for cycle in range(1, 6):
                # Stopwatch for this cycle.
                t_c0 = time.monotonic()
                # Fail the link and advertise immediately.
                net.fail_link("A", "B", triggered_advertise=True)
                # Did it reconverge after the failure?
                fail_ok = net.wait_until_converged(stable_for=stable_for, timeout=timeout)

                # Restore the link.
                net.restore_link("A", "B")
                # Did it reconverge after the restore?
                rest_ok = net.wait_until_converged(stable_for=stable_for, timeout=timeout)
                # Total time for the whole cycle.
                cyc_time = round(time.monotonic() - t_c0, 4)

                # Log the cycle result.
                writer.writerow([trial, cycle, fail_ok, rest_ok, cyc_time])
            # Stop the network.
            net.stop()


def run_t9_triggered_vs_periodic(default_topo, output_dir: Path, trials: int, fast: bool) -> None:
    # (Optional bonus.) Compare 3 update strategies with real UDP sockets.
    """Bonus Extension: Real UDP comparison of periodic-only vs triggered vs rate-limited triggered."""
    # Announce the experiment.
    print("  [T9] Running Triggered vs Rate-Limited vs Periodic-Only (UDP)...")
    # Advertisement interval.
    interval = 0.25 if fast else 0.8
    # Minimum gap between triggered updates in the rate-limited variant.
    rate_limit = 0.1 if fast else 0.35
    # The three configurations: (name, triggered updates on?, min gap between them).
    configs = [
        # Only periodic timer updates, no instant updates.
        ("periodic_only", False, 0.0),
        # Triggered updates sent instantly with no limit.
        ("triggered_unthrottled", True, 0.0),
        # Triggered updates but at most one per min gap (reduces traffic bursts).
        ("triggered_rate_limited", True, rate_limit),
    ]

    # Output file for T9.
    csv_path = output_dir / "t9_triggered_vs_periodic.csv"
    # Open for writing.
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        # CSV writer.
        writer = csv.writer(f)
        # Header row.
        writer.writerow(["trial", "mode", "convergence_time_sec", "udp_advert_packets", "udp_advert_bytes", "delivery_ratio"])

        # Each trial...
        for trial in range(1, trials + 1):
            # ...and each configuration.
            for idx, (mode_name, trig, min_trig) in enumerate(configs):
                # Different UDP port range per config so runs cannot clash.
                base_port = 19500 + (idx * 10)
                # Start the routers on real UDP sockets (threads inside this process).
                ctrl = launch_network(
                    # Topology file/object to use.
                    topology_file=default_topo,
                    # Advertisement interval.
                    interval=interval,
                    # Use poison reverse.
                    mitigation="poison-reverse",
                    # First UDP port number.
                    base_port=base_port,
                    # 'thread' mode = routers are threads but still talk over UDP.
                    mode="thread",
                    # Enable/disable triggered updates.
                    triggered_updates=trig,
                    # Rate limit between triggered updates.
                    min_triggered_interval=min_trig,
                )
                # try/finally guarantees the routers are stopped.
                try:
                    # Stopwatch.
                    t0 = time.monotonic()
                    # Latest time we will wait.
                    deadline = t0 + (interval * 6.0 + 2.0)
                    # Becomes True when the expected routes are learned.
                    converged = False
                    # Poll until the deadline.
                    while time.monotonic() < deadline:
                        # Ask all routers for their tables over UDP.
                        tbls = ctrl.query_all_tables(timeout=0.3)
                        # Converged when all 6 routers answered and A's cost to D is 4 (the known correct answer).
                        if len(tbls) == 6 and tbls.get("A", {}).get("D", {}).get("cost") == 4:
                            # Mark success.
                            converged = True
                            # Stop polling.
                            break
                        # Short sleep between polls.
                        time.sleep(0.05)
                    # Time it took.
                    conv_time = round(time.monotonic() - t0, 4)
                    # Ask the routers how many UDP control packets/bytes they sent.
                    stats = ctrl.query_control_stats(timeout=0.4)
                    # Delivery ratio: 1.0 if converged else 0.0 (simplified).
                    ratio = 1.0 if converged else 0.0
                    # Write the result row.
                    writer.writerow([
                        trial, mode_name, conv_time,
                        stats["total_packets"], stats["total_bytes"], ratio,
                    ])
                # Always stop routers, even on error.
                finally:
                    # Stop the routers.
                    ctrl.stop()


def run_t10_asymmetric(asym_topo, output_dir: Path, trials: int, fast: bool) -> None:
    # (Optional bonus.) Compare none / split horizon / poison reverse on an asymmetric topology.
    """Bonus Extension: Comparative evaluation on asymmetric multi-link topology."""
    # Announce the experiment.
    print("  [T10] Running Asymmetric Multi-Link Mitigation Comparison...")
    # Timing parameters.
    interval = 0.03 if fast else 0.2
    # Stability window.
    stable_for = 0.08 if fast else 0.4
    # Timeout.
    timeout = 4.0 if fast else 10.0

    # Mitigation modes: (name, split_horizon?, poison_reverse?).
    modes = [
        # No protection.
        ("none", False, False),
        # Split horizon only.
        ("split-horizon", True, False),
        # Split horizon and poison reverse.
        ("poison-reverse", True, True),
    ]

    # Output file for T10.
    csv_path = output_dir / "t10_asymmetric.csv"
    # Open for writing.
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        # CSV writer.
        writer = csv.writer(f)
        # Header row.
        writer.writerow(["trial", "mitigation", "convergence_time_sec", "message_count", "final_cost_a_to_c", "loop_stopped"])

        # Each trial...
        for trial in range(1, trials + 1):
            # ...and each mitigation mode.
            for mode_name, sh, pr in modes:
                # Build the network with these flags.
                net = Network(asym_topo, advertise_interval=interval, split_horizon=sh, poison_reverse=pr, log=lambda m: None)
                # Start routers.
                net.start()
                # Initial convergence.
                net.wait_until_converged(stable_for=stable_for, timeout=timeout)

                # Stopwatch.
                t0 = time.monotonic()
                # Fail B-C; only advertise immediately if a mitigation is active.
                net.fail_link("B", "C", triggered_advertise=(mode_name != "none"))
                # Without mitigation...
                if mode_name == "none":
                    # ...pause briefly...
                    time.sleep(0.02)
                    # ...then make A advertise its stale route to seed the count-to-infinity loop.
                    net._advertise_from("A")
                # Wait for the network to settle (ok=False if it never does within the timeout).
                ok = net.wait_until_converged(stable_for=stable_for, timeout=timeout)
                # Convergence time.
                conv_time = _subtract_stable(time.monotonic() - t0, stable_for, ok)
                # A's final cost to C.
                cost_ac = net.route_cost("A", "C")
                # Record the result.
                writer.writerow([trial, mode_name, conv_time, net.message_count, cost_ac, ok])
                # Stop the network.
                net.stop()


def _read_csv_rows(path: Path) -> List[Dict[str, str]]:
    # (Helper) Open a CSV and read all rows as dictionaries keyed by column header.
    with open(path, "r", encoding="utf-8") as f:
        # list(...) loads every row into memory.
        return list(csv.DictReader(f))


def generate_plots(output_dir: Path, plots_dir: Path) -> None:
    # Draw Graphs 1-3 from the CSV files (matplotlib = Python's plotting library).
    """Generates Graphs 1–3 from CSV benchmark outputs using matplotlib."""
    # Imported here so the suite can run even where matplotlib isn't needed until the end.
    import matplotlib
    # 'Agg' backend draws to files without opening a window.
    matplotlib.use("Agg")
    # pyplot = the plotting interface.
    import matplotlib.pyplot as plt

    # Create the graphs folder if it does not exist yet.
    plots_dir.mkdir(parents=True, exist_ok=True)

    # Graph 1: bar chart of median convergence time per scenario, with min-max error bars.
    # Graph 1: Convergence time median & min-max range across T1, T2, T6, T7, T10
    # Read T1's CSV.
    t1_rows = _read_csv_rows(output_dir / "t1_baseline.csv")
    # Unique (trial, time) pairs: each trial repeats the same time on many rows.
    t1_vals = sorted({(r["trial"], float(r["converged_time_sec"])) for r in t1_rows})
    # Keep only the times.
    t1_times = [v for _, v in t1_vals]

    # Read T2's CSV.
    t2_rows = _read_csv_rows(output_dir / "t2_failure.csv")
    # Failure reroute times.
    t2_fail = [float(r["reroute_time_sec"]) for r in t2_rows if r["event"] == "link_fail"]
    # Restore times.
    t2_rest = [float(r["reroute_time_sec"]) for r in t2_rows if r["event"] == "link_restore"]

    # Read T7's CSV.
    t7_rows = _read_csv_rows(output_dir / "t7_cost_change.csv")
    # Cost-change adaptation times.
    t7_times = [float(r["adaptation_time_sec"]) for r in t7_rows]

    # Read T10's CSV.
    t10_rows = _read_csv_rows(output_dir / "t10_asymmetric.csv")
    # Only the poison-reverse rows of T10.
    t10_pr = [float(r["convergence_time_sec"]) for r in t10_rows if r["mitigation"] == "poison-reverse"]

    # Bar labels.
    labels = ["T1 Baseline", "T2 Fail (A-B)", "T2 Restore", "T7 Cost Δ", "T10 Asym PR"]
    # The data for each bar, in the same order as the labels.
    series = [t1_times, t2_fail, t2_rest, t7_times, t10_pr]
    # Median of each data set (0 if empty).
    medians = [statistics.median(s) if s else 0.0 for s in series]
    # Distance from the median down to the minimum (lower error bar).
    lows = [m - (min(s) if s else 0.0) for m, s in zip(medians, series)]
    # Distance from the median up to the maximum (upper error bar).
    highs = [(max(s) if s else 0.0) - m for m, s in zip(medians, series)]

    # Create a figure 8x4.5 inches with one set of axes.
    fig, ax = plt.subplots(figsize=(8, 4.5))
    # x positions of the bars: 0,1,2,...
    x = list(range(len(labels)))
    # Draw the bars with error bars.
    ax.bar(x, medians, color="#2563eb", alpha=0.85, yerr=[lows, highs], capsize=5, ecolor="#1e293b")
    # Put the ticks at the bar positions...
    ax.set_xticks(x)
    # ...and label them (rotated so they fit).
    ax.set_xticklabels(labels, rotation=15, ha="right")
    # Y-axis label.
    ax.set_ylabel("Convergence Time (s, stability window subtracted)")
    # Chart title.
    ax.set_title("Graph 1: Convergence Time by Scenario (Median & Range)")
    # Light dashed horizontal grid lines.
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    # Adjust spacing so nothing is cut off.
    fig.tight_layout()
    # Save the picture as PNG (150 dots per inch).
    fig.savefig(plots_dir / "graph1_convergence_time.png", dpi=150)
    # Free the figure's memory.
    plt.close(fig)

    # Graph 2: line chart of A's cost to C over time for T3 vs T4 vs T5 (trial 1).
    # Graph 2: Count-to-infinity cost escalation (T3 vs T4 vs T5, trial 1)
    # (Nested helper) Turn CSV rows into x (seconds) and y (cost) lists.
    def _parse_cost_series(rows: List[Dict[str, str]]) -> Tuple[List[float], List[int]]:
        # Keep only trial 1's rows.
        t1 = [r for r in rows if r["trial"] == "1"]
        # x values: time since failure.
        xs = [float(r["time_offset_sec"]) for r in t1]
        # y values: INF text becomes the number INF, otherwise convert to int.
        ys = [INF if r["cost_a_to_c"] == "INF" else int(r["cost_a_to_c"]) for r in t1]
        # Return both lists.
        return xs, ys

    # T3 data (no mitigation).
    t3_x, t3_y = _parse_cost_series(_read_csv_rows(output_dir / "t3_loop.csv"))
    # T4 data (poison reverse).
    t4_x, t4_y = _parse_cost_series(_read_csv_rows(output_dir / "t4_poison.csv"))
    # T5 data (split horizon).
    t5_x, t5_y = _parse_cost_series(_read_csv_rows(output_dir / "t5_split.csv"))

    # New figure.
    fig, ax = plt.subplots(figsize=(8, 4.5))
    # Red line with circles: no mitigation climbs toward 16.
    ax.plot(t3_x, t3_y, marker="o", label="T3: No Mitigation (Loop to INF=16)", color="#dc2626", linewidth=2)
    # Green line with squares: poison reverse.
    ax.plot(t4_x, t4_y, marker="s", label="T4: Poison Reverse", color="#16a34a", linewidth=2)
    # Blue dashed line with triangles: split horizon.
    ax.plot(t5_x, t5_y, marker="^", label="T5: Split Horizon", color="#2563eb", linewidth=2, linestyle="--")
    # Horizontal reference line at INF.
    ax.axhline(INF, color="#64748b", linestyle=":", label="INF = 16")
    # X-axis label.
    ax.set_xlabel("Time Since B–C Link Failure (s)")
    # Y-axis label.
    ax.set_ylabel("Router A Advertised Cost to C")
    # Title.
    ax.set_title("Graph 2: Count-to-Infinity Cost Escalation vs. Loop Mitigation")
    # Show the legend (what each line means).
    ax.legend()
    # Grid.
    ax.grid(True, linestyle="--", alpha=0.4)
    # Fix layout.
    fig.tight_layout()
    # Save the PNG.
    fig.savefig(plots_dir / "graph2_count_to_infinity.png", dpi=150)
    # Free memory.
    plt.close(fig)

    # Graph 3: bar charts comparing the T9 update strategies (time and packets).
    # Graph 3: Bonus — Triggered vs Rate-Limited vs Periodic-Only UDP
    # Read T9's CSV.
    t9_rows = _read_csv_rows(output_dir / "t9_triggered_vs_periodic.csv")
    # Internal mode names as written in the CSV.
    modes = ["periodic_only", "triggered_unthrottled", "triggered_rate_limited"]
    # Human-friendly labels for the charts.
    mode_labels = ["Periodic Only", "Triggered (Unthrottled)", "Triggered (Rate-Limited)"]
    # Will hold the mean convergence time per mode.
    conv_means = []
    # Will hold the mean packet count per mode.
    pkt_means = []
    # For each mode...
    for m in modes:
        # ...pick that mode's rows...
        sub = [r for r in t9_rows if r["mode"] == m]
        # ...average their convergence times (0 if none)...
        conv_means.append(statistics.mean(float(r["convergence_time_sec"]) for r in sub) if sub else 0.0)
        # ...and average their packet counts.
        pkt_means.append(statistics.mean(float(r["udp_advert_packets"]) for r in sub) if sub else 0.0)

    # Figure with two side-by-side charts.
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9.5, 4.2))
    # Bar positions.
    xm = list(range(len(modes)))
    # Left chart: mean convergence time.
    ax1.bar(xm, conv_means, color=["#64748b", "#2563eb", "#0d9488"])
    # Tick positions.
    ax1.set_xticks(xm)
    # Tick labels.
    ax1.set_xticklabels(mode_labels, rotation=15, ha="right")
    # Y label.
    ax1.set_ylabel("Mean Convergence Time (s)")
    # Title.
    ax1.set_title("UDP Convergence Speed")
    # Grid.
    ax1.grid(axis="y", linestyle="--", alpha=0.4)

    # Right chart: mean control packets (overhead).
    ax2.bar(xm, pkt_means, color=["#64748b", "#2563eb", "#0d9488"])
    # Tick positions.
    ax2.set_xticks(xm)
    # Tick labels.
    ax2.set_xticklabels(mode_labels, rotation=15, ha="right")
    # Y label.
    ax2.set_ylabel("Mean UDP ADVERT Packets")
    # Title.
    ax2.set_title("UDP Control Overhead")
    # Grid.
    ax2.grid(axis="y", linestyle="--", alpha=0.4)

    # Overall title above both charts.
    fig.suptitle("Graph 3 (Extension): Periodic vs. Triggered vs. Rate-Limited UDP Updates")
    # Fix layout.
    fig.tight_layout()
    # Save the PNG.
    fig.savefig(plots_dir / "graph3_triggered_vs_periodic.png", dpi=150)
    # Free memory.
    plt.close(fig)


def main() -> None:
    # Create the argument parser (its description shows in --help).
    parser = argparse.ArgumentParser(description="Automated Evaluation Suite (T1-T10)")
    # --output-dir: where CSV files go (default: logs/).
    parser.add_argument("--output-dir", default=str(ROOT / "logs"), help="Output directory for CSV files")
    # --plots-dir: where PNG graphs go (default: docs/graphs/).
    parser.add_argument("--plots-dir", default=str(ROOT / "docs" / "graphs"), help="Output directory for PNG plots")
    # --trials: repetitions per experiment (int, default 5).
    parser.add_argument("--trials", type=int, default=5, help="Number of trials per scenario (default: 5)")
    # --fast: a boolean flag. action='store_true' means: present -> True, absent -> False.
    parser.add_argument("--fast", action="store_true", help="Accelerated timing mode for rapid testing")
    # Read what the user typed and store it in `args`.
    args = parser.parse_args()

    # Convert the output dir text to a Path.
    out = Path(args.output_dir)
    # Create it if missing (parents=True also creates parent folders; exist_ok avoids errors).
    out.mkdir(parents=True, exist_ok=True)
    # Graph folder as a Path.
    plots_dir = Path(args.plots_dir)

    # Print a banner (65 '=' characters).
    print("=" * 65)
    # Title line.
    print("  Automated Evaluation Suite (Section 6.2 + Bonus Benchmarks)")
    # Show the chosen settings.
    print(f"  Trials: {args.trials} | Mode: {'FAST' if args.fast else 'STANDARD'}")
    # Where the CSVs will be saved (absolute path).
    print(f"  Output Directory: {out.resolve()}")
    # Closing banner line.
    print("=" * 65)

    # Load the 6-router default topology.
    default_topo = load_topology(ROOT / "topologies" / "default.txt")
    # Load the A-B-C line used for count-to-infinity.
    cti_topo = load_topology(ROOT / "topologies" / "count_to_infinity.txt")
    # Load the asymmetric multi-link topology (T10).
    asym_topo = load_topology(ROOT / "topologies" / "asymmetric.txt")

    # Start the total-time stopwatch.
    t_start = time.monotonic()

    # Run T1 .. T10 in order; each writes its CSV into the output folder.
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
    # Create the 3 graphs from the CSVs.
    generate_plots(out, plots_dir)

    # Total run time in seconds.
    total_sec = round(time.monotonic() - t_start, 2)
    # Banner.
    print("=" * 65)
    # Report the total time.
    print(f"  All scenarios complete in {total_sec}s.")
    # Tell the user where the logs are.
    print(f"  Benchmark logs saved to: {out.resolve()}")
    # ...and where the graphs are.
    print(f"  Benchmark plots saved to: {plots_dir.resolve()}")
    # Banner.
    print("=" * 65)


# Run main() only when executed directly, not when imported (e.g. by tests).
if __name__ == "__main__":
    main()
