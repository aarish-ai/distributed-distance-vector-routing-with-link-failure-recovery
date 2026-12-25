#!/usr/bin/env python3
"""Scripted demo: converge → fail a link → reconverge → restore → reconverge."""

# ---------------------------------------------------------------------------
# IS FILE KA ROMAN URDU OVERVIEW (demos/run_failure_recovery.py - Viva Guide)
# ---------------------------------------------------------------------------
# YEH SCRIPT KYA KARTI HAI?
#   Yeh script Distance-Vector (DV) routing ka poora failure-and-recovery lifecycle
#   automatically chala kar dikhati hai:
#     1. CONVERGE  : Sab routers apas mein tables share kar ke shortest paths seekh lete hain.
#     2. LINK FAIL : Aik link (default A-B) ko cut kiya jata hai; routers alternate route par
#                    re-converge ho jate hain.
#     3. RESTORE   : Wahi link wapas jor diya jata hai; routers dobara saste original route par
#                    wapas aa jate hain.
#
# DO MODES SUPPORTED HAIN:
#   * process mode (default): Har router aik alag OS process hota hai aur UDP sockets par baat
#                             karta hai (bilkul asli distributed network ki tarah).
#   * sim mode              : Sab routers aik hi Python process ke andar threads mein chalte hain
#                             (tez testing aur debugging ke liye).
# ---------------------------------------------------------------------------

# Type annotations aur CLI/timing/path handling ke liye standard libraries import karte hain.
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path
from typing import Dict, Optional

# Project root folder ko sys.path ke shuru mein dalte hain taake dv_routing module asani se mil jaye.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

# Core DV simulator classes aur real multi-process UDP launcher controller import karte hain.
from dv_routing import INF, Network, load_topology  # noqa: E402
from dv_routing.launcher import NetworkLauncherController, launch_network  # noqa: E402


# UDP JSON response se aane wali cost (None, "INF", ya string number) ko clean integer mein convert karta hai.
def _parse_cost(cost: object) -> int:
    """Normalizes serialized route costs (int or 'INF') into an integer metric."""
    # Agar cost None ho ya string "INF" ho to usay unreachable constant INF (16) maante hain.
    if cost is None:
        return INF
    if isinstance(cost, str):
        if cost.strip().upper() == "INF":
            return INF
        return int(cost)
    return int(cost)


# Aik router ki table dictionary ko saaf-suthray aligned ASCII table format mein badalta hai taake demo readable ho.
def format_table_dict(router_name: str, table_dict: dict) -> str:
    """Formats a router table dictionary into pretty ASCII lines."""
    # Router ka header aur column titles (Dest, NextHop, Cost) banate hain.
    lines = [f"Router {router_name}"]
    lines.append(f"  {'Dest':<8} {'NextHop':<10} {'Cost':<6}")
    lines.append(f"  {'----':<8} {'-------':<10} {'----':<6}")
    # Har destination ko alphabetical order mein sort kar ke next hop aur cost ki row add karte hain.
    for dest, entry in sorted(table_dict.items()):
        hop = entry.get("next_hop") or "-"
        cost_val = _parse_cost(entry.get("cost"))
        # Agar cost INF ya us se zyada ho to number ki bajaye "INF" print karte hain.
        cost_str = "INF" if cost_val >= INF else str(cost_val)
        lines.append(f"  {dest:<8} {hop:<10} {cost_str:<6}")
    return "\n".join(lines)


# Process mode mein sab router processes ko UDP par poll karta hai jab tak sab ki tables `stable_for` seconds tak unchanged na rahein.
def wait_converged_process(
    controller: NetworkLauncherController,
    stable_for: float = 0.8,
    timeout: float = 20.0,
) -> Dict[str, dict]:
    """Polls router processes until all routing tables stabilize."""
    # Convergence detection ke liye deadline, pichla snapshot, aur stability stopwatch initialize karte hain.
    deadline = time.monotonic() + timeout
    last_snap = None
    stable_since: Optional[float] = None
    target_count = len(controller.router_ports)

    # Deadline tak bar-bar har router se uska current routing table UDP par mangwate hain.
    while time.monotonic() < deadline:
        tables = controller.query_all_tables(timeout=0.4)
        # Sirf tab compare karte hain jab network ke sab routers ne jawab de diya ho.
        if len(tables) == target_count:
            # Sab routers ki tables ka aik hashable tuple snapshot banate hain taake pichle state se exact match check ho sake.
            snap = tuple(
                (r, tuple(sorted((d, e.get("next_hop"), e.get("cost")) for d, e in tbl.items())))
                for r, tbl in sorted(tables.items())
            )
            now = time.monotonic()
            # Agar tables bilkul nahi badlin aur `stable_for` time guzar gaya ho to network converged maan lete hain.
            if snap == last_snap:
                if stable_since is not None and (now - stable_since) >= stable_for:
                    return tables
                if stable_since is None:
                    stable_since = now
            else:
                # Agar koi route update hua ho to naya snapshot save kar ke stability timer reset kar dete hain.
                last_snap = snap
                stable_since = now
        time.sleep(0.1)
    # Timeout hone par jo bhi latest tables hain wahi return kar dete hain.
    return controller.query_all_tables(timeout=0.5)


# Real multi-process UDP mode mein poora 3-stage demo (Converge -> Link Fail -> Link Restore) chalata hai.
def run_process_mode(args: argparse.Namespace, a: str, b: str) -> None:
    # Split-horizon ke sath har router ko alag OS process mein launch karte hain.
    print(f"Launching network in process mode (interval={args.interval}s, base_port={args.base_port})...")
    controller = launch_network(
        topology_file=args.topology,
        interval=args.interval,
        mitigation="split-horizon",
        base_port=args.base_port,
        mode="process",
    )
    # try/finally ensure karta hai ke crash ya Ctrl+C par bhi sab router processes cleanly band ho jayein.
    try:
        # Stage 1: Failure se pehle initial convergence ka intezar aur sab tables print karna.
        print("\n=== BEFORE FAILURE (waiting for convergence) ===")
        tables = wait_converged_process(controller, stable_for=0.8, timeout=20)
        print("\n\n".join(format_table_dict(r, tbl) for r, tbl in sorted(tables.items())))

        # Stage 2: Link a-b ko dono endpoints par DROP_LINK bhej kar fail karte hain aur rerouting ka intezar karte hain.
        print(f"\n=== FAILING LINK {a}-{b} ===")
        controller.fail_link(a, b)
        # Failure ke baad convergence mein thora zyada waqt lag sakta hai is liye stability window interval ke hisab se barhate hain.
        fail_stable = max(1.0, args.interval * 3.5)
        fail_timeout = max(25.0, args.interval * 8.0)
        tables = wait_converged_process(controller, stable_for=fail_stable, timeout=fail_timeout)
        print("\n=== AFTER FAILURE ===")
        print("\n\n".join(format_table_dict(r, tbl) for r, tbl in sorted(tables.items())))

        # Stage 3: Link a-b ko RESTORE_LINK bhej kar wapas up karte hain aur original optimal routes par recovery dikhate hain.
        print(f"\n=== RESTORING LINK {a}-{b} ===")
        controller.restore_link(a, b)
        tables = wait_converged_process(controller, stable_for=0.8, timeout=20)
        print("\n=== AFTER RECOVERY ===")
        print("\n\n".join(format_table_dict(r, tbl) for r, tbl in sorted(tables.items())))
    finally:
        # Aakhir mein sab router processes ko terminate kar ke UDP ports free kar dete hain.
        controller.stop()


# In-process threaded simulation mode mein wahi 3-stage Failure & Recovery demo chalata hai.
def run_sim_mode(args: argparse.Namespace, a: str, b: str) -> None:
    # Topology load kar ke in-memory Network banate hain aur router threads start karte hain.
    topo = load_topology(args.topology)
    net = Network(topo, advertise_interval=args.interval, log=lambda m: None)
    net.start()
    try:
        # Stage 1: Initial convergence ke baad sab routers ki tables print karte hain.
        print("\n=== BEFORE FAILURE (waiting for convergence) ===")
        net.wait_until_converged(stable_for=0.8, timeout=20)
        print("\n\n".join(net.routers[n].format_table() for n in sorted(net.routers)))

        # Stage 2: Link a-b fail karte hain aur alternate paths par re-converge hone ka intezar karte hain.
        print(f"\n=== FAILING LINK {a}-{b} ===")
        net.fail_link(a, b)
        net.wait_until_converged(stable_for=1.0, timeout=25)
        print("\n=== AFTER FAILURE ===")
        print("\n\n".join(net.routers[n].format_table() for n in sorted(net.routers)))

        # Stage 3: Link a-b restore karte hain aur original shortest paths ki wapsi verify karte hain.
        print(f"\n=== RESTORING LINK {a}-{b} ===")
        net.restore_link(a, b)
        net.wait_until_converged(stable_for=0.8, timeout=20)
        print("\n=== AFTER RECOVERY ===")
        print("\n\n".join(net.routers[n].format_table() for n in sorted(net.routers)))
    finally:
        # Simulation ke end par sab threads ko safely stop kar dete hain.
        net.stop()


# CLI entry point: command-line flags (--topology, --fail, --mode, --base-port, --interval) parse kar ke demo chalata hai.
def main() -> None:
    parser = argparse.ArgumentParser(description="Link failure / recovery demo")
    # Topology file aur fail karne wale link ka format define karte hain (default: topologies/default.txt aur A-B).
    parser.add_argument(
        "--topology",
        default=str(ROOT / "topologies" / "default.txt"),
        help="Topology file path",
    )
    parser.add_argument("--fail", default="A-B", help="Link to fail, e.g. A-B")
    # Launch mode (process ya sim), base UDP port, aur periodic advertisement interval ke options define karte hain.
    parser.add_argument(
        "--mode",
        choices=["process", "sim"],
        default="process",
        help="Launch mode: process (default) or sim (in-process threads)",
    )
    parser.add_argument("--base-port", type=int, default=10001, help="Base UDP port for process mode")
    parser.add_argument("--interval", type=float, default=0.25, help="Advertisement interval")
    args = parser.parse_args()

    # "A-B" string ko split kar ke dono endpoint names uppercase mein nikalte hain aur topology summary print karte hain.
    a, b = [part.strip().upper() for part in args.fail.split("-", 1)]
    topo = load_topology(args.topology)
    print(topo.summary())
    print()

    # User ke select kiye hue mode ke mutabiq process ya simulation demo run karte hain.
    if args.mode == "process":
        run_process_mode(args, a, b)
    else:
        run_sim_mode(args, a, b)

    print("\nDemo complete.")


# Directly script execute karne par hi main() chale, import hone par nahi.
if __name__ == "__main__":
    main()
