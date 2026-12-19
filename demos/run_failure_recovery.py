#!/usr/bin/env python3
# ^ Shebang: lets Linux/macOS run this file directly with python3 (ignored on Windows).
"""Scripted demo: converge → fail a link → reconverge → restore → reconverge."""

# ---------------------------------------------------------------------------
# BEGINNER'S GUIDE TO THIS FILE
# ---------------------------------------------------------------------------
# What it shows: the life-cycle of a Distance-Vector network:
#   1. CONVERGE : routers exchange tables until nobody's table changes any more.
#   2. FAIL     : we "cut" one link (default A-B). Routers notice, and the
#                 tables change again to route around the break.
#   3. RESTORE  : we plug the link back; routes become cheap again.
#   Each stage prints every router's table so you can compare before/after.
#
# Two modes:
#   * process : each router is a separate OS process talking over UDP sockets
#               (closest to a real network). Controlled via a launcher object.
#   * sim     : routers are threads inside this one process (simpler/faster).
#
# CLI concept - argparse: a standard library that turns the words typed after
# the script name (e.g. `--fail A-B --mode sim`) into a Python object `args`,
# with types, defaults and a free `--help` page.
# ---------------------------------------------------------------------------

# Delay evaluating type hints (compat with older Pythons).
from __future__ import annotations

# argparse: command-line option parsing.
import argparse
# sys: used to edit the import path.
import sys
# time: sleeping and measuring time.
import time
# Path: portable file-path handling.
from pathlib import Path
# Dict/Optional: only for type hints (documentation for humans and tools).
from typing import Dict, Optional

# Absolute path of the project folder (this file lives in demos/, so go up one level).
ROOT = Path(__file__).resolve().parents[1]
# Allow `import dv_routing` regardless of where the script is launched from.
sys.path.insert(0, str(ROOT))

# INF = "unreachable" cost, Network = in-process simulation, load_topology = file reader.
from dv_routing import INF, Network, load_topology  # noqa: E402
# Launcher = starts routers as real processes; controller = remote control for them.
from dv_routing.launcher import NetworkLauncherController, launch_network  # noqa: E402


def _parse_cost(cost: object) -> int:
    """Normalizes serialized route costs (int or 'INF') into an integer metric."""
    # Data that travelled between processes (JSON) may have None for "no route".
    if cost is None:
        # Treat a missing cost as unreachable.
        return INF
    # Costs may arrive as text, e.g. "INF" or "3".
    if isinstance(cost, str):
        # Case-insensitive, whitespace-tolerant check for the word INF.
        if cost.strip().upper() == "INF":
            return INF
        # Otherwise it is a number written as text.
        return int(cost)
    # Already a number (or number-like): make sure it is an int.
    return int(cost)


def format_table_dict(router_name: str, table_dict: dict) -> str:
    """Formats a router table dictionary into pretty ASCII lines."""
    # First line: which router this table belongs to.
    lines = [f"Router {router_name}"]
    # Column headers; "<8" left-aligns text in a field 8 characters wide.
    lines.append(f"  {'Dest':<8} {'NextHop':<10} {'Cost':<6}")
    # Underline row for the headers.
    lines.append(f"  {'----':<8} {'-------':<10} {'----':<6}")
    # One row per destination, in alphabetical order for stable output.
    for dest, entry in sorted(table_dict.items()):
        # next_hop = the neighbour to forward to; "-" when there is none.
        hop = entry.get("next_hop") or "-"
        # Convert the stored cost into an integer.
        cost_val = _parse_cost(entry.get("cost"))
        # Print "INF" instead of the internal big number.
        cost_str = "INF" if cost_val >= INF else str(cost_val)
        # Add the formatted row.
        lines.append(f"  {dest:<8} {hop:<10} {cost_str:<6}")
    # Join all lines into one multi-line string.
    return "\n".join(lines)


def wait_converged_process(
    controller: NetworkLauncherController,
    stable_for: float = 0.8,
    timeout: float = 20.0,
) -> Dict[str, dict]:
    """Polls router processes until all routing tables stabilize."""
    # Latest moment we are willing to keep waiting.
    deadline = time.monotonic() + timeout
    # The previous snapshot of all tables (to detect change).
    last_snap = None
    # When the tables last became "unchanged" (None = not currently stable).
    stable_since: Optional[float] = None
    # How many routers we expect to answer.
    target_count = len(controller.router_ports)

    # Poll until the deadline.
    while time.monotonic() < deadline:
        # Ask every router process for its table (over UDP), waiting up to 0.4 s.
        tables = controller.query_all_tables(timeout=0.4)
        # Only judge once ALL routers have replied.
        if len(tables) == target_count:
            # Build a hashable, order-independent "photo" of every table:
            # (router, ((dest, next_hop, cost), ...)) for all routers.
            snap = tuple(
                (r, tuple(sorted((d, e.get("next_hop"), e.get("cost")) for d, e in tbl.items())))
                for r, tbl in sorted(tables.items())
            )
            # Time of this check.
            now = time.monotonic()
            # Same photo as last time = nothing changed.
            if snap == last_snap:
                # Unchanged for long enough? Then we declare convergence.
                if stable_since is not None and (now - stable_since) >= stable_for:
                    return tables
                # First unchanged observation: start the stability stopwatch.
                if stable_since is None:
                    stable_since = now
            else:
                # Something changed: store new photo and restart the stopwatch.
                last_snap = snap
                stable_since = now
        # Wait 0.1 s between polls.
        time.sleep(0.1)
    # Timed out: return whatever the tables look like right now.
    return controller.query_all_tables(timeout=0.5)


def run_process_mode(args: argparse.Namespace, a: str, b: str) -> None:
    # args holds CLI options; a and b are the two endpoints of the link to fail.
    print(f"Launching network in process mode (interval={args.interval}s, base_port={args.base_port})...")
    # Start one OS process per router and get a controller to manage them.
    controller = launch_network(
        # Topology text file to load.
        topology_file=args.topology,
        # Seconds between periodic advertisements.
        interval=args.interval,
        # Use split horizon to avoid count-to-infinity during the demo.
        mitigation="split-horizon",
        # First UDP port number; each router uses base_port + its index.
        base_port=args.base_port,
        # "process" = real separate processes.
        mode="process",
    )
    # try/finally ensures processes are stopped even if something crashes.
    try:
        # Stage 1 heading.
        print("\n=== BEFORE FAILURE (waiting for convergence) ===")
        # Wait for stable tables.
        tables = wait_converged_process(controller, stable_for=0.8, timeout=20)
        # Print every router's table separated by blank lines.
        print("\n\n".join(format_table_dict(r, tbl) for r, tbl in sorted(tables.items())))

        # Stage 2: break the link.
        print(f"\n=== FAILING LINK {a}-{b} ===")
        # Tell the routers at both ends that the link is down.
        controller.fail_link(a, b)
        # Stability window grows with the interval (slower adverts need longer).
        fail_stable = max(1.0, args.interval * 3.5)
        # Overall time limit also scales with the interval.
        fail_timeout = max(25.0, args.interval * 8.0)
        # Wait for the new stable tables.
        tables = wait_converged_process(controller, stable_for=fail_stable, timeout=fail_timeout)
        # Show the post-failure routing.
        print("\n=== AFTER FAILURE ===")
        print("\n\n".join(format_table_dict(r, tbl) for r, tbl in sorted(tables.items())))

        # Stage 3: repair the link.
        print(f"\n=== RESTORING LINK {a}-{b} ===")
        # Bring the link back up.
        controller.restore_link(a, b)
        # Wait for tables to settle again.
        tables = wait_converged_process(controller, stable_for=0.8, timeout=20)
        # Show the recovered routing (should match the original).
        print("\n=== AFTER RECOVERY ===")
        print("\n\n".join(format_table_dict(r, tbl) for r, tbl in sorted(tables.items())))
    finally:
        # Always kill the router processes and free their ports.
        controller.stop()


def run_sim_mode(args: argparse.Namespace, a: str, b: str) -> None:
    # Same demo as above but routers are threads in this process.
    topo = load_topology(args.topology)
    # Build the network; log=lambda m: None silences internal log messages.
    net = Network(topo, advertise_interval=args.interval, log=lambda m: None)
    # Start router threads.
    net.start()
    # Ensure we stop the threads at the end, even on errors.
    try:
        print("\n=== BEFORE FAILURE (waiting for convergence) ===")
        # Block until tables are stable for 0.8 s (max 20 s).
        net.wait_until_converged(stable_for=0.8, timeout=20)
        # Print each router's own formatted table, sorted by name.
        print("\n\n".join(net.routers[n].format_table() for n in sorted(net.routers)))

        # Cut the link.
        print(f"\n=== FAILING LINK {a}-{b} ===")
        net.fail_link(a, b)
        # Wait for routes to re-settle around the failure.
        net.wait_until_converged(stable_for=1.0, timeout=25)
        print("\n=== AFTER FAILURE ===")
        print("\n\n".join(net.routers[n].format_table() for n in sorted(net.routers)))

        # Restore the link.
        print(f"\n=== RESTORING LINK {a}-{b} ===")
        net.restore_link(a, b)
        # Wait for the original routes to return.
        net.wait_until_converged(stable_for=0.8, timeout=20)
        print("\n=== AFTER RECOVERY ===")
        print("\n\n".join(net.routers[n].format_table() for n in sorted(net.routers)))
    finally:
        # Stop all router threads.
        net.stop()


def main() -> None:
    # Create the parser; the description is shown in --help.
    parser = argparse.ArgumentParser(description="Link failure / recovery demo")
    # --topology: which network file to use (default: topologies/default.txt).
    parser.add_argument(
        "--topology",
        default=str(ROOT / "topologies" / "default.txt"),
        help="Topology file path",
    )
    # --fail: which link to break, written as "X-Y".
    parser.add_argument("--fail", default="A-B", help="Link to fail, e.g. A-B")
    # --mode: restricted to the two known modes.
    parser.add_argument(
        "--mode",
        choices=["process", "sim"],
        default="process",
        help="Launch mode: process (default) or sim (in-process threads)",
    )
    # --base-port: argparse stores it as args.base_port (dash becomes underscore).
    parser.add_argument("--base-port", type=int, default=10001, help="Base UDP port for process mode")
    # --interval: seconds between advertisements.
    parser.add_argument("--interval", type=float, default=0.25, help="Advertisement interval")
    # Parse what the user typed in the terminal.
    args = parser.parse_args()

    # Split "A-B" at the first "-" into two names, trimmed and uppercased.
    a, b = [part.strip().upper() for part in args.fail.split("-", 1)]
    # Load the topology so we can print a summary first.
    topo = load_topology(args.topology)
    # Show routers and links.
    print(topo.summary())
    # Blank line for readability.
    print()

    # Dispatch to the chosen mode.
    if args.mode == "process":
        run_process_mode(args, a, b)
    else:
        run_sim_mode(args, a, b)

    # Done message.
    print("\nDemo complete.")


# Run main() only when executed as a script, not when imported.
if __name__ == "__main__":
    main()
