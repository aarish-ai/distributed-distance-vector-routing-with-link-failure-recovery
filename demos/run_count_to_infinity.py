#!/usr/bin/env python3
# ^ "Shebang" line: on Linux/macOS it tells the OS to run this file with python3.
#   On Windows it is ignored (you run it as `python demos/run_count_to_infinity.py`).
"""Count-to-infinity demo: without fix, then with poison reverse or split horizon.

Uses the classic A—B—C line. After B–C fails:
  * Without SH/PR, A and B inflate the cost toward C (count to infinity).
  * With poison reverse, B advertises C=INF back to A and the loop dies.
  * With split horizon, B suppresses route C back to A and the loop dies.
"""

# ---------------------------------------------------------------------------
# BEGINNER'S GUIDE TO THIS FILE (read this first for the viva!)
# ---------------------------------------------------------------------------
# BACKGROUND - What is Distance-Vector (DV) routing?
#   Every router keeps a table: "to reach destination X, send to neighbour N,
#   total cost = c". Periodically each router tells its neighbours its whole
#   table (an "advertisement"). A neighbour adds the link cost and keeps the
#   cheapest route (this is the Bellman-Ford idea). Eventually all tables stop
#   changing: that is called "convergence".
#
# THE PROBLEM - Count-to-infinity:
#   Topology is a straight line:   A ---- B ---- C
#   Everyone knows C is reachable (B is 1 hop from C, A is 2 hops from C).
#   Now the link B-C breaks. B has lost its only path to C. BUT A still says
#   "I can reach C with cost 2" (A learned that *through B*, but B doesn't know
#   that). B hears A's stale advert and thinks "great, C is 2 away via A, so
#   cost 3". Then B tells A "C costs 3", A thinks "so C is 4"... Each round the
#   cost climbs by 1 and never settles until it hits a big number we treat as
#   "infinity" (the constant INF, e.g. 16 in RIP). This is count-to-infinity:
#   a routing loop where A and B keep bouncing a dead route between them.
#
# THE FIXES (loop-prevention tricks):
#   * Split horizon : never advertise a route back to the neighbour you learned
#                     it from. (B learned nothing about C from A, so A can't
#                     lie to B; and B doesn't tell A about C-via-A.)
#   * Poison reverse: stronger version - DO advertise it back, but with cost
#                     INF ("don't use me to reach C, it's unreachable").
#
# THE CLI PART - argparse:
#   `argparse` is Python's standard library for command-line options. We define
#   options like `--watch 6`, and argparse reads sys.argv (what the user typed),
#   converts the types, applies defaults and gives us an `args` object.
# ---------------------------------------------------------------------------

# Makes type hints (like `-> None`) be treated as plain text, not evaluated
# immediately; this keeps the code compatible with older Python versions.
from __future__ import annotations

# argparse = parse command-line options such as --watch and --mitigation.
import argparse
# sys = gives access to interpreter things; here sys.path (module search path).
import sys
# time = for sleeping, and for a monotonic clock (a clock that never jumps back).
import time
# Path = an object-oriented, OS-independent way to handle file paths.
from pathlib import Path

# __file__ is this script's path; resolve() makes it absolute; parents[1] is
# two levels up (the project folder, since this file is in demos/).
ROOT = Path(__file__).resolve().parents[1]
# Put the project folder first on the import search path so that
# `import dv_routing` works even when running this script from another folder.
sys.path.insert(0, str(ROOT))

# INF = the number meaning "unreachable"; Network = the simulated set of routers;
# load_topology = reads a topology text file into a Topology object.
# "noqa: E402" tells the linter "yes, this import is intentionally not at the top".
from dv_routing import INF, Network, load_topology  # noqa: E402


def watch_cost_to_c(net: Network, duration: float, label: str) -> None:
    """Print A and B's cost to C over time."""
    # Header line so the user knows which scenario's output follows.
    print(f"\n--- Watching cost-to-C ({label}) for {duration:.1f}s ---")
    # Compute the wall-clock deadline: now + duration. monotonic() is safe
    # against the system clock being changed.
    end = time.monotonic() + duration
    # Remember the previous reading so we only print when something changes.
    last = None
    # Keep sampling until the deadline passes.
    while time.monotonic() < end:
        # Ask the network: what is router A's current cost to reach C?
        a_cost = net.route_cost("A", "C")
        # Same question for router B.
        b_cost = net.route_cost("B", "C")
        # Bundle both numbers in a tuple so they can be compared at once.
        snap = (a_cost, b_cost)
        # Only print if at least one cost changed since the last sample.
        if snap != last:
            # Show the word INF instead of a large number when unreachable.
            a_s = "INF" if a_cost >= INF else str(a_cost)
            # Same display conversion for B.
            b_s = "INF" if b_cost >= INF else str(b_cost)
            # Print elapsed seconds (duration minus time left) and both costs.
            # ">3" right-aligns the value in 3 characters so columns line up.
            print(f"  t+{duration - (end - time.monotonic()):4.1f}s  A→C={a_s:>3}  B→C={b_s:>3}")
            # Remember this reading as the "previous" one.
            last = snap
        # Sample 10 times per second so we do not burn CPU in a tight loop.
        time.sleep(0.1)
    # At the end, dump the full routing tables of every router.
    print(net.print_all_tables())


def run_scenario(*, mitigation: str = "none", watch: float = 6.0) -> None:
    # The lone `*` forces callers to name arguments (mitigation=..., watch=...).
    # mitigation: "none", "poison-reverse" or "split-horizon". watch: seconds to observe.
    # Load the A-B-C line topology from its text file in topologies/.
    topo = load_topology(ROOT / "topologies" / "count_to_infinity.txt")
    # Choose settings based on which fix the user asked for.
    if mitigation == "poison-reverse":
        # Title used in printed output.
        title = "WITH poison reverse"
        # sh = split-horizon switch. Poison reverse builds on split horizon here.
        sh = True
        # pr = poison-reverse switch.
        pr = True
    elif mitigation == "split-horizon":
        # Title for this scenario.
        title = "WITH split horizon"
        # Plain split horizon only.
        sh = True
        # Poison reverse off.
        pr = False
    else:
        # No protection at all: this is the "broken" baseline that counts to infinity.
        title = "WITHOUT split horizon / poison reverse"
        # Both loop-prevention features off.
        sh = False
        # Both off.
        pr = False

    # Print a banner: a blank line then 60 "=" characters.
    print("\n" + "=" * 60)
    # Say which scenario is running.
    print(f"  Scenario: {title}")
    # Closing line of the banner.
    print("=" * 60)
    # Show a short description of the topology (routers and links).
    print(topo.summary())

    # Build the simulated network of routers from the topology.
    net = Network(
        # The graph of routers/links to simulate.
        topo,
        # Each router re-advertises its table every 0.3 s (fast, so the demo is quick).
        advertise_interval=0.3,
        # Enable/disable split horizon.
        split_horizon=sh,
        # Enable/disable poison reverse.
        poison_reverse=pr,
        # A log function that discards messages (lambda m: None does nothing).
        log=lambda m: None,  # quieter; we print costs ourselves
    )
    # Start all routers (each runs in its own thread exchanging adverts).
    net.start()
    # Block until tables stay unchanged for 0.8 s (= converged), give up after 15 s.
    net.wait_until_converged(stable_for=0.8, timeout=15)
    # Show the healthy state before we break anything.
    print("\nConverged before failure:")
    # Print every router's table.
    print(net.print_all_tables())

    # Announce the failure.
    print("\n>>> Failing link B-C")
    # Branch: with a fix we can let the failure be announced immediately.
    if pr or sh:
        # Good news travels with triggered updates + loop prevention.
        # "triggered" = send an update right now rather than waiting for the timer.
        net.fail_link("B", "C", triggered_advertise=True)
    else:
        # Classic count-to-infinity race: do not flood INF immediately.
        # A still believes C is reachable via B and will advertise that
        # stale route back to B, which re-learns C through A and climbs.
        # Break the link but do NOT immediately tell neighbours.
        net.fail_link("B", "C", triggered_advertise=False)
        # Tiny pause so the failure is registered before the next step.
        time.sleep(0.05)
        # Force A to advertise now. Its stale "C costs 2" reaches B and starts the loop.
        net._advertise_from("A")  # stale advert seeds the loop
    # Watch the costs for `watch` seconds and print each change.
    watch_cost_to_c(net, watch, title)

    # Read A's final cost to C to judge the outcome.
    a_final = net.route_cost("A", "C")
    # Case 1: poison reverse was on.
    if pr:
        # INF means "unreachable" which is the CORRECT answer (the link is dead).
        if a_final >= INF:
            print("\nResult: A correctly marks C unreachable (poison reverse worked).")
        else:
            # Anything else means the fix failed to converge in time.
            print(f"\nResult: unexpected — A still has cost {a_final} to C.")
    # Case 2: only split horizon was on.
    elif sh:
        # Same check as above.
        if a_final >= INF:
            print("\nResult: A correctly marks C unreachable (split horizon worked).")
        else:
            print(f"\nResult: unexpected — A still has cost {a_final} to C.")
    # Case 3: no fix: we EXPECT the cost to climb.
    else:
        # Reaching INF means the count-to-infinity finished (slowly).
        if a_final >= INF:
            print("\nResult: reached INF (counted to infinity).")
        else:
            # Otherwise it is mid-climb (a number below INF).
            print(f"\nResult: A→C cost is {a_final} (still climbing or stuck in a loop).")

    # Shut down router threads cleanly.
    net.stop()


def main() -> None:
    # Create the argument parser; description appears in `--help` output.
    parser = argparse.ArgumentParser(description="Count-to-infinity demo")
    # Define the optional flag --watch.
    parser.add_argument(
        # Name of the flag the user types.
        "--watch",
        # argparse converts the text to a float (e.g. "6" -> 6.0).
        type=float,
        # Value used if the user does not pass the flag.
        default=6.0,
        # Text displayed by --help.
        help="Seconds to watch costs after failure",
    )
    # Define --mitigation, which picks the loop-prevention fix.
    parser.add_argument(
        "--mitigation",
        # Only these three values are accepted; others cause an error.
        choices=("none", "poison-reverse", "split-horizon"),
        # None means "user did not choose", so we fall back to --only logic below.
        default=None,
        help="Loop mitigation strategy (Section 8 Command 6)",
    )
    # Define --only, the older option kept so old commands still work.
    parser.add_argument(
        "--only",
        choices=("without", "with", "both"),
        default=None,
        help="Which scenario(s) to run (backward compatibility)",
    )
    # Read sys.argv, validate it, and store results as attributes on `args`.
    args = parser.parse_args()

    # If the user explicitly picked a mitigation, run just that one scenario.
    if args.mitigation is not None:
        run_scenario(mitigation=args.mitigation, watch=args.watch)
    else:
        # Otherwise use --only; default to running both scenarios.
        only = args.only or "both"
        # Run the broken baseline first (shows count-to-infinity).
        if only in ("without", "both"):
            run_scenario(mitigation="none", watch=args.watch)
        # Then the fixed version; capped at 4 s since it resolves quickly.
        if only in ("with", "both"):
            run_scenario(mitigation="poison-reverse", watch=min(args.watch, 4.0))

    # Final message so the user knows the script finished.
    print("\nDemo complete.")


# This is True only when the file is run directly (not when imported by another
# module or by tests), so importing it will not start the demo.
if __name__ == "__main__":
    main()
