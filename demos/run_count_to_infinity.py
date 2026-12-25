#!/usr/bin/env python3
"""Count-to-infinity demo: without fix, then with poison reverse or split horizon.

Uses the classic A—B—C line. After B–C fails:
  * Without SH/PR, A and B inflate the cost toward C (count to infinity).
  * With poison reverse, B advertises C=INF back to A and the loop dies.
  * With split horizon, B suppresses route C back to A and the loop dies.
"""

# ---------------------------------------------------------------------------
# IS FILE KA ROMAN URDU OVERVIEW (demos/run_count_to_infinity.py - Viva Guide)
# ---------------------------------------------------------------------------
# YEH SCRIPT KYA KARTI HAI?
#   Yeh script Distance-Vector (DV) routing ka sab se mashhoor masla yani
#   "Count-to-Infinity" live demonstrate karti hai, aur phir us ke dono hal
#   (Split Horizon aur Poison Reverse) chala kar dikhati hai.
#
# COUNT-TO-INFINITY KA CONCEPT:
#   Hamari topology aik seedhi line hai:  A ---- B ---- C
#   Shuru mein B se C ki cost 1 aur A se C ki cost 2 hoti hai (A, B ke zariye C tak jata hai).
#   Jab B-C link toot jata hai to B ka C se direct raasta khatam ho jata hai.
#   Lekin agar Split Horizon ya Poison Reverse ON na ho, to A apna purana (stale)
#   route "C ki cost 2 hai" B ko bhej deta hai. B sochta hai ke A ke zariye C tak
#   cost 3 mein ja sakte hain, phir A usay sun kar 4 kar deta hai — yun dono routers
#   cost ko 1-1 barhate hue INF (16) tak le jate hain. Isi loop ko Count-to-Infinity kehte hain.
#
# LOOP MITIGATION (HAL):
#   * Split Horizon  : Jis neighbour se route seekha ho, usay wapas advertise mat karo.
#   * Poison Reverse : Us neighbour ko route wapas bhejo lekin cost INF (16) laga kar,
#                      taake usay foran pata chal jaye ke yeh raasta ab dead hai.
# ---------------------------------------------------------------------------

# Future annotations enable karte hain aur CLI flags, paths, aur timer ke liye standard libraries import karte hain.
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

# Project ka root folder nikal kar sys.path mein add karte hain taake dv_routing package har jagah se import ho sake.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

# Simulator ki core classes (Network, load_topology) aur unreachable cost constant (INF=16) import karte hain.
from dv_routing import INF, Network, load_topology  # noqa: E402


# Yeh helper function link fail hone ke baad A->C aur B->C ki cost ko lagatar monitor karta hai
# taake count-to-infinity ki cost climb ya loop rukne ka waqt terminal par live nazar aaye.
def watch_cost_to_c(net: Network, duration: float, label: str) -> None:
    """Print A and B's cost to C over time."""
    # Observation header print karte hain aur monotonic clock se end deadline set karte hain.
    print(f"\n--- Watching cost-to-C ({label}) for {duration:.1f}s ---")
    end = time.monotonic() + duration
    last = None
    # Jab tak observation duration khatam nahi hoti, har 0.1s baad A aur B ki C tak cost check karte hain.
    while time.monotonic() < end:
        a_cost = net.route_cost("A", "C")
        b_cost = net.route_cost("B", "C")
        snap = (a_cost, b_cost)
        # Sirf tab print karte hain jab A ya B ki cost badli ho, taake output saaf aur readable rahe.
        if snap != last:
            a_s = "INF" if a_cost >= INF else str(a_cost)
            b_s = "INF" if b_cost >= INF else str(b_cost)
            # Elapsed time ke sath A->C aur B->C costs dikhate hain aur last snapshot update kar dete hain.
            print(f"  t+{duration - (end - time.monotonic()):4.1f}s  A→C={a_s:>3}  B→C={b_s:>3}")
            last = snap
        # Thora pause (0.1s) dete hain taake CPU 100% busy na ho aur router threads apna kaam kar sakein.
        time.sleep(0.1)
    # Observation ke end par sab routers ke final routing tables print kar dete hain.
    print(net.print_all_tables())


# Yeh function aik mukammal scenario chalata hai: A-B-C network start -> converge -> B-C fail -> result verify.
def run_scenario(*, mitigation: str = "none", watch: float = 6.0) -> None:
    # A-B-C line topology load karte hain aur user ke choose kiye hue mitigation mode ke mutabiq sh/pr flags set karte hain.
    topo = load_topology(ROOT / "topologies" / "count_to_infinity.txt")
    if mitigation == "poison-reverse":
        title = "WITH poison reverse"
        sh = True
        pr = True
    elif mitigation == "split-horizon":
        title = "WITH split horizon"
        sh = True
        pr = False
    else:
        # Bina mitigation wala baseline mode jismein dono protections OFF hoti hain aur loop banta hai.
        title = "WITHOUT split horizon / poison reverse"
        sh = False
        pr = False

    # Terminal par scenario ka clear banner aur topology ka summary print karte hain.
    print("\n" + "=" * 60)
    print(f"  Scenario: {title}")
    print("=" * 60)
    print(topo.summary())

    # Fast advertise_interval (0.3s) ke sath simulated Network banate hain taake demo jaldi aur wazeh chale.
    net = Network(
        topo,
        advertise_interval=0.3,
        split_horizon=sh,
        poison_reverse=pr,
        log=lambda m: None,
    )
    # Sab router threads start kar ke initial convergence ka intezar karte hain (failure se pehle ka healthy state).
    net.start()
    net.wait_until_converged(stable_for=0.8, timeout=15)
    print("\nConverged before failure:")
    print(net.print_all_tables())

    # Ab B-C link ko fail karte hain; mitigation ON ho to triggered update se foran INF propagate hota hai.
    print("\n>>> Failing link B-C")
    if pr or sh:
        net.fail_link("B", "C", triggered_advertise=True)
    else:
        # Bina mitigation ke classic count-to-infinity race reproduce karte hain: B foran INF nahi bhejta,
        # balkay A apna purana stale advert ("C costs 2") B ko bhej kar loop shuru kar deta hai.
        net.fail_link("B", "C", triggered_advertise=False)
        time.sleep(0.05)
        net._advertise_from("A")
    # Agle `watch` seconds tak A->C aur B->C ki cost changes live record aur print karte hain.
    watch_cost_to_c(net, watch, title)

    # Demo ke aakhir mein A->C ki final cost dekh kar verdict print karte hain ke mitigation kamyab hui ya loop chala.
    a_final = net.route_cost("A", "C")
    if pr:
        if a_final >= INF:
            print("\nResult: A correctly marks C unreachable (poison reverse worked).")
        else:
            print(f"\nResult: unexpected — A still has cost {a_final} to C.")
    elif sh:
        if a_final >= INF:
            print("\nResult: A correctly marks C unreachable (split horizon worked).")
        else:
            print(f"\nResult: unexpected — A still has cost {a_final} to C.")
    else:
        # Baseline (no mitigation) mein INF tak pahunchna count-to-infinity complete hone ki nishani hai.
        if a_final >= INF:
            print("\nResult: reached INF (counted to infinity).")
        else:
            print(f"\nResult: A→C cost is {a_final} (still climbing or stuck in a loop).")

    # Sab router threads ko cleanly band kar dete hain taake agla scenario fresh chale.
    net.stop()


# CLI entry point: argparse se --watch, --mitigation aur --only options read kar ke scenarios run karta hai.
def main() -> None:
    parser = argparse.ArgumentParser(description="Count-to-infinity demo")
    # --watch flag batata hai ke link failure ke baad kitne seconds tak costs observe karni hain.
    parser.add_argument(
        "--watch",
        type=float,
        default=6.0,
        help="Seconds to watch costs after failure",
    )
    # --mitigation flag se user directly none, poison-reverse, ya split-horizon select kar sakta hai.
    parser.add_argument(
        "--mitigation",
        choices=("none", "poison-reverse", "split-horizon"),
        default=None,
        help="Loop mitigation strategy (Section 8 Command 6)",
    )
    # --only flag purani commands ki compatibility ke liye hai (without / with / both).
    parser.add_argument(
        "--only",
        choices=("without", "with", "both"),
        default=None,
        help="Which scenario(s) to run (backward compatibility)",
    )
    args = parser.parse_args()

    # Agar user ne specific mitigation diya ho to sirf wahi chalate hain, warna default dono (broken + poison-reverse).
    if args.mitigation is not None:
        run_scenario(mitigation=args.mitigation, watch=args.watch)
    else:
        only = args.only or "both"
        if only in ("without", "both"):
            run_scenario(mitigation="none", watch=args.watch)
        # Poison reverse jaldi settle ho jata hai is liye iska watch time max 4.0s rakhte hain.
        if only in ("with", "both"):
            run_scenario(mitigation="poison-reverse", watch=min(args.watch, 4.0))

    print("\nDemo complete.")


# Script ko directly run karne par hi main() chale, import hone par nahi.
if __name__ == "__main__":
    main()
