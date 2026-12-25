# ===========================================================================
# ROMAN URDU OVERVIEW (dv_routing/__init__.py)
# ---------------------------------------------------------------------------
# Yeh file `dv_routing` folder ko ek Python package banati hai. Jab bhi koi
# `import dv_routing` likhta hai, Python sab se pehle is file ko chalata hai.
#
# Distance-Vector (DV) routing ka basic idea: har router sirf apne direct
# neighbors ko jaanta hai, unke saath apna routing table (destination -> cost)
# share karta hai, aur Bellman-Ford equation laga kar shortest path nikalta
# hai. Cost 16 (INF) ka matlab unreachable hai, aur Split Horizon / Poison
# Reverse routing loops aur count-to-infinity rokne ke liye use hote hain.
#
# Is file ka kaam: alag-alag modules se main classes aur functions ko yahan
# re-export karna taake user seedha `from dv_routing import Router` likh sake.
# ===========================================================================
"""Distributed distance-vector routing simulation.

Modules
-------
topology
    Load routers and links from a simple text file.
router
    Per-router distance vector table and Bellman-Ford update rule.
network
    Threaded message-passing network: advertise, fail/restore links,
    split horizon / poison reverse, convergence detection.

BEGINNER'S GUIDE
----------------
This file marks the folder `dv_routing` as a Python *package* (a folder of
related modules that can be imported). Python runs it automatically the first
time you write `import dv_routing`. Here we re-export the most important
classes so users can write `from dv_routing import Router` instead of
digging into each sub-module.

Distance-vector routing in one paragraph: each router knows only its
neighbours, periodically shares its table of "destination -> cost" with
them, and uses the Bellman-Ford equation to compute the cheapest routes.
Cost 16 (INF) means unreachable; split horizon / poison reverse help avoid
routing loops.
"""

# Topology class aur load_topology function ko export kar rahe hain taake network graph file se load ho sake
from .topology import Topology, load_topology
# Router, RouteEntry (table ki ek row) aur INF=16 (RIP-style infinity) ko export kar rahe hain
from .router import Router, RouteEntry, INF
# Network class export kar rahe hain jo threads ke zariye distributed DV simulation chalati hai
from .network import Network
# RouterProcess export kar rahe hain jo har router ko alag OS process mein UDP sockets par chalata hai
from .router_process import RouterProcess
# Launcher helpers export kar rahe hain jo pooray network ke router processes ko ek saath start karte hain
from .launcher import NetworkLauncherController, launch_network

# __all__ batata hai ke `from dv_routing import *` karne par kaunse public names bahar expose honge
__all__ = [
    "Topology",
    "load_topology",
    "Router",
    "RouteEntry",
    "INF",
    "Network",
    "RouterProcess",
    "NetworkLauncherController",
    "launch_network",
]
