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

# Re-export the topology loader and class from the topology module (the leading dot means 'inside this package').
from .topology import Topology, load_topology
# Re-export the Router class, a routing-table row (RouteEntry) and INF (the 'unreachable' cost, 16).
from .router import Router, RouteEntry, INF
# Re-export Network, the simulation in which routers exchange messages as threads.
from .network import Network
# Re-export RouterProcess, a router that runs as its own process using UDP.
from .router_process import RouterProcess
# Re-export the launcher that starts a whole network of router processes.
from .launcher import NetworkLauncherController, launch_network

# __all__ lists the public names exported by `from dv_routing import *`.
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
