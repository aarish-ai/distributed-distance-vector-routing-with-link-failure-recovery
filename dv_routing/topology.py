"""Topology file format and loader.

File format (lines starting with # are comments)::

    ROUTER <id>
    LINK <router_a> <router_b> <cost>

Undirected links are stored once and applied in both directions.

BEGINNER'S GUIDE
----------------
A *topology* is the shape of a network: which routers exist and which
pairs of routers are directly connected by a link. Each link has a *cost*
(a number: smaller = better; could mean delay, distance or price).
The routers use these costs in distance-vector routing to find the
cheapest paths. This file only *reads* and *stores* that description;
it does no routing itself. In graph theory language, routers are the
vertices (nodes) and links are weighted edges.
"""

# Allows newer type-hint syntax (like `str | Path`) to be used in annotations.
from __future__ import annotations

# dataclass auto-writes __init__; field(default_factory=...) gives each object its own fresh set/dict.
from dataclasses import dataclass, field
# Path: a convenient, cross-platform way to work with file paths.
from pathlib import Path
# Type hints only (they don't change how the code runs).
from typing import Dict, List, Set, Tuple


# @dataclass: automatically creates the constructor for the fields below.
@dataclass
class Topology:
    """In-memory undirected graph of routers and link costs."""

    # Set of router names (a set has no duplicates, so adding the same router twice is harmless).
    routers: Set[str] = field(default_factory=set)
    # links maps an edge -> cost. A frozenset is an unordered, hashable pair, so
    # {A,B} and {B,A} are the same key: one undirected link stored once.
    # Canonical edge key is a frozenset of the two endpoints.
    links: Dict[frozenset, int] = field(default_factory=dict)

    def add_router(self, name: str) -> None:
        # Remove accidental spaces around the name.
        name = name.strip()
        # An empty name makes no sense, so reject it.
        if not name:
            raise ValueError("Router name cannot be empty")
        # Register the router in the set.
        self.routers.add(name)

    def add_link(self, a: str, b: str, cost: int) -> None:
        # A link from a router to itself is meaningless, so refuse it.
        if a == b:
            raise ValueError(f"Self-loop not allowed: {a}")
        # Costs must be positive; zero or negative costs would break shortest-path algorithms.
        if cost <= 0:
            raise ValueError(f"Link cost must be positive, got {cost}")
        # Both ends of the link must already be declared as routers.
        if a not in self.routers or b not in self.routers:
            # Set difference: the endpoint(s) that are not known routers (for the error message).
            missing = {a, b} - self.routers
            raise ValueError(f"Unknown router(s) in LINK: {missing}")
        # Order-independent key for the link (A-B is the same as B-A).
        key = frozenset((a, b))
        # Store (or overwrite) the link's cost. It applies in both directions.
        self.links[key] = cost

    # neighbors_of: find all routers directly connected to `router` and the cost to each.
    def neighbors_of(self, router: str) -> Dict[str, int]:
        """Return {neighbor: cost} for an active view of this topology."""
        # Start with an empty result dictionary.
        result: Dict[str, int] = {}
        # Look at every link in the network.
        for edge, cost in self.links.items():
            # Does this link touch our router?
            if router in edge:
                # Remove our router from the pair; the one that remains is the neighbour at the other end.
                other = next(iter(edge - {router}))
                # Record neighbour -> link cost.
                result[other] = cost
        # Return the neighbour dictionary.
        return result

    def link_list(self) -> List[Tuple[str, str, int]]:
        """Stable sorted list of (a, b, cost) with a < b lexicographically."""
        # Gives a predictable ordering so output and tests are the same every time.
        out: List[Tuple[str, str, int]] = []
        # Each link is stored as an unordered pair; turn it into (a, b, cost).
        for edge, cost in self.links.items():
            # sorted(edge) puts the two names in alphabetical order so a < b.
            a, b = sorted(edge)
            out.append((a, b, cost))
        # Sort the whole list so the output is stable.
        return sorted(out)

    def summary(self) -> str:
        # Build a printable multi-line description of the topology.
        lines = [
            # First line: how many routers, and their names in alphabetical order.
            f"Routers ({len(self.routers)}): {', '.join(sorted(self.routers))}",
            # Second line: how many links; the individual links are appended below.
            f"Links ({len(self.links)}):",
        ]
        # One indented line per link, showing its cost.
        for a, b, cost in self.link_list():
            lines.append(f"  {a} -- {b}  cost={cost}")
        # Join the lines with newline characters into one string.
        return "\n".join(lines)


# load_topology: read the topology text file and build a Topology object.
# The file looks like:
#     ROUTER A
#     ROUTER B
#     LINK A B 1
def load_topology(path: str | Path) -> Topology:
    """Parse a topology text file into a Topology object."""
    # Accept either a string or a Path; convert to a Path object.
    path = Path(path)
    # Fail early with a clear message if the file doesn't exist.
    if not path.is_file():
        raise FileNotFoundError(f"Topology file not found: {path}")

    # Start with an empty topology and fill it from the file.
    topo = Topology()
    # Open the file as UTF-8 text; 'with' closes it automatically.
    with path.open(encoding="utf-8") as fh:
        # Read line by line, keeping the line number (starting at 1) for helpful error messages.
        for lineno, raw in enumerate(fh, start=1):
            # Strip leading/trailing whitespace and the newline.
            line = raw.strip()
            # Skip blank lines and comment lines (starting with #).
            if not line or line.startswith("#"):
                continue
            # Split the line into words, e.g. "LINK A B 3" -> ["LINK", "A", "B", "3"].
            parts = line.split()
            # The first word is the command; upper() makes it case-insensitive.
            cmd = parts[0].upper()
            try:
                # ROUTER <name> declares a router: exactly 2 words are required.
                if cmd == "ROUTER":
                    if len(parts) != 2:
                        raise ValueError("ROUTER expects: ROUTER <id>")
                    topo.add_router(parts[1])
                # LINK <a> <b> <cost> declares a link: exactly 4 words are required.
                elif cmd == "LINK":
                    if len(parts) != 4:
                        raise ValueError("LINK expects: LINK <a> <b> <cost>")
                    # int(...) converts the cost text to a number (raises ValueError if it isn't one).
                    topo.add_link(parts[1], parts[2], int(parts[3]))
                # Anything else is a typo or unsupported command.
                else:
                    raise ValueError(f"Unknown directive '{parts[0]}'")
            # Catch problems and re-raise with the file name and line number to make debugging easy.
            except (ValueError, IndexError) as exc:
                raise ValueError(f"{path}:{lineno}: {exc}") from exc

    # A topology with zero routers is useless, so treat it as an error.
    if not topo.routers:
        raise ValueError(f"No routers defined in {path}")
    # Return the finished topology to the caller.
    return topo
