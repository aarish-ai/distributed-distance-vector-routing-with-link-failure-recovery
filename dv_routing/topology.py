# ===========================================================================
# ROMAN URDU OVERVIEW (dv_routing/topology.py)
# ---------------------------------------------------------------------------
# Yeh file network ki *topology* (naqsha) ko text file se parh kar memory
# mein store karti hai. Topology batati hai ke network mein kaunse routers
# (nodes) hain aur kin do routers ke darmiyan direct link (edge) hai aur us
# link ki cost (weight) kitni hai.
#
# Distance-Vector routing mein har router shuru mein sirf apni direct link
# costs jaanta hai — yeh direct links aur unki costs is Topology class se
# milti hain, jin par aage Bellman-Ford algorithm shortest path calculate
# karta hai. Links undirected hain, yani A--B aur B--A ek hi link hai.
# ===========================================================================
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

# Modern Python type annotations (jaise `str | Path`) ko safely support karne ke liye
from __future__ import annotations

# dataclass auto-constructor banata hai; Path file paths handle karta hai; typing sirf type hints ke liye hai
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Set, Tuple


# Topology class pooray network graph (routers aur unke weighted links) ko memory mein rakhti hai
@dataclass
class Topology:
    """In-memory undirected graph of routers and link costs."""

    # routers ek set hai jisme sab router names bina duplicates ke store hote hain
    routers: Set[str] = field(default_factory=set)
    # links dictionary mein key frozenset({A, B}) hoti hai taake undirected link A--B aur B--A ek hi baar save ho
    links: Dict[frozenset, int] = field(default_factory=dict)

    # Naya router topology mein add karne ka method; pehle spaces saaf karta hai aur empty name reject karta hai
    def add_router(self, name: str) -> None:
        name = name.strip()
        if not name:
            raise ValueError("Router name cannot be empty")
        # Valid router name ko routers set mein shamil kar do
        self.routers.add(name)

    # Do routers ke darmiyan direct link add karta hai; self-loop (A--A) aur zero/negative cost ko rokta hai
    def add_link(self, a: str, b: str, cost: int) -> None:
        if a == b:
            raise ValueError(f"Self-loop not allowed: {a}")
        # Bellman-Ford / DV routing mein link cost hamesha positive honi chahiye warna negative loops ban sakte hain
        if cost <= 0:
            raise ValueError(f"Link cost must be positive, got {cost}")
        # Check karo ke dono routers pehle se topology mein declare ho chuke hain
        if a not in self.routers or b not in self.routers:
            missing = {a, b} - self.routers
            raise ValueError(f"Unknown router(s) in LINK: {missing}")
        # frozenset((a, b)) order-independent key banata hai aur link cost dono directions ke liye store kar deta hai
        key = frozenset((a, b))
        self.links[key] = cost

    # Kisi ek router ke saare direct neighbors aur unki link costs nikalta hai (DV bootstrap ke liye zaroori)
    def neighbors_of(self, router: str) -> Dict[str, int]:
        """Return {neighbor: cost} for an active view of this topology."""
        # Khali dictionary banao aur har link ko check karo ke kya yeh router us link par mojood hai
        result: Dict[str, int] = {}
        for edge, cost in self.links.items():
            if router in edge:
                # Edge se apna naam hata kar doosre end wala direct neighbor nikal lo aur uski cost save kar lo
                other = next(iter(edge - {router}))
                result[other] = cost
        return result

    # Saare links ko (a, b, cost) ki sorted list mein badalta hai taake output aur UI hamesha consistent dikhe
    def link_list(self) -> List[Tuple[str, str, int]]:
        """Stable sorted list of (a, b, cost) with a < b lexicographically."""
        out: List[Tuple[str, str, int]] = []
        # Har undirected edge ke dono router names ko alphabetically sort kar ke tuple banao
        for edge, cost in self.links.items():
            a, b = sorted(edge)
            out.append((a, b, cost))
        # Poori list ko sort kar ke return karo
        return sorted(out)

    # Topology ka readable text summary banata hai (total routers, total links aur har link ki cost)
    def summary(self) -> str:
        lines = [
            f"Routers ({len(self.routers)}): {', '.join(sorted(self.routers))}",
            f"Links ({len(self.links)}):",
        ]
        # Har link ko `A -- B cost=X` format mein add kar ke newline se join kar do
        for a, b, cost in self.link_list():
            lines.append(f"  {a} -- {b}  cost={cost}")
        return "\n".join(lines)


# Text file (ROUTER / LINK lines) ko parse kar ke Topology object banata hai
def load_topology(path: str | Path) -> Topology:
    """Parse a topology text file into a Topology object."""
    # Path ko normalize karo aur check karo ke file waqai disk par mojood hai ya nahi
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(f"Topology file not found: {path}")

    # Khali Topology object banao aur UTF-8 text file ko line-by-line parho
    topo = Topology()
    with path.open(encoding="utf-8") as fh:
        for lineno, raw in enumerate(fh, start=1):
            # Line ke aage peeche ke spaces hatao; khali lines aur `#` comments ko ignore karo
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            # Line ko words mein todo (e.g. `LINK A B 3`) aur pehla word uppercase command ke taur par lo
            parts = line.split()
            cmd = parts[0].upper()
            try:
                # Agar command ROUTER hai to 2 words chahiye: `ROUTER <id>`
                if cmd == "ROUTER":
                    if len(parts) != 2:
                        raise ValueError("ROUTER expects: ROUTER <id>")
                    topo.add_router(parts[1])
                # Agar command LINK hai to 4 words chahiye: `LINK <a> <b> <cost>` (cost integer honi chahiye)
                elif cmd == "LINK":
                    if len(parts) != 4:
                        raise ValueError("LINK expects: LINK <a> <b> <cost>")
                    topo.add_link(parts[1], parts[2], int(parts[3]))
                # Koi unknown command mile to error raise karo
                else:
                    raise ValueError(f"Unknown directive '{parts[0]}'")
            # Parsing error aaye to file name aur line number ke saath clear error message dikhao
            except (ValueError, IndexError) as exc:
                raise ValueError(f"{path}:{lineno}: {exc}") from exc

    # Agar file mein koi bhi router define nahi tha to invalid topology ka error do
    if not topo.routers:
        raise ValueError(f"No routers defined in {path}")
    return topo
