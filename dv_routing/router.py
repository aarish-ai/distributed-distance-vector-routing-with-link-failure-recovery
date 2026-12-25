# ===========================================================================
# ROMAN URDU OVERVIEW (dv_routing/router.py)
# ---------------------------------------------------------------------------
# Yeh project ka sab se important file hai — is mein Distance-Vector (DV)
# Router ka poora dimagh aur Bellman-Ford algorithm likha hua hai.
#
# Distance-Vector Routing kaise kaam karti hai:
#   1. Har router apna ek routing table rakhta hai:
#      `destination -> (next_hop, cost)` (khud tak cost hamesha 0 hoti hai).
#   2. Shuru mein router sirf apne direct neighbors aur unki link costs jaanta hai.
#   3. Har router apna distance vector (table) apne neighbors ko bhejta hai.
#   4. Jab neighbor ki advertisement aati hai, router Bellman-Ford formula lagata hai:
#      `candidate = link_cost(me, neighbor) + advertised_cost(neighbor -> dest)`
#      Agar naya path sasta ho to table update ho jata hai.
#   5. `INF = 16` (RIP protocol jaisa): agar cost 16 ya us se zyada ho to
#      destination unreachable maani jati hai. Chhota INF count-to-infinity
#      ko jaldi khatam karta hai.
#   6. Loop prevention:
#      - Split Horizon: jis neighbor se route seekha, usay wapas advertise mat karo.
#      - Poison Reverse: usay wapas advertise karo magar cost = INF (16) ke saath.
# ===========================================================================
"""Router with a distance-vector table and Bellman-Ford updates.

The update rule (classic DV / Bellman-Ford)::

    For each destination D advertised by neighbour N at cost adv[D]:
        candidate = link_cost(self, N) + adv[D]
        if candidate < current_cost(D):
            install route: next_hop = N, cost = candidate

Direct neighbours are also seeded as one-hop routes so the network
can bootstrap without waiting for advertisements.

BEGINNER'S GUIDE (read this first)
----------------------------------
A *router* is a device that forwards data packets towards their destination.
It does not know the whole network. It only knows its direct neighbours, and
it learns the rest by *talking* to them.

*Distance-vector (DV) routing*: every router keeps a table that says
"to reach destination X, send to neighbour Y, and it costs C in total".
Periodically each router sends its table (its "distance vector") to its
neighbours. Each neighbour uses the *Bellman-Ford* equation to see if the
advertised route is cheaper than what it already knows:

    cost(me -> D) = min over neighbours N of [ link_cost(me, N) + cost(N -> D) ]

After enough rounds of exchanging tables, every router knows the cheapest
path to every other router. This is called *convergence*.

*Infinity = 16*: RIP (a real DV protocol) uses 16 to mean "unreachable".
It must be small, otherwise the "count-to-infinity" problem (routers
slowly increasing a cost one by one after a failure) would take forever.

*Split horizon / poison reverse*: tricks that stop routing loops. Split
horizon = never tell a neighbour about a route you learned *from* it.
Poison reverse = tell it, but with cost 16 (infinity) so it knows not to
use you for that destination.
"""

# Modern type hints safely use karne ke liye
from __future__ import annotations

# threading lock (thread-safety) ke liye, time timestamps ke liye, dataclass aur typing helpers ke liye
import threading
import time
from dataclasses import dataclass
from typing import Dict, Optional


# RIP-style infinity = 16; agar kisi route ki cost 16 ya zyada ho jaye to destination unreachable hoti hai
INF = 16


# RouteEntry routing table ki ek row ko represent karta hai (kis neighbor se jana hai aur total cost kya hai)
@dataclass
class RouteEntry:
    """One row of a routing table: how to reach a destination."""

    # next_hop = agla neighbor jisay packet dena hai (None ka matlab koi rasta nahi)
    next_hop: Optional[str]
    # cost = destination tak total path cost; last_updated = aakhri dafa yeh route kab refresh hua
    cost: int
    last_updated: float = 0.0

    # Check karta hai ke route usable hai ya nahi: cost INF (16) se kam ho AUR next_hop mojood ho
    def is_reachable(self) -> bool:
        return self.cost < INF and self.next_hop is not None


# Main Router class jo apni direct neighbor links aur poora distance-vector routing table manage karti hai
class Router:
    """A single distance-vector router.

    Attributes
    ----------
    name:
        Router identifier (must match topology).
    neighbors:
        Live neighbour → direct link cost (only *up* links).
    table:
        Destination → RouteEntry (next_hop, cost). Always includes self at cost 0.
    """

    # Naya router banata hai jo shuru mein sirf khud ko jaanta hai (apne aap tak cost 0)
    def __init__(self, name: str) -> None:
        # Router ka naam (e.g. "A") aur uske active direct neighbors ki dictionary {neighbor: link_cost}
        self.name = name
        self.neighbors: Dict[str, int] = {}
        now = time.time()
        # Routing table mein pehli row hamesha self-route hoti hai: khud tak next_hop=self, cost=0
        self.table: Dict[str, RouteEntry] = {
            name: RouteEntry(next_hop=name, cost=0, last_updated=now),
        }
        # RLock isliye taake network threads aur UI ek saath table parhein/likhein to data corrupt na ho
        self._lock = threading.RLock()

    # ------------------------------------------------------------------
    # Direct neighbor aur link cost management
    # ------------------------------------------------------------------

    # Jab kisi neighbor ka link up aaye ya uski link cost badle to yeh method table aur neighbors update karta hai
    def set_neighbor(self, neighbor: str, cost: int) -> None:
        """Add or update a direct neighbour link (link is up)."""
        # Timestamp lo aur lock ke andar purani cost note kar ke nayi direct link cost save karo
        now = time.time()
        with self._lock:
            old_cost = self.neighbors.get(neighbor)
            self.neighbors[neighbor] = cost
            # Check karo ke is neighbor ka direct 1-hop route ab table mein install ya refresh karna hai ya nahi
            current = self.table.get(neighbor)
            if current is None or cost < current.cost or current.next_hop == neighbor:
                self.table[neighbor] = RouteEntry(
                    next_hop=neighbor, cost=cost, last_updated=now
                )
            # Agar direct link ki cost change hui hai, to is neighbor se guzarne wale saare multi-hop routes bhi update karo
            if old_cost is not None and old_cost != cost:
                # Table ki copy par loop chalao taake andar safely entries modify ho sakein
                for dest, entry in list(self.table.items()):
                    if dest in (self.name, neighbor):
                        continue
                    # Sirf woh reachable routes affect honge jinka next_hop yehi neighbor hai
                    if entry.next_hop == neighbor and entry.cost < INF:
                        # Cost mein link ka farq (cost - old_cost) add karo aur result ko [1, INF] ke beech rakho
                        new_cost = min(INF, max(1, entry.cost - old_cost + cost))
                        # Agar dest khud hamara direct neighbor hai aur direct link ab sasta par raha hai to direct link use karo
                        if dest in self.neighbors and self.neighbors[dest] < new_cost:
                            self.table[dest] = RouteEntry(
                                next_hop=dest, cost=self.neighbors[dest], last_updated=now
                            )
                        else:
                            # Warna isi neighbor ke through nayi cost lagao; agar cost INF ho gayi to next_hop None kar do
                            new_hop = neighbor if new_cost < INF else None
                            self.table[dest] = RouteEntry(
                                next_hop=new_hop, cost=new_cost, last_updated=now
                            )

    # Jab kisi neighbor ka link down ho jaye to usay direct neighbors list se hata deta hai
    def remove_neighbor(self, neighbor: str) -> None:
        """Neighbour link went down — drop direct adjacency."""
        with self._lock:
            self.neighbors.pop(neighbor, None)

    # Link failure par un saare routes ko INF (16) mark karta hai jo dead_neighbor ke through jaate thay
    def invalidate_via(self, dead_neighbor: str) -> bool:
        """Mark every route that used *dead_neighbor* as next hop unreachable.

        Returns True if any row changed (caller should trigger re-advertise).
        """
        # changed flag batayega ke koi route poison (INF) hua ya nahi taake triggered update bheja ja sake
        changed = False
        now = time.time()
        with self._lock:
            # Table ki har entry check karo (khud ke route ko kabhi invalidate nahi karte)
            for dest, entry in list(self.table.items()):
                if dest == self.name:
                    continue
                # Agar route dead_neighbor par depend karta tha aur pehle se INF nahi hai to usay INF (16) kar do
                if entry.next_hop == dead_neighbor:
                    if entry.cost != INF:
                        self.table[dest] = RouteEntry(
                            next_hop=dead_neighbor, cost=INF, last_updated=now
                        )
                        changed = True
            # Dead neighbor tak apna direct route bhi check karo aur agar abhi INF nahi hai to INF mark kar do
            if dead_neighbor in self.table:
                entry = self.table[dead_neighbor]
                if entry.next_hop == dead_neighbor and entry.cost != INF:
                    self.table[dead_neighbor] = RouteEntry(
                        next_hop=dead_neighbor, cost=INF, last_updated=now
                    )
                    changed = True
        return changed

    # ------------------------------------------------------------------
    # Bellman-Ford update: neighbor ki distance vector advertisement apply karna
    # ------------------------------------------------------------------

    # Yeh function neighbor ki DV advert leta hai aur Bellman-Ford equation chala kar shortest path update karta hai
    def update_from_advertisement(
        self,
        from_neighbor: str,
        advertisement: Dict[str, int],
    ) -> bool:
        """Apply one neighbour's distance vector (Bellman-Ford).

        Parameters
        ----------
        from_neighbor:
            Who sent this advertisement (must be a live neighbour).
        advertisement:
            Mapping destination → advertised cost from that neighbour's view.
            The neighbour may have already applied split horizon / poison
            reverse before sending.

        Returns
        -------
        bool
            True if this router's table changed.
        """
        # Lock le kar pehle verify karo ke sender waqai hamara live direct neighbor hai (stale packet ignore karo)
        with self._lock:
            if from_neighbor not in self.neighbors:
                return False

            # Direct link cost nikalo, changed flag False rakho, aur current timestamp save karo
            link_cost = self.neighbors[from_neighbor]
            changed = False
            now = time.time()

            # Neighbor ki bheji hui har (destination, advertised_cost) entry par Bellman-Ford chalao
            for dest, adv_cost in advertisement.items():
                # Apna khud ka route (cost 0) kabhi kisi neighbor ki advert se overwrite mat karo
                if dest == self.name:
                    continue

                # Bellman-Ford candidate cost = link_cost(me, neighbor) + adv_cost(neighbor -> dest)
                # Agar neighbor ne INF (16) ya zyada bheja hai to uske zariye bhi route INF (unreachable) hoga
                if adv_cost >= INF:
                    candidate = INF
                else:
                    # Direct link cost aur neighbor ki cost jodo; 16 (INF) se upar jaye to INF par cap kar do
                    candidate = link_cost + adv_cost
                    if candidate > INF:
                        candidate = INF

                # Routing table mein is destination ka abhi ka haal dekho (agar naya hai to None milega)
                current = self.table.get(dest)

                # Case 1: Naya destination mila hai — sirf tab install karo jab reachable (< INF) ho
                if current is None:
                    if candidate < INF:
                        self.table[dest] = RouteEntry(
                            next_hop=from_neighbor, cost=candidate, last_updated=now
                        )
                        changed = True
                    continue

                # Case 2 (Bellman-Ford relaxation): Naya path purane se sasta hai to foran install kar lo
                if candidate < current.cost:
                    self.table[dest] = RouteEntry(
                        next_hop=from_neighbor, cost=candidate, last_updated=now
                    )
                    changed = True
                # Case 3: Jis neighbor ko hum PEHLE SE next_hop bana kar use kar rahe hain uski cost badal gayi (barhi ya INF hui)
                elif current.next_hop == from_neighbor and candidate != current.cost:
                    # Agar dest hamara direct neighbor hai aur direct link ab sasta hai to direct link par fallback kar lo
                    if dest in self.neighbors and self.neighbors[dest] < candidate:
                        fallback_cost = self.neighbors[dest]
                        self.table[dest] = RouteEntry(
                            next_hop=dest, cost=fallback_cost, last_updated=now
                        )
                    else:
                        # Warna usi neighbor ki nayi cost maanni paregi; agar INF ho gayi to next_hop None kar do
                        new_hop = from_neighbor if candidate < INF else None
                        self.table[dest] = RouteEntry(
                            next_hop=new_hop, cost=candidate, last_updated=now
                        )
                    changed = True
                # Case 4: Wohi next_hop aur wohi cost — koi change nahi, sirf timestamp refresh karo ("route zinda hai")
                elif current.next_hop == from_neighbor and candidate == current.cost:
                    current.last_updated = now
                # Case 5: Kisi doosre neighbor se barabar cost aaye to purana route hi rakho (flapping se bachne ke liye)

            # True return hoga agar table badla ho taake caller neighbors ko triggered update bhej sake
            return changed

    # ------------------------------------------------------------------
    # Kisi specific neighbor ke liye distance vector advertisement banana
    # ------------------------------------------------------------------

    # Neighbor ko bhejne ke liye distance vector banata hai (Split Horizon / Poison Reverse loop protection ke saath)
    def build_advertisement(
        self,
        to_neighbor: str,
        split_horizon: bool = False,
        poison_reverse: bool = False,
    ) -> Dict[str, int]:
        """Build the distance vector we send to *to_neighbor*.

        Split horizon
            Omit routes learned *via* that neighbour (do not advertise
            back the way we learned them).
        Poison reverse
            Still send those routes, but with cost = INF so the neighbour
            immediately drops the loop-forming path.
        """
        # Lock le kar apna poora table scan karo aur `adv` dict {dest: cost} tayyar karo
        with self._lock:
            adv: Dict[str, int] = {}
            for dest, entry in self.table.items():
                # Cost ko normalize karo: agar INF ya zyada ho to exact INF (16) bhejo
                cost = entry.cost if entry.cost < INF else INF

                # Kya yeh route humne isi `to_neighbor` se seekha tha? Wapas bhejne se routing loop ban sakta hai
                if entry.next_hop == to_neighbor and dest != self.name:
                    # Poison Reverse: route bhejo magar cost = INF (16) ke saath ("mere zariye is dest par mat aana")
                    if poison_reverse:
                        adv[dest] = INF
                        continue
                    # Split Horizon: is route ko advertisement se bilkul hata do (omit kar do)
                    if split_horizon:
                        continue

                # Normal case: destination ko uski asli cost ke saath distance vector mein shamil karo
                adv[dest] = cost
            return adv

    # ------------------------------------------------------------------
    # Snapshots aur formatting (UI, CLI aur convergence check ke liye)
    # ------------------------------------------------------------------

    # UI aur logging ke liye table ki thread-safe plain dict copy banata hai (16 ki jagah "INF" dikhata hai)
    def snapshot(self) -> Dict[str, dict]:
        """Thread-safe copy of the table for display."""
        with self._lock:
            return {
                dest: {
                    "next_hop": entry.next_hop,
                    "cost": entry.cost if entry.cost < INF else "INF",
                }
                for dest, entry in sorted(self.table.items())
            }

    # Convergence detection ke liye hashable tuple banata hai; agar fingerprint badalna band ho jaye to network converge ho gaya
    def fingerprint(self) -> tuple:
        """Hashable table state used for convergence detection."""
        with self._lock:
            return tuple(
                (dest, entry.next_hop, entry.cost)
                for dest, entry in sorted(self.table.items())
            )

    # CLI aur logs ke liye routing table ko saaf suthre ASCII table format mein print karne layak string banata hai
    def format_table(self) -> str:
        """Pretty ASCII routing table for CLI / logs."""
        # Lock le kar header lines aur column headings banao
        with self._lock:
            lines = [f"Router {self.name}"]
            lines.append(f"  {'Dest':<8} {'NextHop':<10} {'Cost':<6}")
            lines.append(f"  {'----':<8} {'-------':<10} {'----':<6}")
            # Har destination ko alphabetically sort kar ke ek row banao (None ki jagah '-', >=16 ki jagah 'INF')
            for dest, entry in sorted(self.table.items()):
                hop = entry.next_hop if entry.next_hop is not None else "-"
                cost = str(entry.cost) if entry.cost < INF else "INF"
                lines.append(f"  {dest:<8} {hop:<10} {cost:<6}")
            return "\n".join(lines)
