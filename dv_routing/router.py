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

# Makes type hints be treated as plain text (lets us write newer type syntax safely).
from __future__ import annotations

# threading: gives us a lock so several threads can use one table safely.
import threading
# time: used to stamp each route with the moment it was last refreshed.
import time
# dataclass: Python decorator that auto-writes __init__ etc. for simple record classes.
from dataclasses import dataclass
# typing: only for type hints (Dict = dictionary, Optional = may be None).
from typing import Dict, Optional


# INF is the 'infinity' value. Any route whose cost reaches this number is treated as broken.
# Convention: cost >= INF means "unreachable".
INF = 16  # RIP-style infinity; small so count-to-infinity demos finish quickly.


# @dataclass auto-generates the constructor, so RouteEntry(next_hop=..., cost=...) just works.
@dataclass
class RouteEntry:
    """One row of a routing table: how to reach a destination."""

    # next_hop: the neighbour we must hand packets to in order to reach the destination
    # (None means we have no usable neighbour for it).
    next_hop: Optional[str]
    # cost: total path cost to the destination (sum of link costs along the way).
    cost: int
    # last_updated: Unix timestamp of when this row was last confirmed/changed.
    last_updated: float = 0.0

    def is_reachable(self) -> bool:
        # A route is usable only if its cost is below infinity AND it has a next hop.
        return self.cost < INF and self.next_hop is not None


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

    def __init__(self, name: str) -> None:
        # Constructor: create an empty router that only knows itself.
        # Each router is identified by a short name such as "A" or "B".
        self.name = name
        # neighbors maps neighbour name -> cost of the DIRECT link to it (only links that are up).
        self.neighbors: Dict[str, int] = {}
        # Remember the current time to stamp the first table row.
        now = time.time()
        # The routing table: destination -> RouteEntry.
        # We start with one row: ourselves, reached through ourselves at cost 0.
        self.table: Dict[str, RouteEntry] = {
            name: RouteEntry(next_hop=name, cost=0, last_updated=now),
        }
        self._lock = threading.RLock()
# RLock = re-entrant lock. The network threads and the user interface may touch the
# table at the same time, so every method grabs this lock to avoid corrupted data.

    # ------------------------------------------------------------------
    # Neighbour / link management
    # ------------------------------------------------------------------

    # Called when a link to a neighbour comes up or its cost changes.
    def set_neighbor(self, neighbor: str, cost: int) -> None:
        """Add or update a direct neighbour link (link is up)."""
        # Current time, used to timestamp the changed rows.
        now = time.time()
        # 'with self._lock' = hold the lock for this block, release it automatically afterwards.
        with self._lock:
            # Remember the previous link cost (None if this neighbour is brand new).
            old_cost = self.neighbors.get(neighbor)
            # Record / overwrite the direct link cost to this neighbour.
            self.neighbors[neighbor] = cost
            # Seed / refresh the one-hop route.
            # Look at what we currently believe about reaching this neighbour.
            current = self.table.get(neighbor)
            # Install the direct one-hop route if: we had no route, OR the direct link is cheaper,
            # OR our existing route already goes straight through this neighbour (refresh it).
            if current is None or cost < current.cost or current.next_hop == neighbor:
                self.table[neighbor] = RouteEntry(
                    next_hop=neighbor, cost=cost, last_updated=now
                )
            # Propagate link-cost delta to multi-hop routes currently using this neighbour.
            # If the link cost CHANGED, any route that goes through this neighbour changes by the same
            # difference, so we adjust those routes right away (without waiting for an advertisement).
            if old_cost is not None and old_cost != cost:
                # list(...) makes a copy so we can safely modify the table while looping.
                for dest, entry in list(self.table.items()):
                    # Skip our own row and the neighbour's own row (already handled above).
                    if dest in (self.name, neighbor):
                        continue
                    # Only routes whose next hop is this neighbour (and are still reachable) are affected.
                    if entry.next_hop == neighbor and entry.cost < INF:
                        # New cost = old cost - old link cost + new link cost, kept between 1 and INF.
                        new_cost = min(INF, max(1, entry.cost - old_cost + cost))
                        # If the destination is itself our direct neighbour and the direct link is now cheaper
                        # than the adjusted path, use the direct link instead.
                        if dest in self.neighbors and self.neighbors[dest] < new_cost:
                            self.table[dest] = RouteEntry(
                                next_hop=dest, cost=self.neighbors[dest], last_updated=now
                            )
                        else:
                            # Otherwise keep going via this neighbour; if the cost hit infinity there is no next hop.
                            new_hop = neighbor if new_cost < INF else None
                            self.table[dest] = RouteEntry(
                                next_hop=new_hop, cost=new_cost, last_updated=now
                            )

    # Called when a link goes down: just forget the direct adjacency.
    # (.pop with a default of None does not crash if the neighbour was not present.)
    def remove_neighbor(self, neighbor: str) -> None:
        """Neighbour link went down — drop direct adjacency."""
        # Take the lock so no other thread sees a half-updated state.
        with self._lock:
            self.neighbors.pop(neighbor, None)

    def invalidate_via(self, dead_neighbor: str) -> bool:
        """Mark every route that used *dead_neighbor* as next hop unreachable.

        Returns True if any row changed (caller should trigger re-advertise).
        """
        # 'changed' tells the caller whether any row was modified (so it knows to re-advertise).
        changed = False
        # Timestamp for the rows we modify.
        now = time.time()
        with self._lock:
            # Walk over a copy of every (destination, route) row in the table.
            for dest, entry in list(self.table.items()):
                # Never invalidate our own route to ourselves.
                if dest == self.name:
                    continue
                # This route depends on the dead neighbour, so it can no longer work.
                if entry.next_hop == dead_neighbor:
                    # Only change rows that are not already infinity.
                    if entry.cost != INF:
                        # Mark it unreachable by setting its cost to INF (16). Advertising INF to neighbours
                        # tells them this destination is no longer reachable through us.
                        self.table[dest] = RouteEntry(
                            next_hop=dead_neighbor, cost=INF, last_updated=now
                        )
                        # Remember that something changed.
                        changed = True
            # Also clear a direct route to the neighbour itself.
            # Also clear a direct route to the neighbour itself.
            if dead_neighbor in self.table:
                # Fetch the row for the dead neighbour itself.
                entry = self.table[dead_neighbor]
                # If we reached that neighbour directly, that direct route is dead too.
                if entry.next_hop == dead_neighbor and entry.cost != INF:
                    self.table[dead_neighbor] = RouteEntry(
                        next_hop=dead_neighbor, cost=INF, last_updated=now
                    )
                    changed = True
        # Tell the caller whether the table changed.
        return changed

    # ------------------------------------------------------------------
    # Bellman-Ford update from one neighbour advertisement
    # ------------------------------------------------------------------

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
        # Lock the table while we process the advertisement.
        with self._lock:
            # Ignore advertisements from routers we are not currently linked to (stale/late packets).
            if from_neighbor not in self.neighbors:
                return False  # link is down; ignore stale ads

            # link_cost = cost of the direct link between us and the sender.
            link_cost = self.neighbors[from_neighbor]
            # Start by assuming nothing changed.
            changed = False
            # Timestamp for any rows we update.
            now = time.time()

            # Each entry in the advertisement is: destination -> cost AS SEEN BY THE SENDER.
            for dest, adv_cost in advertisement.items():
                # Don't let a neighbour tell us how to reach ourselves; our own route (cost 0) is always best.
                if dest == self.name:
                    continue  # never overwrite the self route

                # --- Bellman-Ford candidate ---
                # The cost via this neighbour = link cost to it + the cost it says it needs.
                # --- Bellman-Ford candidate ---
                # If the neighbour says 'unreachable' (INF), then via it the route is also unreachable.
                if adv_cost >= INF:
                    candidate = INF
                else:
                    # Normal case: add the cost of reaching the neighbour to the neighbour's cost.
                    candidate = link_cost + adv_cost
                    # Cap at infinity so costs never grow beyond 16 (stops count-to-infinity from running away).
                    if candidate > INF:
                        candidate = INF

                # What we currently believe about this destination (None if we've never heard of it).
                current = self.table.get(dest)

                # New destination learned via this neighbour.
                if current is None:
                    # New destination learned via this neighbour.
                    # Only add it if it is actually reachable (no point storing an unreachable new route).
                    if candidate < INF:
                        self.table[dest] = RouteEntry(
                            next_hop=from_neighbor, cost=candidate, last_updated=now
                        )
                        changed = True
                    # Nothing more to do for this destination; move on to the next advertised one.
                    continue

                # Better path -> take it. This is the heart of Bellman-Ford: keep the minimum cost.
                # Better path → take it.
                if candidate < current.cost:
                    self.table[dest] = RouteEntry(
                        next_hop=from_neighbor, cost=candidate, last_updated=now
                    )
                    changed = True
                # The neighbour we ALREADY use for this destination changed its mind. We must follow it,
                # even if the cost went UP (e.g. after a link failure), because our route depends on it.
                # Same next-hop refreshed its cost (could go up after a failure).
                elif current.next_hop == from_neighbor and candidate != current.cost:
                    # If the destination is a direct neighbour and the direct link is cheaper than the new
                    # cost via the old next hop, fall back to the direct link.
                    if dest in self.neighbors and self.neighbors[dest] < candidate:
                        fallback_cost = self.neighbors[dest]
                        self.table[dest] = RouteEntry(
                            next_hop=dest, cost=fallback_cost, last_updated=now
                        )
                    # Otherwise adopt the new cost; if it is INF there is no next hop any more.
                    else:
                        new_hop = from_neighbor if candidate < INF else None
                        self.table[dest] = RouteEntry(
                            next_hop=new_hop, cost=candidate, last_updated=now
                        )
                    # The table changed, so we will need to tell our neighbours.
                    changed = True
                # Same next hop and same cost: nothing changed, just refresh the timestamp ("still alive").
                elif current.next_hop == from_neighbor and candidate == current.cost:
                    current.last_updated = now
                # Equal cost from another neighbour: keep existing (stable).
                # Keeping the old route avoids needless flapping between equally good paths.
                # Equal cost from another neighbour: keep existing (stable).

            # True if the table changed (the caller then sends new advertisements).
            return changed

    # ------------------------------------------------------------------
    # Build an advertisement for a specific neighbour
    # ------------------------------------------------------------------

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
        # Lock while reading the table.
        with self._lock:
            # adv is the distance vector we will send: destination -> cost.
            adv: Dict[str, int] = {}
            # Go through every route we know.
            for dest, entry in self.table.items():
                # Normalise: any cost at or above infinity is sent as exactly INF.
                cost = entry.cost if entry.cost < INF else INF

                # Is this a route we learned THROUGH the neighbour we're about to send this to?
                # (Excluding our own row.) If so, advertising it back could create a routing loop.
                if entry.next_hop == to_neighbor and dest != self.name:
                    # Poison reverse: advertise it with cost INF, meaning "do NOT route via me for this".
                    if poison_reverse:
                        adv[dest] = INF
                        continue
                    # Split horizon: simply leave this route out of the message entirely.
                    if split_horizon:
                        continue  # omit entirely

                # Normal case: advertise the destination with its real cost.
                adv[dest] = cost
            # Return the finished distance vector.
            return adv

    # ------------------------------------------------------------------
    # Snapshots for printing / UI
    # ------------------------------------------------------------------

    def snapshot(self) -> Dict[str, dict]:
        """Thread-safe copy of the table for display."""
        # Hold the lock so we copy a consistent table.
        with self._lock:
            # Build a plain dictionary (safe to hand to the UI/printing code); INF is shown as the text "INF".
            return {
                dest: {
                    "next_hop": entry.next_hop,
                    "cost": entry.cost if entry.cost < INF else "INF",
                }
                for dest, entry in sorted(self.table.items())
            }

    # Fingerprint = a compact, comparable summary of the whole table.
    # If two consecutive fingerprints are equal, nothing is changing => the network has converged.
    def fingerprint(self) -> tuple:
        """Hashable table state used for convergence detection."""
        # Lock for a consistent read.
        with self._lock:
            # A tuple (immutable, comparable) of (destination, next hop, cost) rows in sorted order.
            return tuple(
                (dest, entry.next_hop, entry.cost)
                for dest, entry in sorted(self.table.items())
            )

    def format_table(self) -> str:
        """Pretty ASCII routing table for CLI / logs."""
        # Lock, then build human-readable lines.
        with self._lock:
            # First line: router title.
            lines = [f"Router {self.name}"]
            # Column headings; the :<8 style pads text to a fixed width so the columns line up.
            lines.append(f"  {'Dest':<8} {'NextHop':<10} {'Cost':<6}")
            lines.append(f"  {'----':<8} {'-------':<10} {'----':<6}")
            # One printed line per route, sorted by destination name.
            for dest, entry in sorted(self.table.items()):
                # Show '-' when there is no next hop.
                hop = entry.next_hop if entry.next_hop is not None else "-"
                # Show the word INF for unreachable routes instead of the number 16.
                cost = str(entry.cost) if entry.cost < INF else "INF"
                lines.append(f"  {dest:<8} {hop:<10} {cost:<6}")
            # Join all lines into one string separated by newlines.
            return "\n".join(lines)
