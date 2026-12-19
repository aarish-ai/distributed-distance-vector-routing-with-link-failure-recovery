"""Threaded distance-vector network simulation.

Each router runs a background worker thread that:
  1. Drains a per-router inbox of advertisements from neighbours.
  2. Periodically pushes its own distance vector to live neighbours.

Link failure / restore and split-horizon toggles are applied under a
network-wide lock so the UI and CLI can mutate the live graph safely.
"""

# ======================================================================
# MODULE OVERVIEW (read this first!)
# ======================================================================
# This file simulates a whole network of routers INSIDE ONE PROGRAM.
# (router_process.py is the other version: one OS process + UDP per router.)
#
# KEY CONCEPTS:
#  * Distance-Vector routing: each router periodically tells its direct
#    neighbours its "distance vector" (destination -> cost). Neighbours
#    merge these (Bellman-Ford) and gradually learn the best route to all.
#  * Threads: one background thread per router runs at the same time as
#    the others, like several people working in parallel.
#  * Queues as 'mailboxes': instead of real UDP, each router has an inbox
#    (queue.Queue). Sending an advert = putting a message in the
#    receiver's inbox. Queues are thread-safe.
#  * Lock: the network-wide lock stops two threads (e.g. the UI and a
#    router thread) from changing shared data at the same moment.
#  * Triggered updates: when a router's table changes it re-advertises
#    immediately instead of waiting for the next periodic tick.
#  * Link failure: a failed link is removed from `live_links`; messages
#    over it are silently dropped (like packet loss), and routes that used
#    it are invalidated (cost = INF = unreachable).
#  * Split horizon / poison reverse: tricks to avoid loops and the
#    count-to-infinity problem; the toggles live here, the logic in router.py.
# ======================================================================

from __future__ import annotations

# queue: thread-safe FIFO; used as each router's inbox.
import queue
# threading: threads, locks and events.
import threading
# time: clocks and sleep.
import time
# dataclass: auto-generates __init__ etc. for simple data-holding classes.
from dataclasses import dataclass, field
# Typing helpers (only for readability).
from typing import Callable, Dict, List, Optional, Set, Tuple

# INF = 'unreachable' cost; Router = one router's table + DV algorithm.
from .router import INF, Router
# Topology = description of routers and links with costs.
from .topology import Topology


# A logging function takes a string and returns nothing.
LogFn = Callable[[str], None]


@dataclass
class Advertisement:
    # Think of this as the 'letter' one router sends to a neighbour.
    """One DV message: sender → receiver with a distance vector payload."""

    # Name of the router that sent it.
    sender: str
    # Name of the router that should receive it.
    receiver: str
    # The distance vector: destination name -> cost known by the sender.
    vector: Dict[str, int]


@dataclass
class NetworkEvent:
    # These events feed the web UI and the log, so people can watch what happens.
    """Structured event for the live visualization / logs."""

    # Category such as 'info', 'fail', 'update'.
    kind: str
    # Human-readable text.
    message: str
    # Timestamp, filled automatically when the event is created.
    ts: float = field(default_factory=time.time)


class Network:
    # The Network owns all routers, links, threads and inboxes.
    """In-process multi-router DV network using threads + queues."""

    def __init__(
        self,
        topology: Topology,
        advertise_interval: float = 0.4,
        split_horizon: bool = False,
        poison_reverse: bool = False,
        log: Optional[LogFn] = None,
    ) -> None:
        # The description of the network (routers + links).
        self.topology = topology
        # Seconds between periodic adverts (small, so demos converge fast).
        self.advertise_interval = advertise_interval
        # Whether split horizon is on.
        self.split_horizon = split_horizon
        # Whether poison reverse is on.
        self.poison_reverse = poison_reverse
        # Use the given logger, or a do-nothing function if none.
        self._log_fn = log or (lambda msg: None)

        # One Router object per router name in the topology.
        self.routers: Dict[str, Router] = {
            name: Router(name) for name in topology.routers
        }
        # Live link set: frozenset({a,b}) → cost. Starts as full topology.
        # Copy, so changing live links does not alter the original topology.
        self.live_links: Dict[frozenset, int] = dict(topology.links)

        # One inbox (queue) per router: adverts addressed to it wait here.
        self._inboxes: Dict[str, queue.Queue] = {
            name: queue.Queue() for name in self.routers
        }
        # RLock protects shared data (live_links, events, counters) across threads.
        self._lock = threading.RLock()
        # Event used to tell all router threads to stop.
        self._stop = threading.Event()
        # Keeps track of our router threads so we can join them on stop.
        self._threads: List[threading.Thread] = []
        # True while the simulation is running.
        self._running = False

        # History of events (for the UI).
        self.events: List[NetworkEvent] = []
        # Functions to call whenever a new event happens.
        self._event_listeners: List[Callable[[NetworkEvent], None]] = []
        # Count of adverts delivered (a measure of protocol overhead).
        self.message_count = 0

        # Tell each router about its direct neighbours right away.
        self._wire_neighbors()

    # ------------------------------------------------------------------
    # Setup
    # ------------------------------------------------------------------

    def _wire_neighbors(self) -> None:
        """Install direct neighbour costs from currently live links."""
        # Start from a clean slate for every router...
        for router in self.routers.values():
            router.neighbors.clear()
        # ...then for every live link, register it on both ends.
        for edge, cost in self.live_links.items():
            # An edge is an unordered pair {a, b}; unpack it into the two names.
            a, b = tuple(edge)
            # Link is bidirectional: a sees b as neighbour...
            self.routers[a].set_neighbor(b, cost)
            # ...and b sees a.
            self.routers[b].set_neighbor(a, cost)

    def on_event(self, callback: Callable[[NetworkEvent], None]) -> None:
        # Register a function to be told about every new event.
        self._event_listeners.append(callback)

    def log(self, kind: str, message: str) -> None:
        # Create the event record.
        ev = NetworkEvent(kind=kind, message=message)
        # Lock: several threads may log simultaneously.
        with self._lock:
            # Store it.
            self.events.append(ev)
            # Keep a bounded history for the UI.
            # If too many events are stored, trim to the most recent 400.
            if len(self.events) > 500:
                self.events = self.events[-400:]
        # Also pass the message to the plain logger.
        self._log_fn(f"[{kind}] {message}")
        # Copy the listener list so changes during iteration are harmless.
        for cb in list(self._event_listeners):
            try:
                cb(ev)
            # A broken UI listener must never crash the simulation.
            except Exception:  # noqa: BLE001 — UI listeners must not kill sim
                pass

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self) -> None:
        # Start one thread per router and begin advertising.
        if self._running:
            # Already running: do nothing.
            return
        # Clear the stop flag in case we ran before.
        self._stop.clear()
        self._running = True
        # For every router create a worker thread.
        for name in self.routers:
            t = threading.Thread(
                # The function the thread will run...
                target=self._router_loop,
                # ...and its argument (this router's name).
                args=(name,),
                # Thread name helps in debugging.
                name=f"router-{name}",
                # Daemon threads exit automatically when the program exits.
                daemon=True,
            )
            # Remember the thread so we can stop it later.
            self._threads.append(t)
            # Launch the thread.
            t.start()
        self.log("info", "Network started — routers advertising.")
        # Kick an immediate full advertise so convergence begins without
        # waiting for the first interval tick.
        # Send first adverts now.
        self._advertise_all()

    def stop(self) -> None:
        # Stop the simulation.
        self._stop.set()
        # Signal all router threads to leave their loops.
        self._running = False
        # Mark as not running.
        for t in self._threads:
            # Wait up to 2 s for each thread to finish.
            t.join(timeout=2.0)
        # Forget the finished threads.
        self._threads.clear()
        self.log("info", "Network stopped.")

    def is_running(self) -> bool:
        # Lets other code ask whether the simulation is running.
        return self._running

    # ------------------------------------------------------------------
    # Router worker thread
    # ------------------------------------------------------------------

    def _router_loop(self, name: str) -> None:
        # This is the code each router's thread runs, forever, until stopped.
        inbox = self._inboxes[name]
        # This router's mailbox.
        router = self.routers[name]
        # This router's table logic.
        next_adv = time.monotonic()
# Time at which the next periodic advert is due (now = immediately).

        while not self._stop.is_set():
            # Keep going until the stop flag is set.
            # Process pending advertisements (non-blocking drain).
            # 1) Handle waiting adverts, but at most 64 per round so we never get stuck.
            processed = 0
            while processed < 64:
                # get_nowait: take a message if present, otherwise raise Empty (never blocks).
                try:
                    msg: Advertisement = inbox.get_nowait()
                # Inbox is empty: finish draining.
                except queue.Empty:
                    break
                # Bellman-Ford merge; returns True if our table changed.
                changed = router.update_from_advertisement(msg.sender, msg.vector)
                processed += 1
                # Table changed: log it.
                if changed:
                    self.log(
                        "update",
                        f"{name} updated table from advert by {msg.sender}",
                    )
                    # Triggered update: re-advertise promptly.
                    # Tell neighbours immediately about the change.
                    self._advertise_from(name)

            # 2) Periodic advert: has the interval passed?
            now = time.monotonic()
            if now >= next_adv:
                # Send our vector to all neighbours.
                self._advertise_from(name)
                # Schedule the next one.
                next_adv = now + self.advertise_interval

            # Short sleep so the loop doesn't use 100% CPU.
            time.sleep(0.05)

    def _advertise_from(self, name: str) -> None:
        # Send our current vector to every neighbour.
        with self._lock:
            # Lock while reading shared routers/settings.
            router = self.routers[name]
            # Snapshot of current neighbours (name, cost).
            neighbors = list(router.neighbors.items())
            # Copy toggles so they stay consistent through the loop.
            sh = self.split_horizon
            pr = self.poison_reverse

        for neighbor, _cost in neighbors:
            # A vector tailored to each neighbour (split horizon/poison reverse).
            vector = router.build_advertisement(
                neighbor, split_horizon=sh, poison_reverse=pr
            )
            # Put it into the neighbour's inbox.
            self._deliver(Advertisement(sender=name, receiver=neighbor, vector=vector))

    def _advertise_all(self) -> None:
        # Every router advertises (used at startup).
        for name in list(self.routers):
            # list() copies the names in case the dict changes meanwhile.
            self._advertise_from(name)

    def _deliver(self, msg: Advertisement) -> None:
        # Drop if the link is currently down.
        # Drop if the link is currently down.
        # Frozenset = unordered pair, so (A,B) equals (B,A).
        edge = frozenset((msg.sender, msg.receiver))
        with self._lock:
            # Link down: message silently lost (like packet loss).
            if edge not in self.live_links:
                return
            # Count successfully sent messages.
            self.message_count += 1
            # Find the receiver's inbox.
            inbox = self._inboxes[msg.receiver]
        # Put outside the lock; the receiver's thread will pick it up.
        inbox.put(msg)

    # ------------------------------------------------------------------
    # Link failure / recovery
    # ------------------------------------------------------------------

    def fail_link(self, a: str, b: str, *, triggered_advertise: bool = True) -> None:
        """Take link a–b down.

        Parameters
        ----------
        triggered_advertise:
            If True (default), endpoints immediately re-advertise after
            invalidating routes. Set False for count-to-infinity demos so a
            neighbour can still push a *stale* route before INF propagates —
            that is the classic race that creates the loop.
        """
        edge = frozenset((a, b))
        # Lock: we modify shared link state.
        with self._lock:
            # Already down or not a real link: warn and stop.
            if edge not in self.live_links:
                self.log("warn", f"Link {a}-{b} is already down or unknown.")
                return
            # Remove link from the live set (it stays in topology so we can restore it).
            del self.live_links[edge]
            # Both ends forget the other as a neighbour.
            self.routers[a].remove_neighbor(b)
            self.routers[b].remove_neighbor(a)
            # Mark routes using the dead link as INF; returns whether anything changed.
            changed_a = self.routers[a].invalidate_via(b)
            changed_b = self.routers[b].invalidate_via(a)

        # Log outside the lock.
        self.log("fail", f"Link {a}-{b} FAILED")
        # Triggered update so neighbours learn quickly.
        if triggered_advertise:
            if changed_a:
                self._advertise_from(a)
            if changed_b:
                self._advertise_from(b)

    def restore_link(self, a: str, b: str) -> None:
        edge = frozenset((a, b))
        # Lock while changing link state.
        with self._lock:
            # Can only restore links that exist in the topology.
            if edge not in self.topology.links:
                self.log("warn", f"Link {a}-{b} is not in the topology.")
                return
            # Already up: nothing to do.
            if edge in self.live_links:
                self.log("warn", f"Link {a}-{b} is already up.")
                return
            # Look up the original cost.
            cost = self.topology.links[edge]
            # Mark link live again.
            self.live_links[edge] = cost
            # (Re-assignment is harmless; keeps the topology consistent.)
            self.topology.links[edge] = cost
            # Both ends re-learn the neighbour.
            self.routers[a].set_neighbor(b, cost)
            self.routers[b].set_neighbor(a, cost)

        # Advertise so the recovered link is used quickly.
        self.log("restore", f"Link {a}-{b} RESTORED (cost={cost})")
        self._advertise_from(a)
        self._advertise_from(b)

    def set_link_cost(self, a: str, b: str, cost: int) -> None:
        """Update runtime cost of link a-b and advertise updates."""
        edge = frozenset((a, b))
        with self._lock:
            # Link must be live to change its cost.
            if edge not in self.live_links:
                self.log("warn", f"Link {a}-{b} is not live.")
                return
            # Update in both the live set and the topology.
            self.live_links[edge] = cost
            self.topology.links[edge] = cost
            # Update cost on both routers.
            self.routers[a].set_neighbor(b, cost)
            self.routers[b].set_neighbor(a, cost)

        # Advertise to spread the change.
        self.log("cost", f"Link {a}-{b} COST set to {cost}")
        self._advertise_from(a)
        self._advertise_from(b)

    def set_split_horizon(self, enabled: bool) -> None:
        # Turn split horizon on/off safely.
        with self._lock:
            self.split_horizon = enabled
            # (Nothing extra needed here.)
            if enabled:
                # Poison reverse implies split horizon semantics.
                pass
        self.log("config", f"Split horizon = {enabled}")

    def set_poison_reverse(self, enabled: bool) -> None:
        # Turn poison reverse on/off safely.
        with self._lock:
            self.poison_reverse = enabled
            if enabled:
                # Poison reverse only makes sense with split horizon.
                self.split_horizon = True  # PR is a form of SH
        self.log("config", f"Poison reverse = {enabled} (split_horizon={self.split_horizon})")

    # ------------------------------------------------------------------
    # Convergence / snapshots
    # ------------------------------------------------------------------

    def wait_until_converged(
        self,
        stable_for: float = 1.0,
        timeout: float = 30.0,
        poll: float = 0.15,
    ) -> bool:
        """Block until routing tables stop changing for *stable_for* seconds.

        Returns True on convergence, False on timeout.
        """
        # Give up at this time.
        deadline = time.monotonic() + timeout
        # Previous fingerprint (a compact summary of all tables).
        last_fp: Optional[tuple] = None
        # When the tables last became unchanged.
        stable_since: Optional[float] = None

        # Poll repeatedly until the deadline.
        while time.monotonic() < deadline:
            # Current summary of all tables.
            fp = self.tables_fingerprint()
            now = time.monotonic()
            # Same as last check: tables are stable.
            if fp == last_fp:
                # Stable long enough: converged!
                if stable_since is not None and (now - stable_since) >= stable_for:
                    self.log("info", "Network converged (tables stable).")
                    return True
                # First time unchanged: start the stability timer.
                if stable_since is None:
                    stable_since = now
            # Tables changed: restart the stability timer.
            else:
                last_fp = fp
                stable_since = now
            # Wait a bit before polling again.
            time.sleep(poll)

        # Timed out without converging.
        self.log("warn", "Convergence wait timed out.")
        return False

    def tables_fingerprint(self) -> tuple:
        # A comparable summary of every router's table, sorted by name.
        return tuple(
            (name, self.routers[name].fingerprint())
            for name in sorted(self.routers)
        )

    def print_all_tables(self) -> str:
        # One formatted table per router, sorted by name.
        blocks = [self.routers[n].format_table() for n in sorted(self.routers)]
        # Join them with blank lines.
        text = "\n\n".join(blocks)
        # Send to the logger.
        self._log_fn(text)
        return text

    def snapshot(self) -> dict:
        # Everything the web UI needs, as plain dicts/lists.
        """Full JSON-serialisable state for the web UI."""
        # Lock for a consistent view.
        with self._lock:
            # Links list for drawing.
            links = []
            # Names of links that are down.
            down = []
            # Use topology.links so down links are still shown.
            for edge, cost in self.topology.links.items():
                # Sort names so the pair order is consistent.
                a, b = sorted(edge)
                # 'up' is True when the link is currently live.
                item = {"a": a, "b": b, "cost": cost, "up": edge in self.live_links}
                links.append(item)
                if edge not in self.live_links:
                    down.append(f"{a}-{b}")
            # The final dictionary returned to the UI.
            return {
                "running": self._running,
                "split_horizon": self.split_horizon,
                "poison_reverse": self.poison_reverse,
                # How many adverts have been delivered.
                "message_count": self.message_count,
                # Each router's table snapshot.
                "routers": {
                    name: self.routers[name].snapshot()
                    for name in sorted(self.routers)
                },
                "links": links,
                "down_links": down,
                # Only the 40 most recent events.
                "events": [
                    {"kind": e.kind, "message": e.message, "ts": e.ts}
                    for e in self.events[-40:]
                ],
            }

    def route_cost(self, src: str, dest: str) -> int:
        # Current best cost from src to dest according to src's table.
        entry = self.routers[src].table.get(dest)
        # No entry: unreachable.
        if entry is None:
            return INF
        return entry.cost
