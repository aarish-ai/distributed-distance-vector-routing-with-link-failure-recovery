"""Threaded distance-vector network simulation.

Each router runs a background worker thread that:
  1. Drains a per-router inbox of advertisements from neighbours.
  2. Periodically pushes its own distance vector to live neighbours.

Link failure / restore and split-horizon toggles are applied under a
network-wide lock so the UI and CLI can mutate the live graph safely.
"""

# ======================================================================
# MODULE OVERVIEW (VIVA KE LIYE PEHLE YEH PARHEIN!)
# ======================================================================
# Yeh file POORE network of routers ko AIK HI Python process ke andar
# simulate karti hai (jabke router_process.py har router ko alag OS process
# aur real UDP sockets par chalata hai).
#
# MAIN CONCEPTS JO IS FILE MEIN USE HO RAHE HAIN:
#  * Distance-Vector (DV) routing: har router apne direct neighbors ko
#    apna distance vector (destination -> cost) bhejta rehta hai, aur
#    neighbors Bellman-Ford se best routes seekhte hain.
#  * Threads (1 thread per router): har router ki apni background worker
#    thread hoti hai jo parallel mein inbox check karti hai aur periodic
#    adverts bhejti hai.
#  * In-process simulator queues (`queue.Queue`): asli UDP sockets ki jagah
#    har router ka apna thread-safe inbox (FIFO queue) hota hai. Advert
#    bhejne ka matlab hai receiver ki queue mein `Advertisement` daal dena.
#  * Network-wide Lock (`RLock`): UI, CLI, aur router threads aik saath
#    `live_links`, `events`, aur toggles access karti hain; `_lock` race
#    conditions rokta hai.
#  * Triggered updates: jab kisi router ka table badle to wo periodic tick
#    ka intezar kiye baghair foran neighbors ko re-advertise karta hai.
#  * Link failure / restore: fail hone par link `live_links` se hat jata hai
#    (messages silently drop hote hain aur routes INF ho jaate hain), lekin
#    `topology.links` mein mehfooz rehta hai taa-ke baad mein restore ho sake.
#  * Split horizon / poison reverse: routing loops aur count-to-infinity
#    rokne ke toggles yahan control hote hain (asli logic router.py mein hai).
# ======================================================================

from __future__ import annotations

# Standard library imports: thread-safe inbox queues, threads/locks/events, clocks,
# dataclasses (simple data holders), aur type annotations.
import queue
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Set, Tuple

# Core DV engine (Router + INF) aur network graph description (Topology).
from .router import INF, Router
from .topology import Topology


# Logger callback ka type: aik string leta hai aur kuch return nahi karta.
LogFn = Callable[[str], None]


@dataclass
class Advertisement:
    """One DV message: sender → receiver with a distance vector payload."""

    # In-process simulator mein yeh aik DV packet/letter hai jo sender se receiver ki queue mein jata hai.
    sender: str
    receiver: str
    vector: Dict[str, int]


@dataclass
class NetworkEvent:
    """Structured event for the live visualization / logs."""

    # Web UI aur live event log ke liye structured event (kind e.g. 'fail'/'update', message, aur auto timestamp).
    kind: str
    message: str
    ts: float = field(default_factory=time.time)


class Network:
    """In-process multi-router DV network using threads + queues."""

    # Network class saare routers, unke inbox queues, live links, aur background threads ki maalik hai.
    def __init__(
        self,
        topology: Topology,
        advertise_interval: float = 0.4,
        split_horizon: bool = False,
        poison_reverse: bool = False,
        log: Optional[LogFn] = None,
    ) -> None:
        # Topology, periodic advert interval (chota isliye taa-ke demo jaldi converge ho), aur loop-prevention flags save karo.
        self.topology = topology
        self.advertise_interval = advertise_interval
        self.split_horizon = split_horizon
        self.poison_reverse = poison_reverse
        self._log_fn = log or (lambda msg: None)

        # Topology ke har router naam ke liye aik Router object banao, aur `live_links` ki copy rakho
        # taa-ke link fail karne se original topology kharab na ho.
        self.routers: Dict[str, Router] = {
            name: Router(name) for name in topology.routers
        }
        self.live_links: Dict[frozenset, int] = dict(topology.links)

        # Har router ke liye alag thread-safe FIFO inbox queue banao (UDP socket ka in-process alternative).
        self._inboxes: Dict[str, queue.Queue] = {
            name: queue.Queue() for name in self.routers
        }
        # Shared state ke liye network-wide RLock, sab threads ko rokne ke liye `_stop` Event, aur thread list.
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._threads: List[threading.Thread] = []
        self._running = False

        # Live UI ke liye event history, event listeners, aur total delivered adverts counter (protocol overhead).
        self.events: List[NetworkEvent] = []
        self._event_listeners: List[Callable[[NetworkEvent], None]] = []
        self.message_count = 0

        # Shuru mein har router ko uske direct neighbors aur link costs bata do.
        self._wire_neighbors()

    # ------------------------------------------------------------------
    # Setup
    # ------------------------------------------------------------------

    def _wire_neighbors(self) -> None:
        """Install direct neighbour costs from currently live links."""
        # Pehle har router ke purane neighbors clear karo, phir har bidirectional live link dono ends par register karo.
        for router in self.routers.values():
            router.neighbors.clear()
        for edge, cost in self.live_links.items():
            # Edge aik unordered frozenset {a, b} hota hai; dono routers ko aik doosre ka neighbor set karo.
            a, b = tuple(edge)
            self.routers[a].set_neighbor(b, cost)
            self.routers[b].set_neighbor(a, cost)

    def on_event(self, callback: Callable[[NetworkEvent], None]) -> None:
        # UI ya CLI listener register karo jo har naye NetworkEvent par notify hoga.
        self._event_listeners.append(callback)

    def log(self, kind: str, message: str) -> None:
        # Naya event banao aur lock ke andar history mein save karo (500 se zyada hon to latest 400 rakho).
        ev = NetworkEvent(kind=kind, message=message)
        with self._lock:
            self.events.append(ev)
            if len(self.events) > 500:
                self.events = self.events[-400:]
        # Plain text logger ko bhejo aur saare UI listeners ko safe copy par notify karo (buggy listener sim na tode).
        self._log_fn(f"[{kind}] {message}")
        for cb in list(self._event_listeners):
            try:
                cb(ev)
            except Exception:  # noqa: BLE001 — UI listeners simulation ko crash nahi kar sakte
                pass

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self) -> None:
        # Agar simulation pehle se chal rahi hai to dobara start mat karo.
        if self._running:
            return
        self._stop.clear()
        self._running = True
        # Har router ke liye aik alag daemon worker thread start karo jo `_router_loop` chalayegi.
        for name in self.routers:
            t = threading.Thread(
                target=self._router_loop,
                args=(name,),
                name=f"router-{name}",
                daemon=True,
            )
            self._threads.append(t)
            t.start()
        # Start hote hi saare routers se pehla advert bhejwa do taa-ke convergence foran shuru ho jaye.
        self.log("info", "Network started — routers advertising.")
        self._advertise_all()

    def stop(self) -> None:
        # `_stop` flag set kar ke sab router threads ko rukne ka ishara do aur unke join hone ka wait karo.
        self._stop.set()
        self._running = False
        for t in self._threads:
            t.join(timeout=2.0)
        # Purane thread references saaf karo aur stop log karo.
        self._threads.clear()
        self.log("info", "Network stopped.")

    def is_running(self) -> bool:
        # Batata hai ke network simulation abhi chal rahi hai ya nahi.
        return self._running

    # ------------------------------------------------------------------
    # Router worker thread
    # ------------------------------------------------------------------

    def _router_loop(self, name: str) -> None:
        # Har router ki apni background thread yahi loop chalati hai: inbox drain karo + periodic adverts bhejo.
        inbox = self._inboxes[name]
        router = self.routers[name]
        # Monotonic clock par next periodic advert ka time rakho (shuru mein abhi = foran).
        next_adv = time.monotonic()

        while not self._stop.is_set():
            # STEP 1: Non-blocking tarike se inbox se maximum 64 adverts process karo taa-ke thread starve na ho.
            processed = 0
            while processed < 64:
                try:
                    msg: Advertisement = inbox.get_nowait()
                except queue.Empty:
                    break
                # Bellman-Ford update chalao; agar table change hua to log karo aur foran triggered update bhejo.
                changed = router.update_from_advertisement(msg.sender, msg.vector)
                processed += 1
                if changed:
                    self.log(
                        "update",
                        f"{name} updated table from advert by {msg.sender}",
                    )
                    self._advertise_from(name)

            # STEP 2: Periodic advert check — jab `advertise_interval` poora ho jaye to sab neighbors ko vector bhejo.
            now = time.monotonic()
            if now >= next_adv:
                self._advertise_from(name)
                next_adv = now + self.advertise_interval

            # 50ms sleep karo taa-ke CPU 100% na jale jab queues khali hon.
            time.sleep(0.05)

    def _advertise_from(self, name: str) -> None:
        # Lock ke andar router, uske neighbors, aur split-horizon / poison-reverse toggles ka safe snapshot lo.
        with self._lock:
            router = self.routers[name]
            neighbors = list(router.neighbors.items())
            sh = self.split_horizon
            pr = self.poison_reverse

        # Har neighbor ke liye uska tailored distance vector banao aur uske inbox queue mein deliver kar do.
        for neighbor, _cost in neighbors:
            vector = router.build_advertisement(
                neighbor, split_horizon=sh, poison_reverse=pr
            )
            self._deliver(Advertisement(sender=name, receiver=neighbor, vector=vector))

    def _advertise_all(self) -> None:
        # Network ke har router se aik dafa full advertisement trigger karo (startup kick-start ke liye).
        for name in list(self.routers):
            self._advertise_from(name)

    def _deliver(self, msg: Advertisement) -> None:
        # Unordered edge {sender, receiver} check karo: agar link `live_links` mein nahi to advert silently drop kar do.
        edge = frozenset((msg.sender, msg.receiver))
        with self._lock:
            if edge not in self.live_links:
                return
            # Link live hai — message counter barhao aur receiver ka inbox queue nikalo.
            self.message_count += 1
            inbox = self._inboxes[msg.receiver]
        # Queue.put() khud thread-safe hai, isliye lock ke bahar message inbox mein daalo.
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
        # Lock ke andar link ko `live_links` se hatao (topology mein phir bhi rahega taa-ke restore ho sake).
        with self._lock:
            if edge not in self.live_links:
                self.log("warn", f"Link {a}-{b} is already down or unknown.")
                return
            del self.live_links[edge]
            # Dono endpoints aik doosre ko neighbor list se hatayein aur us link ke through saare routes INF karein.
            self.routers[a].remove_neighbor(b)
            self.routers[b].remove_neighbor(a)
            changed_a = self.routers[a].invalidate_via(b)
            changed_b = self.routers[b].invalidate_via(a)

        # Failure log karo; agar `triggered_advertise=True` ho to dono ends foran neighbors ko bad news bhej dein.
        self.log("fail", f"Link {a}-{b} FAILED")
        if triggered_advertise:
            if changed_a:
                self._advertise_from(a)
            if changed_b:
                self._advertise_from(b)

    def restore_link(self, a: str, b: str) -> None:
        edge = frozenset((a, b))
        # Lock ke andar verify karo ke link original topology mein tha aur abhi down hai.
        with self._lock:
            if edge not in self.topology.links:
                self.log("warn", f"Link {a}-{b} is not in the topology.")
                return
            if edge in self.live_links:
                self.log("warn", f"Link {a}-{b} is already up.")
                return
            # Original cost wapas `live_links` mein daalo aur dono routers ko dobara direct neighbor bana do.
            cost = self.topology.links[edge]
            self.live_links[edge] = cost
            self.topology.links[edge] = cost
            self.routers[a].set_neighbor(b, cost)
            self.routers[b].set_neighbor(a, cost)

        # Recovery log karo aur dono sides se triggered advert bhejo taa-ke routes jaldi heal hon.
        self.log("restore", f"Link {a}-{b} RESTORED (cost={cost})")
        self._advertise_from(a)
        self._advertise_from(b)

    def set_link_cost(self, a: str, b: str, cost: int) -> None:
        """Update runtime cost of link a-b and advertise updates."""
        edge = frozenset((a, b))
        # Sirf live link ki cost runtime par badal sakte hain; dono maps aur dono routers update karo.
        with self._lock:
            if edge not in self.live_links:
                self.log("warn", f"Link {a}-{b} is not live.")
                return
            self.live_links[edge] = cost
            self.topology.links[edge] = cost
            self.routers[a].set_neighbor(b, cost)
            self.routers[b].set_neighbor(a, cost)

        # Nayi cost ki khabar foran neighbors ko propagate karo.
        self.log("cost", f"Link {a}-{b} COST set to {cost}")
        self._advertise_from(a)
        self._advertise_from(b)

    def set_split_horizon(self, enabled: bool) -> None:
        # Runtime par split horizon toggle safely update karo (web UI aur CLI se call hota hai).
        with self._lock:
            self.split_horizon = enabled
            if enabled:
                pass
        self.log("config", f"Split horizon = {enabled}")

    def set_poison_reverse(self, enabled: bool) -> None:
        # Runtime par poison reverse toggle karo; PR enable hone par split_horizon bhi True ho jata hai (PR is a form of SH).
        with self._lock:
            self.poison_reverse = enabled
            if enabled:
                self.split_horizon = True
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
        # Convergence detector: jab tak saare routers ke tables `stable_for` seconds tak bilkul na badlein, poll karte raho.
        deadline = time.monotonic() + timeout
        last_fp: Optional[tuple] = None
        stable_since: Optional[float] = None

        while time.monotonic() < deadline:
            # Poore network ke tables ka compact fingerprint lo aur pichle fingerprint se compare karo.
            fp = self.tables_fingerprint()
            now = time.monotonic()
            if fp == last_fp:
                # Agar tables itni der se unchanged hain to network converge ho chuka hai!
                if stable_since is not None and (now - stable_since) >= stable_for:
                    self.log("info", "Network converged (tables stable).")
                    return True
                if stable_since is None:
                    stable_since = now
            else:
                # Koi table abhi badla hai — stability timer reset kar do.
                last_fp = fp
                stable_since = now
            time.sleep(poll)

        # Deadline guzar gayi lekin tables abhi tak hil rahe the (e.g. count-to-infinity).
        self.log("warn", "Convergence wait timed out.")
        return False

    def tables_fingerprint(self) -> tuple:
        # Har router ke routing table ka comparable tuple banao (sorted order mein) taa-ke equality check asaan ho.
        return tuple(
            (name, self.routers[name].fingerprint())
            for name in sorted(self.routers)
        )

    def print_all_tables(self) -> str:
        # Saare routers ke formatted routing tables aik saath jor kar log aur return karo.
        blocks = [self.routers[n].format_table() for n in sorted(self.routers)]
        text = "\n\n".join(blocks)
        self._log_fn(text)
        return text

    def snapshot(self) -> dict:
        """Full JSON-serialisable state for the web UI."""
        # Web UI ke liye poore network ka consistent JSON snapshot lock ke andar tayyar karo.
        with self._lock:
            links = []
            down = []
            # `topology.links` par loop karo taa-ke failed links bhi UI mein red/down dikhayi dein.
            for edge, cost in self.topology.links.items():
                a, b = sorted(edge)
                item = {"a": a, "b": b, "cost": cost, "up": edge in self.live_links}
                links.append(item)
                if edge not in self.live_links:
                    down.append(f"{a}-{b}")
            # Running status, flags, advert count, har router ka table, links, aur aakhri 40 events return karo.
            return {
                "running": self._running,
                "split_horizon": self.split_horizon,
                "poison_reverse": self.poison_reverse,
                "message_count": self.message_count,
                "routers": {
                    name: self.routers[name].snapshot()
                    for name in sorted(self.routers)
                },
                "links": links,
                "down_links": down,
                "events": [
                    {"kind": e.kind, "message": e.message, "ts": e.ts}
                    for e in self.events[-40:]
                ],
            }

    def route_cost(self, src: str, dest: str) -> int:
        # Helper jo `src` router ke table mein `dest` tak ki current best cost (ya unreachable par INF) deta hai.
        entry = self.routers[src].table.get(dest)
        if entry is None:
            return INF
        return entry.cost
