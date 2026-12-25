"""Autonomous Router Process Daemon with silence-based failure detection and DATA forwarding."""

# ======================================================================
# MODULE OVERVIEW (VIVA KE LIYE PEHLE YEH PARHEIN!)
# ======================================================================
# Yeh file EK autonomous router ko alag OS process ke taur par chalati hai.
# Real world mein har router alag machine hota hai; yahan har router aik
# alag Python process hai jo 127.0.0.1 (localhost) par UDP packets ke zariye
# doosre routers se baat karta hai.
#
# MAIN CONCEPTS JO IS FILE MEIN USE HO RAHE HAIN:
#  * Distance-Vector (DV) routing: shuru mein router ko sirf apne direct
#    neighbors ka pata hota hai. Har interval par yeh apna "distance vector"
#    (destination -> cost) neighbors ko bhejta hai. Neighbors Bellman-Ford
#    formula chala kar poore network ke best routes seekh lete hain.
#  * UDP (User Datagram Protocol): connectionless protocol hai jo chote
#    JSON datagrams bhejta hai. Delivery guarantee nahi hoti, lekin routing
#    adverts baar baar jaate rehte hain isliye UDP perfect hai.
#  * Threads (Multi-threading): aik hi process mein 2 background threads
#    chalti hain — aik UDPTransport ke andar incoming packets sunti hai,
#    aur doosri timer thread periodic adverts bhejti hai aur dead neighbors
#    ko detect karti hai.
#  * Locks (RLock): kyunke listener thread, timer thread, aur main thread
#    aik hi shared state par kaam karti hain, isliye `_state_lock` lagate
#    hain taa-ke data corrupt na ho (race condition se bachao).
#  * Silence-based failure detection: koi "link down" signal nahi aata;
#    agar kisi neighbor se 3 x interval tak koi advert na aaye to usay
#    dead maan kar uske through jaane wale routes INF kar diye jaate hain.
#  * _dropped_links: link failure simulate karne ke liye hum topology delete
#    nahi karte, balkay us neighbor ke packets chup-chaap drop kar dete hain
#    taa-ke asli silence timeout trigger ho.
#  * Triggered updates & rate limiting: jab routing table change ho to
#    periodic tick ka wait kiye baghair foran advert bhejte hain (fast
#    convergence), aur `min_triggered_interval` se storm rokne ke liye
#    rate-limit karte hain.
#  * Synthetic packet loss / delay: experiments ke liye incoming adverts
#    aur DATA packets ko artificially drop ya delay kar sakte hain.
#  * DATA forwarding: routing adverts ke ilawa yeh router normal application
#    DATA packets ko hop-by-hop routing table dekh kar forward karta hai.
# ======================================================================

from __future__ import annotations

# Standard library imports: CLI args, JSON packet encoding, random loss simulation,
# sockets, multi-threading, clocks/sleep, aur type hints.
import argparse
import json
import random
import socket
import sys
import threading
import time
from typing import Callable, Dict, List, Optional, Set, Tuple

# Internal modules: DataPacket forwarding logic, Bellman-Ford Router + INF,
# aur UDPTransport jo background listener thread mein JSON packets bhejta/sunta hai.
from .forwarding import DataPacket, ForwardingResult, forward_data_packet
from .router import INF, RouteEntry, Router
from .udp_transport import (
    MSG_TYPE_ADVERT,
    MSG_TYPE_CONTROL,
    MSG_TYPE_DATA,
    UDPTransport,
)


# Is class ka har object aik poora autonomous UDP router daemon represent karta hai.
class RouterProcess:
    """An autonomous distance-vector router process communicating via UDP datagrams.

    Manages neighbor adjacencies, periodic and triggered distance-vector advertisements,
    silence-based failure detection (3 missed intervals), simulated link failure by
    packet drop without deleting edge state, hop-by-hop application DATA packet forwarding,
    and control query responses.
    """

    # Constructor sirf router ki configuration aur internal objects setup karta hai;
    # sockets aur background threads abhi start nahi hote (wo start() mein chalu honge).
    def __init__(
        self,
        name: str,
        port: int,
        neighbor_ports: Dict[str, int],
        neighbor_costs: Dict[str, int],
        host: str = "127.0.0.1",
        interval: float = 2.0,
        split_horizon: bool = False,
        poison_reverse: bool = False,
        triggered_updates: bool = True,
        min_triggered_interval: float = 0.0,
        packet_loss_prob: float = 0.0,
        packet_delay_ms: float = 0.0,
    ) -> None:
        # Router ka apna naam (e.g. 'A'), UDP port, aur direct neighbors ke ports/costs store karo
        # taa-ke humein pata ho kis neighbor ko kis UDP port par packet bhejna hai.
        self.name = name
        self.port = port
        self.neighbor_ports: Dict[str, int] = {str(k): int(v) for k, v in neighbor_ports.items()}
        self.neighbor_costs: Dict[str, int] = {str(k): int(v) for k, v in neighbor_costs.items()}
        # Localhost IP (127.0.0.1) aur periodic advertisement interval (default 2s) save karo.
        self.host = host
        self.interval = float(interval)
        # Loop-prevention flags: split_horizon aur poison_reverse routing loops / count-to-infinity rokte hain.
        self.split_horizon = split_horizon
        self.poison_reverse = poison_reverse
        # Triggered updates aur unka cooldown (rate limit) save karo taa-ke update storms na aayein.
        self.triggered_updates = bool(triggered_updates)
        self.min_triggered_interval = max(0.0, float(min_triggered_interval))
        # Synthetic network faults: incoming packet loss probability (0..1) aur delay (ms) clamp kar ke rakho.
        self.packet_loss_prob = max(0.0, min(1.0, float(packet_loss_prob)))
        self.packet_delay_ms = max(0.0, float(packet_delay_ms))

        # Core DV routing engine (Router) aur UDPTransport banao; har incoming UDP packet par
        # UDPTransport automatic self._on_udp_message callback call karega.
        self.router = Router(name)
        self.transport = UDPTransport(host, port, on_message=self._on_udp_message)

        # `_last_heard` har neighbor ka last advert time rakhta hai (silence timeout ke liye),
        # aur `_dropped_links` un neighbors ka set hai jin ka link humne failure simulate kar ke drop kiya hai.
        self._last_heard: Dict[str, float] = {}
        self._dropped_links: Set[str] = set()
        # Process running flag aur background timer thread ka reference.
        self._running = False
        self._timer_thread: Optional[threading.Thread] = None

        # `_stop_event` timer thread ko sleep se foran jagaane ke liye hai, aur `_state_lock` (RLock)
        # shared variables ko multi-threaded race conditions se bachata hai.
        self._stop_event = threading.Event()
        self._state_lock = threading.RLock()
        # Router start hone ka time (silent neighbors ki baseline) aur DATA packet ID sequence counter.
        self._start_time: float = 0.0
        self._pkt_seq: int = 0
        # Control-plane overhead naapne ke liye sent advert packets aur total bytes ke counters.
        self.advert_packets_sent: int = 0
        self.advert_bytes_sent: int = 0
        # Triggered update rate-limiting state: aakhri trigger kab gaya, kya koi update pending hai,
        # aur kis neighbor ko exclude karna hai (coalescing ke liye).
        self._last_triggered_at: float = 0.0
        self._pending_triggered: bool = False
        self._pending_exclude: Optional[str] = None

        # Data-plane logs: jo DATA packets yahan deliver hue, har forwarding decision ki history,
        # aur optional callback jab koi DATA packet final destination par pahunche.
        self.received_data: List[DataPacket] = []
        self.forward_history: List[ForwardingResult] = []
        self.on_data_received: Optional[Callable[[DataPacket, ForwardingResult], None]] = None

    def start(self) -> None:
        """Initializes direct neighbor costs on Router, starts UDP transport, and spawns timer thread."""
        # Lock le kar safely router ko start state mein laao taa-ke do threads aik saath start na karein.
        with self._state_lock:
            if self._running:
                return
            # Running flag True karo, stop event clear karo, aur silence detection ke liye start time note karo.
            self._running = True
            self._stop_event.clear()
            self._start_time = time.time()

            # Shuru mein Router ke table mein saare direct neighbors aur unki link costs seed kar do.
            for nbr, cost in self.neighbor_costs.items():
                self.router.set_neighbor(nbr, cost)

            # UDP socket bind karo aur listener thread start karo; agar port 0 diya tha to OS ka diya port save karo.
            self.transport.start()
            self.port = self.transport.port

            # Background timer thread banao jo har tick par silence timeout check kare aur periodic adverts bheje.
            self._timer_thread = threading.Thread(
                target=self._timer_loop,
                daemon=True,
                name=f"RouterProcess-{self.name}-Timer",
            )
            self._timer_thread.start()

            # Start hote hi foran pehla DV advert saare live neighbors ko bhej do taa-ke convergence jaldi shuru ho.
            self._broadcast_advertisement()

    def stop(self) -> None:
        """Stops the timer thread, closes UDP transport, and joins threads."""
        # Lock ke andar `_running = False` karo taa-ke timer loop ko pata chal jaye ke ab rukna hai.
        with self._state_lock:
            if not self._running:
                return
            self._running = False

        # `_stop_event.set()` se soyi hui timer thread foran jaag jati hai, aur transport.close() UDP socket band karta hai.
        self._stop_event.set()
        self.transport.close()

        # Timer thread ke cleanly khatam hone ka wait karo (max 2s); lekin agar khud wahi thread hai to join na karo.
        timer_thread = self._timer_thread
        if timer_thread is not None and timer_thread.is_alive():
            if threading.current_thread() != timer_thread:
                timer_thread.join(timeout=2.0)

    def fail_link_to(self, neighbor: str) -> None:
        """Simulates link failure by dropping packets to/from neighbor without deleting edge state."""
        # Lock le kar neighbor ko `_dropped_links` mein daal do — hum table se edge delete nahi karte,
        # balkay packets drop karte hain taa-ke asli silence-based failure detection (3x interval) test ho sake.
        with self._state_lock:
            self._dropped_links.add(neighbor)

    def restore_link_to(self, neighbor: str) -> None:
        """Restores packet delivery for neighbor, allowing periodic advertisements to recover connectivity."""
        # Lock ke andar neighbor ko `_dropped_links` se nikaal do; ab dobara UDP adverts aana-jaana shuru honge
        # aur router khud-ba-khud direct link cost restore kar ke network heal kar lega.
        with self._state_lock:
            self._dropped_links.discard(neighbor)

    def set_link_cost(self, neighbor: str, cost: int) -> None:
        """Updates direct link cost for neighbor and triggers advertisement broadcast."""
        # Zero ya negative cost invalid hoti hai, isliye ignore karo.
        if cost <= 0:
            return
        # Lock ke andar nayi cost save karo; agar link up hai (`_dropped_links` mein nahi) to live routing table bhi update karo.
        with self._state_lock:
            self.neighbor_costs[neighbor] = cost
            if neighbor not in self._dropped_links:
                self.router.set_neighbor(neighbor, cost)

        # Cost change ki khabar foran saare neighbors ko bhejo (triggered update) taa-ke routes jaldi recalculate hon.
        self._trigger_advertisement()

    def get_table_snapshot(self) -> dict:
        """Returns thread-safe snapshot of router's distance-vector table."""
        # Router ka snapshot() apna internal lock le kar routing table ki safe copy return karta hai.
        return self.router.snapshot()

    def _process_and_forward_data(self, pkt: DataPacket) -> ForwardingResult:
        """Evaluates forwarding table safely, drops on downed egress links, and sends UDP DATA."""
        # Router ke table ki aik quick thread-safe copy banao taa-ke forwarding decision lete waqt lock hold na rahe.
        with self.router._lock:
            table_copy = dict(self.router.table)

        # Pure forwarding logic ko call karo: yeh decide karta hai ke packet DELIVER karna hai, FORWARD karna hai, ya DROP (TTL/no route).
        result = forward_data_packet(
            pkt,
            current_router=self.name,
            routing_table=table_copy,
        )

        # Agar decision FORWARD hai to next-hop neighbor ka egress link aur UDP port check kar ke aage bhejo.
        if result.status == "FORWARD":
            next_hop = result.next_hop
            # Check karo ke kya next_hop ki taraf link `_dropped_links` mein (down) to nahi.
            with self._state_lock:
                dropped = next_hop in self._dropped_links
            # Agar next_hop missing ho, port na pata ho, ya egress link down ho to packet drop kar do.
            if next_hop is None or next_hop not in self.neighbor_ports or dropped:
                result = ForwardingResult(
                    status="DROPPED_UNREACHABLE",
                    packet=pkt,
                    next_hop=None,
                    reason=f"Egress link {self.name}-{next_hop} is down",
                )
                # Drop event ko history mein log karo aur return ho jao.
                with self._state_lock:
                    self.forward_history.append(result)
                return result

            # Successful forward decision history mein save karo aur next-hop ka UDP port nikalo.
            with self._state_lock:
                self.forward_history.append(result)
            dest_port = self.neighbor_ports[next_hop]
            # UDP DATA message JSON format mein tayyar karo (nested "packet" + flattened fields dono support ke liye).
            msg = {
                "type": MSG_TYPE_DATA,
                "sender": self.name,
                "packet": pkt.to_dict(),
                **pkt.to_dict(),
            }
            # Next-hop ko UDP datagram bhejo; UDP best-effort hai isliye send error par router crash nahi hona chahiye.
            try:
                self.transport.send_json(self.host, dest_port, msg)
            except Exception:
                pass
            return result

        # Yahan tab aate hain jab packet DELIVERED ho (hum hi destination hain) ya TTL/no-route ki wajah se drop ho.
        with self._state_lock:
            self.forward_history.append(result)
            if result.status == "DELIVERED":
                self.received_data.append(pkt)

        # Agar koi user/test callback registered hai to lock ke bahar call karo (deadlock se bachne ke liye).
        if result.status == "DELIVERED" and self.on_data_received:
            try:
                self.on_data_received(pkt, result)
            except Exception:
                pass
        return result

    def send_data(
        self,
        dst: str,
        payload: str,
        hop_limit: int = 16,
        packet_id: Optional[str] = None,
    ) -> DataPacket:
        """Creates and injects an application DATA packet hop-by-hop."""
        # Agar packet_id nahi diya gaya to thread-safe counter barha kar unique ID (e.g. 'pkt-A-1') banao.
        if packet_id is None:
            with self._state_lock:
                self._pkt_seq += 1
                seq = self._pkt_seq
            packet_id = f"pkt-{self.name}-{seq}"

        # Naya DataPacket object banao (src, dst, TTL=hop_limit, payload) aur isi router se forwarding shuru karo.
        pkt = DataPacket(
            src=self.name,
            dst=dst,
            packet_id=packet_id,
            hop_limit=hop_limit,
            payload=payload,
            hops=[],
        )
        self._process_and_forward_data(pkt)
        return pkt

    def _on_udp_message(self, data: dict, addr: Tuple[str, int]) -> None:
        """Callback invoked by UDPTransport on receiving a datagram."""
        # Yeh callback UDPTransport ki listener thread mein chalta hai jab bhi koi UDP packet aata hai.
        msg_type = data.get("type")

        # Synthetic packet loss aur delay sirf routing ADVERTS aur DATA par lagte hain (CONTROL commands par nahi).
        if msg_type in (MSG_TYPE_ADVERT, MSG_TYPE_DATA):
            # Agar random number `packet_loss_prob` se kam aaye to packet chup-chaap drop kar do (lossy link simulation).
            if self.packet_loss_prob > 0.0 and random.random() < self.packet_loss_prob:
                return
            # Agar artificial latency configured hai to processing se pehle utne milliseconds sleep karo.
            if self.packet_delay_ms > 0.0:
                time.sleep(self.packet_delay_ms / 1000.0)

        # CASE 1: Neighbor se Distance-Vector ADVERTISEMENT aaya hai.
        if msg_type == MSG_TYPE_ADVERT:
            # Sender ka naam aur uska distance vector nikalo; agar sender missing ho to packet ignore karo.
            sender = data.get("sender")
            vector = data.get("vector", {})
            if not sender:
                return

            # Lock ke andar check karo ke link dropped to nahi, aur silence timer update karo.
            with self._state_lock:
                if sender in self._dropped_links:
                    return  # Dropped link par aaya advert ignore karo taa-ke silence timeout kaam kare

                # Neighbor zinda hai — uska `_last_heard` abhi ke time par reset kar do.
                self._last_heard[sender] = time.time()

                # Check karo ke kya yeh neighbor pehle silence ki wajah se dead mark ho chuka tha.
                was_down = (
                    sender not in self.router.neighbors
                    or self.router.table.get(sender) is None
                    or self.router.table[sender].cost >= INF
                )
                # Agar dead tha aur ab dobara advert aa gaya, to iski direct link cost wapas table mein daal do (auto-recovery).
                if was_down and sender in self.neighbor_costs:
                    self.router.set_neighbor(sender, self.neighbor_costs[sender])

            # Bellman-Ford update chalao; agar routing table badla ya neighbor recover hua to baaki neighbors ko triggered update bhejo.
            changed = self.router.update_from_advertisement(sender, vector)
            if changed or was_down:
                self._trigger_advertisement(exclude=sender)

        # CASE 2: Kisi neighbor se hop-by-hop forward hota hua DATA packet aaya hai.
        elif msg_type == MSG_TYPE_DATA:
            # Pehle pata lagao packet kis neighbor se aaya ("sender" field ya UDP source port lookup se).
            incoming_sender = data.get("sender")
            if incoming_sender is None:
                port_to_nbr = {p: n for n, p in self.neighbor_ports.items()}
                incoming_sender = port_to_nbr.get(addr[1])

            # Agar jis link se DATA aaya wo `_dropped_links` mein hai to packet wahin drop kar do.
            with self._state_lock:
                if incoming_sender and incoming_sender in self._dropped_links:
                    return

            # JSON se DataPacket object rebuild karo (nested "packet" format ya flattened format dono handle hote hain).
            if "packet" in data and isinstance(data["packet"], dict):
                pkt = DataPacket.from_dict(data["packet"])
            elif "src" in data and "dst" in data:
                pkt = DataPacket.from_dict(data)
            else:
                return

            # Extra safety: agar packet ka pichla hop bhi `_dropped_links` mein hai to drop kar do.
            with self._state_lock:
                if pkt.hops and pkt.hops[-1] in self._dropped_links:
                    return

            # Ab packet ko local forwarding table ke mutabiq deliver ya next-hop ko forward karo.
            self._process_and_forward_data(pkt)

        # CASE 3: Launcher / test / CLI se remote CONTROL command aayi hai (DROP_LINK, QUERY_TABLE, STOP, etc.).
        elif msg_type == MSG_TYPE_CONTROL:
            # Action name uppercase mein normalize karo taa-ke case-insensitive match ho.
            action = (data.get("action") or data.get("command") or "").upper()
            # DROP_LINK: kisi specific neighbor ka link packet-drop ke zariye fail simulate karo.
            if action == "DROP_LINK":
                nbr = data.get("neighbor") or data.get("target") or data.get("endpoint")
                if nbr:
                    self.fail_link_to(nbr)
            # RESTORE_LINK: dropped link ko dobara restore karo taa-ke adverts phir se jaayein.
            elif action == "RESTORE_LINK":
                nbr = data.get("neighbor") or data.get("target") or data.get("endpoint")
                if nbr:
                    self.restore_link_to(nbr)
            # SET_COST: runtime par kisi neighbor ki direct link cost badlo aur triggered advert bhejo.
            elif action == "SET_COST":
                nbr = data.get("neighbor") or data.get("target") or data.get("endpoint")
                try:
                    cost = int(data.get("cost", 1))
                except (TypeError, ValueError):
                    cost = 0
                if nbr and cost > 0:
                    self.set_link_cost(nbr, cost)
            # QUERY_TABLE: routing table snapshot, dropped links, aur advert overhead stats requester ko wapas bhejo.
            elif action == "QUERY_TABLE":
                with self._state_lock:
                    dropped = list(self._dropped_links)
                    adv_cnt = self.advert_packets_sent
                    adv_bytes = self.advert_bytes_sent
                resp = {
                    "type": "TABLE_RESPONSE",
                    "router": self.name,
                    "table": self.get_table_snapshot(),
                    "dropped_links": dropped,
                    "advert_count": adv_cnt,
                    "advert_bytes": adv_bytes,
                }
                self.transport.send_json(addr[0], addr[1], resp)
            # QUERY_DATA: is router par deliver hue DATA packets aur forwarding history JSON mein wapas bhejo.
            elif action in ("QUERY_DATA", "QUERY_RECEIVED"):
                with self._state_lock:
                    rcvd = [p.to_dict() for p in self.received_data]
                    fwds = [
                        {
                            "status": r.status,
                            "next_hop": r.next_hop,
                            "packet": r.packet.to_dict(),
                        }
                        for r in self.forward_history
                    ]
                resp = {
                    "type": "DATA_RESPONSE",
                    "router": self.name,
                    "received": rcvd,
                    "history": fwds,
                }
                self.transport.send_json(addr[0], addr[1], resp)
            # STOP: alag daemon thread mein stop() chalao kyunke hum abhi UDP listener thread ke andar hain (self-join se bachao).
            elif action == "STOP":
                threading.Thread(target=self.stop, daemon=True).start()

    def _trigger_advertisement(self, exclude: Optional[str] = None) -> None:
        """Broadcasts a triggered update immediately or coalesces it if rate-limited."""
        # Agar triggered updates disabled hain (periodic-only mode), to kuch na bhejo.
        if not self.triggered_updates:
            return
        # Monotonic clock use karo kyunke yeh kabhi peeche jump nahi karti (rate-limit cooldown naapne ke liye best).
        now = time.monotonic()
        with self._state_lock:
            # Agar `min_triggered_interval` active hai aur abhi cooldown poora nahi hua, to update ko postpone/coalesce karo.
            if (
                self.min_triggered_interval > 0.0
                and self._last_triggered_at > 0.0
                and (now - self._last_triggered_at) < self.min_triggered_interval
            ):
                # Multiple pending triggers ko aik mein merge (coalesce) karo; agar excludes mukhtalif hon to sab ko bhejna hoga.
                if not self._pending_triggered:
                    self._pending_exclude = exclude
                elif self._pending_exclude != exclude:
                    self._pending_exclude = None
                self._pending_triggered = True
                return
            # Cooldown poora hai — timestamp update karo aur pending flags clear kar do.
            self._last_triggered_at = now
            self._pending_triggered = False
            self._pending_exclude = None
        # Network I/O (UDP send) hamesha lock ke bahar karo taa-ke doosri threads block na hon.
        self._broadcast_advertisement(exclude=exclude)

    def _broadcast_advertisement(self, exclude: Optional[str] = None) -> None:
        """Sends DV advertisement to all non-dropped neighbors."""
        # Lock le kar `_dropped_links` aur `neighbor_ports` ki safe copy banao taa-ke loop ke dauran state na badle.
        with self._state_lock:
            dropped = set(self._dropped_links)
            neighbors = dict(self.neighbor_ports)

        # Har direct neighbor ke liye uska apna customized vector banao (split horizon / poison reverse per-neighbor hota hai).
        for nbr, port in neighbors.items():
            # Excluded neighbor (jis se abhi update aaya) ya dropped link wale neighbor ko advert mat bhejo.
            if nbr == exclude or nbr in dropped:
                continue
            vector = self.router.build_advertisement(
                nbr,
                split_horizon=self.split_horizon,
                poison_reverse=self.poison_reverse,
            )
            # UDP ADVERT packet tayyar karo aur byte-length measure karo (control overhead metrics ke liye).
            msg = {
                "type": MSG_TYPE_ADVERT,
                "sender": self.name,
                "vector": vector,
            }
            payload_len = len(json.dumps(msg).encode("utf-8"))
            # UDP datagram bhejo aur kamyab send par packet/byte counters lock ke andar barha do.
            try:
                self.transport.send_json(self.host, port, msg)
                with self._state_lock:
                    self.advert_packets_sent += 1
                    self.advert_bytes_sent += payload_len
            except Exception:
                pass

    def _is_neighbor_active(self, nbr: str) -> bool:
        """Checks if routes forwarding through nbr or direct adjacency are currently active."""
        # Check karo ke kya yeh neighbor abhi bhi active adjacency hai ya koi finite route iske through ja raha hai;
        # is se hum dead neighbor ko baar-baar invalidate karne se bachte hain.
        with self.router._lock:
            if nbr in self.router.neighbors:
                return True
            for dest, entry in self.router.table.items():
                if dest != self.name and entry.next_hop == nbr and entry.cost < INF:
                    return True
        return False

    def _timer_loop(self) -> None:
        """Background thread checking silence timeouts and triggering periodic advertisements."""
        # Background timer thread: har chote tick (max 50ms) par 3 kaam karti hai —
        # (1) silence-based failure detection, (2) rate-limited triggered flush, (3) periodic DV adverts.
        last_advert = 0.0
        tick = min(self.interval / 4.0, 0.05)

        while self._running:
            # Current time aur silence timeout = 3 x interval (e.g. 2s interval par 6s silence = dead).
            now = time.time()
            silence_timeout = 3.0 * self.interval

            # Neighbor names ki thread-safe list nikalo.
            with self._state_lock:
                active_neighbors = list(self.neighbor_ports.keys())

            # STEP 1: Silence-based failure detection — har neighbor ka last_heard time check karo.
            for nbr in active_neighbors:
                with self._state_lock:
                    last_time = self._last_heard.get(nbr, self._start_time)

                # Agar neighbor 3 x interval se chup hai to link dead declare karo, uske through saare routes INF karo,
                # direct adjacency hatao, aur agar table change hua to foran baaki neighbors ko triggered update bhejo.
                if (now - last_time) >= silence_timeout:
                    if self._is_neighbor_active(nbr):
                        changed = self.router.invalidate_via(nbr)
                        self.router.remove_neighbor(nbr)
                        if changed:
                            self._trigger_advertisement(exclude=nbr)

            # STEP 2: Agar koi triggered update rate-limiting ki wajah se pending tha aur cooldown khatam ho gaya, to ab bhej do.
            flush_exclude: Optional[str] = None
            should_flush = False
            with self._state_lock:
                if (
                    self._pending_triggered
                    and (time.monotonic() - self._last_triggered_at) >= self.min_triggered_interval
                ):
                    should_flush = True
                    flush_exclude = self._pending_exclude
                    self._pending_triggered = False
                    self._pending_exclude = None
                    self._last_triggered_at = time.monotonic()
            # Broadcast hamesha lock ke bahar karo.
            if should_flush:
                self._broadcast_advertisement(exclude=flush_exclude)

            # STEP 3: Periodic advertisement — jab `interval` seconds poore ho jayein to sab live neighbors ko DV bhejo.
            if (now - last_advert) >= self.interval:
                self._broadcast_advertisement()
                last_advert = now

            # Agle tick tak wait karo; lekin agar stop() call ho jaye to `_stop_event` isay foran jaga dega.
            self._stop_event.wait(timeout=tick)


# Jab router_process.py ko alag OS process ke taur par CLI se chalaya jata hai, to yeh function arguments parse karta hai.
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Autonomous Distance-Vector Router Process Daemon")
    # Router ki identity, UDP port, aur direct neighbors ke JSON maps (ports + costs).
    parser.add_argument("--name", required=True, help="Router name (e.g. A)")
    parser.add_argument("--port", type=int, required=True, help="UDP listening port")
    parser.add_argument("--neighbors", required=True, help="JSON mapping of neighbor names to UDP ports")
    parser.add_argument("--costs", required=True, help="JSON mapping of neighbor names to link costs")
    # Host, periodic advert interval, aur loop-prevention / triggered-update flags.
    parser.add_argument("--host", default="127.0.0.1", help="Host address to bind (default: 127.0.0.1)")
    parser.add_argument("--interval", type=float, default=2.0, help="Periodic advertisement interval in seconds")
    parser.add_argument("--split-horizon", action="store_true", help="Enable split horizon")
    parser.add_argument("--poison-reverse", action="store_true", help="Enable poison reverse")
    parser.add_argument("--no-triggered-updates", action="store_true", help="Disable triggered updates (periodic only)")
    parser.add_argument(
        "--min-triggered-interval",
        type=float,
        default=0.0,
        help="Minimum interval in seconds between triggered updates (rate limit)",
    )
    # Experimental fault-injection options: synthetic packet loss aur delay.
    parser.add_argument("--packet-loss", type=float, default=0.0, help="Synthetic incoming packet loss probability (0.0-1.0)")
    parser.add_argument("--packet-delay-ms", type=float, default=0.0, help="Synthetic incoming packet delay in ms")
    return parser.parse_args()


# Standalone daemon entry point: launcher.py har router ke liye isi script ko subprocess mein chalata hai.
def main() -> None:
    # CLI arguments parho aur JSON strings ko Python dicts (neighbor -> port/cost) mein convert karo.
    args = parse_args()
    neighbor_ports = {str(k): int(v) for k, v in json.loads(args.neighbors).items()}
    neighbor_costs = {str(k): int(v) for k, v in json.loads(args.costs).items()}

    # RouterProcess instance banao aur start() kar ke UDP listener + background timer thread chalu karo.
    rp = RouterProcess(
        name=args.name,
        port=args.port,
        neighbor_ports=neighbor_ports,
        neighbor_costs=neighbor_costs,
        host=args.host,
        interval=args.interval,
        split_horizon=args.split_horizon,
        poison_reverse=args.poison_reverse,
        triggered_updates=not args.no_triggered_updates,
        min_triggered_interval=args.min_triggered_interval,
        packet_loss_prob=args.packet_loss,
        packet_delay_ms=args.packet_delay_ms,
    )
    rp.start()
    print(f"Router {args.name} daemon running on {args.host}:{args.port}")

    # Main thread ko zinda rakho jab tak STOP command ya Ctrl+C na aaye; asli kaam background threads karti hain.
    try:
        while rp._running:
            time.sleep(0.5)
    except (KeyboardInterrupt, SystemExit):
        pass
    finally:
        # Exit par hamesha sockets aur threads cleanly band karo.
        rp.stop()
        print(f"Router {args.name} daemon stopped.")


# Direct run karne par hi main() chalao (import karne par nahi).
if __name__ == "__main__":
    main()
