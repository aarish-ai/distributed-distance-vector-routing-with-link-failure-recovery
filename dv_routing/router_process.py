"""Autonomous Router Process Daemon with silence-based failure detection and DATA forwarding."""

# ======================================================================
# MODULE OVERVIEW (read this first!)
# ======================================================================
# This file implements ONE router as its own little program ("process").
# In the real world every router is a separate machine; here, each router
# is a separate program on your computer that talks to the others over the
# network using UDP on 127.0.0.1 (localhost).
#
# KEY CONCEPTS:
#  * Distance-Vector (DV) routing: each router only knows its direct
#    neighbours at first. Periodically it tells neighbours "here is my
#    list of destinations and how far away each is" (its distance vector).
#    Neighbours combine these lists (Bellman-Ford) and learn the best path
#    to every router in the network.
#  * UDP: a simple way to send small messages ("datagrams"). There is no
#    connection, no guarantee of delivery, no ordering. Perfect for routing
#    adverts because they are repeated regularly anyway.
#  * Threads: a thread is a "mini-program" running at the same time as
#    others inside one process. We use one thread to listen for incoming
#    UDP packets (inside UDPTransport) and another "timer thread" that
#    sends periodic adverts and checks for dead neighbours.
#  * Locks: because several threads touch the same data, we use a lock so
#    only one thread changes the data at a time (prevents corrupt state).
#  * Silence-based failure detection: we have no "link is down" signal.
#    Instead, if we hear NOTHING from a neighbour for 3 advertisement
#    intervals, we assume that neighbour (or the link) is dead.
#  * Triggered updates: normally we advertise every `interval` seconds.
#    But when our table CHANGES we advertise IMMEDIATELY so the news
#    spreads fast (faster convergence).
#  * Split horizon / poison reverse: tricks to avoid routing loops and the
#    "count to infinity" problem (see router.py for the logic itself).
#  * Packet loss / delay: for experiments we can artificially drop or
#    delay incoming packets to see how robust the protocol is.
#  * DATA forwarding: besides routing adverts, the router can forward
#    normal application packets hop-by-hop using its routing table.
# ======================================================================

from __future__ import annotations

# argparse: reads command-line options like --name and --port.
import argparse
# json: converts Python dicts to text and back (our packet format).
import json
# random: used to randomly drop packets when simulating packet loss.
import random
# socket: low-level networking (UDP); only used to hold the type of sockets.
import socket
# sys: system helpers (imported for completeness).
import sys
# threading: lets several pieces of code run at the same time.
import threading
# time: gives us clocks (to measure silence) and sleep (to simulate delay).
import time
# typing: only type hints for readability; they do not change behaviour.
from typing import Callable, Dict, List, Optional, Set, Tuple

# DataPacket = an application message; forward_data_packet decides where it goes next.
from .forwarding import DataPacket, ForwardingResult, forward_data_packet
# INF = 'infinity' (unreachable cost); Router holds the routing table + DV algorithm.
from .router import INF, RouteEntry, Router
# UDPTransport sends/receives JSON over UDP; MSG_TYPE_* label what kind of message it is.
from .udp_transport import (
    MSG_TYPE_ADVERT,
    MSG_TYPE_CONTROL,
    MSG_TYPE_DATA,
    UDPTransport,
)


# One instance of this class = one running router.
class RouterProcess:
    """An autonomous distance-vector router process communicating via UDP datagrams.

    Manages neighbor adjacencies, periodic and triggered distance-vector advertisements,
    silence-based failure detection (3 missed intervals), simulated link failure by
    packet drop without deleting edge state, hop-by-hop application DATA packet forwarding,
    and control query responses.
    """

    # The constructor stores configuration and builds (but does not start) the objects.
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
        # Our router's name, e.g. 'A'. It is how other routers identify us.
        self.name = name
        # The UDP port we listen on (like an apartment number for our mailbox).
        self.port = port
        # Map neighbour name -> UDP port, so we know where to send to each neighbour.
        self.neighbor_ports: Dict[str, int] = {str(k): int(v) for k, v in neighbor_ports.items()}
        # Map neighbour name -> cost of the direct link (the 'distance' to that neighbour).
        self.neighbor_costs: Dict[str, int] = {str(k): int(v) for k, v in neighbor_costs.items()}
        # IP address to use; 127.0.0.1 means 'this same computer'.
        self.host = host
        # Seconds between periodic advertisements.
        self.interval = float(interval)
        # If True, don't tell a neighbour about routes we learned from that same neighbour.
        self.split_horizon = split_horizon
        # If True, DO tell them, but with cost INF (stronger loop protection).
        self.poison_reverse = poison_reverse
        # If True, send an advert immediately when our table changes.
        self.triggered_updates = bool(triggered_updates)
        # Minimum gap between triggered updates (rate limit); never negative.
        self.min_triggered_interval = max(0.0, float(min_triggered_interval))
        # Chance (0..1) to drop an incoming packet; clamp into the valid range.
        self.packet_loss_prob = max(0.0, min(1.0, float(packet_loss_prob)))
        # Artificial delay in milliseconds applied to incoming packets; never negative.
        self.packet_delay_ms = max(0.0, float(packet_delay_ms))

        # The Router object holds the routing table and the Bellman-Ford logic.
        self.router = Router(name)
        # Transport = our UDP socket; it calls self._on_udp_message for every packet received.
        self.transport = UDPTransport(host, port, on_message=self._on_udp_message)

        # When we last received an advert from each neighbour (for silence detection).
        self._last_heard: Dict[str, float] = {}
        # Neighbours whose link we are PRETENDING is broken (packets to/from them are ignored).
        self._dropped_links: Set[str] = set()
        # True while the router is running; the timer thread loops while this is True.
        self._running = False
        # Handle to the background timer thread (None until started).
        self._timer_thread: Optional[threading.Thread] = None

        # Event = a thread-safe flag; setting it wakes the timer thread so it can exit quickly.
        self._stop_event = threading.Event()
        # RLock = re-entrant lock; protects our shared state from simultaneous thread access.
        self._state_lock = threading.RLock()
        # Time at which we started; used as 'last heard' for neighbours never heard from.
        self._start_time: float = 0.0
        # Counter used to generate unique packet ids for data we send.
        self._pkt_seq: int = 0
        # Statistics: how many adverts we sent...
        self.advert_packets_sent: int = 0
        # ...and how many bytes in total (to measure protocol overhead).
        self.advert_bytes_sent: int = 0
        # When the last triggered update was sent (for rate limiting).
        self._last_triggered_at: float = 0.0
        # True if a triggered update was postponed because of rate limiting.
        self._pending_triggered: bool = False
        # Which neighbour to skip in the postponed update (None = send to all).
        self._pending_exclude: Optional[str] = None

        # DATA packets that actually reached us as final destination.
        self.received_data: List[DataPacket] = []
        # Log of every forwarding decision we made (useful for tests/demos).
        self.forward_history: List[ForwardingResult] = []
        # Optional user callback fired when a data packet is delivered here.
        self.on_data_received: Optional[Callable[[DataPacket, ForwardingResult], None]] = None

    def start(self) -> None:
        """Initializes direct neighbor costs on Router, starts UDP transport, and spawns timer thread."""
        # Take the lock so no other thread changes state while we start up.
        with self._state_lock:
            # Already running? Then do nothing (avoid starting twice).
            if self._running:
                return
            # Mark as running so the timer loop will keep going.
            self._running = True
            # Clear the stop flag in case we were stopped before.
            self._stop_event.clear()
            # Remember when we started (for silence detection).
            self._start_time = time.time()

            # Seed direct neighbor links in Router
            for nbr, cost in self.neighbor_costs.items():
                # Tell the Router about each directly connected neighbour and its cost.
                self.router.set_neighbor(nbr, cost)

            # Open the UDP socket and begin listening on a background thread.
            self.transport.start()
            # Capture bound port if dynamic port 0 was passed
            self.port = self.transport.port

            # Create the timer thread: it sends periodic adverts and detects silent neighbours.
            self._timer_thread = threading.Thread(
                # target = the function the thread will run.
                target=self._timer_loop,
                # daemon=True: thread dies automatically when the main program exits.
                daemon=True,
                # A readable thread name (helps when debugging).
                name=f"RouterProcess-{self.name}-Timer",
            )
            # Actually launch the thread.
            self._timer_thread.start()

            # Transmit immediate initial advertisements to live neighbors
            # Send our vector right now so neighbours learn about us quickly.
            self._broadcast_advertisement()

    def stop(self) -> None:
        """Stops the timer thread, closes UDP transport, and joins threads."""
        # Lock while flipping the running flag so it is consistent.
        with self._state_lock:
            # Not running? Nothing to stop.
            if not self._running:
                return
            # Telling the timer loop to finish (its 'while self._running' becomes False).
            self._running = False

        # Wake the timer thread if it is sleeping so it notices immediately.
        self._stop_event.set()
        # Close the UDP socket (this also ends the listener thread).
        self.transport.close()

        # Grab the timer thread so we can wait for it to finish.
        timer_thread = self._timer_thread
        # Only wait if it exists and is still alive.
        if timer_thread is not None and timer_thread.is_alive():
            # A thread cannot join itself (would hang), so skip if we ARE that thread.
            if threading.current_thread() != timer_thread:
                # Wait up to 2 seconds for the thread to exit.
                timer_thread.join(timeout=2.0)

    def fail_link_to(self, neighbor: str) -> None:
        """Simulates link failure by dropping packets to/from neighbor without deleting edge state."""
        # Lock: the listener thread reads this set too.
        with self._state_lock:
            # Remember this neighbour as 'broken'; we will ignore its packets and not send to it.
            self._dropped_links.add(neighbor)

    def restore_link_to(self, neighbor: str) -> None:
        """Restores packet delivery for neighbor, allowing periodic advertisements to recover connectivity."""
        # Lock to safely modify the shared set.
        with self._state_lock:
            # Forget the failure (discard does not error if it wasn't there).
            self._dropped_links.discard(neighbor)

    def set_link_cost(self, neighbor: str, cost: int) -> None:
        """Updates direct link cost for neighbor and triggers advertisement broadcast."""
        # Costs must be positive; ignore nonsense values.
        if cost <= 0:
            return
        # Lock while updating shared state.
        with self._state_lock:
            # Remember the new configured cost.
            self.neighbor_costs[neighbor] = cost
            # If the link is 'broken', don't touch the live routing table yet.
            if neighbor not in self._dropped_links:
                # Update the Router's direct cost; this may change best routes.
                self.router.set_neighbor(neighbor, cost)

        # Tell neighbours about the change immediately (triggered update).
        self._trigger_advertisement()

    def get_table_snapshot(self) -> dict:
        """Returns thread-safe snapshot of router's distance-vector table."""
        # Router.snapshot() already takes its own lock and returns a copy.
        return self.router.snapshot()

    def _process_and_forward_data(self, pkt: DataPacket) -> ForwardingResult:
        """Evaluates forwarding table safely, drops on downed egress links, and sends UDP DATA."""
        # Lock the Router's table briefly while we copy it...
        with self.router._lock:
            # ...so we can make decisions using a stable copy without holding the lock.
            table_copy = dict(self.router.table)

        # Ask the forwarding logic: deliver here, forward, or drop? (TTL, no route, etc.)
        result = forward_data_packet(
            pkt,
            current_router=self.name,
            routing_table=table_copy,
        )

        # FORWARD means 'send it to the next router on the path'.
        if result.status == "FORWARD":
            # The neighbour chosen by the routing table.
            next_hop = result.next_hop
            # Check whether the link to that neighbour is currently 'failed'.
            with self._state_lock:
                dropped = next_hop in self._dropped_links
            # Can't forward if: no next hop, unknown neighbour port, or link failed.
            if next_hop is None or next_hop not in self.neighbor_ports or dropped:
                # Replace the result with a DROPPED_UNREACHABLE outcome.
                result = ForwardingResult(
                    status="DROPPED_UNREACHABLE",
                    packet=pkt,
                    next_hop=None,
                    reason=f"Egress link {self.name}-{next_hop} is down",
                )
                # Record the failure in our history.
                with self._state_lock:
                    self.forward_history.append(result)
                # Stop here: the packet is dropped.
                return result

            # Record the successful forward decision.
            with self._state_lock:
                self.forward_history.append(result)
            # Look up the UDP port of the next hop.
            dest_port = self.neighbor_ports[next_hop]
            # Build the JSON message that will travel over UDP.
            msg = {
                # Label so the receiver knows this is a DATA packet (not an advert).
                "type": MSG_TYPE_DATA,
                # Who sent it to the receiver (us, the previous hop).
                "sender": self.name,
                # The packet in a nested form...
                "packet": pkt.to_dict(),
                # ...and also its fields flattened at the top level (supports both formats).
                **pkt.to_dict(),
            }
            # UDP may fail (e.g. socket closed); ignore errors because UDP is unreliable anyway.
            try:
                # Send the datagram to the next hop.
                self.transport.send_json(self.host, dest_port, msg)
            except Exception:
                pass
            # Return what we decided.
            return result

        # We reach here if the packet was DELIVERED or dropped (TTL expired, no route...).
        with self._state_lock:
            # Record outcome.
            self.forward_history.append(result)
            # Final destination reached?
            if result.status == "DELIVERED":
                # Keep a copy of the packet we received.
                self.received_data.append(pkt)

        # Notify the optional callback (outside the lock to avoid deadlocks).
        if result.status == "DELIVERED" and self.on_data_received:
            try:
                self.on_data_received(pkt, result)
            # A buggy callback must not crash the router.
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
        # No id given: create a unique one.
        if packet_id is None:
            # Lock because the counter may be used from several threads.
            with self._state_lock:
                # Increase the counter...
                self._pkt_seq += 1
                # ...and copy it while still protected by the lock.
                seq = self._pkt_seq
            # Example id: 'pkt-A-1'.
            packet_id = f"pkt-{self.name}-{seq}"

        # Build the packet: source, destination, id, hop limit (TTL), payload, list of hops so far.
        pkt = DataPacket(
            src=self.name,
            dst=dst,
            packet_id=packet_id,
            hop_limit=hop_limit,
            payload=payload,
            hops=[],
        )
        # Start the forwarding process at this router (we are hop #1).
        self._process_and_forward_data(pkt)
        # Return the packet so the caller can inspect it.
        return pkt

    def _on_udp_message(self, data: dict, addr: Tuple[str, int]) -> None:
        """Callback invoked by UDPTransport on receiving a datagram."""
        # Every message has a 'type' field telling us how to handle it.
        msg_type = data.get("type")

        # Only routing adverts and DATA are subject to simulated loss/delay (not control commands).
        if msg_type in (MSG_TYPE_ADVERT, MSG_TYPE_DATA):
            # With probability packet_loss_prob, silently throw the packet away (simulates a lossy network).
            if self.packet_loss_prob > 0.0 and random.random() < self.packet_loss_prob:
                # Returning = dropping; the packet is never processed.
                return
            # Simulate a slow network by sleeping before processing.
            if self.packet_delay_ms > 0.0:
                # sleep takes seconds, so convert ms -> s.
                time.sleep(self.packet_delay_ms / 1000.0)

        # CASE 1: a routing advertisement from a neighbour.
        if msg_type == MSG_TYPE_ADVERT:
            # Who sent it (neighbour's name).
            sender = data.get("sender")
            # Their distance vector: {destination: cost}.
            vector = data.get("vector", {})
            # Malformed advert without sender: ignore.
            if not sender:
                return

            # Lock: we change shared state (last_heard, table).
            with self._state_lock:
                # If we pretend this link is broken, ignore the advert completely.
                if sender in self._dropped_links:
                    return  # Dropped link: ignore advertisement

                # Record that we just heard from this neighbour (resets its silence timer).
                self._last_heard[sender] = time.time()

                # If neighbor was marked down, restore direct link cost
                # 'was_down' is True if we had previously removed this neighbour (due to silence)
                was_down = (
                    # either it is not in our neighbour list,
                    sender not in self.router.neighbors
                    # or we have no table entry for it,
                    or self.router.table.get(sender) is None
                    # or the cost to it is infinite.
                    or self.router.table[sender].cost >= INF
                )
                # It is alive again, so re-install the direct link with its original cost.
                if was_down and sender in self.neighbor_costs:
                    self.router.set_neighbor(sender, self.neighbor_costs[sender])

            # Bellman-Ford step: merge the neighbour's vector into our table; returns True if our table changed.
            changed = self.router.update_from_advertisement(sender, vector)
            # News worth sharing? Send a triggered update (not back to the sender).
            if changed or was_down:
                self._trigger_advertisement(exclude=sender)

        # CASE 2: an application DATA packet that is being forwarded.
        elif msg_type == MSG_TYPE_DATA:
            # Previous hop name, if the sender included it.
            incoming_sender = data.get("sender")
            # Older format: figure out sender by matching the UDP source port to a neighbour.
            if incoming_sender is None:
                # Reverse the map: port -> neighbour name.
                port_to_nbr = {p: n for n, p in self.neighbor_ports.items()}
                # addr = (ip, port) of the sender.
                incoming_sender = port_to_nbr.get(addr[1])

            # Lock to read the shared set of failed links.
            with self._state_lock:
                # Packet arrived over a 'failed' link: drop it.
                if incoming_sender and incoming_sender in self._dropped_links:
                    return

            # Format 1: nested packet dict. Rebuild a DataPacket object.
            if "packet" in data and isinstance(data["packet"], dict):
                pkt = DataPacket.from_dict(data["packet"])
            # Format 2: flattened fields at the top level.
            elif "src" in data and "dst" in data:
                pkt = DataPacket.from_dict(data)
            # Unknown format: ignore.
            else:
                return

            # Also drop if the last hop it visited is a failed link.
            with self._state_lock:
                if pkt.hops and pkt.hops[-1] in self._dropped_links:
                    return

            # Decide: deliver here or forward on.
            self._process_and_forward_data(pkt)

        # CASE 3: a control command (used by tools/tests to manage this router remotely).
        elif msg_type == MSG_TYPE_CONTROL:
            # Command name, upper-cased so 'drop_link' == 'DROP_LINK'.
            action = (data.get("action") or data.get("command") or "").upper()
            # Simulate breaking a link.
            if action == "DROP_LINK":
                # Accept several possible key names for the neighbour.
                nbr = data.get("neighbor") or data.get("target") or data.get("endpoint")
                if nbr:
                    # Apply the failure.
                    self.fail_link_to(nbr)
            # Undo a simulated failure.
            elif action == "RESTORE_LINK":
                nbr = data.get("neighbor") or data.get("target") or data.get("endpoint")
                if nbr:
                    self.restore_link_to(nbr)
            # Change a link's cost.
            elif action == "SET_COST":
                nbr = data.get("neighbor") or data.get("target") or data.get("endpoint")
                # Cost may arrive as a string/None, so convert safely.
                try:
                    cost = int(data.get("cost", 1))
                except (TypeError, ValueError):
                    # Invalid cost -> 0, which is rejected below.
                    cost = 0
                if nbr and cost > 0:
                    self.set_link_cost(nbr, cost)
            # Ask this router for its routing table; we reply to whoever asked.
            elif action == "QUERY_TABLE":
                # Lock while copying counters and failed links.
                with self._state_lock:
                    dropped = list(self._dropped_links)
                    adv_cnt = self.advert_packets_sent
                    adv_bytes = self.advert_bytes_sent
                # Build the reply message.
                resp = {
                    "type": "TABLE_RESPONSE",
                    "router": self.name,
                    "table": self.get_table_snapshot(),
                    "dropped_links": dropped,
                    "advert_count": adv_cnt,
                    "advert_bytes": adv_bytes,
                }
                # addr is the sender of the query, so we reply to it.
                self.transport.send_json(addr[0], addr[1], resp)
            # Ask for data packets received/forwarded.
            elif action in ("QUERY_DATA", "QUERY_RECEIVED"):
                with self._state_lock:
                    # Convert received packets into plain dicts for JSON.
                    rcvd = [p.to_dict() for p in self.received_data]
                    # Summarise each forwarding decision.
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
            # Shut the router down.
            elif action == "STOP":
                # Run stop() in a new thread: stop() joins threads, and we may be running inside the listener thread.
                threading.Thread(target=self.stop, daemon=True).start()

    def _trigger_advertisement(self, exclude: Optional[str] = None) -> None:
        """Broadcasts a triggered update immediately or coalesces it if rate-limited."""
        # Feature disabled: only periodic updates are sent.
        if not self.triggered_updates:
            return
        # monotonic clock: never jumps backwards, ideal for measuring elapsed time.
        now = time.monotonic()
        # Lock: we read/write rate-limit bookkeeping.
        with self._state_lock:
            # Rate limit: only active if min interval > 0, a previous trigger happened, and not enough time has passed.
            if (
                self.min_triggered_interval > 0.0
                and self._last_triggered_at > 0.0
                and (now - self._last_triggered_at) < self.min_triggered_interval
            ):
                # Remember we owe a triggered update; coalesce multiple requests into one.
                if not self._pending_triggered:
                    # First pending request: remember whom to exclude.
                    self._pending_exclude = exclude
                # Different exclusion than before: send to everyone instead.
                elif self._pending_exclude != exclude:
                    self._pending_exclude = None
                self._pending_triggered = True
                # Postponed; the timer loop will send it later.
                return
            # Not rate limited: record the time and send now.
            self._last_triggered_at = now
            self._pending_triggered = False
            self._pending_exclude = None
        # Send outside the lock (network I/O can be slow).
        self._broadcast_advertisement(exclude=exclude)

    def _broadcast_advertisement(self, exclude: Optional[str] = None) -> None:
        """Sends DV advertisement to all non-dropped neighbors."""
        # Take copies under the lock so the data cannot change while we loop.
        with self._state_lock:
            dropped = set(self._dropped_links)
            neighbors = dict(self.neighbor_ports)

        # For every neighbour...
        for nbr, port in neighbors.items():
            # ...skip the excluded one and neighbours with failed links.
            if nbr == exclude or nbr in dropped:
                continue
            # Build a vector customised for this neighbour (split horizon/poison reverse apply here).
            vector = self.router.build_advertisement(
                nbr,
                split_horizon=self.split_horizon,
                poison_reverse=self.poison_reverse,
            )
            # The advert message: type, who we are, and our distances.
            msg = {
                "type": MSG_TYPE_ADVERT,
                "sender": self.name,
                "vector": vector,
            }
            # Measure message size for the bandwidth statistics.
            payload_len = len(json.dumps(msg).encode("utf-8"))
            # UDP send can fail; ignore since adverts repeat anyway.
            try:
                # Send the datagram to the neighbour's port.
                self.transport.send_json(self.host, port, msg)
                # Update statistics under lock.
                with self._state_lock:
                    self.advert_packets_sent += 1
                    self.advert_bytes_sent += payload_len
            except Exception:
                pass

    def _is_neighbor_active(self, nbr: str) -> bool:
        """Checks if routes forwarding through nbr or direct adjacency are currently active."""
        # Lock the router's table while reading it.
        with self.router._lock:
            # Still a direct neighbour in the Router.
            if nbr in self.router.neighbors:
                return True
            # Or some route to a destination goes via this neighbour and is not infinite.
            for dest, entry in self.router.table.items():
                if dest != self.name and entry.next_hop == nbr and entry.cost < INF:
                    return True
        # Nothing depends on it: it was already handled.
        return False

    def _timer_loop(self) -> None:
        """Background thread checking silence timeouts and triggering periodic advertisements."""
        # When we last sent a periodic advert (0 = never, so we send on the first pass).
        last_advert = 0.0
        # How often the loop wakes up: small, so we react quickly.
        tick = min(self.interval / 4.0, 0.05)

        # Keep looping until stop() is called.
        while self._running:
            # Current wall-clock time.
            now = time.time()
            # Silence rule: a neighbour is dead if silent for 3 advert intervals.
            silence_timeout = 3.0 * self.interval

            # Copy neighbour list under lock.
            with self._state_lock:
                active_neighbors = list(self.neighbor_ports.keys())

            # Silence check for failure detection
            for nbr in active_neighbors:
                # When did we last hear from this neighbour? Default to start time.
                with self._state_lock:
                    last_time = self._last_heard.get(nbr, self._start_time)

                # Silent too long: failure detected!
                if (now - last_time) >= silence_timeout:
                    # Only react once; skip if we already removed it.
                    if self._is_neighbor_active(nbr):
                        # Mark all routes through the dead neighbour as infinite cost.
                        changed = self.router.invalidate_via(nbr)
                        # Remove the direct link from the neighbour list.
                        self.router.remove_neighbor(nbr)
                        # If anything changed, tell the others right away.
                        if changed:
                            self._trigger_advertisement(exclude=nbr)

            # Flush rate-limited triggered update once cooldown expires
            flush_exclude: Optional[str] = None
            should_flush = False
            # Lock while checking pending triggered update.
            with self._state_lock:
                # Is a postponed update waiting and has the cooldown ended?
                if (
                    self._pending_triggered
                    and (time.monotonic() - self._last_triggered_at) >= self.min_triggered_interval
                ):
                    # Decide to flush and reset the pending state.
                    should_flush = True
                    flush_exclude = self._pending_exclude
                    self._pending_triggered = False
                    self._pending_exclude = None
                    self._last_triggered_at = time.monotonic()
            # Send outside lock.
            if should_flush:
                self._broadcast_advertisement(exclude=flush_exclude)

            # Periodic advertisement
            # Time for the periodic advert?
            if (now - last_advert) >= self.interval:
                # Send to all neighbours.
                self._broadcast_advertisement()
                # Remember when we did it.
                last_advert = now

            # Sleep until next tick, but wake immediately if stop is requested.
            self._stop_event.wait(timeout=tick)


# Reads the command-line options used when this file is run as a program.
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Autonomous Distance-Vector Router Process Daemon")
    parser.add_argument("--name", required=True, help="Router name (e.g. A)")
    parser.add_argument("--port", type=int, required=True, help="UDP listening port")
    parser.add_argument("--neighbors", required=True, help="JSON mapping of neighbor names to UDP ports")
    parser.add_argument("--costs", required=True, help="JSON mapping of neighbor names to link costs")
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
    parser.add_argument("--packet-loss", type=float, default=0.0, help="Synthetic incoming packet loss probability (0.0-1.0)")
    parser.add_argument("--packet-delay-ms", type=float, default=0.0, help="Synthetic incoming packet delay in ms")
    return parser.parse_args()


# Entry point when running as a standalone router process.
def main() -> None:
    # Read command-line arguments.
    args = parse_args()
    # --neighbors is JSON text like {"B": 5001}; convert to a dict.
    neighbor_ports = {str(k): int(v) for k, v in json.loads(args.neighbors).items()}
    # Same for link costs.
    neighbor_costs = {str(k): int(v) for k, v in json.loads(args.costs).items()}

    # Create the router object using those settings.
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
    # Start sockets and threads.
    rp.start()
    # Tell the user the router is up.
    print(f"Router {args.name} daemon running on {args.host}:{args.port}")

    # Keep the main thread alive; the work happens in background threads.
    try:
        # Loop until stop() flips _running to False.
        while rp._running:
            # Sleep so we don't burn CPU.
            time.sleep(0.5)
    # Ctrl+C: leave the loop quietly.
    except (KeyboardInterrupt, SystemExit):
        pass
    # Always clean up.
    finally:
        rp.stop()
        print(f"Router {args.name} daemon stopped.")


# Only run main() if executed directly (not when imported).
if __name__ == "__main__":
    main()
