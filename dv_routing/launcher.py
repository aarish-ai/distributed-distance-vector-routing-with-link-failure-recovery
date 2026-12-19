"""Multi-process Network Launcher and Controller for distributed distance-vector routing.

WHAT IS THIS FILE FOR? (read this first if you are new)
--------------------------------------------------------
Distance-Vector (DV) routing is the algorithm where every router tells its
direct neighbours "here is how far I think every destination is", and each
router keeps the cheapest path it hears about (Bellman-Ford).  In this
project every router is a small program (class RouterProcess) that talks to
its neighbours over UDP sockets on 127.0.0.1 (your own computer).

This file is the "launcher": the thing that STARTS all those routers and
then acts as a remote control for them.  It has three jobs:

1. Multi-process launcher.  A "process" is an independent running program
   with its own memory.  We start one operating-system process per router
   (mode="process"), so the routers really are separate programs that can
   only communicate by sending network packets - just like real routers.
   There is also mode="thread" (threads share memory inside one process),
   which is lighter and handy for tests.
2. Port assignment.  Each router listens on its own UDP port
   (base_port + position in the alphabetical list: A=10001, B=10002, ...).
   A "port" is like an apartment number on your computer's IP address.
3. Control queries.  Because the routers are separate processes, we cannot
   just read their variables.  Instead we send them small JSON messages of
   type "CONTROL" with an "action" such as QUERY_TABLE (give me your
   routing table), DROP_LINK (pretend a cable was cut), RESTORE_LINK,
   SET_COST, or STOP.  The router answers with a JSON reply datagram.

The web visualizer (web/server.py) uses this same controller to show the
network live in the browser.  You can also run this file directly:
    python -m dv_routing.launcher --topology topologies/default.txt
"""

# Makes type hints (like `-> None`) be treated as plain text; avoids import-order problems.
from __future__ import annotations

# argparse: builds the command-line interface (--topology, --interval, ...).
import argparse
# json: converts Python dicts to text and back; this is our wire format for UDP messages.
import json
# multiprocessing: lets us start separate OS processes (one per router).
import multiprocessing
# Path: object-oriented way to handle file paths.
from pathlib import Path
# socket: low-level network API; we use UDP datagram sockets here.
import socket
# sys: imported for system access (kept from the original code).
import sys
# threading: gives us Lock to stop two threads changing shared data at once.
import threading
# time: sleeping and measuring deadlines/timeouts.
import time
# typing: only type hints (documentation for humans/tools), no runtime effect.
from typing import Dict, List, Optional, Union

# RouterProcess is one single router (the DV algorithm lives there).
from .router_process import RouterProcess
# Topology describes routers and links; load_topology reads it from a text file.
from .topology import Topology, load_topology
# Constants naming the two kinds of UDP messages: CONTROL (remote commands) and DATA (user packets).
from .udp_transport import MSG_TYPE_CONTROL, MSG_TYPE_DATA


# This function is the TARGET of each child process: the new process begins executing here.
# It must be at module top level so the 'spawn' start method can find it by name.
def _run_router_process(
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
    # Build one router object from the settings that the parent process passed in.
    """Entry point for a spawned router process daemon."""
    rp = RouterProcess(
        name=name,
        port=port,
        neighbor_ports=neighbor_ports,
        neighbor_costs=neighbor_costs,
        host=host,
        interval=interval,
        split_horizon=split_horizon,
        poison_reverse=poison_reverse,
        triggered_updates=triggered_updates,
        min_triggered_interval=min_triggered_interval,
        packet_loss_prob=packet_loss_prob,
        packet_delay_ms=packet_delay_ms,
    )
    # Start the router's background threads (listening for UDP, sending periodic adverts).
    rp.start()
    # Keep this process alive while the router runs; the router works in background threads.
    try:
        # rp._running turns False when the router receives a CONTROL STOP message.
        while rp._running:
            # Sleep briefly so this loop does not hog the CPU.
            time.sleep(0.1)
    # Ctrl+C or exit request: just fall through to cleanup.
    except (KeyboardInterrupt, SystemExit):
        pass
    # Always shut the router's sockets down cleanly, even after errors.
    finally:
        rp.stop()


class NetworkLauncherController:
    """Controller managing a network of virtual router processes or threads."""

    # Store every setting on the object (self.x) so other methods can use it later.
    def __init__(
        self,
        topology: Topology,
        interval: float = 2.0,
        split_horizon: bool = False,
        poison_reverse: bool = False,
        base_port: int = 10001,
        mode: str = "process",
        host: str = "127.0.0.1",
        triggered_updates: bool = True,
        min_triggered_interval: float = 0.0,
        packet_loss_prob: float = 0.0,
        packet_delay_ms: float = 0.0,
    ) -> None:
        self.topology = topology
        # float()/int()/bool() force correct types even if the caller passed strings.
        self.interval = float(interval)
        self.split_horizon = split_horizon
        self.poison_reverse = poison_reverse
        self.base_port = int(base_port)
        self.mode = mode
        self.host = host
        self.triggered_updates = bool(triggered_updates)
        self.min_triggered_interval = float(min_triggered_interval)
        self.packet_loss_prob = float(packet_loss_prob)
        self.packet_delay_ms = float(packet_delay_ms)

        # Assign ports deterministically: sorted router names -> base_port + i
        # e.g. routers A,B,C with base_port 10001 -> A:10001, B:10002, C:10003.
        # (deterministic = same topology always gives same ports, so we can find them.)
        # Assign ports deterministically: sorted router names -> base_port + i
        # sorted() gives alphabetical order so numbering is stable.
        sorted_routers = sorted(self.topology.routers)
        # Dict comprehension: {router_name: port}. enumerate gives (0,'A'),(1,'B'),...
        self.router_ports: Dict[str, int] = {
            r: self.base_port + i for i, r in enumerate(sorted_routers)
        }

        # Handles of child OS processes (used in mode='process').
        self._processes: List[multiprocessing.Process] = []
        # Handles of in-process router objects (used in mode='thread').
        self._daemons: List[RouterProcess] = []
        # True between start() and stop().
        self._running: bool = False
        # Counter used to make unique IDs for DATA packets we inject.
        self._pkt_seq: int = 0
        # Lock = mutual exclusion; only one thread at a time may be inside `with self._lock:`.
        self._lock = threading.Lock()

    def start(self) -> None:
        """Starts all router processes or threads."""
        # Hold the lock so two threads cannot start the network twice at the same time.
        with self._lock:
            # Already running: nothing to do (makes start() safe to call repeatedly).
            if self._running:
                return
            # Remember that we are now running.
            self._running = True

            # Alphabetical order so every router gets its predictable port.
            sorted_routers = sorted(self.topology.routers)
            # PROCESS MODE: each router is a separate OS process (true isolation).
            if self.mode == "process":
                # 'spawn' starts a fresh Python interpreter (works the same on Windows/Linux/Mac).
                ctx = multiprocessing.get_context("spawn")
                # Loop over every router name and create one process for it.
                for r in sorted_routers:
                    # This router's own listening port.
                    port = self.router_ports[r]
                    # neighbors_of(r) returns {neighbour_name: link_cost} for router r.
                    nbr_costs = self.topology.neighbors_of(r)
                    # Map each neighbour to ITS UDP port so r knows where to send adverts.
                    nbr_ports = {nbr: self.router_ports[nbr] for nbr in nbr_costs}
                    # Create (but not yet run) the child process object.
                    p = ctx.Process(
                        # The function the child will run when started.
                        target=_run_router_process,
                        # Arguments forwarded to _run_router_process, in the same order as its parameters.
                        args=(
                            r,
                            port,
                            nbr_ports,
                            nbr_costs,
                            self.host,
                            self.interval,
                            self.split_horizon,
                            self.poison_reverse,
                            self.triggered_updates,
                            self.min_triggered_interval,
                            self.packet_loss_prob,
                            self.packet_delay_ms,
                        ),
                        # A readable name shows up in debuggers/task managers.
                        name=f"RouterProcess-{r}",
                        # daemon=True: child processes die automatically if the parent exits (no orphans left behind).
                        daemon=True,
                    )
                    # Remember the process so stop() can join/terminate it later.
                    self._processes.append(p)
                    # Actually launch the new OS process now.
                    p.start()
            # THREAD MODE: all routers run inside this one process, each in its own threads.
            elif self.mode == "thread":
                for r in sorted_routers:
                    port = self.router_ports[r]
                    nbr_costs = self.topology.neighbors_of(r)
                    nbr_ports = {nbr: self.router_ports[nbr] for nbr in nbr_costs}
                    # Create the router object directly (no new process needed).
                    rp = RouterProcess(
                        name=r,
                        port=port,
                        neighbor_ports=nbr_ports,
                        neighbor_costs=nbr_costs,
                        host=self.host,
                        interval=self.interval,
                        split_horizon=self.split_horizon,
                        poison_reverse=self.poison_reverse,
                        triggered_updates=self.triggered_updates,
                        min_triggered_interval=self.min_triggered_interval,
                        packet_loss_prob=self.packet_loss_prob,
                        packet_delay_ms=self.packet_delay_ms,
                    )
                    # Remember it for stop().
                    self._daemons.append(rp)
                    # Start its background threads.
                    rp.start()
            # Any other mode string is a programming error.
            else:
                # Fail loudly with a helpful message.
                raise ValueError(f"Unknown mode: {self.mode}")

    def stop(self) -> None:
        """Gracefully stops all router processes, joins them with timeout, and terminates if needed."""
        # Lock while reading/changing the shared flags.
        with self._lock:
            # Nothing was ever started, so nothing to stop.
            if not self._running and not self._processes and not self._daemons:
                return
            # Mark as stopped first so is_running() returns False immediately.
            self._running = False

        # Graceful stop: send CONTROL STOP datagram to all router ports
        # One STOP command per router, sent over UDP (fire-and-forget, no reply expected).
        for port in self.router_ports.values():
            # try/except: a router may already be gone; ignore failures during shutdown.
            try:
                self._send_udp(port, {"type": MSG_TYPE_CONTROL, "action": "STOP"})
            except Exception:
                pass

        # Wait for each process to exit by itself (up to 1 second each).
        if self.mode == "process":
            # join(timeout) = wait until the process finishes or the time runs out.
            for p in self._processes:
                p.join(timeout=1.0)
                # Still alive after 1s? Force kill it (terminate = last resort).
                if p.is_alive():
                    p.terminate()
                    # Wait once more so the OS cleans it up.
                    p.join(timeout=1.0)
            # Forget the process handles; they are finished.
            self._processes.clear()
        elif self.mode == "thread":
            # Thread mode: ask each in-process router to stop itself.
            for rp in self._daemons:
                rp.stop()
            self._daemons.clear()

    def is_running(self) -> bool:
        """Checks if router processes or daemons are active."""
        # Never started (or already stopped) -> not running.
        if not self._running:
            return False
        # Running if at least one child process is still alive.
        if self.mode == "process":
            return any(p.is_alive() for p in self._processes)
        # Running if at least one router object still has its _running flag set.
        elif self.mode == "thread":
            return any(getattr(rp, "_running", False) for rp in self._daemons)
        # Unknown mode -> report not running.
        return False

    def _send_udp(self, port: int, payload: dict) -> None:
        # A new socket is created for each message; simple and thread-safe.
        """Helper to send a UDP datagram to a local port."""
        # AF_INET = IPv4, SOCK_DGRAM = UDP (connectionless datagrams, no handshake).
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # Windows quirk: normally an ICMP 'port unreachable' reply makes the next recv raise an error.
        if hasattr(socket, "SIO_UDP_CONNRESET"):
            # SIO_UDP_CONNRESET=False turns that annoying behaviour off (only exists on Windows).
            try:
                sock.ioctl(socket.SIO_UDP_CONNRESET, False)
            except Exception:
                pass
        try:
            # Turn the Python dict into JSON text, then into bytes - the network only carries bytes.
            data = json.dumps(payload).encode("utf-8")
            # sendto: send one datagram to (ip address, port). UDP gives no delivery guarantee.
            sock.sendto(data, (self.host, port))
        # finally = always runs; close the socket so we do not leak file handles.
        finally:
            sock.close()

    def query_table(self, router: str, timeout: float = 1.0) -> Optional[dict]:
        # Unknown router name -> nothing to ask.
        """Sends UDP QUERY_TABLE control message to router's port and receives table snapshot."""
        if router not in self.router_ports:
            return None
        # Find the UDP port this router listens on.
        port = self.router_ports[router]
        # Create a UDP socket for this request/reply exchange.
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        if hasattr(socket, "SIO_UDP_CONNRESET"):
            try:
                sock.ioctl(socket.SIO_UDP_CONNRESET, False)
            except Exception:
                pass
        # Do not wait forever for a reply: give up after `timeout` seconds.
        sock.settimeout(timeout)
        # try/finally guarantees sock.close() below.
        try:
            # QUERY_TABLE control message = 'please send me your routing table'.
            req = json.dumps({"type": MSG_TYPE_CONTROL, "action": "QUERY_TABLE"}).encode("utf-8")
            # Send the request to the router's port.
            sock.sendto(req, (self.host, port))
            # Absolute time after which we stop waiting.
            deadline = time.time() + timeout
            # Keep reading datagrams until the deadline (other stray datagrams may arrive first).
            while time.time() < deadline:
                # Remaining wait time (at least 10ms so the timeout is never zero).
                remaining = max(0.01, deadline - time.time())
                # Reset the socket timeout to the remaining time.
                sock.settimeout(remaining)
                try:
                    # Blocks until a datagram arrives; returns (bytes, sender address).
                    data, _ = sock.recvfrom(65535)
                # No reply in time: stop waiting.
                except (socket.timeout, TimeoutError):
                    break
                # Socket-level error (e.g. router already closed): stop waiting.
                except (ConnectionResetError, ConnectionRefusedError, OSError):
                    break
                # Decode bytes -> text -> dict.
                try:
                    msg = json.loads(data.decode("utf-8"))
                # Garbage/non-JSON datagram: ignore it and keep waiting.
                except Exception:
                    continue
                # Only accept the TABLE_RESPONSE that came from the router we asked.
                if msg.get("type") == "TABLE_RESPONSE" and msg.get("router") == router:
                    # The table is a dict {destination: {cost, next_hop, ...}}.
                    return msg.get("table")
            # Deadline passed without a valid reply.
            return None
        # Always close the socket.
        finally:
            sock.close()

    def query_all_tables(self, timeout: float = 1.0) -> Dict[str, dict]:
        # One socket sends the request to ALL routers, then collects all replies on that same socket.
        """Queries all running routers and returns mapping router_name -> table_dict."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        if hasattr(socket, "SIO_UDP_CONNRESET"):
            try:
                sock.ioctl(socket.SIO_UDP_CONNRESET, False)
            except Exception:
                pass
        # Same QUERY_TABLE request for every router.
        req = json.dumps({"type": MSG_TYPE_CONTROL, "action": "QUERY_TABLE"}).encode("utf-8")
        # Will be filled as {router_name: table}.
        results: Dict[str, dict] = {}
        # The set of routers we expect an answer from.
        target_routers = set(self.router_ports.keys())
        try:
            # Ask every router.
            for r, port in self.router_ports.items():
                try:
                    # Fire the request at this router's port.
                    sock.sendto(req, (self.host, port))
                # Unreachable router: skip it (it just will not answer).
                except Exception:
                    pass

            # One shared deadline for all replies.
            deadline = time.time() + timeout
            # Stop early once everyone answered, or when time is up.
            while len(results) < len(target_routers) and time.time() < deadline:
                # Time left until the deadline.
                remaining = max(0.01, deadline - time.time())
                # Make recvfrom wait at most that long.
                sock.settimeout(remaining)
                try:
                    # Receive the next reply from any router.
                    data, _ = sock.recvfrom(65535)
                except (socket.timeout, TimeoutError):
                    break
                # Receive errors -> stop collecting.
                except (ConnectionResetError, ConnectionRefusedError, OSError):
                    break
                # Parse JSON reply.
                try:
                    msg = json.loads(data.decode("utf-8"))
                except Exception:
                    continue
                # Only table replies matter here.
                if msg.get("type") == "TABLE_RESPONSE":
                    # Which router sent this reply (the reply carries its own name).
                    r_name = msg.get("router")
                    # Ignore unexpected senders.
                    if r_name in target_routers:
                        # Store this router's table.
                        results[r_name] = msg.get("table", {})
        # Cleanup.
        finally:
            sock.close()
        # Return whatever tables we managed to collect in time.
        return results

    def query_control_stats(self, timeout: float = 1.0) -> dict:
        """Queries UDP ADVERT packet and byte counters across all routers."""
        # Statistics = how many ADVERT messages (the routing updates) each router has sent, and their total bytes.
        # Used to compare protocol overhead with/without options like split horizon.
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        if hasattr(socket, "SIO_UDP_CONNRESET"):
            try:
                sock.ioctl(socket.SIO_UDP_CONNRESET, False)
            except Exception:
                pass
        # The counters piggyback on the same table reply, so we reuse QUERY_TABLE.
        req = json.dumps({"type": MSG_TYPE_CONTROL, "action": "QUERY_TABLE"}).encode("utf-8")
        # {router: {'packets': n, 'bytes': n}}.
        per_router: Dict[str, Dict[str, int]] = {}
        target_routers = set(self.router_ports.keys())
        # Send the request to all routers.
        try:
            # Loop through the router ports.
            for port in self.router_ports.values():
                try:
                    sock.sendto(req, (self.host, port))
                except Exception:
                    pass
            # Collect replies until all arrived or time ran out.
            deadline = time.time() + timeout
            while len(per_router) < len(target_routers) and time.time() < deadline:
                # Remaining time, at least 10ms.
                sock.settimeout(max(0.01, deadline - time.time()))
                try:
                    data, _ = sock.recvfrom(65535)
                # Any timeout or socket error ends collection.
                except (socket.timeout, TimeoutError, ConnectionResetError, ConnectionRefusedError, OSError):
                    break
                try:
                    msg = json.loads(data.decode("utf-8"))
                except Exception:
                    continue
                # Read the counters out of each table reply.
                if msg.get("type") == "TABLE_RESPONSE":
                    r_name = msg.get("router")
                    if r_name in target_routers:
                        # int(...) converts to a number; missing counters default to 0.
                        per_router[r_name] = {
                            "packets": int(msg.get("advert_count", 0)),
                            "bytes": int(msg.get("advert_bytes", 0)),
                        }
        finally:
            sock.close()
        # Add everything up for network-wide totals.
        return {
            "total_packets": sum(v["packets"] for v in per_router.values()),
            "total_bytes": sum(v["bytes"] for v in per_router.values()),
            "per_router": per_router,
        }

    def query_data(self, router: str, timeout: float = 1.0) -> Optional[dict]:
        # DATA query = ask a router which application packets it received/forwarded (used to trace paths).
        """Queries received data packets and forwarding history from router."""
        if router not in self.router_ports:
            return None
        port = self.router_ports[router]
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        if hasattr(socket, "SIO_UDP_CONNRESET"):
            try:
                sock.ioctl(socket.SIO_UDP_CONNRESET, False)
            except Exception:
                pass
        sock.settimeout(timeout)
        try:
            # Different action name than QUERY_TABLE: QUERY_DATA.
            req = json.dumps({"type": MSG_TYPE_CONTROL, "action": "QUERY_DATA"}).encode("utf-8")
            sock.sendto(req, (self.host, port))
            deadline = time.time() + timeout
            while time.time() < deadline:
                remaining = max(0.01, deadline - time.time())
                sock.settimeout(remaining)
                try:
                    data, _ = sock.recvfrom(65535)
                except (socket.timeout, TimeoutError):
                    break
                except (ConnectionResetError, ConnectionRefusedError, OSError):
                    break
                try:
                    msg = json.loads(data.decode("utf-8"))
                except Exception:
                    continue
                # Expected reply type for this query.
                if msg.get("type") == "DATA_RESPONSE" and msg.get("router") == router:
                    return msg
            return None
        finally:
            sock.close()

    def fail_link(self, a: str, b: str) -> None:
        # Simulate a cable being cut: tell BOTH ends of the link to stop using it.
        """Sends DROP_LINK control command to router A for B, and to router B for A."""
        # Tell router a to drop its link to b (only if we know router a).
        if a in self.router_ports:
            # The extra keys 'neighbor','target','endpoint' all name the other end (the receiver accepts any).
            self._send_udp(
                self.router_ports[a],
                {"type": MSG_TYPE_CONTROL, "action": "DROP_LINK", "neighbor": b, "target": b, "endpoint": b},
            )
        # Now tell router b to drop its link to a.
        if b in self.router_ports:
            self._send_udp(
                self.router_ports[b],
                {"type": MSG_TYPE_CONTROL, "action": "DROP_LINK", "neighbor": a, "target": a, "endpoint": a},
            )

    def restore_link(self, a: str, b: str) -> None:
        # Opposite of fail_link: the cable is plugged back in, both ends are told.
        """Sends RESTORE_LINK control command to router A for B, and to router B for A."""
        if a in self.router_ports:
            self._send_udp(
                self.router_ports[a],
                {"type": MSG_TYPE_CONTROL, "action": "RESTORE_LINK", "neighbor": b, "target": b, "endpoint": b},
            )
        if b in self.router_ports:
            self._send_udp(
                self.router_ports[b],
                {"type": MSG_TYPE_CONTROL, "action": "RESTORE_LINK", "neighbor": a, "target": a, "endpoint": a},
            )

    def set_link_cost(self, a: str, b: str, cost: int) -> None:
        # Change the cost (metric) of a link; both ends must agree, so both routers get the command.
        """Sends SET_COST control command to both endpoints."""
        if a in self.router_ports:
            self._send_udp(
                self.router_ports[a],
                {"type": MSG_TYPE_CONTROL, "action": "SET_COST", "neighbor": b, "target": b, "endpoint": b, "cost": int(cost)},
            )
        if b in self.router_ports:
            self._send_udp(
                self.router_ports[b],
                {"type": MSG_TYPE_CONTROL, "action": "SET_COST", "neighbor": a, "target": a, "endpoint": a, "cost": int(cost)},
            )

    def send_data(self, src: str, dst: str, payload: str, hop_limit: int = 16) -> str:
        # Data packet = a normal 'user' message that routers FORWARD hop by hop using their tables.
        # This demonstrates that the computed routes really work.
        """Injects application DATA packet at src router and returns its packet_id."""
        # Cannot inject at a router that does not exist.
        if src not in self.router_ports:
            raise ValueError(f"Unknown source router: {src}")
        # Lock because counter increments from multiple threads must not collide.
        with self._lock:
            # Next sequence number.
            self._pkt_seq += 1
            # Unique packet id such as 'pkt-A-1'.
            pkt_id = f"pkt-{src}-{self._pkt_seq}"
        # The packet itself: source, destination, id, TTL-like hop_limit, text, and the list of hops taken so far.
        pkt_dict = {
            "src": src,
            "dst": dst,
            "packet_id": pkt_id,
            "hop_limit": hop_limit,
            "payload": payload,
            "hops": [],
        }
        # Wrap the packet in a UDP message envelope; sender CONTROLLER = injected from outside.
        msg = {
            "type": MSG_TYPE_DATA,
            "sender": "CONTROLLER",
            "packet": pkt_dict,
            # ** unpacks the packet keys also at top level (for receivers that read either place).
            **pkt_dict,
        }
        # Deliver the packet to the source router; it will forward it on.
        self._send_udp(self.router_ports[src], msg)
        # Return the id so callers can look the packet up later.
        return pkt_id


def launch_network(
    topology_file: Union[str, Path, Topology],
    interval: float = 2.0,
    mitigation: str = "none",
    base_port: int = 10001,
    mode: str = "process",
    host: str = "127.0.0.1",
    triggered_updates: bool = True,
    min_triggered_interval: float = 0.0,
    packet_loss_prob: float = 0.0,
    packet_delay_ms: float = 0.0,
) -> NetworkLauncherController:
    # This is the easy one-call way to start everything: read topology, pick options, launch.
    """Convenience factory: parses topology, configures mitigation, and launches network."""
    # Caller may pass an already-parsed Topology...
    if isinstance(topology_file, Topology):
        topo = topology_file
    # ...or the path of a topology text file.
    else:
        topo = load_topology(topology_file)

    # 'mitigation' is the count-to-infinity fix chosen by name.
    # Split horizon: do not advertise a route back to the neighbour you learned it from.
    split_horizon = mitigation in ("split-horizon", "split_horizon")
    # Poison reverse: advertise it back, but with infinite cost (16).
    poison_reverse = mitigation in ("poison-reverse", "poison_reverse")
    # Poison reverse includes split-horizon behaviour, so enable both.
    if poison_reverse:
        split_horizon = True

    # Build the controller object with all settings (nothing is running yet).
    controller = NetworkLauncherController(
        topology=topo,
        interval=interval,
        split_horizon=split_horizon,
        poison_reverse=poison_reverse,
        base_port=base_port,
        mode=mode,
        host=host,
        triggered_updates=triggered_updates,
        min_triggered_interval=min_triggered_interval,
        packet_loss_prob=packet_loss_prob,
        packet_delay_ms=packet_delay_ms,
    )
    # Start all routers.
    controller.start()
    # Give the caller the remote control.
    return controller


def parse_args() -> argparse.Namespace:
    # Defines the command-line options users can type.
    parser = argparse.ArgumentParser(description="Multi-process Network Launcher for Distance-Vector Routing")
    # required=True: the program refuses to run without --topology.
    parser.add_argument("--topology", required=True, help="Path to topology configuration file")
    # type=float converts the text argument to a number.
    parser.add_argument("--interval", type=float, default=2.0, help="Periodic advertisement interval in seconds")
    # choices=[...] restricts allowed values.
    parser.add_argument(
        "--mitigation",
        choices=["none", "split-horizon", "poison-reverse"],
        default="none",
        help="Loop mitigation strategy",
    )
    # UDP port numbers for routers start here.
    parser.add_argument("--base-port", type=int, default=10001, help="Base UDP port for router assignments")
    # process = real separate programs, thread = inside one program.
    parser.add_argument("--mode", choices=["process", "thread"], default="process", help="Launch mode")
    # Local address to use (127.0.0.1 = this computer only).
    parser.add_argument("--host", default="127.0.0.1", help="Host address to bind")
    # store_true: a flag with no value; present => True.
    parser.add_argument("--no-triggered-updates", action="store_true", help="Disable triggered updates")
    # Minimum seconds between triggered (immediate) updates.
    parser.add_argument("--min-triggered-interval", type=float, default=0.0, help="Rate limit (s) for triggered updates")
    # Test knob: randomly lose this fraction of incoming packets.
    parser.add_argument("--packet-loss", type=float, default=0.0, help="Synthetic incoming packet loss probability (0.0-1.0)")
    # Test knob: delay incoming packets by this many ms.
    parser.add_argument("--packet-delay-ms", type=float, default=0.0, help="Synthetic incoming packet delay in ms")
    # Read sys.argv and return the parsed values.
    return parser.parse_args()


# Program entry point when run from a terminal.
def main() -> None:
    # Needed on Windows when the program may be frozen into an .exe; harmless otherwise.
    multiprocessing.freeze_support()
    # Parse command-line options.
    args = parse_args()

    # Launch the whole network.
    controller = launch_network(
        topology_file=args.topology,
        interval=args.interval,
        mitigation=args.mitigation,
        base_port=args.base_port,
        mode=args.mode,
        host=args.host,
        # --no-triggered-updates flag is the inverse of the setting, hence `not`.
        triggered_updates=not args.no_triggered_updates,
        min_triggered_interval=args.min_triggered_interval,
        packet_loss_prob=args.packet_loss,
        packet_delay_ms=args.packet_delay_ms,
    )

    # Tell the user what is running and on which ports.
    print(f"Launched {len(controller.router_ports)} routers from {args.topology} (mitigation={args.mitigation}):")
    # Print one line per router in alphabetical order.
    for r, port in sorted(controller.router_ports.items()):
        print(f"  Router {r} -> {args.host}:{port}")

    # Foreground loop: just wait while routers do the work in the background.
    print("Network is running. Press Ctrl+C to terminate all router processes.")

    # Stay here until the routers stop or the user presses Ctrl+C.
    try:
        # Check twice a second.
        while controller.is_running():
            # Ctrl+C lands here; we then clean up below.
            time.sleep(0.5)
    except (KeyboardInterrupt, SystemExit):
        pass
    # Ensure all routers get stopped no matter how we exit.
    finally:
        controller.stop()
        print("All router processes stopped.")


# Only run main() when executed as a script, not when imported by other modules.
if __name__ == "__main__":
    main()
