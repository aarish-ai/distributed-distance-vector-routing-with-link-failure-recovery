# ==============================================================================
# ROMAN URDU OVERVIEW (dv_routing/launcher.py):
# Yeh file Distributed Distance-Vector (DV) Routing project ka "Multi-Process
# Launcher aur Remote Controller" hai. Is ke 3 main kaam hain:
# 1. Multi-Process Launching: Har router (A, B, C, ...) ko alag OS process
#    (ya testing ke liye thread) mein start karta hai taake har router apni
#    alag memory mein chale aur sirf UDP packets se baat kare (bilkul real
#    routers ki tarah).
# 2. Sequential UDP Ports: Alphabetical order mein har router ko fixed UDP port
#    assign hota hai (A=10001, B=10002, ..., F=10006) taake sab ko pata ho ke
#    kis router ko kahan packet bhejna hai.
# 3. UDP CONTROL Queries & DATA Injection: Kyunki routers alag processes hain,
#    hum unhein JSON UDP CONTROL messages (QUERY_TABLE, QUERY_DATA, DROP_LINK,
#    RESTORE_LINK, SET_COST, STOP) bhej kar tables parhte hain, links todte ya
#    restore karte hain, cost badalte hain, ya DATA packets inject karte hain.
# ==============================================================================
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

# Type hints (jaise `-> None`) ko plain text treat karta hai taake forward-reference errors na aayein.
from __future__ import annotations

# CLI arguments (--topology, --interval, --mitigation) parse karne aur JSON UDP payload banane ke liye.
import argparse
import json
# Har router ko alag OS process mein spawn karne aur file paths cleanly handle karne ke liye.
import multiprocessing
from pathlib import Path
# Raw UDP sockets, system access, thread-safe Lock aur timeout timers ke liye standard libraries.
import socket
import sys
import threading
import time
from typing import Dict, List, Optional, Union

# RouterProcess asal single router daemon hai; Topology aur load_topology text file se graph parhte hain.
from .router_process import RouterProcess
from .topology import Topology, load_topology
# UDP packet types: CONTROL (remote commands jaise QUERY_TABLE/DROP_LINK) aur DATA (user traffic).
from .udp_transport import MSG_TYPE_CONTROL, MSG_TYPE_DATA


# Yeh function har child OS process ka entry point hai; top-level hona zaroori hai taake Windows 'spawn' isay dhoond sake.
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
    """Entry point for a spawned router process daemon."""
    # Parent process se mili settings (apna port, neighbors ke ports/costs, mitigation flags) se RouterProcess banate hain.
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
    # Router ke background threads (UDP listener + periodic Bellman-Ford adverts) start karte hain.
    rp.start()
    # Child process ko zinda rakhte hain jab tak usay UDP CONTROL STOP na mil jaye.
    try:
        # Jab tak rp._running True hai, har 0.1s sleep karke CPU waste hone se bachate hain.
        while rp._running:
            time.sleep(0.1)
    # Ctrl+C ya OS exit signal aaye to crash ke bajaye cleanup section mein jate hain.
    except (KeyboardInterrupt, SystemExit):
        pass
    # Har haal mein router ke UDP sockets aur threads gracefully band karte hain.
    finally:
        rp.stop()


# Yeh main controller class hai jo sab virtual routers ko launch, stop aur UDP ke zariye control karti hai.
class NetworkLauncherController:
    """Controller managing a network of virtual router processes or threads."""

    # Constructor mein topology aur tamam DV protocol / network emulation settings save ki jati hain.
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
        # Topology aur basic timing / loop-mitigation (split horizon, poison reverse) settings store karte hain.
        self.topology = topology
        self.interval = float(interval)
        self.split_horizon = split_horizon
        self.poison_reverse = poison_reverse
        # Base UDP port (default 10001), launch mode ('process' ya 'thread') aur bind host (127.0.0.1).
        self.base_port = int(base_port)
        self.mode = mode
        self.host = host
        # Triggered updates aur synthetic packet loss/delay knobs (testing aur viva demo ke liye).
        self.triggered_updates = bool(triggered_updates)
        self.min_triggered_interval = float(min_triggered_interval)
        self.packet_loss_prob = float(packet_loss_prob)
        self.packet_delay_ms = float(packet_delay_ms)

        # Routers ko alphabetical order mein sort karke sequential UDP ports dete hain: A=10001, B=10002, C=10003...
        # Is deterministic mapping se controller aur web observer dono ko har router ka exact port pata hota hai.
        sorted_routers = sorted(self.topology.routers)
        self.router_ports: Dict[str, int] = {
            r: self.base_port + i for i, r in enumerate(sorted_routers)
        }

        # Process mode ke OS process handles aur thread mode ke in-process RouterProcess handles track karne ke liye.
        self._processes: List[multiprocessing.Process] = []
        self._daemons: List[RouterProcess] = []
        # Running state flag, DATA packets ka unique sequence counter, aur thread-safety ke liye Lock.
        self._running: bool = False
        self._pkt_seq: int = 0
        self._lock = threading.Lock()

    # Sab routers ko unke assigned UDP ports par start karta hai (process ya thread mode mein).
    def start(self) -> None:
        """Starts all router processes or threads."""
        # Lock lagate hain taake do threads aik saath network start na kar dein.
        with self._lock:
            # Agar pehle se chal raha hai to dobara start nahi karte (idempotent behavior).
            if self._running:
                return
            self._running = True

            # Alphabetical order mein routers iterate karte hain taake ports aur launch order predictable rahe.
            sorted_routers = sorted(self.topology.routers)
            # PROCESS MODE: Har router ka alag OS process spawn hota hai (true distributed isolation).
            if self.mode == "process":
                # 'spawn' context har OS (Windows/Linux/Mac) par clean naya Python interpreter start karta hai.
                ctx = multiprocessing.get_context("spawn")
                for r in sorted_routers:
                    # Is router ka apna port, direct neighbors ke link costs, aur neighbors ke UDP ports nikalte hain.
                    port = self.router_ports[r]
                    nbr_costs = self.topology.neighbors_of(r)
                    nbr_ports = {nbr: self.router_ports[nbr] for nbr in nbr_costs}
                    # Child OS process object configure karte hain; daemon=True ka matlab parent band hote hi child bhi band.
                    p = ctx.Process(
                        target=_run_router_process,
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
                        name=f"RouterProcess-{r}",
                        daemon=True,
                    )
                    # Process handle save karke usay OS mein launch kar dete hain.
                    self._processes.append(p)
                    p.start()
            # THREAD MODE: Sab routers aik hi process mein alag threads par chalte hain (tests ke liye tez aur halka).
            elif self.mode == "thread":
                for r in sorted_routers:
                    # Router ka port aur uske direct neighbors ke ports/costs prepare karte hain.
                    port = self.router_ports[r]
                    nbr_costs = self.topology.neighbors_of(r)
                    nbr_ports = {nbr: self.router_ports[nbr] for nbr in nbr_costs}
                    # Seedha in-process RouterProcess object bana kar uske listener/advertiser threads start karte hain.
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
                    # Daemon list mein store karke router start kar dete hain.
                    self._daemons.append(rp)
                    rp.start()
            # Agar ghalat mode pass ho to foran clear error raise karte hain.
            else:
                raise ValueError(f"Unknown mode: {self.mode}")

    # Sab router processes/threads ko pehle UDP STOP bhej kar gracefully band karta hai, warna force terminate karta hai.
    def stop(self) -> None:
        """Gracefully stops all router processes, joins them with timeout, and terminates if needed."""
        # Shared flags ko safely check aur reset karne ke liye lock use karte hain.
        with self._lock:
            if not self._running and not self._processes and not self._daemons:
                return
            self._running = False

        # Har router ke UDP port par CONTROL STOP message bhejte hain taake woh khud apna loop aur socket band kar le.
        for port in self.router_ports.values():
            try:
                self._send_udp(port, {"type": MSG_TYPE_CONTROL, "action": "STOP"})
            except Exception:
                pass

        # Process mode mein har child process ke khatam hone ka 1s wait karte hain; na ruke to terminate() karte hain.
        if self.mode == "process":
            for p in self._processes:
                p.join(timeout=1.0)
                if p.is_alive():
                    p.terminate()
                    p.join(timeout=1.0)
            # Cleanup ke baad process list khali kar dete hain.
            self._processes.clear()
        elif self.mode == "thread":
            # Thread mode mein har in-process router par direct stop() call karke list clear kar dete hain.
            for rp in self._daemons:
                rp.stop()
            self._daemons.clear()

    # Check karta hai ke kam az kam aik router process ya daemon abhi active chal raha hai ya nahi.
    def is_running(self) -> bool:
        """Checks if router processes or daemons are active."""
        if not self._running:
            return False
        # Process mode mein OS process alive check; thread mode mein router ka _running flag check.
        if self.mode == "process":
            return any(p.is_alive() for p in self._processes)
        elif self.mode == "thread":
            return any(getattr(rp, "_running", False) for rp in self._daemons)
        return False

    # Ek one-way UDP JSON datagram kisi bhi local router port par bhejne ka helper function.
    def _send_udp(self, port: int, payload: dict) -> None:
        """Helper to send a UDP datagram to a local port."""
        # Naya IPv4 UDP socket banate hain (har call par naya socket thread-safe rehta hai).
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # Windows par ICMP 'port unreachable' error ko ignore karne ke liye SIO_UDP_CONNRESET band karte hain.
        if hasattr(socket, "SIO_UDP_CONNRESET"):
            try:
                sock.ioctl(socket.SIO_UDP_CONNRESET, False)
            except Exception:
                pass
        try:
            # Python dict ko JSON string aur phir UTF-8 bytes mein badal kar UDP datagram bhejte hain.
            data = json.dumps(payload).encode("utf-8")
            sock.sendto(data, (self.host, port))
        # Socket leak se bachne ke liye hamesha socket close karte hain.
        finally:
            sock.close()

    # Kisi aik specific router ko UDP QUERY_TABLE bhej kar uski live routing table mangwata hai.
    def query_table(self, router: str, timeout: float = 1.0) -> Optional[dict]:
        """Sends UDP QUERY_TABLE control message to router's port and receives table snapshot."""
        if router not in self.router_ports:
            return None
        # Target router ka port le kar request/reply ke liye temporary UDP socket banate hain.
        port = self.router_ports[router]
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        if hasattr(socket, "SIO_UDP_CONNRESET"):
            try:
                sock.ioctl(socket.SIO_UDP_CONNRESET, False)
            except Exception:
                pass
        # Reply ka infinite wait na ho isliye socket timeout set karte hain.
        sock.settimeout(timeout)
        try:
            # CONTROL QUERY_TABLE JSON packet router ko bhejte hain aur deadline set karte hain.
            req = json.dumps({"type": MSG_TYPE_CONTROL, "action": "QUERY_TABLE"}).encode("utf-8")
            sock.sendto(req, (self.host, port))
            deadline = time.time() + timeout
            # Deadline tak replies parhte hain taake agar koi extra packet aaye to usay skip kar sakein.
            while time.time() < deadline:
                remaining = max(0.01, deadline - time.time())
                sock.settimeout(remaining)
                try:
                    # Max 65535 bytes tak UDP reply receive karte hain.
                    data, _ = sock.recvfrom(65535)
                except (socket.timeout, TimeoutError):
                    break
                except (ConnectionResetError, ConnectionRefusedError, OSError):
                    break
                # Reply bytes ko JSON dict mein decode karte hain; corrupt packet ho to ignore.
                try:
                    msg = json.loads(data.decode("utf-8"))
                except Exception:
                    continue
                # Sirf usi router ka TABLE_RESPONSE accept karke uski table return karte hain.
                if msg.get("type") == "TABLE_RESPONSE" and msg.get("router") == router:
                    return msg.get("table")
            # Waqt khatam ho gaya aur jawab nahi aaya to None return karte hain.
            return None
        finally:
            sock.close()

    # Aik hi UDP socket se sab routers ko QUERY_TABLE bhej kar sab ki routing tables aik saath collect karta hai.
    def query_all_tables(self, timeout: float = 1.0) -> Dict[str, dict]:
        """Queries all running routers and returns mapping router_name -> table_dict."""
        # Shared UDP socket banate hain aur Windows ICMP reset quirk disable karte hain.
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        if hasattr(socket, "SIO_UDP_CONNRESET"):
            try:
                sock.ioctl(socket.SIO_UDP_CONNRESET, False)
            except Exception:
                pass
        # Sab routers ko yahi QUERY_TABLE request bheji jayegi; results mein {router: table} jama hoga.
        req = json.dumps({"type": MSG_TYPE_CONTROL, "action": "QUERY_TABLE"}).encode("utf-8")
        results: Dict[str, dict] = {}
        target_routers = set(self.router_ports.keys())
        try:
            # Har router ke port par query fire karte hain; agar koi router band ho to skip.
            for r, port in self.router_ports.items():
                try:
                    sock.sendto(req, (self.host, port))
                except Exception:
                    pass

            # Sab replies ke liye aik shared deadline set karke collect loop chalate hain.
            deadline = time.time() + timeout
            while len(results) < len(target_routers) and time.time() < deadline:
                remaining = max(0.01, deadline - time.time())
                sock.settimeout(remaining)
                try:
                    # Kisi bhi router se aane wala agla reply packet receive karte hain.
                    data, _ = sock.recvfrom(65535)
                except (socket.timeout, TimeoutError):
                    break
                except (ConnectionResetError, ConnectionRefusedError, OSError):
                    break
                # Bytes ko JSON mein parse karte hain; invalid ho to agla packet dekhte hain.
                try:
                    msg = json.loads(data.decode("utf-8"))
                except Exception:
                    continue
                # TABLE_RESPONSE milne par sender router ka naam verify karke uski table save kar lete hain.
                if msg.get("type") == "TABLE_RESPONSE":
                    r_name = msg.get("router")
                    if r_name in target_routers:
                        results[r_name] = msg.get("table", {})
        finally:
            sock.close()
        # Jitne routers ne waqt par jawab diya un sab ki tables return kar dete hain.
        return results

    # Sab routers se ADVERT packets aur bytes ki ginti mangwata hai (control overhead measure karne ke liye).
    def query_control_stats(self, timeout: float = 1.0) -> dict:
        """Queries UDP ADVERT packet and byte counters across all routers."""
        # UDP socket ready karte hain taake sab routers se stats collect kar sakein.
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        if hasattr(socket, "SIO_UDP_CONNRESET"):
            try:
                sock.ioctl(socket.SIO_UDP_CONNRESET, False)
            except Exception:
                pass
        # Routers apne TABLE_RESPONSE mein hi advert_count aur advert_bytes bhi bhejte hain, isliye QUERY_TABLE reuse hota hai.
        req = json.dumps({"type": MSG_TYPE_CONTROL, "action": "QUERY_TABLE"}).encode("utf-8")
        per_router: Dict[str, Dict[str, int]] = {}
        target_routers = set(self.router_ports.keys())
        try:
            # Har router port par QUERY_TABLE bhejte hain.
            for port in self.router_ports.values():
                try:
                    sock.sendto(req, (self.host, port))
                except Exception:
                    pass
            # Shared deadline tak sab routers ke packet/byte counters jama karte hain.
            deadline = time.time() + timeout
            while len(per_router) < len(target_routers) and time.time() < deadline:
                sock.settimeout(max(0.01, deadline - time.time()))
                try:
                    data, _ = sock.recvfrom(65535)
                except (socket.timeout, TimeoutError, ConnectionResetError, ConnectionRefusedError, OSError):
                    break
                try:
                    msg = json.loads(data.decode("utf-8"))
                except Exception:
                    continue
                # Har TABLE_RESPONSE se advert_count (packets) aur advert_bytes nikal kar save karte hain.
                if msg.get("type") == "TABLE_RESPONSE":
                    r_name = msg.get("router")
                    if r_name in target_routers:
                        per_router[r_name] = {
                            "packets": int(msg.get("advert_count", 0)),
                            "bytes": int(msg.get("advert_bytes", 0)),
                        }
        finally:
            sock.close()
        # Poore network ke total packets, total bytes aur per-router breakdown return karte hain.
        return {
            "total_packets": sum(v["packets"] for v in per_router.values()),
            "total_bytes": sum(v["bytes"] for v in per_router.values()),
            "per_router": per_router,
        }

    # Kisi router se uske paas aaye aur forward hue DATA packets ki history mangwata hai (path verify karne ke liye).
    def query_data(self, router: str, timeout: float = 1.0) -> Optional[dict]:
        """Queries received data packets and forwarding history from router."""
        if router not in self.router_ports:
            return None
        # Router ka port nikal kar UDP socket aur timeout configure karte hain.
        port = self.router_ports[router]
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        if hasattr(socket, "SIO_UDP_CONNRESET"):
            try:
                sock.ioctl(socket.SIO_UDP_CONNRESET, False)
            except Exception:
                pass
        sock.settimeout(timeout)
        try:
            # QUERY_DATA control action bhej kar deadline tak DATA_RESPONSE ka intezar karte hain.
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
                # Jab target router ka DATA_RESPONSE mile to poora message return kar dete hain.
                if msg.get("type") == "DATA_RESPONSE" and msg.get("router") == router:
                    return msg
            return None
        finally:
            sock.close()

    # Link failure simulate karta hai: dono side ke routers (a aur b) ko UDP DROP_LINK bhejta hai.
    def fail_link(self, a: str, b: str) -> None:
        """Sends DROP_LINK control command to router A for B, and to router B for A."""
        # Router 'a' ko bolte hain ke neighbor 'b' ki link kat gayi hai (extra keys compatibility ke liye hain).
        if a in self.router_ports:
            self._send_udp(
                self.router_ports[a],
                {"type": MSG_TYPE_CONTROL, "action": "DROP_LINK", "neighbor": b, "target": b, "endpoint": b},
            )
        # Router 'b' ko bhi bolte hain ke neighbor 'a' ki link kat gayi hai (bidirectional link fail).
        if b in self.router_ports:
            self._send_udp(
                self.router_ports[b],
                {"type": MSG_TYPE_CONTROL, "action": "DROP_LINK", "neighbor": a, "target": a, "endpoint": a},
            )

    # Kati hui link ko wapis zinda karta hai: dono endpoints ko UDP RESTORE_LINK bhejta hai.
    def restore_link(self, a: str, b: str) -> None:
        """Sends RESTORE_LINK control command to router A for B, and to router B for A."""
        # Router 'a' ko link restore ka command bhejte hain.
        if a in self.router_ports:
            self._send_udp(
                self.router_ports[a],
                {"type": MSG_TYPE_CONTROL, "action": "RESTORE_LINK", "neighbor": b, "target": b, "endpoint": b},
            )
        # Router 'b' ko bhi link restore ka command bhejte hain taake dono taraf adverts phir se chal sakein.
        if b in self.router_ports:
            self._send_udp(
                self.router_ports[b],
                {"type": MSG_TYPE_CONTROL, "action": "RESTORE_LINK", "neighbor": a, "target": a, "endpoint": a},
            )

    # Live link cost change karta hai: dono routers ko UDP SET_COST bhejta hai taake Bellman-Ford recalculate ho.
    def set_link_cost(self, a: str, b: str, cost: int) -> None:
        """Sends SET_COST control command to both endpoints."""
        # Router 'a' par neighbor 'b' ka naya cost set karte hain.
        if a in self.router_ports:
            self._send_udp(
                self.router_ports[a],
                {"type": MSG_TYPE_CONTROL, "action": "SET_COST", "neighbor": b, "target": b, "endpoint": b, "cost": int(cost)},
            )
        # Router 'b' par neighbor 'a' ka wahi naya cost set karte hain taake link symmetric rahe.
        if b in self.router_ports:
            self._send_udp(
                self.router_ports[b],
                {"type": MSG_TYPE_CONTROL, "action": "SET_COST", "neighbor": a, "target": a, "endpoint": a, "cost": int(cost)},
            )

    # Application-level DATA packet source router mein inject karta hai jo apni routing table dekh kar hop-by-hop forward karega.
    def send_data(self, src: str, dst: str, payload: str, hop_limit: int = 16) -> str:
        """Injects application DATA packet at src router and returns its packet_id."""
        if src not in self.router_ports:
            raise ValueError(f"Unknown source router: {src}")
        # Thread-safe counter barha kar unique packet_id (jaise 'pkt-A-1') banate hain.
        with self._lock:
            self._pkt_seq += 1
            pkt_id = f"pkt-{src}-{self._pkt_seq}"
        # DATA packet ka structure: src, dst, unique id, TTL-style hop_limit, text payload aur hops trail.
        pkt_dict = {
            "src": src,
            "dst": dst,
            "packet_id": pkt_id,
            "hop_limit": hop_limit,
            "payload": payload,
            "hops": [],
        }
        # UDP DATA envelope mein wrap karte hain; **pkt_dict top-level keys bhi de deta hai compatibility ke liye.
        msg = {
            "type": MSG_TYPE_DATA,
            "sender": "CONTROLLER",
            "packet": pkt_dict,
            **pkt_dict,
        }
        # Source router ke UDP port par packet bhej kar uska ID return kar dete hain.
        self._send_udp(self.router_ports[src], msg)
        return pkt_id


# One-call helper function: topology file load karta hai, mitigation flags set karta hai aur network launch kar deta hai.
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
    """Convenience factory: parses topology, configures mitigation, and launches network."""
    # Caller agar pehle se Topology object de to seedha use karo, warna text file parse karo.
    if isinstance(topology_file, Topology):
        topo = topology_file
    else:
        topo = load_topology(topology_file)

    # Mitigation string ko boolean flags mein badalte hain (Poison Reverse mein Split Horizon bhi included hota hai).
    split_horizon = mitigation in ("split-horizon", "split_horizon")
    poison_reverse = mitigation in ("poison-reverse", "poison_reverse")
    if poison_reverse:
        split_horizon = True

    # Controller bana kar start() call karte hain aur controller handle wapis return kar dete hain.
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
    controller.start()
    return controller


# Terminal se chalane ke liye sab command-line options (--topology, --interval, --mitigation, etc.) define karta hai.
def parse_args() -> argparse.Namespace:
    # ArgumentParser banate hain aur required --topology plus periodic advert --interval add karte hain.
    parser = argparse.ArgumentParser(description="Multi-process Network Launcher for Distance-Vector Routing")
    parser.add_argument("--topology", required=True, help="Path to topology configuration file")
    parser.add_argument("--interval", type=float, default=2.0, help="Periodic advertisement interval in seconds")
    # Count-to-infinity se bachne ke liye mitigation strategy (none / split-horizon / poison-reverse).
    parser.add_argument(
        "--mitigation",
        choices=["none", "split-horizon", "poison-reverse"],
        default="none",
        help="Loop mitigation strategy",
    )
    # UDP base port (10001), launch mode (process/thread) aur local bind host (127.0.0.1).
    parser.add_argument("--base-port", type=int, default=10001, help="Base UDP port for router assignments")
    parser.add_argument("--mode", choices=["process", "thread"], default="process", help="Launch mode")
    parser.add_argument("--host", default="127.0.0.1", help="Host address to bind")
    # Triggered updates disable/rate-limit karne aur synthetic packet loss/delay test karne ke flags.
    parser.add_argument("--no-triggered-updates", action="store_true", help="Disable triggered updates")
    parser.add_argument("--min-triggered-interval", type=float, default=0.0, help="Rate limit (s) for triggered updates")
    parser.add_argument("--packet-loss", type=float, default=0.0, help="Synthetic incoming packet loss probability (0.0-1.0)")
    parser.add_argument("--packet-delay-ms", type=float, default=0.0, help="Synthetic incoming packet delay in ms")
    return parser.parse_args()


# Jab terminal se `python -m dv_routing.launcher` chalaya jaye to yeh main() entry point execute hota hai.
def main() -> None:
    # Windows multiprocessing support ke liye freeze_support() zaroori hota hai; phir CLI args parhte hain.
    multiprocessing.freeze_support()
    args = parse_args()

    # Parsed CLI options ke sath poora multi-process router network launch kar dete hain.
    controller = launch_network(
        topology_file=args.topology,
        interval=args.interval,
        mitigation=args.mitigation,
        base_port=args.base_port,
        mode=args.mode,
        host=args.host,
        triggered_updates=not args.no_triggered_updates,
        min_triggered_interval=args.min_triggered_interval,
        packet_loss_prob=args.packet_loss,
        packet_delay_ms=args.packet_delay_ms,
    )

    # Console par har router ka naam aur uska assigned host:port print karte hain (viva demo ke liye clear output).
    print(f"Launched {len(controller.router_ports)} routers from {args.topology} (mitigation={args.mitigation}):")
    for r, port in sorted(controller.router_ports.items()):
        print(f"  Router {r} -> {args.host}:{port}")

    # Foreground mein wait karte rehte hain jab tak user Ctrl+C press na kare ya routers band na ho jayein.
    print("Network is running. Press Ctrl+C to terminate all router processes.")

    try:
        while controller.is_running():
            time.sleep(0.5)
    except (KeyboardInterrupt, SystemExit):
        pass
    # Exit hote waqt hamesha controller.stop() chala kar sab child processes clean kar dete hain.
    finally:
        controller.stop()
        print("All router processes stopped.")


# Sirf direct script execution par main() chalega, import hone par nahi.
if __name__ == "__main__":
    main()
