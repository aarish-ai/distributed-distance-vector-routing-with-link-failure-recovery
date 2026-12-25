#!/usr/bin/env python3
"""Hybrid CLI Controller for Distributed Distance-Vector Routing.

Supports report-compliant subcommands (send, link-fail, link-restore,
link-cost, show path, tables) and an interactive REPL mode.
"""

# ---------------------------------------------------------------------------
# IS FILE KA ROMAN URDU OVERVIEW (cli.py - Viva Guide)
# ---------------------------------------------------------------------------
# YEH FILE KYA HAI?
#   Yeh pure Distributed Distance-Vector (DV) Routing project ka main Command-Line
#   Interface (CLI) aur "remote control" hai. Isay 2 tareeqon se chalaya ja sakta hai:
#     1. One-shot subcommands (pehle se chal rahe UDP routers ko control karne ke liye):
#          python cli.py send --src A --dst F
#          python cli.py link-fail --endpoint1 A --endpoint2 B
#          python cli.py link-restore ...   /   python cli.py link-cost ...
#          python cli.py show path A F      /   python cli.py tables
#     2. Interactive REPL mode (`python cli.py` ya `python cli.py interactive`):
#        Yeh khud poora network (process mode ya sim mode) launch karta hai aur aik
#        `dv>` prompt deta hai jahan aap live commands (`fail A-B`, `tables`, `path A F`,
#        `send A F`, `wait`, `sh on/off`, `pr on/off`) type kar sakte hain.
#
# CLI ROUTERS SE KAISE BAAT KARTA HAI?
#   Har router apna alag UDP port sunta hai (base_port + letter offset: A=10001, B=10002...).
#   Yeh CLI chhoti JSON datagrams (e.g. QUERY_TABLE, DROP_LINK, RESTORE_LINK, SET_COST, DATA)
#   UDP socket ke zariye routers ko bhejta hai aur replies receive kar ke tables ya path dikhata hai.
# ---------------------------------------------------------------------------
from __future__ import annotations

# CLI parsing (argparse), JSON serialization, UDP networking (socket), aur path/time utilities import karte hain.
import argparse
import json
from pathlib import Path
import socket
import sys
import time
from typing import Dict, Optional, Tuple

# Project root folder ko sys.path ke shuru mein dalte hain taake dv_routing package har jagah se import ho sake.
ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

# Data packet forwarding, multi-process launcher, in-process Network simulator, INF constant, topology loader,
# aur UDP message type labels (CONTROL aur DATA) import karte hain.
from dv_routing.forwarding import DataPacket, forward_data_packet  # noqa: E402
from dv_routing.launcher import NetworkLauncherController, launch_network  # noqa: E402
from dv_routing.network import Network  # noqa: E402
from dv_routing.router import INF  # noqa: E402
from dv_routing.topology import Topology, load_topology  # noqa: E402
from dv_routing.udp_transport import MSG_TYPE_CONTROL, MSG_TYPE_DATA  # noqa: E402


# Fire-and-forget UDP helper: JSON payload ko encode kar ke target router ke (host, port) par bhejta hai.
def send_udp(host: str, port: int, payload: dict) -> None:
    """Sends a JSON datagram to (host, port)."""
    # Naya IPv4 UDP socket banate hain; Windows par ICMP Port Unreachable error suppress karne ke liye SIO_UDP_CONNRESET band karte hain.
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except Exception:
            pass
    # Dict ko UTF-8 JSON bytes mein convert kar ke UDP datagram bhejte hain aur aakhir mein socket zaroor close karte hain.
    try:
        data = json.dumps(payload).encode("utf-8")
        sock.sendto(data, (host, port))
    finally:
        sock.close()


# Aik specific router ko UDP par QUERY_TABLE bhej kar uska current routing table snapshot mangwata hai (with retries).
def query_table_udp(host: str, port: int, router: str = "", timeout: float = 0.5, retries: int = 2) -> Optional[dict]:
    """Queries routing table snapshot from router at (host, port) via UDP."""
    # UDP socket banate hain aur Windows par SIO_UDP_CONNRESET off karte hain taake empty port par crash na ho.
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except Exception:
            pass
    # QUERY_TABLE control request JSON format mein tayar karte hain.
    req = json.dumps({"type": MSG_TYPE_CONTROL, "action": "QUERY_TABLE"}).encode("utf-8")
    try:
        # UDP unreliable hota hai, is liye packet loss ki surat mein `retries` dafa koshish karte hain.
        for _ in range(retries):
            try:
                sock.sendto(req, (host, port))
            except Exception:
                continue
            # Har attempt ke liye timeout deadline set kar ke TABLE_RESPONSE ka intezar karte hain.
            deadline = time.time() + timeout
            while time.time() < deadline:
                rem = max(0.01, deadline - time.time())
                sock.settimeout(rem)
                # UDP reply receive karte hain; timeout ya connection error aaye to agle retry par jate hain.
                try:
                    data, _ = sock.recvfrom(65535)
                except (socket.timeout, TimeoutError):
                    break
                except (ConnectionResetError, ConnectionRefusedError, OSError):
                    break
                # Received bytes ko JSON dict mein decode karte hain; corrupt packet ho to ignore kar dete hain.
                try:
                    msg = json.loads(data.decode("utf-8"))
                except Exception:
                    continue
                # Sirf TABLE_RESPONSE accept karte hain aur agar specific router manga ho to uska naam verify kar ke table return karte hain.
                if msg.get("type") == "TABLE_RESPONSE":
                    if router and msg.get("router") and msg.get("router") != router:
                        continue
                    return msg.get("table")
        # Agar saare retries fail ho jayein to None return karte hain (router jawab nahi de raha).
        return None
    finally:
        sock.close()


# Yeh function default UDP ports base_port..base_port+count-1 par QUERY_TABLE bhej kar zinda routers ko auto-discover karta hai.
def discover_routers(
    host: str = "127.0.0.1",
    base_port: int = 10001,
    count: int = 26,
    timeout: float = 0.4,
) -> Tuple[Dict[str, dict], Dict[str, int]]:
    """Probes ports base_port..base_port+count-1 for active routers."""
    # Aik hi UDP socket se saare candidate ports probe karne ke liye socket setup karte hain.
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except Exception:
            pass
    # Har possible router port (A..Z ke liye 26 ports) par QUERY_TABLE broadcast-style bhejte hain.
    req = json.dumps({"type": MSG_TYPE_CONTROL, "action": "QUERY_TABLE"}).encode("utf-8")
    for p in range(base_port, base_port + count):
        try:
            sock.sendto(req, (host, p))
        except Exception:
            pass

    # Jawab dene wale sab routers ki tables aur unke asal UDP ports store karne ke liye dictionaries banate hain.
    tables: Dict[str, dict] = {}
    ports: Dict[str, int] = {}
    deadline = time.time() + timeout
    # Timeout window ke andar jitne bhi TABLE_RESPONSE packets aate hain unhein collect karte hain.
    while time.time() < deadline:
        rem = max(0.01, deadline - time.time())
        sock.settimeout(rem)
        try:
            data, addr = sock.recvfrom(65535)
        except (socket.timeout, TimeoutError):
            break
        # Khali ports se aane wale ConnectionReset/Refused errors ko ignore kar ke sunna jari rakhte hain.
        except (ConnectionResetError, ConnectionRefusedError):
            continue
        except OSError:
            break
        # JSON decode kar ke router ka naam, table, aur sender UDP port save kar lete hain.
        try:
            msg = json.loads(data.decode("utf-8"))
        except Exception:
            continue
        if msg.get("type") == "TABLE_RESPONSE":
            r = msg.get("router")
            if r:
                tables[r] = msg.get("table", {})
                ports[r] = addr[1]
    # Discovery mukammal hone par socket close kar ke tables aur ports_map dono return kar dete hain.
    sock.close()
    return tables, ports


# Router ke naam (e.g. 'A', 'B') se uska UDP port nikalta hai: pehle discovered map check karta hai, warna alphabet offset use karta hai.
def resolve_router_port(router: str, base_port: int = 10001, ports_map: Optional[Dict[str, int]] = None) -> int:
    """Resolves UDP port for router name using discovered mapping or offset."""
    if ports_map and router in ports_map:
        return ports_map[router]
    # Single letter router name ho to base_port + (letter - 'A') calculate karte hain (A=10001, B=10002...).
    if len(router) == 1 and router.isalpha():
        return base_port + (ord(router.upper()) - ord("A"))
    return base_port


# Serialized route cost (None, "INF", ya numeric string) ko clean integer mein badalta hai taake comparison asan ho.
def _parse_cost(cost: object) -> int:
    """Normalizes serialized route costs (int or 'INF') into an integer metric."""
    if cost is None:
        return INF
    if isinstance(cost, str):
        if cost.strip().upper() == "INF":
            return INF
        return int(cost)
    return int(cost)


# Aik router ki routing table dict ko neat, aligned ASCII columns mein format karta hai (`tables` command ke liye).
def format_table_dict(router_name: str, table_dict: dict) -> str:
    """Formats a single router's table dictionary into pretty ASCII lines."""
    # Router header aur Dest / NextHop / Cost ke aligned column titles banate hain.
    lines = [f"Router {router_name}"]
    lines.append(f"  {'Dest':<8} {'NextHop':<10} {'Cost':<6}")
    lines.append(f"  {'----':<8} {'-------':<10} {'----':<6}")
    # Har destination ke liye sorted row add karte hain aur INF ya zyada cost ko "INF" text dikhate hain.
    for dest, entry in sorted(table_dict.items()):
        hop = entry.get("next_hop") or "-"
        cost_val = _parse_cost(entry.get("cost"))
        cost_str = "INF" if cost_val >= INF else str(cost_val)
        lines.append(f"  {dest:<8} {hop:<10} {cost_str:<6}")
    return "\n".join(lines)


# UDP process mode mein `show path <src> <dst>` ke liye hop-by-hop route trace karta hai (bilkul traceroute ki tarah).
def trace_path(
    src: str,
    dst: str,
    base_port: int = 10001,
    host: str = "127.0.0.1",
    ports_map: Optional[Dict[str, int]] = None,
) -> str:
    """Traces hop-by-hop route path from src to dst by querying router tables."""
    # Router names uppercase karte hain; agar source aur destination same hon to cost 0 return kar dete hain.
    src = src.upper()
    dst = dst.upper()
    if src == dst:
        return f"Path: {src} (cost=0) | Total cost: 0"

    # Pehle sab active routers ki tables aur ports aik hi batch mein UDP discovery se fetch kar lete hain.
    discovered_tables, discovered_ports = discover_routers(host=host, base_port=base_port)
    if ports_map is None:
        ports_map = discovered_ports

    # Path walk ke liye current router, visited set (loop detection ke liye), cumulative cost, aur hop limit set karte hain.
    curr = src
    visited = {curr}
    cumulative_cost = 0
    segments = [curr]
    max_hops = 16

    # Source se destination tak max 16 hops chal kar har router ke next_hop ko follow karte hain.
    for _ in range(max_hops):
        port = resolve_router_port(curr, base_port, ports_map)
        tbl = discovered_tables.get(curr)
        # Agar is router ka table cache mein nahi tha to directly UDP query kar ke mangwate hain.
        if tbl is None:
            tbl = query_table_udp(host, port, curr, timeout=0.5)
            if tbl is not None:
                discovered_tables[curr] = tbl

        # Agar router bilkul respond na kare to error report kar dete hain.
        if tbl is None:
            return f"Error: Router {curr} did not respond at {host}:{port}."

        # Current router ke table mein destination ki entry check karte hain; missing ya INF ho to unreachable report karte hain.
        dest_entry = tbl.get(dst)
        if not dest_entry:
            return f"Path: {' -> '.join(segments)} | Destination {dst} unreachable from {curr} (not in table)"

        next_hop = dest_entry.get("next_hop")
        dest_cost = _parse_cost(dest_entry.get("cost", INF))
        if next_hop is None or dest_cost >= INF:
            return f"Path: {' -> '.join(segments)} | Destination {dst} unreachable from {curr} (cost=INF)"

        # Current router se next_hop tak ka direct link cost nikalte hain (fallback 1) aur cumulative cost mein jorte hain.
        next_hop_entry = tbl.get(next_hop)
        nh_cost = _parse_cost(next_hop_entry.get("cost")) if next_hop_entry else INF
        if next_hop_entry and nh_cost < INF:
            link_cost = nh_cost
        else:
            link_cost = 1

        cumulative_cost += link_cost
        segments.append(f"{next_hop} (cost={cumulative_cost})")

        # Agar next_hop hi destination hai to poora path aur total cost return kar dete hain.
        if next_hop == dst:
            return f"Path: {' -> '.join(segments)} | Total cost: {cumulative_cost}"

        # Agar next_hop pehle visit ho chuka hai to routing loop detect ho gaya — foran report karte hain.
        if next_hop in visited:
            return f"Path: {' -> '.join(segments)} | Routing loop detected at {next_hop}"

        visited.add(next_hop)
        curr = next_hop

    # 16 hops ke baad bhi destination na mile to hop limit exceeded report karte hain.
    return f"Path: {' -> '.join(segments)} | Hop limit exceeded ({max_hops} hops)"


# In-process simulation mode ke liye `show path <src> <dst>` — UDP ke bajaye seedha memory se router tables parh kar path trace karta hai.
def trace_path_sim(net: Network, src: str, dst: str) -> str:
    """Traces hop-by-hop route path from src to dst in simulation mode."""
    # Router names validate karte hain aur same src/dst ka trivial case handle karte hain.
    src = src.upper()
    dst = dst.upper()
    if src not in net.routers or dst not in net.routers:
        return f"Error: Unknown routers {src} or {dst}"
    if src == dst:
        return f"Path: {src} (cost=0) | Total cost: 0"

    # Hop-by-hop walk ke liye tracking variables (visited loop check, cumulative cost, max 16 hops) initialize karte hain.
    curr = src
    visited = {curr}
    cumulative_cost = 0
    segments = [curr]
    max_hops = 16

    # Har hop par simulated router ka table dekh kar agle neighbour par move karte hain.
    for _ in range(max_hops):
        tbl = net.routers[curr].table
        entry = tbl.get(dst)
        if not entry or not entry.is_reachable():
            return f"Path: {' -> '.join(segments)} | Destination {dst} unreachable from {curr} (cost=INF)"
        # Next hop ka direct link cost add kar ke segment record karte hain.
        next_hop = entry.next_hop
        link_entry = tbl.get(next_hop)
        link_cost = link_entry.cost if link_entry and link_entry.is_reachable() else 1
        cumulative_cost += link_cost
        segments.append(f"{next_hop} (cost={cumulative_cost})")
        # Destination milne par success, ya repeated node aane par routing loop report karte hain.
        if next_hop == dst:
            return f"Path: {' -> '.join(segments)} | Total cost: {cumulative_cost}"
        if next_hop in visited:
            return f"Path: {' -> '.join(segments)} | Routing loop detected at {next_hop}"
        visited.add(next_hop)
        curr = next_hop

    return f"Path: {' -> '.join(segments)} | Hop limit exceeded ({max_hops} hops)"


# Interactive REPL mein user ke likhe hue link format ('A-B' ya 'A - B') ko clean tuple ('A', 'B') mein todta hai.
def parse_link(token: str) -> Tuple[str, str]:
    """Parses link format 'A-B' or 'A - B' into tuple ('A', 'B')."""
    token = token.replace(" ", "")
    if "-" not in token:
        raise ValueError("Link must look like A-B")
    a, b = token.split("-", 1)
    return a.strip().upper(), b.strip().upper()


# Topology file ko current folder, project root, ya `topologies/` directory mein dhoondh kar uska sahi Path return karta hai.
def resolve_topology_path(topo_str: str) -> Path:
    """Resolves topology file path against CWD or package topologies directory."""
    p = Path(topo_str)
    if p.is_file():
        return p
    # Agar direct path par na mile to project root aur phir `topologies/` folder check karte hain.
    p_root = ROOT / topo_str
    if p_root.is_file():
        return p_root
    p_topos = ROOT / "topologies" / topo_str
    if p_topos.is_file():
        return p_topos
    return p


# Interactive REPL (`dv>`) mein available saari commands ki list screen par print karta hai.
def print_help() -> None:
    print(
        """
Commands
--------
  tables              Print all routing tables
  send <src> <dst> [payload]
                      Send DATA packet from src to dst
  show path <src> <dst>
                      Show hop-by-hop path from src to dst
  path <src> <dst>    Shortcut for show path
  fail A-B            Fail link between A and B
  restore A-B         Restore a previously failed link
  cost A-B <cost>     Change link cost between A and B
  wait                Wait until tables converge
  sh on|off           Toggle split horizon (sim mode)
  pr on|off           Toggle poison reverse (sim mode)
  status              Show config + live/down links
  topo                Show topology summary
  help                Show this help
  quit                Stop simulation and exit
"""
    )


# One-shot `python cli.py send`: running source router ko UDP par DATA packet inject karta hai taake wo dst tak forward ho.
def cmd_send(args: argparse.Namespace) -> None:
    # Source/destination normalize kar ke active routers discover karte hain aur source router ka UDP port nikalte hain.
    src = args.src.upper()
    dst = args.dst.upper()
    _, ports_map = discover_routers(base_port=args.base_port, timeout=0.25)
    port = resolve_router_port(src, args.base_port, ports_map)
    if ports_map and src not in ports_map:
        print(f"Warning: Router {src} not found among active routers {sorted(ports_map.keys())}.")
    # Unique packet_id aur hop_limit (TTL) ke sath DATA packet payload banate hain.
    pkt_dict = {
        "src": src,
        "dst": dst,
        "packet_id": f"pkt-{src}-{int(time.time()*1000)}",
        "hop_limit": args.hop_limit,
        "payload": args.payload,
        "hops": [],
    }
    # Packet ko MSG_TYPE_DATA envelope mein wrap kar ke source router ke UDP port par send karte hain.
    msg = {
        "type": MSG_TYPE_DATA,
        "sender": "CONTROLLER",
        "packet": pkt_dict,
        **pkt_dict,
    }
    send_udp("127.0.0.1", port, msg)
    print(f"Sent DATA packet {pkt_dict['packet_id']} from {src} to {dst}: \"{args.payload}\" (hop_limit={args.hop_limit})")


# One-shot `python cli.py link-fail`: dono endpoint routers ko DROP_LINK UDP command bhej kar cable cut simulate karta hai.
def cmd_link_fail(args: argparse.Namespace) -> None:
    ep1 = args.endpoint1.upper()
    ep2 = args.endpoint2.upper()
    # Active routers ke ports discover kar ke dono endpoints ke UDP ports resolve karte hain.
    _, ports_map = discover_routers(base_port=args.base_port, timeout=0.25)
    port1 = resolve_router_port(ep1, args.base_port, ports_map)
    port2 = resolve_router_port(ep2, args.base_port, ports_map)
    # Har router sirf apne local links janta hai, is liye dono ends ko DROP_LINK control message bhejte hain.
    msg1 = {"type": MSG_TYPE_CONTROL, "action": "DROP_LINK", "neighbor": ep2, "target": ep2, "endpoint": ep2}
    msg2 = {"type": MSG_TYPE_CONTROL, "action": "DROP_LINK", "neighbor": ep1, "target": ep1, "endpoint": ep1}
    send_udp("127.0.0.1", port1, msg1)
    send_udp("127.0.0.1", port2, msg2)
    print(f"Link {ep1}-{ep2} failed (DROP_LINK sent to both endpoints).")


# One-shot `python cli.py link-restore`: dono endpoint routers ko RESTORE_LINK bhej kar failed link ko wapas zinda karta hai.
def cmd_link_restore(args: argparse.Namespace) -> None:
    ep1 = args.endpoint1.upper()
    ep2 = args.endpoint2.upper()
    # Dono endpoints ke UDP ports resolve kar ke RESTORE_LINK control messages tayar aur send karte hain.
    _, ports_map = discover_routers(base_port=args.base_port, timeout=0.25)
    port1 = resolve_router_port(ep1, args.base_port, ports_map)
    port2 = resolve_router_port(ep2, args.base_port, ports_map)
    msg1 = {"type": MSG_TYPE_CONTROL, "action": "RESTORE_LINK", "neighbor": ep2, "target": ep2, "endpoint": ep2}
    msg2 = {"type": MSG_TYPE_CONTROL, "action": "RESTORE_LINK", "neighbor": ep1, "target": ep1, "endpoint": ep1}
    send_udp("127.0.0.1", port1, msg1)
    send_udp("127.0.0.1", port2, msg2)
    print(f"Link {ep1}-{ep2} restored (RESTORE_LINK sent to both endpoints).")


# One-shot `python cli.py link-cost`: runtime par kisi link ki cost badalta hai (dono endpoints ko SET_COST bhej kar).
def cmd_link_cost(args: argparse.Namespace) -> None:
    ep1 = args.endpoint1.upper()
    ep2 = args.endpoint2.upper()
    # Ports resolve kar ke dono ends ko naye cost ke sath SET_COST control message bhejte hain taake DV re-converge ho.
    _, ports_map = discover_routers(base_port=args.base_port, timeout=0.25)
    port1 = resolve_router_port(ep1, args.base_port, ports_map)
    port2 = resolve_router_port(ep2, args.base_port, ports_map)
    msg1 = {"type": MSG_TYPE_CONTROL, "action": "SET_COST", "neighbor": ep2, "target": ep2, "endpoint": ep2, "cost": args.cost}
    msg2 = {"type": MSG_TYPE_CONTROL, "action": "SET_COST", "neighbor": ep1, "target": ep1, "endpoint": ep1, "cost": args.cost}
    send_udp("127.0.0.1", port1, msg1)
    send_udp("127.0.0.1", port2, msg2)
    print(f"Link {ep1}-{ep2} cost set to {args.cost} (SET_COST sent to both endpoints).")


# One-shot `python cli.py show path <src> <dst>`: UDP tables query kar ke hop-by-hop path print karta hai.
def cmd_show(args: argparse.Namespace) -> None:
    if getattr(args, "show_command", None) == "path":
        print(trace_path(args.src, args.dst, base_port=args.base_port))
    else:
        print("Usage: cli.py show path <src> <dst>")


# One-shot `python cli.py tables`: sab active UDP routers ko discover kar ke unke routing tables print karta hai.
def cmd_tables(args: argparse.Namespace) -> None:
    tables, _ = discover_routers(base_port=args.base_port)
    if not tables:
        print("No active routers found.")
        return
    # Alphabetical order mein sab routers ke formatted tables print karte hain.
    output = "\n\n".join(format_table_dict(r, tbl) for r, tbl in sorted(tables.items()))
    print(output)


# Interactive REPL (`python cli.py` ya `python cli.py interactive`): network launch kar ke live `dv>` shell chalata hai.
def cmd_interactive(args: argparse.Namespace) -> None:
    # Startup banner print karte hain aur topology file load kar ke uska summary dikhate hain.
    print("=" * 60)
    print("  Distributed Distance-Vector Routing Simulator")
    print("=" * 60)

    topo_path = resolve_topology_path(args.topology)
    topo = load_topology(topo_path)
    print()
    print(topo.summary())

    # CLI flags se launch mode (process ya sim), base UDP port, advertisement interval, aur loop mitigation read karte hain.
    mode = getattr(args, "mode", "process")
    base_port = getattr(args, "base_port", 10001)
    interval = getattr(args, "interval", 2.0)
    mitigation = getattr(args, "mitigation", "split-horizon")

    controller: Optional[NetworkLauncherController] = None
    net: Optional[Network] = None

    # PROCESS MODE: har router alag OS process + UDP socket par chalta hai; initial adverts ke baad tables print karte hain.
    if mode == "process":
        print(f"\nLaunching network in process mode (interval={interval}s, base_port={base_port}, mitigation={mitigation})...")
        controller = launch_network(
            topology_file=topo,
            interval=interval,
            mitigation=mitigation,
            base_port=base_port,
            mode="process",
        )
        print("Waiting for initial convergence...")
        time.sleep(min(max(interval * 2.0, 1.0), 3.0))
        tables = controller.query_all_tables(timeout=1.0)
        if tables:
            print("\n" + "\n\n".join(format_table_dict(r, tbl) for r, tbl in sorted(tables.items())))
    # SIM MODE: sab routers aik hi process ke andar threads mein chalte hain; convergence ke baad tables print karte hain.
    else:
        print(f"\nLaunching network in simulation mode (interval={interval}s, mitigation={mitigation})...")
        net = Network(
            topo,
            advertise_interval=interval,
            split_horizon=(mitigation in ("split-horizon", "poison-reverse")),
            poison_reverse=(mitigation == "poison-reverse"),
            log=lambda msg: print(msg) if msg.startswith("[") else None,
        )
        net.start()
        print("Waiting for initial convergence...")
        net.wait_until_converged(stable_for=1.0, timeout=20)
        print("\n" + "\n\n".join(net.routers[n].format_table() for n in sorted(net.routers)))

    # User ko available interactive commands dikhate hain aur REPL loop shuru karte hain.
    print_help()

    # try/finally ensure karta hai ke exit ya Ctrl+C par sab background router processes/threads cleanly stop hon.
    try:
        while True:
            # `dv>` prompt par user se command parhte hain; Ctrl+C ya EOF par loop gracefully khatam karte hain.
            try:
                raw = input("dv> ").strip()
            except (EOFError, KeyboardInterrupt):
                print()
                break
            if not raw:
                continue
            # Input line ko words mein split kar ke pehle word ko lowercase command name banate hain.
            parts = raw.split()
            cmd = parts[0].lower()

            # Inner try/except taake kisi command mein typo ya invalid input poora REPL crash na kare.
            try:
                if cmd in ("quit", "exit", "q"):
                    break
                elif cmd == "help":
                    print_help()
                # `tables`: sab routers ke current routing tables (UDP ya sim memory se) print karta hai.
                elif cmd == "tables":
                    if controller is not None:
                        tables = controller.query_all_tables(timeout=1.0)
                        if tables:
                            print("\n" + "\n\n".join(format_table_dict(r, tbl) for r, tbl in sorted(tables.items())))
                        else:
                            print("No response from routers.")
                    elif net is not None:
                        print("\n" + "\n\n".join(net.routers[n].format_table() for n in sorted(net.routers)))
                # `wait`: tab tak rukta hai jab tak sab routers ki tables stable (converged) na ho jayein.
                elif cmd == "wait":
                    if controller is not None:
                        # Process mode mein bar-bar UDP tables poll kar ke stability window verify karte hain.
                        stable_window = max(0.8, interval * 3.5)
                        deadline = time.monotonic() + max(25.0, interval * 8.0)
                        last_snap = None
                        stable_since: Optional[float] = None
                        tables = {}
                        while time.monotonic() < deadline:
                            tables = controller.query_all_tables(timeout=0.4)
                            snap = tuple(
                                (r, tuple(sorted((d, e.get("next_hop"), e.get("cost")) for d, e in tbl.items())))
                                for r, tbl in sorted(tables.items())
                            )
                            now_m = time.monotonic()
                            # Agar snapshot unchanged hai aur stable_window guzar gaya to convergence complete.
                            if snap == last_snap and tables:
                                if stable_since is not None and (now_m - stable_since) >= stable_window:
                                    break
                                if stable_since is None:
                                    stable_since = now_m
                            else:
                                last_snap = snap
                                stable_since = now_m
                            time.sleep(0.15)
                        print("Converged.")
                        if tables:
                            print("\n" + "\n\n".join(format_table_dict(r, tbl) for r, tbl in sorted(tables.items())))
                    elif net is not None:
                        # Sim mode mein built-in wait_until_converged() use karte hain.
                        ok = net.wait_until_converged(stable_for=1.0, timeout=25)
                        print("Converged." if ok else "Timed out.")
                        print("\n" + "\n\n".join(net.routers[n].format_table() for n in sorted(net.routers)))
                # `send <src> <dst> [payload]`: DATA packet ko src se dst tak forward karwata hai.
                elif cmd == "send" and len(parts) >= 3:
                    src = parts[1].upper()
                    dst = parts[2].upper()
                    payload = " ".join(parts[3:]) if len(parts) > 3 else "Test Payload"
                    if controller is not None:
                        pkt_id = controller.send_data(src, dst, payload)
                        print(f"Sent DATA packet {pkt_id} from {src} to {dst}: \"{payload}\"")
                    elif net is not None:
                        if src not in net.routers or dst not in net.routers:
                            print(f"Error: Unknown routers {src} or {dst}")
                        else:
                            # Sim mode mein DataPacket bana kar max 16 hops tak forward_data_packet() chalate hain.
                            pkt = DataPacket(src=src, dst=dst, packet_id=f"pkt-{src}-{int(time.time()*1000)}", hop_limit=16, payload=payload, hops=[])
                            curr = src
                            status = "DROPPED_UNREACHABLE"
                            for _ in range(16):
                                # Thread-safe table snapshot le kar agla forwarding decision nikalte hain.
                                with net.routers[curr]._lock:
                                    tbl_copy = dict(net.routers[curr].table)
                                res = forward_data_packet(pkt, current_router=curr, routing_table=tbl_copy)
                                status = res.status
                                if status != "FORWARD" or res.next_hop is None:
                                    break
                                curr = res.next_hop
                            print(f"DATA {status}: {' -> '.join(pkt.hops)} (payload=\"{payload}\")")
                # `show path <src> <dst>` ya shortcut `path <src> <dst>`: hop-by-hop route aur cumulative cost dikhata hai.
                elif (cmd == "show" and len(parts) >= 4 and parts[1].lower() == "path") or (cmd == "path" and len(parts) >= 3):
                    if cmd == "show":
                        src, dst = parts[2].upper(), parts[3].upper()
                    else:
                        src, dst = parts[1].upper(), parts[2].upper()
                    if controller is not None:
                        print(trace_path(src, dst, base_port=controller.base_port, ports_map=controller.router_ports))
                    elif net is not None:
                        print(trace_path_sim(net, src, dst))
                # `fail A-B`: link A-B ko down karta hai taake DV rerouting ya loop behavior test ho sake.
                elif cmd == "fail" and len(parts) >= 2:
                    a, b = parse_link(parts[1])
                    if controller is not None:
                        controller.fail_link(a, b)
                        print(f"Link {a}-{b} failed.")
                    elif net is not None:
                        net.fail_link(a, b)
                # `restore A-B`: pehle se fail kiye gaye link A-B ko wapas up karta hai.
                elif cmd == "restore" and len(parts) >= 2:
                    a, b = parse_link(parts[1])
                    if controller is not None:
                        controller.restore_link(a, b)
                        print(f"Link {a}-{b} restored.")
                    elif net is not None:
                        net.restore_link(a, b)
                # `cost A-B <n>`: link A-B ki metric cost runtime par change karta hai.
                elif cmd == "cost" and len(parts) >= 3:
                    a, b = parse_link(parts[1])
                    c = int(parts[2])
                    if controller is not None:
                        controller.set_link_cost(a, b, c)
                        print(f"Link {a}-{b} cost set to {c}.")
                    elif net is not None:
                        net.set_link_cost(a, b, c)
                        print(f"Link {a}-{b} cost set to {c}.")
                # `sh on|off`: sim mode mein Split Horizon ko live toggle karta hai (process mode mein startup par fixed hota hai).
                elif cmd == "sh" and len(parts) >= 2:
                    val = parts[1].lower() in ("on", "1", "true")
                    if controller is not None:
                        print(f"Split horizon in process mode configured at startup (SH={controller.split_horizon}).")
                    elif net is not None:
                        net.set_split_horizon(val)
                        print(f"Split horizon set to {val}.")
                # `pr on|off`: sim mode mein Poison Reverse ko live toggle karta hai.
                elif cmd == "pr" and len(parts) >= 2:
                    val = parts[1].lower() in ("on", "1", "true")
                    if controller is not None:
                        print(f"Poison reverse in process mode configured at startup (PR={controller.poison_reverse}).")
                    elif net is not None:
                        net.set_poison_reverse(val)
                        print(f"Poison reverse set to {val}.")
                # `status`: network ki live state (running routers, SH/PR flags, message count, down links) dikhata hai.
                elif cmd == "status":
                    if controller is not None:
                        tables = controller.query_all_tables(timeout=1.0)
                        print(f"mode=process  running={controller.is_running()}  routers={sorted(tables.keys())}")
                    elif net is not None:
                        snap = net.snapshot()
                        print(
                            f"running={snap['running']}  SH={snap['split_horizon']}  "
                            f"PR={snap['poison_reverse']}  msgs={snap['message_count']}"
                        )
                        print(f"down links: {snap['down_links'] or '(none)'}")
                # `topo`: current topology ke routers aur links ka summary dobara print karta hai.
                elif cmd == "topo":
                    print(topo.summary())
                else:
                    print("Unknown command. Type 'help'.")
            except Exception as exc:  # noqa: BLE001
                print(f"Error: {exc}")
    finally:
        # REPL band hote waqt process controller aur simulation threads dono ko safely terminate karte hain.
        if controller is not None:
            controller.stop()
        if net is not None:
            net.stop()
        print("Goodbye.")


# Argparse parser banata hai jismein saare subcommands (send, link-fail, link-restore, link-cost, show path, tables, interactive) register hote hain.
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Distributed Distance-Vector Routing Hybrid CLI Controller",
    )
    subparsers = parser.add_subparsers(dest="command", required=False)

    # `send` subcommand: DATA packet bhejne ke liye src, dst, payload, hop-limit, aur base-port options.
    p_send = subparsers.add_parser("send", help="Send DATA packet from src to dst")
    p_send.add_argument("--src", required=True, help="Source router name")
    p_send.add_argument("--dst", required=True, help="Destination router name")
    p_send.add_argument("--payload", default="Test Payload", help="Payload string")
    p_send.add_argument("--hop-limit", type=int, default=16, help="Hop limit")
    p_send.add_argument("--base-port", type=int, default=10001, help="Base UDP port")

    # `link-fail` subcommand: dono endpoints ke naam aur base-port leta hai.
    p_fail = subparsers.add_parser("link-fail", help="Simulate link failure")
    p_fail.add_argument("--endpoint1", required=True, help="First endpoint")
    p_fail.add_argument("--endpoint2", required=True, help="Second endpoint")
    p_fail.add_argument("--base-port", type=int, default=10001, help="Base UDP port")

    # `link-restore` subcommand: failed link ko wapas up karne ke liye endpoints aur base-port.
    p_restore = subparsers.add_parser("link-restore", help="Restore link")
    p_restore.add_argument("--endpoint1", required=True, help="First endpoint")
    p_restore.add_argument("--endpoint2", required=True, help="Second endpoint")
    p_restore.add_argument("--base-port", type=int, default=10001, help="Base UDP port")

    # `link-cost` subcommand: link endpoints ke sath naya integer --cost leta hai.
    p_cost = subparsers.add_parser("link-cost", help="Update link cost")
    p_cost.add_argument("--endpoint1", required=True, help="First endpoint")
    p_cost.add_argument("--endpoint2", required=True, help="Second endpoint")
    p_cost.add_argument("--cost", type=int, required=True, help="New link cost")
    p_cost.add_argument("--base-port", type=int, default=10001, help="Base UDP port")

    # `show` subcommand ke andar nested `path <src> <dst>` sub-subcommand register karte hain.
    p_show = subparsers.add_parser("show", help="Show network status or path")
    show_sub = p_show.add_subparsers(dest="show_command", required=False)
    p_show_path = show_sub.add_parser("path", help="Show hop-by-hop path")
    p_show_path.add_argument("src", help="Source router")
    p_show_path.add_argument("dst", help="Destination router")
    p_show_path.add_argument("--base-port", type=int, default=10001, help="Base UDP port")

    # `tables` subcommand: sab active routers ke tables print karne ke liye.
    p_tables = subparsers.add_parser("tables", help="Print all routing tables")
    p_tables.add_argument("--base-port", type=int, default=10001, help="Base UDP port")

    # `interactive` subcommand: REPL mode ke liye launch mode, topology, interval, base-port, aur mitigation options.
    p_inter = subparsers.add_parser("interactive", help="Start interactive REPL")
    p_inter.add_argument("--mode", choices=["process", "sim"], default="process", help="Launch mode")
    p_inter.add_argument("--topology", default="topologies/default.txt", help="Path to topology")
    p_inter.add_argument("--interval", type=float, default=2.0, help="Advertisement interval")
    p_inter.add_argument("--base-port", type=int, default=10001, help="Base UDP port")
    p_inter.add_argument("--mitigation", choices=["none", "split-horizon", "poison-reverse"], default="split-horizon", help="Loop mitigation mode")

    return parser


# Program entry point: CLI arguments parse kar ke sahi subcommand handler ko dispatch karta hai.
def main() -> None:
    parser = build_parser()
    # Agar user ne koi argument nahi diya (`python cli.py`) to by default interactive REPL chalate hain.
    if len(sys.argv) == 1:
        args = parser.parse_args(["interactive"])
    else:
        args = parser.parse_args()

    # Selected subcommand ke mutabiq mutaliqa handler function call karte hain.
    cmd = args.command
    if cmd == "send":
        cmd_send(args)
    elif cmd == "link-fail":
        cmd_link_fail(args)
    elif cmd == "link-restore":
        cmd_link_restore(args)
    elif cmd == "link-cost":
        cmd_link_cost(args)
    elif cmd == "show":
        cmd_show(args)
    elif cmd == "tables":
        cmd_tables(args)
    elif cmd == "interactive" or cmd is None:
        cmd_interactive(args)
    else:
        parser.print_help()


# Script ko directly run karne par hi main() chale, tests ke zariye import hone par nahi.
if __name__ == "__main__":
    main()
