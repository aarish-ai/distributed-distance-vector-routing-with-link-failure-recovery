#!/usr/bin/env python3
# ^ (Shebang is line 1.) The text below is the module docstring: it is shown by help().
"""Hybrid CLI Controller for Distributed Distance-Vector Routing.

Supports report-compliant subcommands (send, link-fail, link-restore,
link-cost, show path, tables) and an interactive REPL mode.
"""

# ---------------------------------------------------------------------------
# BEGINNER'S GUIDE TO THIS FILE (cli.py)
# ---------------------------------------------------------------------------
# WHAT IS THIS? The "remote control" / command-line interface (CLI) for the
# Distance-Vector (DV) routing project. A CLI is a program you drive by typing
# commands in a terminal instead of clicking buttons.
#
# DV ROUTING RECAP: every router keeps a table (destination -> next hop, cost) and
# periodically tells its neighbours its table ("advertisement"). Neighbours add the
# link cost and keep the cheapest route (Bellman-Ford). When the tables stop
# changing the network has CONVERGED. INF (16) means "unreachable".
# COUNT-TO-INFINITY: after a link failure two routers can keep feeding each other
# stale routes so the cost slowly climbs to INF. Split horizon (don't advertise a
# route back to where you learned it) and poison reverse (advertise it back as INF)
# prevent this. The benchmarks T1-T10 in demos/run_evaluation_suite.py measure
# convergence, failure recovery, these loops and the fixes.
#
# TWO WAYS TO USE IT:
#   1. One-shot subcommands that talk to ALREADY RUNNING routers over UDP:
#         python cli.py send --src A --dst F
#         python cli.py link-fail --endpoint1 A --endpoint2 B
#         python cli.py link-restore ...   python cli.py link-cost ...
#         python cli.py show path A F      python cli.py tables
#   2. `interactive` mode (a REPL = Read-Eval-Print Loop): it starts the network
#      itself and shows a `dv>` prompt where you type commands such as `fail A-B`.
#      Running `python cli.py` with no arguments does this by default.
#
# HOW THE CLI TALKS TO ROUTERS: each router is a separate program listening on a
# UDP port (base_port + letter index: A=10001, B=10002, ...). UDP = fast,
# connectionless "datagram" messages (no handshake, no delivery guarantee). We send
# small JSON messages (JSON = text format for dictionaries/lists), e.g.
# {"type": "CONTROL", "action": "DROP_LINK", ...} and routers reply with a table.
#
# ARGPARSE: Python's standard library for command lines. We describe the allowed
# subcommands/options (build_parser), argparse reads sys.argv (the words the user
# typed), checks them, converts types and returns an object `args` whose attributes
# are the values (e.g. args.src). Subcommands (like `git commit`) are made with
# add_subparsers. Free `--help` output comes with it.
# ---------------------------------------------------------------------------
from __future__ import annotations

# argparse: parses the command line (subcommands, options, --help).
import argparse
# json: converts Python dicts <-> text so they can travel in UDP packets.
import json
# Path: portable file-path objects.
from pathlib import Path
# socket: low-level networking; we use it to send/receive UDP datagrams.
import socket
# sys: gives sys.argv (typed words) and sys.path (where imports are searched).
import sys
# time: sleeping and measuring time.
import time
# Type hints only: they document types but do not change behaviour.
from typing import Dict, Optional, Tuple

# Folder containing this file = project root.
ROOT = Path(__file__).resolve().parent
# Put the project root first on the import path so `dv_routing` is found.
sys.path.insert(0, str(ROOT))

# DataPacket = a data packet object; forward_data_packet = decides the next hop for it.
from dv_routing.forwarding import DataPacket, forward_data_packet  # noqa: E402
# launch_network = starts all routers; NetworkLauncherController = handle to control them.
from dv_routing.launcher import NetworkLauncherController, launch_network  # noqa: E402
# Network = in-process (thread-based) simulation of all routers.
from dv_routing.network import Network  # noqa: E402
# INF = the cost meaning 'unreachable'.
from dv_routing.router import INF  # noqa: E402
# Topology = the graph of routers/links; load_topology reads it from a text file.
from dv_routing.topology import Topology, load_topology  # noqa: E402
# Message-type labels: CONTROL (management commands) and DATA (user packets).
from dv_routing.udp_transport import MSG_TYPE_CONTROL, MSG_TYPE_DATA  # noqa: E402


def send_udp(host: str, port: int, payload: dict) -> None:
    # Send one JSON message to a router over UDP (fire and forget).
    """Sends a JSON datagram to (host, port)."""
    # Create a UDP socket (AF_INET = IPv4, SOCK_DGRAM = datagram/UDP).
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # Windows-only quirk: by default Windows reports errors for UDP replies that never come...
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        # ...so we switch that off (the constant exists only on Windows).
        try:
            # Turn the behaviour off.
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except Exception:
            # Ignore if it is not supported; it is only an optimisation.
            pass
    try:
        # Turn the dict into JSON text, then into bytes (networks send bytes).
        data = json.dumps(payload).encode("utf-8")
        # Send the bytes to the router's (host, port).
        sock.sendto(data, (host, port))
    # Whatever happens, ...
    finally:
        # ...close the socket to free the resource.
        sock.close()


def query_table_udp(host: str, port: int, router: str = "", timeout: float = 0.5, retries: int = 2) -> Optional[dict]:
    # Ask one router for its routing table; returns the table dict or None if no reply.
    """Queries routing table snapshot from router at (host, port) via UDP."""
    # New UDP socket.
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # Same Windows-only fix as above.
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except Exception:
            pass
    # Pre-built request: a CONTROL message with action QUERY_TABLE ('send me your table').
    req = json.dumps({"type": MSG_TYPE_CONTROL, "action": "QUERY_TABLE"}).encode("utf-8")
    # try/finally ensures the socket is always closed.
    try:
        # UDP can lose packets, so try the request up to `retries` times.
        for _ in range(retries):
            # Send the request...
            try:
                sock.sendto(req, (host, port))
            # ...if sending fails, just try again.
            except Exception:
                continue
            # Stop waiting after `timeout` seconds.
            deadline = time.time() + timeout
            # Keep reading replies until the deadline.
            while time.time() < deadline:
                # Time left before the deadline (at least 0.01 s).
                rem = max(0.01, deadline - time.time())
                # Make recvfrom wait at most that long.
                sock.settimeout(rem)
                # Wait for a datagram.
                try:
                    # Receive up to 65535 bytes (max UDP size) and ignore the sender address.
                    data, _ = sock.recvfrom(65535)
                # No reply in time: stop this attempt.
                except (socket.timeout, TimeoutError):
                    break
                # Network error (e.g. nobody listening): stop this attempt.
                except (ConnectionResetError, ConnectionRefusedError, OSError):
                    break
                # Try to decode the reply as JSON...
                try:
                    # ...bytes -> text -> dict.
                    msg = json.loads(data.decode("utf-8"))
                except Exception:
                    # Garbage packet: ignore it and keep waiting.
                    continue
                # Only TABLE_RESPONSE messages are the answers we want.
                if msg.get("type") == "TABLE_RESPONSE":
                    # If a specific router was requested, skip replies from other routers.
                    if router and msg.get("router") and msg.get("router") != router:
                        # Not the router we asked for.
                        continue
                    # Found it: return its table.
                    return msg.get("table")
        # All attempts failed: no table.
        return None
    finally:
        sock.close()


def discover_routers(
    # Find which routers are alive by probing their ports.
    host: str = "127.0.0.1",
    base_port: int = 10001,
    count: int = 26,
    timeout: float = 0.4,
) -> Tuple[Dict[str, dict], Dict[str, int]]:
    """Probes ports base_port..base_port+count-1 for active routers."""
    # A single UDP socket is used to probe all ports.
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # Windows-only fix for UDP error reporting.
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except Exception:
            pass
    # Pre-built QUERY_TABLE request.
    req = json.dumps({"type": MSG_TYPE_CONTROL, "action": "QUERY_TABLE"}).encode("utf-8")
    # Go through every possible router port: base_port .. base_port+count-1.
    for p in range(base_port, base_port + count):
        # Send the request to that port...
        try:
            sock.sendto(req, (host, p))
        # ...ignore errors (e.g. nobody there).
        except Exception:
            pass

    # Collected tables: router name -> its table.
    tables: Dict[str, dict] = {}
    # Collected ports: router name -> UDP port.
    ports: Dict[str, int] = {}
    # Wait for replies for `timeout` seconds.
    deadline = time.time() + timeout
    # Read replies until the deadline.
    while time.time() < deadline:
        # Time left until the deadline.
        rem = max(0.01, deadline - time.time())
        # Limit how long recvfrom blocks.
        sock.settimeout(rem)
        # Wait for one reply.
        try:
            # data = bytes received; addr = (host, port) of the sender.
            data, addr = sock.recvfrom(65535)
        # Nothing more arrived in time: done listening.
        except (socket.timeout, TimeoutError):
            break
        # Connection reset errors on UDP just mean a port was empty: keep listening.
        except (ConnectionResetError, ConnectionRefusedError):
            continue
        # Any other OS error: stop listening.
        except OSError:
            break
        # Decode JSON reply...
        try:
            msg = json.loads(data.decode("utf-8"))
        # ...skip garbage.
        except Exception:
            continue
        # Is it a table answer?
        if msg.get("type") == "TABLE_RESPONSE":
            # Which router sent it?
            r = msg.get("router")
            # Only if the reply names a router...
            if r:
                # ...save its table...
                tables[r] = msg.get("table", {})
                # ...and the port it answered from.
                ports[r] = addr[1]
    # Release the socket.
    sock.close()
    # Return both dictionaries.
    return tables, ports


def resolve_router_port(router: str, base_port: int = 10001, ports_map: Optional[Dict[str, int]] = None) -> int:
    # Work out the UDP port of a router from its name.
    """Resolves UDP port for router name using discovered mapping or offset."""
    # If we discovered the real port, use that.
    if ports_map and router in ports_map:
        return ports_map[router]
    # Single letter A-Z: port = base + alphabet position (A=0, B=1, ...).
    if len(router) == 1 and router.isalpha():
        return base_port + (ord(router.upper()) - ord("A"))
    # Fallback: just use the base port.
    return base_port


def _parse_cost(cost: object) -> int:
    # Convert a stored cost (None / 'INF' / number as text) into an integer.
    """Normalizes serialized route costs (int or 'INF') into an integer metric."""
    # No cost recorded = unreachable.
    if cost is None:
        # So treat as INF.
        return INF
    # Costs may arrive as text.
    if isinstance(cost, str):
        # 'INF' (any case) means unreachable.
        if cost.strip().upper() == "INF":
            return INF
        # Otherwise a number written as text.
        return int(cost)
    # Already numeric.
    return int(cost)


def format_table_dict(router_name: str, table_dict: dict) -> str:
    # Turn a table dict into neat, aligned text for printing.
    """Formats a single router's table dictionary into pretty ASCII lines."""
    # First line: router name.
    lines = [f"Router {router_name}"]
    # Column headers; '<8' = left-align in 8 characters.
    lines.append(f"  {'Dest':<8} {'NextHop':<10} {'Cost':<6}")
    # Underline for the headers.
    lines.append(f"  {'----':<8} {'-------':<10} {'----':<6}")
    # One row per destination, alphabetically.
    for dest, entry in sorted(table_dict.items()):
        # Next hop = neighbour to forward to; '-' if none.
        hop = entry.get("next_hop") or "-"
        # Convert cost to int.
        cost_val = _parse_cost(entry.get("cost"))
        # Show 'INF' instead of the big number.
        cost_str = "INF" if cost_val >= INF else str(cost_val)
        # Append the formatted row.
        lines.append(f"  {dest:<8} {hop:<10} {cost_str:<6}")
    # Join all rows into a single string.
    return "\n".join(lines)


def trace_path(
    src: str,
    dst: str,
    base_port: int = 10001,
    host: str = "127.0.0.1",
    ports_map: Optional[Dict[str, int]] = None,
) -> str:
    # Follow the routing tables hop by hop from src to dst, like traceroute.
    """Traces hop-by-hop route path from src to dst by querying router tables."""
    # Normalise to upper case so 'a' == 'A'.
    src = src.upper()
    # Same for the destination.
    dst = dst.upper()
    # Path from a router to itself is trivial.
    if src == dst:
        # Cost 0, one node.
        return f"Path: {src} (cost=0) | Total cost: 0"

    # Ask all routers for their tables (one batch of UDP queries).
    discovered_tables, discovered_ports = discover_routers(host=host, base_port=base_port)
    # If the caller gave no port map, use the discovered one.
    if ports_map is None:
        # Use the discovered ports.
        ports_map = discovered_ports

    # Current router: start at the source.
    curr = src
    # Routers already visited (to detect loops).
    visited = {curr}
    # Running total of link costs.
    cumulative_cost = 0
    # Printable path pieces.
    segments = [curr]
    # Safety limit so a loop can't run forever.
    max_hops = 16

    # Walk up to max_hops hops.
    for _ in range(max_hops):
        # UDP port for the current router.
        port = resolve_router_port(curr, base_port, ports_map)
        # Table we already fetched for it, if any.
        tbl = discovered_tables.get(curr)
        # Not fetched yet...
        if tbl is None:
            # ...query that router directly.
            tbl = query_table_udp(host, port, curr, timeout=0.5)
            # If it answered...
            if tbl is not None:
                # ...cache the table.
                discovered_tables[curr] = tbl

        # Router never answered: report an error.
        if tbl is None:
            return f"Error: Router {curr} did not respond at {host}:{port}."

        # What does the current router know about the destination?
        dest_entry = tbl.get(dst)
        # No entry at all means the destination is unknown.
        if not dest_entry:
            # Report unreachable and the path so far.
            return f"Path: {' -> '.join(segments)} | Destination {dst} unreachable from {curr} (not in table)"

        # The neighbour to forward to.
        next_hop = dest_entry.get("next_hop")
        # The advertised total cost to the destination.
        dest_cost = _parse_cost(dest_entry.get("cost", INF))
        # No next hop or cost >= INF means unreachable.
        if next_hop is None or dest_cost >= INF:
            # Report unreachable.
            return f"Path: {' -> '.join(segments)} | Destination {dst} unreachable from {curr} (cost=INF)"

        # Direct link cost current->next_hop is read from the table entry for that neighbour.
        # Direct link cost from curr to next_hop
        # Table entry for the next hop router itself.
        next_hop_entry = tbl.get(next_hop)
        # Its cost (INF if unknown).
        nh_cost = _parse_cost(next_hop_entry.get("cost")) if next_hop_entry else INF
        # If the entry exists and is reachable...
        if next_hop_entry and nh_cost < INF:
            # ...use its cost as the link cost...
            link_cost = nh_cost
        # ...otherwise...
        else:
            # ...assume a link cost of 1.
            link_cost = 1

        # Add this hop's cost to the total.
        cumulative_cost += link_cost
        # Record next hop and running total in the path.
        segments.append(f"{next_hop} (cost={cumulative_cost})")

        # Reached the destination?
        if next_hop == dst:
            # Yes: print the whole path and total cost.
            return f"Path: {' -> '.join(segments)} | Total cost: {cumulative_cost}"

        # Next hop already visited = routing loop.
        if next_hop in visited:
            # Report the loop.
            return f"Path: {' -> '.join(segments)} | Routing loop detected at {next_hop}"

        # Mark it visited.
        visited.add(next_hop)
        # Move on to it.
        curr = next_hop

    # Too many hops: give up.
    return f"Path: {' -> '.join(segments)} | Hop limit exceeded ({max_hops} hops)"


def trace_path_sim(net: Network, src: str, dst: str) -> str:
    # Same as trace_path but reads tables directly from the in-process simulation.
    """Traces hop-by-hop route path from src to dst in simulation mode."""
    # Upper-case the names.
    src = src.upper()
    # Same for destination.
    dst = dst.upper()
    # Both routers must exist.
    if src not in net.routers or dst not in net.routers:
        # Otherwise report an error.
        return f"Error: Unknown routers {src} or {dst}"
    # Trivial path to itself.
    if src == dst:
        # Cost 0.
        return f"Path: {src} (cost=0) | Total cost: 0"

    # Start at the source.
    curr = src
    # Visited set for loop detection.
    visited = {curr}
    # Running cost.
    cumulative_cost = 0
    # Path pieces.
    segments = [curr]
    # Hop limit.
    max_hops = 16

    # Walk hop by hop.
    for _ in range(max_hops):
        # Current router's table (direct object access in simulation).
        tbl = net.routers[curr].table
        # Entry for the destination.
        entry = tbl.get(dst)
        # No entry, or entry unreachable...
        if not entry or not entry.is_reachable():
            # ...report unreachable.
            return f"Path: {' -> '.join(segments)} | Destination {dst} unreachable from {curr} (cost=INF)"
        # Neighbour to forward to.
        next_hop = entry.next_hop
        # Entry for that neighbour.
        link_entry = tbl.get(next_hop)
        # Link cost, or 1 if not available.
        link_cost = link_entry.cost if link_entry and link_entry.is_reachable() else 1
        # Add to total.
        cumulative_cost += link_cost
        # Record the hop.
        segments.append(f"{next_hop} (cost={cumulative_cost})")
        # Arrived?
        if next_hop == dst:
            # Print the full path.
            return f"Path: {' -> '.join(segments)} | Total cost: {cumulative_cost}"
        # Loop?
        if next_hop in visited:
            # Report loop.
            return f"Path: {' -> '.join(segments)} | Routing loop detected at {next_hop}"
        # Mark visited.
        visited.add(next_hop)
        # Move on.
        curr = next_hop

    # Hop limit reached.
    return f"Path: {' -> '.join(segments)} | Hop limit exceeded ({max_hops} hops)"


def parse_link(token: str) -> Tuple[str, str]:
    # Turn a text like 'A-B' or 'A - B' into the pair ('A', 'B').
    """Parses link format 'A-B' or 'A - B' into tuple ('A', 'B')."""
    # Remove all spaces.
    token = token.replace(" ", "")
    # Must contain a dash...
    if "-" not in token:
        # ...otherwise it's a user error.
        raise ValueError("Link must look like A-B")
    # Split at the first dash.
    a, b = token.split("-", 1)
    # Return both names upper-cased.
    return a.strip().upper(), b.strip().upper()


def resolve_topology_path(topo_str: str) -> Path:
    # Find the topology file: try several sensible locations.
    """Resolves topology file path against CWD or package topologies directory."""
    # As typed (relative to the current folder).
    p = Path(topo_str)
    # If it exists, use it.
    if p.is_file():
        # Return it.
        return p
    # Next try: relative to the project root.
    p_root = ROOT / topo_str
    # Found?
    if p_root.is_file():
        # Use it.
        return p_root
    # Next try: inside the project's topologies/ folder.
    p_topos = ROOT / "topologies" / topo_str
    # Found?
    if p_topos.is_file():
        # Use it.
        return p_topos
    # Fall back to the original path (the loader will complain if missing).
    return p


# Print the list of commands available in interactive mode (the text below is one string).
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


# `python cli.py send ...`: ask the source router to send a DATA packet to the destination.
def cmd_send(args: argparse.Namespace) -> None:
    # Source router name, upper-cased.
    src = args.src.upper()
    # Destination router name, upper-cased.
    dst = args.dst.upper()
    # Find which routers are running and on which ports (the `_` ignores the tables).
    _, ports_map = discover_routers(base_port=args.base_port, timeout=0.25)
    # UDP port of the source router.
    port = resolve_router_port(src, args.base_port, ports_map)
    # If routers were found but the source isn't one of them...
    if ports_map and src not in ports_map:
        # ...warn the user.
        print(f"Warning: Router {src} not found among active routers {sorted(ports_map.keys())}.")
    # Build the packet as a dictionary:
    pkt_dict = {
        # who sent it,
        "src": src,
        # where it's going,
        "dst": dst,
        # unique ID built from source and current time in milliseconds,
        "packet_id": f"pkt-{src}-{int(time.time()*1000)}",
        # hop limit (like TTL: dropped when it reaches 0, preventing endless loops),
        "hop_limit": args.hop_limit,
        # user's message text,
        "payload": args.payload,
        # list of routers visited (starts empty).
        "hops": [],
    }
    # Wrap the packet in a network message:
    msg = {
        # type DATA (a user packet, not a control command),
        "type": MSG_TYPE_DATA,
        # sent by the controller (us),
        "sender": "CONTROLLER",
        # the packet itself,
        "packet": pkt_dict,
        # plus the packet fields at top level too (**dict unpacks them) for compatibility.
        **pkt_dict,
    }
    # Deliver the message to the source router over UDP; it will forward it onward.
    send_udp("127.0.0.1", port, msg)
    # Tell the user what we sent.
    print(f"Sent DATA packet {pkt_dict['packet_id']} from {src} to {dst}: \"{args.payload}\" (hop_limit={args.hop_limit})")


# `python cli.py link-fail`: simulate a cable cut between two routers.
# Both ends must be told, because each router only knows its own links.
def cmd_link_fail(args: argparse.Namespace) -> None:
    # Names of the two routers at the ends of the link (upper-cased so 'a' == 'A').
    ep1 = args.endpoint1.upper()
    ep2 = args.endpoint2.upper()
    # Probe the UDP ports to learn which routers are running (the `_` discards the tables).
    _, ports_map = discover_routers(base_port=args.base_port, timeout=0.25)
    # UDP ports of the two endpoint routers.
    port1 = resolve_router_port(ep1, args.base_port, ports_map)
    port2 = resolve_router_port(ep2, args.base_port, ports_map)
    # Control message to router 1: 'drop your link to router 2'; msg2 is the mirror image.
    msg1 = {"type": MSG_TYPE_CONTROL, "action": "DROP_LINK", "neighbor": ep2, "target": ep2, "endpoint": ep2}
    msg2 = {"type": MSG_TYPE_CONTROL, "action": "DROP_LINK", "neighbor": ep1, "target": ep1, "endpoint": ep1}
    # Deliver each message (UDP datagram) to its router.
    send_udp("127.0.0.1", port1, msg1)
    send_udp("127.0.0.1", port2, msg2)
    # Tell the user what happened.
    print(f"Link {ep1}-{ep2} failed (DROP_LINK sent to both endpoints).")


# `python cli.py link-restore`: bring a failed link back up (same pattern as link-fail).
def cmd_link_restore(args: argparse.Namespace) -> None:
    # Names of the endpoints, upper-cased.
    ep1 = args.endpoint1.upper()
    ep2 = args.endpoint2.upper()
    # Find the running routers and ports.
    _, ports_map = discover_routers(base_port=args.base_port, timeout=0.25)
    # Ports of both endpoints.
    port1 = resolve_router_port(ep1, args.base_port, ports_map)
    port2 = resolve_router_port(ep2, args.base_port, ports_map)
    # RESTORE_LINK control messages, one for each end.
    msg1 = {"type": MSG_TYPE_CONTROL, "action": "RESTORE_LINK", "neighbor": ep2, "target": ep2, "endpoint": ep2}
    msg2 = {"type": MSG_TYPE_CONTROL, "action": "RESTORE_LINK", "neighbor": ep1, "target": ep1, "endpoint": ep1}
    # Send them.
    send_udp("127.0.0.1", port1, msg1)
    send_udp("127.0.0.1", port2, msg2)
    # Confirm to the user.
    print(f"Link {ep1}-{ep2} restored (RESTORE_LINK sent to both endpoints).")


# `python cli.py link-cost`: change a link's cost (metric) while the network runs;
# DV routing should then re-converge on the new cheapest paths.
def cmd_link_cost(args: argparse.Namespace) -> None:
    # Names of the endpoints, upper-cased.
    ep1 = args.endpoint1.upper()
    ep2 = args.endpoint2.upper()
    # Find the running routers and ports.
    _, ports_map = discover_routers(base_port=args.base_port, timeout=0.25)
    # Ports of both endpoints.
    port1 = resolve_router_port(ep1, args.base_port, ports_map)
    port2 = resolve_router_port(ep2, args.base_port, ports_map)
    # SET_COST control messages carrying the new cost (args.cost) to both ends.
    msg1 = {"type": MSG_TYPE_CONTROL, "action": "SET_COST", "neighbor": ep2, "target": ep2, "endpoint": ep2, "cost": args.cost}
    msg2 = {"type": MSG_TYPE_CONTROL, "action": "SET_COST", "neighbor": ep1, "target": ep1, "endpoint": ep1, "cost": args.cost}
    # Send them.
    send_udp("127.0.0.1", port1, msg1)
    send_udp("127.0.0.1", port2, msg2)
    # Confirm to the user.
    print(f"Link {ep1}-{ep2} cost set to {args.cost} (SET_COST sent to both endpoints).")


# `python cli.py show path SRC DST`: print the hop-by-hop path.
def cmd_show(args: argparse.Namespace) -> None:
    # getattr with a default avoids an error if show_command was never set.
    if getattr(args, "show_command", None) == "path":
        # Trace the path by querying router tables over UDP.
        print(trace_path(args.src, args.dst, base_port=args.base_port))
    # Any other `show` form is not supported.
    else:
        # Print usage help.
        print("Usage: cli.py show path <src> <dst>")


# `python cli.py tables`: print every running router's routing table.
def cmd_tables(args: argparse.Namespace) -> None:
    # Discover routers; keep the tables, discard the ports.
    tables, _ = discover_routers(base_port=args.base_port)
    # Nothing answered: no routers are running.
    if not tables:
        # Tell the user.
        print("No active routers found.")
        # Stop here.
        return
    # Format each router's table (alphabetical) and separate them with blank lines.
    output = "\n\n".join(format_table_dict(r, tbl) for r, tbl in sorted(tables.items()))
    # Show the result.
    print(output)


# `python cli.py interactive` (also the default): start the whole network and open a
# `dv>` prompt (REPL) where you can type commands.
def cmd_interactive(args: argparse.Namespace) -> None:
    # Banner.
    print("=" * 60)
    print("  Distributed Distance-Vector Routing Simulator")
    print("=" * 60)

    # Locate the topology file (the graph of routers and links).
    topo_path = resolve_topology_path(args.topology)
    # Parse it into a Topology object.
    topo = load_topology(topo_path)
    print()
    # Show the routers and links.
    print(topo.summary())

    # Read the options; getattr supplies a default if an option is missing.
    # mode: 'process' = each router is a real OS process talking over UDP; 'sim' = threads in this program.
    mode = getattr(args, "mode", "process")
    base_port = getattr(args, "base_port", 10001)
    # Seconds between periodic advertisements.
    interval = getattr(args, "interval", 2.0)
    # Loop prevention: none / split-horizon / poison-reverse.
    mitigation = getattr(args, "mitigation", "split-horizon")

    # Only one of these will be set, depending on the mode (None = not used).
    controller: Optional[NetworkLauncherController] = None
    # The in-process simulation handle (sim mode).
    net: Optional[Network] = None

    # PROCESS MODE: launch real router processes.
    if mode == "process":
        # Tell the user what is starting.
        print(f"\nLaunching network in process mode (interval={interval}s, base_port={base_port}, mitigation={mitigation})...")
        # Start all routers; the controller is our handle to query and control them.
        controller = launch_network(
            # Which topology to build.
            topology_file=topo,
            # Advertisement interval.
            interval=interval,
            # Loop-prevention setting.
            mitigation=mitigation,
            # First UDP port (router A); B uses the next, etc.
            base_port=base_port,
            # Run as separate processes.
            mode="process",
        )
        # Give routers time to exchange their first advertisements.
        print("Waiting for initial convergence...")
        # Wait about two intervals, but no less than 1 s and no more than 3 s.
        time.sleep(min(max(interval * 2.0, 1.0), 3.0))
        # Ask every router for its table over UDP.
        tables = controller.query_all_tables(timeout=1.0)
        # Print them if any router answered.
        if tables:
            # Pretty-print every table separated by blank lines.
            print("\n" + "\n\n".join(format_table_dict(r, tbl) for r, tbl in sorted(tables.items())))
    # SIMULATION MODE: all routers are threads inside this program.
    else:
        # Tell the user.
        print(f"\nLaunching network in simulation mode (interval={interval}s, mitigation={mitigation})...")
        # Create the simulated network.
        net = Network(
            # Topology to simulate.
            topo,
            # How often routers advertise.
            advertise_interval=interval,
            # Split horizon is on for both 'split-horizon' and 'poison-reverse'.
            split_horizon=(mitigation in ("split-horizon", "poison-reverse")),
            # Poison reverse only in its own mode.
            poison_reverse=(mitigation == "poison-reverse"),
            # Print only important log lines (those starting with '[') and ignore the rest.
            log=lambda msg: print(msg) if msg.startswith("[") else None,
        )
        # Start the router threads.
        net.start()
        # Waiting for the tables to stop changing (convergence).
        print("Waiting for initial convergence...")
        # Block until tables are unchanged for 1 s (max 20 s).
        net.wait_until_converged(stable_for=1.0, timeout=20)
        # Print each router's own table.
        print("\n" + "\n\n".join(net.routers[n].format_table() for n in sorted(net.routers)))

    # Show the list of available commands.
    print_help()

    # try/finally guarantees cleanup (stopping routers) even if the user quits abruptly.
    try:
        # The REPL loop: Read a command, Evaluate it, Print the result, repeat until quit.
        while True:
            # Inner try: handles Ctrl+C / Ctrl+D at the prompt.
            try:
                # Show the `dv>` prompt and read one line typed by the user.
                raw = input("dv> ").strip()
            # End-of-input (Ctrl+D / closed stdin) or Ctrl+C is treated as 'quit'.
            except (EOFError, KeyboardInterrupt):
                # Print a newline so the shell prompt starts on a fresh line.
                print()
                # Leave the loop.
                break
            # Empty line: just prompt again.
            if not raw:
                # Back to the prompt.
                continue
            # Split the line into words, e.g. 'fail A-B' -> ['fail', 'A-B'].
            parts = raw.split()
            # The first word is the command name (case-insensitive).
            cmd = parts[0].lower()

            # Wrap command execution so a typo or error is reported but does not crash the REPL.
            try:
                # quit / exit / q: leave the loop.
                if cmd in ("quit", "exit", "q"):
                    break
                # help: list the commands.
                elif cmd == "help":
                    print_help()
                # tables: print every router's routing table.
                elif cmd == "tables":
                    # Process mode: ask each router process over UDP.
                    if controller is not None:
                        # Collect tables.
                        tables = controller.query_all_tables(timeout=1.0)
                        # At least one router replied.
                        if tables:
                            # Print them.
                            print("\n" + "\n\n".join(format_table_dict(r, tbl) for r, tbl in sorted(tables.items())))
                        # No replies.
                        else:
                            # Tell the user.
                            print("No response from routers.")
                    # Sim mode: read the tables straight from memory.
                    elif net is not None:
                        # Print each router's own formatted table.
                        print("\n" + "\n\n".join(net.routers[n].format_table() for n in sorted(net.routers)))
                # wait: block until the network has converged (tables stop changing).
                elif cmd == "wait":
                    # Process mode: poll the routers repeatedly until the tables stay identical.
                    if controller is not None:
                        # Tables must stay unchanged this long (scaled by the interval) to count as converged.
                        stable_window = max(0.8, interval * 3.5)
                        # Give up waiting after this deadline.
                        deadline = time.monotonic() + max(25.0, interval * 8.0)
                        # Previous snapshot of all tables (to detect changes).
                        last_snap = None
                        # When the tables last became unchanged (None = not stable yet).
                        stable_since: Optional[float] = None
                        # Latest tables.
                        tables = {}
                        # Poll until the deadline.
                        while time.monotonic() < deadline:
                            # Fetch current tables from every router.
                            tables = controller.query_all_tables(timeout=0.4)
                            # Build a comparable 'photo' of all tables: (router, sorted (dest, next_hop, cost) entries).
                            snap = tuple(
                                (r, tuple(sorted((d, e.get("next_hop"), e.get("cost")) for d, e in tbl.items())))
                                for r, tbl in sorted(tables.items())
                            )
                            # Current time.
                            now_m = time.monotonic()
                            # Same photo as last time: nothing changed.
                            if snap == last_snap and tables:
                                # Unchanged long enough: converged, so stop polling.
                                if stable_since is not None and (now_m - stable_since) >= stable_window:
                                    break
                                # First unchanged observation: start the stability stopwatch.
                                if stable_since is None:
                                    stable_since = now_m
                            # Something changed: remember the new photo and restart the stopwatch.
                            else:
                                last_snap = snap
                                stable_since = now_m
                            # Pause briefly between polls.
                            time.sleep(0.15)
                        # Report the result (also printed if we merely timed out).
                        print("Converged.")
                        # Show the final tables.
                        if tables:
                            # Print them.
                            print("\n" + "\n\n".join(format_table_dict(r, tbl) for r, tbl in sorted(tables.items())))
                    # Sim mode: use the built-in convergence wait.
                    elif net is not None:
                        # Returns True if converged, False if it timed out.
                        ok = net.wait_until_converged(stable_for=1.0, timeout=25)
                        # Report the outcome.
                        print("Converged." if ok else "Timed out.")
                        # Show the tables.
                        print("\n" + "\n\n".join(net.routers[n].format_table() for n in sorted(net.routers)))
                # send SRC DST [payload]: send a DATA packet through the network.
                elif cmd == "send" and len(parts) >= 3:
                    # Source router (upper-cased).
                    src = parts[1].upper()
                    # Destination router.
                    dst = parts[2].upper()
                    # Everything after the destination is the payload text; default if none.
                    payload = " ".join(parts[3:]) if len(parts) > 3 else "Test Payload"
                    # Process mode: the controller injects the packet into the source router.
                    if controller is not None:
                        # Returns the packet's unique id.
                        pkt_id = controller.send_data(src, dst, payload)
                        # Confirm.
                        print(f"Sent DATA packet {pkt_id} from {src} to {dst}: \"{payload}\"")
                    # Sim mode: we forward the packet ourselves hop by hop.
                    elif net is not None:
                        # Both routers must exist.
                        if src not in net.routers or dst not in net.routers:
                            # Report unknown router names.
                            print(f"Error: Unknown routers {src} or {dst}")
                        # Valid routers.
                        else:
                            # Create the packet; hop_limit=16 works like TTL (prevents endless loops).
                            pkt = DataPacket(src=src, dst=dst, packet_id=f"pkt-{src}-{int(time.time()*1000)}", hop_limit=16, payload=payload, hops=[])
                            # The packet starts at the source.
                            curr = src
                            # Default outcome if it never gets anywhere.
                            status = "DROPPED_UNREACHABLE"
                            # At most 16 hops.
                            for _ in range(16):
                                # Lock so we copy the table while no other thread modifies it.
                                with net.routers[curr]._lock:
                                    # Take a private copy of the routing table.
                                    tbl_copy = dict(net.routers[curr].table)
                                # Ask the forwarding logic: deliver, forward (to which neighbour) or drop?
                                res = forward_data_packet(pkt, current_router=curr, routing_table=tbl_copy)
                                # Remember the outcome (DELIVERED / FORWARD / DROPPED...).
                                status = res.status
                                # Delivered or dropped: stop forwarding.
                                if status != "FORWARD" or res.next_hop is None:
                                    # Stop.
                                    break
                                # Move the packet to the next router.
                                curr = res.next_hop
                            # Show the final status and the routers it visited.
                            print(f"DATA {status}: {' -> '.join(pkt.hops)} (payload=\"{payload}\")")
                # show path SRC DST (or the shortcut: path SRC DST).
                elif (cmd == "show" and len(parts) >= 4 and parts[1].lower() == "path") or (cmd == "path" and len(parts) >= 3):
                    # 'show path A F': the router names are words 2 and 3.
                    if cmd == "show":
                        src, dst = parts[2].upper(), parts[3].upper()
                    # 'path A F': the router names are words 1 and 2.
                    else:
                        src, dst = parts[1].upper(), parts[2].upper()
                    # Process mode: trace by querying router tables over UDP.
                    if controller is not None:
                        # Print the path.
                        print(trace_path(src, dst, base_port=controller.base_port, ports_map=controller.router_ports))
                    # Sim mode: trace in memory.
                    elif net is not None:
                        # Print the path.
                        print(trace_path_sim(net, src, dst))
                # fail A-B: cut the link between A and B.
                elif cmd == "fail" and len(parts) >= 2:
                    # Turn 'A-B' into ('A', 'B').
                    a, b = parse_link(parts[1])
                    # Process mode: the controller tells both routers to drop the link.
                    if controller is not None:
                        controller.fail_link(a, b)
                        # Confirm.
                        print(f"Link {a}-{b} failed.")
                    # Sim mode.
                    elif net is not None:
                        # Fail the link in the simulation.
                        net.fail_link(a, b)
                # restore A-B: bring the link back.
                elif cmd == "restore" and len(parts) >= 2:
                    # Parse the link.
                    a, b = parse_link(parts[1])
                    # Process mode.
                    if controller is not None:
                        controller.restore_link(a, b)
                        # Confirm.
                        print(f"Link {a}-{b} restored.")
                    # Sim mode.
                    elif net is not None:
                        # Restore it.
                        net.restore_link(a, b)
                # cost A-B N: change the link cost to N.
                elif cmd == "cost" and len(parts) >= 3:
                    # Parse the link.
                    a, b = parse_link(parts[1])
                    # New cost as an integer (a bad value raises an error caught below).
                    c = int(parts[2])
                    # Process mode.
                    if controller is not None:
                        # Send SET_COST to both routers.
                        controller.set_link_cost(a, b, c)
                        # Confirm.
                        print(f"Link {a}-{b} cost set to {c}.")
                    # Sim mode.
                    elif net is not None:
                        # Change the cost in the simulation.
                        net.set_link_cost(a, b, c)
                        # Confirm.
                        print(f"Link {a}-{b} cost set to {c}.")
                # sh on|off: toggle split horizon (never advertise a route back to where it was learned).
                elif cmd == "sh" and len(parts) >= 2:
                    # True if the user typed on / 1 / true.
                    val = parts[1].lower() in ("on", "1", "true")
                    # Process mode: this setting is fixed when routers start.
                    if controller is not None:
                        # Explain that to the user.
                        print(f"Split horizon in process mode configured at startup (SH={controller.split_horizon}).")
                    # Sim mode: can be changed live.
                    elif net is not None:
                        # Apply it.
                        net.set_split_horizon(val)
                        # Confirm.
                        print(f"Split horizon set to {val}.")
                # pr on|off: toggle poison reverse (advertise the route back with cost INF).
                elif cmd == "pr" and len(parts) >= 2:
                    # True if on / 1 / true.
                    val = parts[1].lower() in ("on", "1", "true")
                    # Process mode: fixed at startup.
                    if controller is not None:
                        # Explain.
                        print(f"Poison reverse in process mode configured at startup (PR={controller.poison_reverse}).")
                    # Sim mode.
                    elif net is not None:
                        # Apply it.
                        net.set_poison_reverse(val)
                        # Confirm.
                        print(f"Poison reverse set to {val}.")
                # status: show the configuration and which links are up/down.
                elif cmd == "status":
                    # Process mode.
                    if controller is not None:
                        # Ask the routers; those that reply are alive.
                        tables = controller.query_all_tables(timeout=1.0)
                        # Show running state and responding routers.
                        print(f"mode=process  running={controller.is_running()}  routers={sorted(tables.keys())}")
                    # Sim mode.
                    elif net is not None:
                        # Dictionary of the simulation's current state.
                        snap = net.snapshot()
                        # Show running state, split horizon, poison reverse and message count.
                        print(
                            f"running={snap['running']}  SH={snap['split_horizon']}  "
                            f"PR={snap['poison_reverse']}  msgs={snap['message_count']}"
                        )
                        # Show failed links.
                        print(f"down links: {snap['down_links'] or '(none)'}")
                # topo: print the topology summary again.
                elif cmd == "topo":
                    # Print it.
                    print(topo.summary())
                # Anything else is an unknown command.
                else:
                    # Tell the user.
                    print("Unknown command. Type 'help'.")
            # Any error in a command is shown, and the prompt returns.
            except Exception as exc:  # noqa: BLE001
                # Print the error message.
                print(f"Error: {exc}")
    # Always runs on exit: clean up the network.
    finally:
        # Stop the router processes.
        if controller is not None:
            # Stop them.
            controller.stop()
        # Stop the simulation threads.
        if net is not None:
            # Stop them.
            net.stop()
        # Say goodbye.
        print("Goodbye.")


# Describe every subcommand/option for argparse. argparse later reads sys.argv
# (what the user typed), validates it, converts types and fills the `args` object.
def build_parser() -> argparse.ArgumentParser:
    # Create the top-level parser; `description` appears in `--help`.
    parser = argparse.ArgumentParser(
        description="Distributed Distance-Vector Routing Hybrid CLI Controller",
    )
    # Enable subcommands (like `git commit`): the chosen one is stored in args.command.
    subparsers = parser.add_subparsers(dest="command", required=False)

    # Subcommand `send`: --src/--dst are required; the others have defaults.
    # send
    # Register the subcommand name and its help text.
    p_send = subparsers.add_parser("send", help="Send DATA packet from src to dst")
    # Required text option (`required=True`: argparse errors if missing).
    p_send.add_argument("--src", required=True, help="Source router name")
    p_send.add_argument("--dst", required=True, help="Destination router name")
    p_send.add_argument("--payload", default="Test Payload", help="Payload string")
    # type=int makes argparse convert the text to a number; '--hop-limit' becomes args.hop_limit.
    p_send.add_argument("--hop-limit", type=int, default=16, help="Hop limit")
    # First UDP port (router A); default 10001.
    p_send.add_argument("--base-port", type=int, default=10001, help="Base UDP port")

    # Subcommand `link-fail` (needs the two endpoints).
    # link-fail
    # Register it.
    p_fail = subparsers.add_parser("link-fail", help="Simulate link failure")
    p_fail.add_argument("--endpoint1", required=True, help="First endpoint")
    p_fail.add_argument("--endpoint2", required=True, help="Second endpoint")
    # Port option.
    p_fail.add_argument("--base-port", type=int, default=10001, help="Base UDP port")

    # Subcommand `link-restore`.
    # link-restore
    # Register it.
    p_restore = subparsers.add_parser("link-restore", help="Restore link")
    p_restore.add_argument("--endpoint1", required=True, help="First endpoint")
    p_restore.add_argument("--endpoint2", required=True, help="Second endpoint")
    # Port option.
    p_restore.add_argument("--base-port", type=int, default=10001, help="Base UDP port")

    # Subcommand `link-cost` (also needs the new cost).
    # link-cost
    # Register it.
    p_cost = subparsers.add_parser("link-cost", help="Update link cost")
    p_cost.add_argument("--endpoint1", required=True, help="First endpoint")
    p_cost.add_argument("--endpoint2", required=True, help="Second endpoint")
    # New cost; must be an integer.
    p_cost.add_argument("--cost", type=int, required=True, help="New link cost")
    # Port option.
    p_cost.add_argument("--base-port", type=int, default=10001, help="Base UDP port")

    # Subcommand `show` has its own sub-subcommand `path` (nested subparsers).
    # show
    # Register `show`.
    p_show = subparsers.add_parser("show", help="Show network status or path")
    # Container for show's sub-subcommands; the choice is stored in args.show_command.
    show_sub = p_show.add_subparsers(dest="show_command", required=False)
    # Register `show path`.
    p_show_path = show_sub.add_parser("path", help="Show hop-by-hop path")
    # Positional argument (no leading dashes): must be given in order, e.g. `show path A F`.
    p_show_path.add_argument("src", help="Source router")
    p_show_path.add_argument("dst", help="Destination router")
    # Port option.
    p_show_path.add_argument("--base-port", type=int, default=10001, help="Base UDP port")

    # Subcommand `tables`.
    # tables
    # Register it.
    p_tables = subparsers.add_parser("tables", help="Print all routing tables")
    # Port option.
    p_tables.add_argument("--base-port", type=int, default=10001, help="Base UDP port")

    # Subcommand `interactive` (the REPL).
    # interactive
    # Register it.
    p_inter = subparsers.add_parser("interactive", help="Start interactive REPL")
    # `choices` restricts the allowed values; anything else is rejected with an error.
    p_inter.add_argument("--mode", choices=["process", "sim"], default="process", help="Launch mode")
    # Topology file path.
    p_inter.add_argument("--topology", default="topologies/default.txt", help="Path to topology")
    # Seconds between advertisements.
    p_inter.add_argument("--interval", type=float, default=2.0, help="Advertisement interval")
    # First UDP port.
    p_inter.add_argument("--base-port", type=int, default=10001, help="Base UDP port")
    # Loop prevention: count-to-infinity fix to use.
    p_inter.add_argument("--mitigation", choices=["none", "split-horizon", "poison-reverse"], default="split-horizon", help="Loop mitigation mode")

    # Hand the finished parser back to main().
    return parser


# Program entry point.
def main() -> None:
    # Create the parser.
    parser = build_parser()
    # sys.argv = the words typed; length 1 means only the script name, no options.
    if len(sys.argv) == 1:
        # So behave as if the user typed `interactive`.
        args = parser.parse_args(["interactive"])
    # Otherwise...
    else:
        # ...parse sys.argv for real (prints an error and exits if invalid).
        args = parser.parse_args()

    # Which subcommand was chosen.
    cmd = args.command
    # Dispatch: call the function that implements the chosen subcommand.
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
    # Unknown/none: print the help text.
    else:
        parser.print_help()


# Run main() only when executed directly (not when imported by tests).
if __name__ == "__main__":
    main()
