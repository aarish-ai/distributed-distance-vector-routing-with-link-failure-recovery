# ===========================================================================
# MODULE PURPOSE (beginner explanation)
# ---------------------------------------------------------------------------
# Routing tables (see router.py) tell a router WHERE to send things. This file
# is the part that actually SENDS user data using those tables. This is called
# *forwarding*. Data travels one hop at a time: each router looks at the
# packet's destination, consults its routing table, and hands the packet to
# the next-hop neighbour. This repeats until the packet reaches its
# destination or is dropped.
#
# Two reasons a packet can be dropped:
#   * HOP LIMIT (like the TTL field in real IP packets): every router
#     decrements a counter; if it reaches zero the packet is discarded. This
#     protects the network from packets circling forever in a routing loop.
#   * UNREACHABLE: the table has no usable route to the destination.
# ===========================================================================
"""Application DATA packet forwarding engine for distance-vector routing (Requirement R9)."""

# Makes type hints be treated as plain text (lets us use newer type syntax).
from __future__ import annotations

# dataclass auto-generates __init__; field(default_factory=list) gives every packet its own list.
from dataclasses import dataclass, field
# Type hints only (Dict, List, Optional = may be None).
from typing import Dict, List, Optional

# RouteEntry is one routing-table row (next hop + cost); we need it to read the table.
from .router import RouteEntry


# @dataclass: auto-create the constructor for the fields below.
@dataclass
class DataPacket:
    """Application DATA packet routed hop-by-hop across routers."""

    # src: name of the router that originally sent the packet.
    src: str
    # dst: name of the router the packet is finally addressed to.
    dst: str
    # packet_id: unique label so we can recognise this packet in logs.
    packet_id: str
    # hop_limit: remaining number of hops allowed (like TTL in IP); prevents endless loops.
    hop_limit: int
    # payload: the actual message text being carried.
    payload: str
    # hops: the list of routers the packet has visited so far (its path trace).
    hops: List[str] = field(default_factory=list)

    # Convert the packet to a plain dictionary so it can be turned into JSON and sent over UDP.
    def to_dict(self) -> dict:
        return {
            "src": self.src,
            "dst": self.dst,
            "packet_id": self.packet_id,
            "hop_limit": self.hop_limit,
            "payload": self.payload,
            # list(...) makes a copy so the dict does not share the original list.
            "hops": list(self.hops),
        }

    # @classmethod: called on the class itself (DataPacket.from_dict(...)), not on an object.
    @classmethod
    # Opposite of to_dict: rebuild a DataPacket from a dictionary that arrived over the network.
    def from_dict(cls, data: dict) -> DataPacket:
        return cls(
            src=data["src"],
            dst=data["dst"],
            packet_id=data["packet_id"],
            hop_limit=data["hop_limit"],
            payload=data["payload"],
            # Older senders may not include 'hops'; .get() falls back to an empty list.
            hops=list(data.get("hops", [])),
        )


# ForwardingResult bundles the decision made by a router for one packet.
@dataclass
class ForwardingResult:
    """Outcome of forwarding a DataPacket at a specific router node."""

    # status tells what happened: delivered here, to be forwarded on, or dropped (and why).
    status: str  # "DELIVERED", "FORWARD", "DROPPED_HOP_LIMIT", "DROPPED_UNREACHABLE"
    # The packet itself (with updated hops / hop_limit).
    packet: DataPacket
    # next_hop: neighbour to send it to (only meaningful when status is FORWARD).
    next_hop: Optional[str] = None
    # reason: human-readable explanation for logs.
    reason: str = ""


# The forwarding function: decides what a router does with an arriving packet.
# It only DECIDES; the caller does the real sending.
def forward_data_packet(
    packet: DataPacket,
    current_router: str,
    routing_table: Dict[str, RouteEntry],
) -> ForwardingResult:
    """Forward a data packet hop-by-hop using the router's current routing table.

    Steps:
    1. Append current router to packet.hops.
    2. Check if current router is packet destination -> DELIVERED.
    3. Check if hop_limit <= 1 -> set hop_limit to 0 and return DROPPED_HOP_LIMIT.
    4. Decrement hop_limit -= 1.
    5. Lookup dst in routing_table. If absent or unreachable -> DROPPED_UNREACHABLE.
    6. Return FORWARD with next_hop from routing entry.
    """
    # Step 1: record that this router has handled the packet (builds the path trace).
    packet.hops.append(current_router)

    # Step 2: are we the destination? Then the journey is over: DELIVERED.
    if current_router == packet.dst:
        return ForwardingResult(
            status="DELIVERED",
            packet=packet,
            next_hop=None,
            reason=f"Delivered to destination {current_router}",
        )

    # Step 3: hop-limit check. If this is the last allowed hop, we cannot forward further,
    # so drop it. This is what stops a packet looping forever in a routing loop.
    if packet.hop_limit <= 1:
        # Force the counter to exactly 0 to show it is used up.
        packet.hop_limit = 0
        return ForwardingResult(
            status="DROPPED_HOP_LIMIT",
            packet=packet,
            next_hop=None,
            reason="Hop limit reached zero",
        )

    # Step 4: use up one hop of the allowance before passing the packet on.
    packet.hop_limit -= 1

    # Step 5: look up the destination in our routing table (None if it isn't listed).
    entry = routing_table.get(packet.dst)
    # No row, or the row says unreachable (cost >= INF): we have no route, so drop it.
    if entry is None or not entry.is_reachable():
        return ForwardingResult(
            status="DROPPED_UNREACHABLE",
            packet=packet,
            next_hop=None,
            reason=f"Destination {packet.dst} is unreachable from {current_router}",
        )

    # Step 6: a valid route exists; tell the caller to send the packet to entry.next_hop.
    return ForwardingResult(
        status="FORWARD",
        packet=packet,
        next_hop=entry.next_hop,
        reason=f"Forwarding towards {packet.dst} via {entry.next_hop}",
    )
