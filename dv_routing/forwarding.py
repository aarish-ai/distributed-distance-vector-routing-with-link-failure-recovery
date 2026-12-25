# ===========================================================================
# ROMAN URDU OVERVIEW (dv_routing/forwarding.py)
# ---------------------------------------------------------------------------
# Router ka routing table (router.py mein) sirf yeh batata hai ke kisi
# destination tak jaane ka shortest path (next_hop) kya hai. Is file ka kaam
# *data forwarding* hai — yani actual user DATA packet ko routing table dekh
# kar hop-by-hop aage bhejne ka faisla karna.
#
# Har router par jab packet aata hai:
#   1. Router apna naam `packet.hops` (path trace) mein likh leta hai.
#   2. Agar yehi destination hai to packet DELIVERED ho jata hai.
#   3. Hop Limit (bilkul IP ke TTL ki tarah) check aur decrement hota hai;
#      agar 0 ho jaye to packet drop ho jata hai taake routing loop mein
#      packet hamesha ghoomta na rahe.
#   4. Routing table mein destination check hoti hai; agar route na ho ya
#      cost >= INF (16) ho to DROPPED_UNREACHABLE, warna next_hop par FORWARD.
# ===========================================================================
"""Application DATA packet forwarding engine for distance-vector routing (Requirement R9)."""

# Modern type hints ko string ki tarah evaluate karne ke liye
from __future__ import annotations

# dataclass se DataPacket aur ForwardingResult classes easily banti hain; RouteEntry routing table ki row hai
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from .router import RouteEntry


# DataPacket ek user message ko represent karta hai jo router-to-router hop-by-hop travel karta hai
@dataclass
class DataPacket:
    """Application DATA packet routed hop-by-hop across routers."""

    # src = bhejne wala router, dst = aakhri destination router, packet_id = unique tracking ID
    src: str
    dst: str
    packet_id: str
    # hop_limit = baqi bache hue hops (IP TTL jaisa loop protection), payload = actual message text
    hop_limit: int
    payload: str
    # hops list mein har us router ka naam add hota hai jahan se yeh packet guzarta hai
    hops: List[str] = field(default_factory=list)

    # Packet ko plain dict mein convert karta hai taake JSON bana kar UDP socket par bheja ja sake
    def to_dict(self) -> dict:
        return {
            "src": self.src,
            "dst": self.dst,
            "packet_id": self.packet_id,
            "hop_limit": self.hop_limit,
            "payload": self.payload,
            # list(...) se copy banate hain taake original hops list accidently mutate na ho
            "hops": list(self.hops),
        }

    # Network (UDP JSON) se aayi hui dict ko wapas DataPacket object mein rebuild karta hai
    @classmethod
    def from_dict(cls, data: dict) -> DataPacket:
        return cls(
            src=data["src"],
            dst=data["dst"],
            packet_id=data["packet_id"],
            hop_limit=data["hop_limit"],
            payload=data["payload"],
            # Agar sender ne hops field na bheji ho to safe default khali list le lo
            hops=list(data.get("hops", [])),
        )


# ForwardingResult batata hai ke router ne packet ke saath kya faisla kiya (deliver, forward ya drop)
@dataclass
class ForwardingResult:
    """Outcome of forwarding a DataPacket at a specific router node."""

    # status 4 values mein se ek hota hai: DELIVERED, FORWARD, DROPPED_HOP_LIMIT, ya DROPPED_UNREACHABLE
    status: str
    # Updated packet (jisme naya hop aur decremented hop_limit hoga) aur agla neighbor (next_hop)
    packet: DataPacket
    next_hop: Optional[str] = None
    # reason logs aur UI mein dikhane ke liye human-readable explanation rakhta hai
    reason: str = ""


# Yeh core forwarding engine hai: current router ka routing table dekh kar packet ka agla step decide karta hai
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
    # Step 1: Current router ko packet ke path trace (`hops`) mein record karo
    packet.hops.append(current_router)

    # Step 2: Check karo kya packet apni final destination par pahunch gaya hai; agar haan to DELIVERED
    if current_router == packet.dst:
        return ForwardingResult(
            status="DELIVERED",
            packet=packet,
            next_hop=None,
            reason=f"Delivered to destination {current_router}",
        )

    # Step 3: Hop limit (TTL) check — agar hop_limit <= 1 hai to aage forward nahi kar sakte (routing loop protection)
    if packet.hop_limit <= 1:
        # Counter ko 0 set karo aur packet ko DROPPED_HOP_LIMIT status ke saath drop kar do
        packet.hop_limit = 0
        return ForwardingResult(
            status="DROPPED_HOP_LIMIT",
            packet=packet,
            next_hop=None,
            reason="Hop limit reached zero",
        )

    # Step 4: Forward karne se pehle hop_limit mein se 1 kam kar do
    packet.hop_limit -= 1

    # Step 5: Routing table mein destination dhoondo; agar entry na ho ya unreachable (cost >= INF) ho to drop karo
    entry = routing_table.get(packet.dst)
    if entry is None or not entry.is_reachable():
        return ForwardingResult(
            status="DROPPED_UNREACHABLE",
            packet=packet,
            next_hop=None,
            reason=f"Destination {packet.dst} is unreachable from {current_router}",
        )

    # Step 6: Valid shortest-path route mil gaya — caller ko batao ke packet `entry.next_hop` neighbor ko bheje
    return ForwardingResult(
        status="FORWARD",
        packet=packet,
        next_hop=entry.next_hop,
        reason=f"Forwarding towards {packet.dst} via {entry.next_hop}",
    )
