# ===========================================================================
# ROMAN URDU OVERVIEW (dv_routing/udp_transport.py)
# ---------------------------------------------------------------------------
# Distributed Distance-Vector routing mein alag-alag router processes ek
# doosre se UDP (User Datagram Protocol) sockets ke zariye baat karte hain.
# Real RIP protocol bhi UDP use karta hai kyunki UDP lightweight aur
# connectionless hota hai — koi handshake nahi hota, aur routing updates
# waise bhi baar-baar (periodically) bheje jaate hain.
#
# Is file mein `UDPTransport` class hai jo:
#   1. Ek IPv4 UDP socket ko `(host, port)` par bind karti hai.
#   2. Background daemon thread mein incoming JSON datagrams sunti hai aur
#      `on_message` callback ko deti hai (ADVERT, DATA, ya CONTROL messages).
#   3. `send_json()` ke zariye Python dict ko UTF-8 JSON bytes bana kar
#      neighbor ke `(dest_host, dest_port)` par bhejti hai.
# ===========================================================================
"""UDP transport and wire protocol abstraction for distributed distance-vector routing."""

# json dict ko text mein badalne ke liye, socket OS networking ke liye, threading background listener ke liye
import json
import socket
import threading
from typing import Callable, Tuple, Any, Dict, Optional

# Wire protocol ke 3 message types: ADVERT (DV table update), DATA (user packet), CONTROL (link fail/commands)
MSG_TYPE_ADVERT = "ADVERT"
MSG_TYPE_DATA = "DATA"
MSG_TYPE_CONTROL = "CONTROL"


# Har router process apna ek UDPTransport banata hai jo packets bhejne aur background mein receive karne ka kaam karta hai
class UDPTransport:
    """UDP datagram transport abstraction over IPv4.
    
    Binds to a specified (host, port), listens for JSON-encoded datagrams in a background
    daemon thread, and dispatches them to an on_message callback.
    """

    # Transport ko host IP, port number aur message aane par chalne wale callback ke saath initialize karta hai
    def __init__(
        self,
        host: str,
        port: int,
        on_message: Callable[[dict, Tuple[str, int]], None],
    ) -> None:
        self.host = host
        self.port = port
        self.on_message = on_message
        # _sock aur _thread start() hone par banenge; _running loop ko control karta hai; _lock thread-safety ke liye hai
        self._sock: Optional[socket.socket] = None
        self._thread: Optional[threading.Thread] = None
        self._running: bool = False
        self._lock = threading.Lock()

    # UDP socket khol kar (host, port) par bind karta hai aur background listener thread start karta hai
    def start(self) -> None:
        """Binds the UDP socket with SO_REUSEADDR and starts the listener thread."""
        # Lock le kar check karo ke kahin transport pehle se chal to nahi raha
        with self._lock:
            if self._running:
                return

            # IPv4 (AF_INET) aur UDP datagram (SOCK_DGRAM) socket banao
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            # Windows par SO_EXCLUSIVEADDRUSE lagao taake koi aur program hamara port na chura sake
            if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            # Linux/macOS par SO_REUSEADDR lagao taake restart par port jaldi dobara bind ho sake
            else:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

            # Windows mein closed UDP port par bhejne se agle recv par WSAECONNRESET aata hai; usay off kar rahe hain
            if hasattr(socket, "SIO_UDP_CONNRESET"):
                try:
                    sock.ioctl(socket.SIO_UDP_CONNRESET, False)
                except Exception:
                    pass

            # Socket ko (host, port) par bind karo; agar port 0 diya ho to OS ka assign kiya hua asli port save kar lo
            sock.bind((self.host, self.port))
            self.port = sock.getsockname()[1]
            # 0.5s timeout lagate hain taake recvfrom hamesha block na rahe aur close() par thread jaldi band ho sake
            sock.settimeout(0.5)

            # Socket save karo, running flag True karo, aur daemon listener thread background mein chala do
            self._sock = sock
            self._running = True
            self._thread = threading.Thread(
                target=self._listen_loop,
                daemon=True,
                name=f"UDPTransport-{self.host}:{self.port}",
            )
            self._thread.start()

    # Background thread ka main loop: lagataar UDP datagrams receive kar ke JSON parse karta hai
    def _listen_loop(self) -> None:
        """Background thread loop receiving UDP datagrams and dispatching parsed JSON."""
        # Jab tak close() _running ko False na kar de, packets sunte raho
        while self._running:
            try:
                # Socket ka local reference lo; agar close() ne None kar diya hai to loop khatam karo
                sock = self._sock
                if sock is None:
                    break

                # Max UDP size (65535 bytes) tak datagram receive karo; timeout ya reset error par bas agla wait karo
                try:
                    data, addr = sock.recvfrom(65535)
                except socket.timeout:
                    continue
                except (ConnectionResetError, ConnectionRefusedError):
                    continue
                # Agar socket band ho gaya ya OS error aaya to listener loop se bahar nikal jao
                except OSError:
                    break

                # Received raw bytes ko UTF-8 text aur phir Python dict (JSON) mein decode karo; ghalat packet drop karo
                try:
                    payload = json.loads(data.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
                    continue

                # Decoded message aur sender address (ip, port) ko router ke callback ko de do
                try:
                    self.on_message(payload, addr)
                except Exception:
                    # Callback ke error se listener thread crash nahi hona chahiye, isliye safely ignore karo
                    pass

            # Kisi bhi unexpected error par thread safely exit ho jaye
            except Exception:
                break

    # Kisi neighbor ya router ko Python dict JSON bana kar UDP datagram ke zariye bhejta hai
    def send_json(self, dest_host: str, dest_port: int, payload: dict) -> None:
        # Dict ko JSON string aur phir UTF-8 bytes mein convert karo kyunki socket sirf bytes bhejta hai
        """Encodes payload as UTF-8 JSON bytes and transmits to (dest_host, dest_port)."""
        data = json.dumps(payload).encode("utf-8")
        # Check karo ke socket active hai; band transport par send karne ki koshish par error do
        sock = self._sock
        if sock is None or not self._running:
            raise RuntimeError("Cannot send_json: UDPTransport is not running")
        # UDP sendto se datagram seedha (dest_host, dest_port) par fire karo (connectionless)
        try:
            sock.sendto(data, (dest_host, dest_port))
        except OSError:
            # Agar shutdown chal raha hai to send failure expected hai, warna error upar raise karo
            if not self._running:
                return
            raise

    # Listener thread ko rokta hai aur UDP socket band kar ke OS port free karta hai
    def close(self) -> None:
        """Stops the listener loop, closes the socket, and joins the listener thread."""
        # Lock le kar _running=False karo aur socket reference safely nikal kar clear kar do
        with self._lock:
            if not self._running and self._sock is None:
                return
            self._running = False
            sock = self._sock
            self._sock = None

        # Lock ke bahar socket close karo taake bound port foran free ho jaye
        if sock is not None:
            try:
                sock.close()
            except Exception:
                pass

        # Background thread ke band hone ka max 2 seconds wait karo (agar khud wohi thread na ho)
        if self._thread is not None and self._thread.is_alive():
            if threading.current_thread() != self._thread:
                self._thread.join(timeout=2.0)
