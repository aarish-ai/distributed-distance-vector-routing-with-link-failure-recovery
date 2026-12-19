# ===========================================================================
# MODULE PURPOSE (beginner explanation)
# ---------------------------------------------------------------------------
# Real routers on different machines/processes talk by sending messages over
# a network. This file wraps that communication in a simple class.
#
# UDP (User Datagram Protocol) is a transport protocol that sends small
# independent messages called *datagrams*. It is "connectionless": there is no
# handshake, no guarantee of delivery, no ordering (unlike TCP). It is cheap
# and simple, which suits routing protocols (RIP also uses UDP), because the
# routers send updates repeatedly anyway, so a lost one is quickly replaced.
#
# A *socket* is the programming handle for a network endpoint. It is bound to
# an (IP address, port) pair. The IP identifies the machine; the port
# identifies the program on that machine.
#
# Messages are Python dictionaries turned into JSON text, then into bytes
# (encoding), because the network only carries bytes.
# ===========================================================================
"""UDP transport and wire protocol abstraction for distributed distance-vector routing."""

# json: converts Python dictionaries to/from text for sending over the network.
import json
# socket: Python's interface to the operating system's network sockets.
import socket
# threading: lets us listen for incoming messages in the background.
import threading
# Type hints only (Callable = a function that can be passed around).
from typing import Callable, Tuple, Any, Dict, Optional

# Message type labels (written in the JSON) so the receiver knows what kind of message it is:
# ADVERT = a routing-table advertisement, DATA = user data being forwarded, CONTROL = management command.
MSG_TYPE_ADVERT = "ADVERT"
MSG_TYPE_DATA = "DATA"
MSG_TYPE_CONTROL = "CONTROL"


# A small helper class that owns one UDP socket and a background listener thread.
class UDPTransport:
    """UDP datagram transport abstraction over IPv4.
    
    Binds to a specified (host, port), listens for JSON-encoded datagrams in a background
    daemon thread, and dispatches them to an on_message callback.
    """

    def __init__(
        self,
        host: str,
        port: int,
        on_message: Callable[[dict, Tuple[str, int]], None],
    ) -> None:
        # Save the IP address (host) and port number this transport will listen on.
        self.host = host
        self.port = port
        # on_message is the function we call every time a valid message arrives.
        self.on_message = on_message
        # _sock: the socket object (None until start() is called).
        self._sock: Optional[socket.socket] = None
        # _thread: the background thread that waits for incoming datagrams.
        self._thread: Optional[threading.Thread] = None
        # _running: flag that tells the listener loop whether to keep going.
        self._running: bool = False
        # Lock so start() and close() don't run at the same time from different threads.
        self._lock = threading.Lock()

    # start(): open the socket and begin listening.
    def start(self) -> None:
        """Binds the UDP socket with SO_REUSEADDR and starts the listener thread."""
        # Hold the lock while changing state.
        with self._lock:
            # If we are already running, do nothing (calling start twice is harmless).
            if self._running:
                return

            # Create a UDP socket: AF_INET = IPv4 addresses, SOCK_DGRAM = datagram (UDP) type.
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            # On Windows, EXCLUSIVEADDRUSE stops another program from stealing our port.
            if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            # On other systems, REUSEADDR lets us re-bind quickly after a restart.
            else:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

            # Windows quirk: if we send to a closed port, Windows raises a 'connection reset' error on
            # our NEXT receive. This option turns that off since UDP has no real connection.
            # Suppress WSAECONNRESET on Windows when remote port is unreachable
            if hasattr(socket, "SIO_UDP_CONNRESET"):
                try:
                    sock.ioctl(socket.SIO_UDP_CONNRESET, False)
                except Exception:
                    pass

            # bind: claim the (host, port) so the OS delivers datagrams addressed there to this socket.
            sock.bind((self.host, self.port))
            # Capture actual port bound (in case port 0 was passed)
            # Port 0 means 'OS, choose any free port'; getsockname() tells us which one was chosen.
            self.port = sock.getsockname()[1]
            # Timeout of 0.5 s so recvfrom doesn't block forever; the loop can then notice close() was called.
            sock.settimeout(0.5)

            # Save the socket.
            self._sock = sock
            # Mark as running before starting the thread (the thread checks this flag).
            self._running = True
            # Create the listener thread. daemon=True means it won't keep the program alive at exit.
            self._thread = threading.Thread(
                target=self._listen_loop,
                daemon=True,
                name=f"UDPTransport-{self.host}:{self.port}",
            )
            # Start the thread; _listen_loop now runs in the background.
            self._thread.start()

    def _listen_loop(self) -> None:
        """Background thread loop receiving UDP datagrams and dispatching parsed JSON."""
        # Keep looping until close() sets _running to False.
        while self._running:
            try:
                # Take a local reference to the socket (it might be set to None by close()).
                sock = self._sock
                # Socket gone: stop listening.
                if sock is None:
                    break

                # recvfrom blocks until a datagram arrives (or the timeout expires). It returns the bytes
                # and the sender's address (ip, port). 65535 is the maximum size of a UDP datagram.
                try:
                    data, addr = sock.recvfrom(65535)
                # Timeout: no data arrived; just loop and try again.
                except socket.timeout:
                    continue
                # A previous send hit a closed port; ignore it and keep listening.
                except (ConnectionResetError, ConnectionRefusedError):
                    continue
                # Any other OS error (e.g. socket closed): leave the loop.
                except OSError:
                    # Socket closed or invalid file descriptor
                    break

                try:
                    # Convert received bytes -> text -> Python dictionary (JSON decoding).
                    payload = json.loads(data.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
                    # Malformed or non-JSON datagram; drop gracefully
                    continue

                try:
                    # Hand the message and the sender's address to the user's callback function.
                    self.on_message(payload, addr)
                except Exception:
                    # Suppress callback exceptions to preserve listener thread stability
                    pass

            # Last-resort catch: stop the thread rather than crashing the program.
            except Exception:
                break

    def send_json(self, dest_host: str, dest_port: int, payload: dict) -> None:
        # Convert dictionary -> JSON text -> bytes, because only bytes can be sent over a socket.
        """Encodes payload as UTF-8 JSON bytes and transmits to (dest_host, dest_port)."""
        data = json.dumps(payload).encode("utf-8")
        # Local copy of the socket for safe use.
        sock = self._sock
        # Can't send if we have not started or have already closed.
        if sock is None or not self._running:
            raise RuntimeError("Cannot send_json: UDPTransport is not running")
        # sendto: transmit one datagram to the given (IP, port). No connection and no delivery guarantee.
        try:
            sock.sendto(data, (dest_host, dest_port))
        except OSError:
            # If we are shutting down, a send failure is expected: ignore it.
            if not self._running:
                return
            # Otherwise it's a real error: pass it on to the caller.
            raise

    # close(): stop listening and free resources.
    def close(self) -> None:
        """Stops the listener loop, closes the socket, and joins the listener thread."""
        # Hold the lock so we don't race with start().
        with self._lock:
            # Already stopped: nothing to do.
            if not self._running and self._sock is None:
                return
            # Tell the listener loop to stop.
            self._running = False
            # Grab the socket, then clear the field so no one else uses it.
            sock = self._sock
            self._sock = None

        # Close the socket outside the lock (releases the port).
        if sock is not None:
            try:
                sock.close()
            except Exception:
                pass

        # Wait (up to 2 s) for the listener thread to finish, unless we ARE that thread (can't join itself).
        if self._thread is not None and self._thread.is_alive():
            if threading.current_thread() != self._thread:
                self._thread.join(timeout=2.0)
