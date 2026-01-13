"""SSDP responder for UPnP discovery."""

import asyncio
import logging
import socket
import struct

from .config import Config
from .http_proxy import get_local_ip

_LOG = logging.getLogger(__name__)

SSDP_MULTICAST_ADDR = "239.255.255.250"
SSDP_PORT = 1900

# Device types we respond to
SUPPORTED_SEARCH_TARGETS = [
    "ssdp:all",
    "upnp:rootdevice",
    "urn:schemas-upnp-org:device:MediaRenderer:1",
]


class SSDPResponder:
    """Responds to SSDP M-SEARCH requests to advertise the proxy."""

    def __init__(self, config: Config):
        self.config = config
        self.socket: socket.socket | None = None
        self.local_ip: str = ""
        self._running = False
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        """Start the SSDP responder."""
        self.local_ip = get_local_ip()

        # Create UDP socket for multicast
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        # Bind to SSDP port
        try:
            self.socket.bind(("", SSDP_PORT))
        except OSError as e:
            _LOG.error(f"Failed to bind to SSDP port {SSDP_PORT}: {e}")
            _LOG.info("SSDP discovery will not work - try running as root or use a different port")
            return

        # Join multicast group
        mreq = struct.pack(
            "4s4s",
            socket.inet_aton(SSDP_MULTICAST_ADDR),
            socket.inet_aton("0.0.0.0"),
        )
        self.socket.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
        self.socket.setblocking(False)

        self._running = True
        self._task = asyncio.create_task(self._listen())
        _LOG.info(f"SSDP responder started, local IP: {self.local_ip}")

    async def stop(self) -> None:
        """Stop the SSDP responder."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

        if self.socket:
            self.socket.close()

    async def _listen(self) -> None:
        """Listen for SSDP M-SEARCH requests."""
        loop = asyncio.get_event_loop()

        while self._running:
            try:
                # Use asyncio to wait for data
                data, addr = await loop.run_in_executor(
                    None,
                    lambda: self.socket.recvfrom(1024),
                )

                message = data.decode("utf-8", errors="replace")
                if "M-SEARCH" in message:
                    await self._handle_msearch(message, addr)

            except (OSError, BlockingIOError):
                await asyncio.sleep(0.1)
            except asyncio.CancelledError:
                break
            except Exception as e:
                _LOG.error(f"SSDP error: {e}")
                await asyncio.sleep(1)

    async def _handle_msearch(self, message: str, addr: tuple[str, int]) -> None:
        """Handle an M-SEARCH request."""
        _LOG.debug(f"M-SEARCH from {addr}: {message}")

        # Parse the search target
        st = None
        for line in message.split("\r\n"):
            if line.upper().startswith("ST:"):
                st = line.split(":", 1)[1].strip()
                break

        if not st:
            return

        # Check if we should respond to this search target
        should_respond = any(
            st.lower() == target.lower() for target in SUPPORTED_SEARCH_TARGETS
        )

        if not should_respond:
            _LOG.debug(f"Ignoring M-SEARCH for {st}")
            return

        _LOG.info(f"Responding to M-SEARCH for {st} from {addr}")

        # Build response
        location = f"http://{self.local_ip}:{self.config.http_port}/description.xml"
        response = self._build_response(st, location)

        # Send response after small delay (per SSDP spec)
        await asyncio.sleep(0.1)

        try:
            self.socket.sendto(response.encode("utf-8"), addr)
        except Exception as e:
            _LOG.warning(f"Failed to send SSDP response: {e}")

    def _build_response(self, search_target: str, location: str) -> str:
        """Build an SSDP response message."""
        # Determine what to put in ST based on the search
        if search_target.lower() == "ssdp:all":
            st = "urn:schemas-upnp-org:device:MediaRenderer:1"
        elif search_target.lower() == "upnp:rootdevice":
            st = "upnp:rootdevice"
        else:
            st = search_target

        response = (
            "HTTP/1.1 200 OK\r\n"
            f"CACHE-CONTROL: max-age=1800\r\n"
            f"LOCATION: {location}\r\n"
            f"SERVER: Linux/1.0 UPnP/1.0 Muso-Proxy/1.0\r\n"
            f"ST: {st}\r\n"
            f"USN: {self.config.proxy_uuid}::{st}\r\n"
            f"EXT:\r\n"
            "\r\n"
        )
        return response

    async def send_notify(self) -> None:
        """Send SSDP NOTIFY to announce presence (optional)."""
        if not self.socket:
            return

        location = f"http://{self.local_ip}:{self.config.http_port}/description.xml"

        for nt in SUPPORTED_SEARCH_TARGETS[1:]:  # Skip ssdp:all
            notify = (
                "NOTIFY * HTTP/1.1\r\n"
                f"HOST: {SSDP_MULTICAST_ADDR}:{SSDP_PORT}\r\n"
                f"CACHE-CONTROL: max-age=1800\r\n"
                f"LOCATION: {location}\r\n"
                f"NT: {nt}\r\n"
                f"NTS: ssdp:alive\r\n"
                f"SERVER: Linux/1.0 UPnP/1.0 Muso-Proxy/1.0\r\n"
                f"USN: {self.config.proxy_uuid}::{nt}\r\n"
                "\r\n"
            )
            try:
                self.socket.sendto(
                    notify.encode("utf-8"),
                    (SSDP_MULTICAST_ADDR, SSDP_PORT),
                )
            except Exception as e:
                _LOG.warning(f"Failed to send NOTIFY: {e}")

            await asyncio.sleep(0.1)
