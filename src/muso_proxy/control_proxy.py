"""Control proxy for Naim Muso TCP protocol on port 15555."""

import asyncio
import logging
from dataclasses import dataclass, field

from .config import Config
from .xml_utils import (
    MessageStreamProcessor,
    MessageType,
    ParsedMessage,
    rewrite_command_id,
    rewrite_error_id,
    rewrite_reply_id,
)

_LOG = logging.getLogger(__name__)


@dataclass
class Client:
    """Represents a connected control client."""

    client_id: int
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    address: tuple[str, int]

    async def send(self, data: str) -> None:
        """Send data to this client."""
        try:
            self.writer.write(data.encode("utf-8"))
            await self.writer.drain()
        except (ConnectionError, BrokenPipeError) as e:
            _LOG.warning(f"Failed to send to client {self.client_id}: {e}")
            raise

    async def close(self) -> None:
        """Close the client connection."""
        try:
            self.writer.close()
            await self.writer.wait_closed()
        except Exception as e:
            _LOG.debug(f"Error closing client {self.client_id}: {e}")


@dataclass
class IdMapping:
    """Mapping from proxy ID to client info for routing responses."""

    client_id: int
    original_id: str


class ControlProxy:
    """Proxy that multiplexes multiple clients to a single Muso connection."""

    # Heartbeat interval in seconds (Muso default timeout is 20s)
    HEARTBEAT_INTERVAL = 8

    def __init__(self, config: Config):
        self.config = config
        self.clients: dict[int, Client] = {}
        self.next_client_id = 1
        self.next_proxy_id = 1

        # Mapping: proxy_id -> (client_id, original_id)
        self.id_mappings: dict[str, IdMapping] = {}

        # Upstream connection to real Muso
        self.upstream_reader: asyncio.StreamReader | None = None
        self.upstream_writer: asyncio.StreamWriter | None = None
        self.upstream_connected = asyncio.Event()
        self.upstream_lock = asyncio.Lock()

        # Server for accepting client connections
        self.server: asyncio.Server | None = None

        # Tasks
        self._upstream_task: asyncio.Task | None = None
        self._server_task: asyncio.Task | None = None
        self._heartbeat_task: asyncio.Task | None = None

    async def start(self) -> None:
        """Start the control proxy."""
        _LOG.info(f"Starting control proxy on port {self.config.control_port}")

        # Start upstream connection manager
        self._upstream_task = asyncio.create_task(self._upstream_connection_manager())

        # Start server for client connections
        self.server = await asyncio.start_server(
            self._handle_client,
            host="0.0.0.0",
            port=self.config.control_port,
        )
        _LOG.info(f"Control proxy listening on port {self.config.control_port}")

    async def stop(self) -> None:
        """Stop the control proxy."""
        _LOG.info("Stopping control proxy")

        # Close all client connections
        for client in list(self.clients.values()):
            await client.close()
        self.clients.clear()

        # Stop server
        if self.server:
            self.server.close()
            await self.server.wait_closed()

        # Stop upstream connection
        if self._upstream_task:
            self._upstream_task.cancel()
            try:
                await self._upstream_task
            except asyncio.CancelledError:
                pass

        await self._close_upstream()

    async def _upstream_connection_manager(self) -> None:
        """Manage the upstream connection to the Muso with reconnect logic."""
        backoff = 1

        while True:
            try:
                _LOG.info(
                    f"Connecting to Muso at {self.config.muso_ip}:{self.config.muso_control_port}"
                )
                self.upstream_reader, self.upstream_writer = await asyncio.open_connection(
                    self.config.muso_ip, self.config.muso_control_port
                )
                _LOG.info("Connected to Muso")
                backoff = 1

                # Initialize the connection
                await self._initialize_upstream()
                self.upstream_connected.set()

                # Start heartbeat task
                self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

                # Read from upstream and route messages
                try:
                    await self._read_upstream()
                finally:
                    if self._heartbeat_task:
                        self._heartbeat_task.cancel()
                        try:
                            await self._heartbeat_task
                        except asyncio.CancelledError:
                            pass

            except ConnectionRefusedError:
                _LOG.warning(f"Connection refused by Muso, retrying in {backoff}s")
            except (ConnectionError, OSError) as e:
                _LOG.warning(f"Upstream connection error: {e}, retrying in {backoff}s")
            except asyncio.CancelledError:
                _LOG.info("Upstream connection manager cancelled")
                raise
            except Exception as e:
                _LOG.error(f"Unexpected error in upstream connection: {e}")

            self.upstream_connected.clear()
            await self._close_upstream()
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    async def _close_upstream(self) -> None:
        """Close the upstream connection."""
        if self.upstream_writer:
            try:
                self.upstream_writer.close()
                await self.upstream_writer.wait_closed()
            except Exception:
                pass
            self.upstream_writer = None
            self.upstream_reader = None

    async def _send_upstream_raw(self, data: str) -> None:
        """Send raw data to upstream Muso."""
        async with self.upstream_lock:
            if self.upstream_writer:
                self.upstream_writer.write(data.encode("utf-8"))
                await self.upstream_writer.drain()

    async def _send_proxy_command(self, name: str, payload: str = "") -> None:
        """Send a command from the proxy itself (not from a client)."""
        cmd_id = str(self.next_proxy_id)
        self.next_proxy_id += 1

        if payload:
            cmd = f"<command><name>{name}</name><id>{cmd_id}</id>{payload}</command>"
        else:
            cmd = f"<command><name>{name}</name><id>{cmd_id}</id></command>"

        _LOG.debug(f"Proxy sending: {cmd}")
        await self._send_upstream_raw(cmd)

    async def _initialize_upstream(self) -> None:
        """Initialize the upstream connection with required handshake."""
        _LOG.info("Initializing upstream connection...")

        # Request API version (required to enable NVM commands)
        await self._send_proxy_command(
            "RequestAPIVersion",
            "<map><item><name>module</name><string>NAIM</string></item>"
            "<item><name>version</name><string>1</string></item></map>"
        )

        # Set heartbeat timeout on the Muso
        await self._send_proxy_command(
            "SetHeartbeatTimeout",
            "<map><item><name>timeout</name><int>15</int></item></map>"
        )

        _LOG.info("Upstream initialization complete")

    async def _heartbeat_loop(self) -> None:
        """Send periodic heartbeats to keep the upstream connection alive."""
        _LOG.info(f"Starting heartbeat loop (interval: {self.HEARTBEAT_INTERVAL}s)")
        try:
            while True:
                await asyncio.sleep(self.HEARTBEAT_INTERVAL)
                _LOG.debug("Sending heartbeat Ping")
                await self._send_proxy_command("Ping")
        except asyncio.CancelledError:
            _LOG.debug("Heartbeat loop cancelled")
            raise

    async def _read_upstream(self) -> None:
        """Read messages from upstream Muso and route them."""
        processor = MessageStreamProcessor()

        while True:
            data = await self.upstream_reader.read(4096)
            if not data:
                _LOG.warning("Upstream connection closed")
                break

            _LOG.debug(f"Received from Muso: {data!r}")
            processor.feed(data.decode("utf-8", errors="replace"))

            for msg in processor.read_messages():
                await self._route_downstream(msg)

    async def _route_downstream(self, msg: ParsedMessage) -> None:
        """Route a message from Muso to the appropriate client(s)."""
        _LOG.debug(f"Routing {msg.msg_type.name}: {msg.name} id={msg.msg_id}")

        if msg.msg_type == MessageType.EVENT:
            # Broadcast events to all clients
            await self._broadcast(msg.raw_xml)

        elif msg.msg_type == MessageType.REPLY:
            # Route reply to specific client
            if msg.msg_id and msg.msg_id in self.id_mappings:
                mapping = self.id_mappings.pop(msg.msg_id)
                rewritten = rewrite_reply_id(msg.raw_xml, mapping.original_id)
                await self._send_to_client(mapping.client_id, rewritten)
            else:
                # No mapping found, broadcast as event
                _LOG.warning(f"No mapping for reply id={msg.msg_id}, broadcasting")
                await self._broadcast(msg.raw_xml)

        elif msg.msg_type == MessageType.ERROR:
            # Route error to specific client if it has an ID
            if msg.msg_id and msg.msg_id in self.id_mappings:
                mapping = self.id_mappings.pop(msg.msg_id)
                rewritten = rewrite_error_id(msg.raw_xml, mapping.original_id)
                await self._send_to_client(mapping.client_id, rewritten)
            else:
                # Broadcast errors without ID mapping
                await self._broadcast(msg.raw_xml)

        else:
            # Unknown message type, broadcast
            await self._broadcast(msg.raw_xml)

    async def _broadcast(self, data: str) -> None:
        """Send data to all connected clients."""
        failed_clients = []
        for client_id, client in self.clients.items():
            try:
                await client.send(data)
            except Exception:
                failed_clients.append(client_id)

        # Remove failed clients
        for client_id in failed_clients:
            await self._remove_client(client_id)

    async def _send_to_client(self, client_id: int, data: str) -> None:
        """Send data to a specific client."""
        if client_id in self.clients:
            try:
                await self.clients[client_id].send(data)
            except Exception:
                await self._remove_client(client_id)
        else:
            _LOG.warning(f"Client {client_id} not found for response")

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Handle a new client connection."""
        address = writer.get_extra_info("peername")
        client_id = self.next_client_id
        self.next_client_id += 1

        client = Client(
            client_id=client_id,
            reader=reader,
            writer=writer,
            address=address,
        )
        self.clients[client_id] = client
        _LOG.info(f"Client {client_id} connected from {address}")

        try:
            await self._read_client(client)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            _LOG.error(f"Error handling client {client_id}: {e}")
        finally:
            await self._remove_client(client_id)

    async def _read_client(self, client: Client) -> None:
        """Read messages from a client and forward to upstream."""
        processor = MessageStreamProcessor()

        while True:
            data = await client.reader.read(4096)
            if not data:
                _LOG.info(f"Client {client.client_id} disconnected")
                break

            _LOG.debug(f"Received from client {client.client_id}: {data!r}")
            processor.feed(data.decode("utf-8", errors="replace"))

            for msg in processor.read_messages():
                await self._forward_upstream(client.client_id, msg)

    async def _forward_upstream(self, client_id: int, msg: ParsedMessage) -> None:
        """Forward a message from a client to the upstream Muso."""
        if msg.msg_type != MessageType.COMMAND:
            _LOG.warning(f"Unexpected message type from client: {msg.msg_type}")
            return

        # Wait for upstream connection
        if not self.upstream_connected.is_set():
            _LOG.warning("Waiting for upstream connection...")
            await self.upstream_connected.wait()

        # Generate new proxy ID and create mapping
        proxy_id = str(self.next_proxy_id)
        self.next_proxy_id += 1

        if msg.msg_id:
            self.id_mappings[proxy_id] = IdMapping(
                client_id=client_id,
                original_id=msg.msg_id,
            )
            rewritten = rewrite_command_id(msg.raw_xml, proxy_id)
        else:
            rewritten = msg.raw_xml

        _LOG.debug(f"Forwarding to Muso: {rewritten}")

        async with self.upstream_lock:
            if self.upstream_writer:
                try:
                    self.upstream_writer.write(rewritten.encode("utf-8"))
                    await self.upstream_writer.drain()
                except Exception as e:
                    _LOG.error(f"Failed to forward to Muso: {e}")
                    # Remove mapping if send failed
                    if msg.msg_id:
                        self.id_mappings.pop(proxy_id, None)

    async def _remove_client(self, client_id: int) -> None:
        """Remove a client and clean up its resources."""
        if client_id in self.clients:
            client = self.clients.pop(client_id)
            await client.close()
            _LOG.info(f"Client {client_id} removed")

            # Clean up any pending ID mappings for this client
            stale_ids = [
                pid for pid, mapping in self.id_mappings.items()
                if mapping.client_id == client_id
            ]
            for pid in stale_ids:
                del self.id_mappings[pid]
