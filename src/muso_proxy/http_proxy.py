"""HTTP/DLNA proxy for Naim Muso on port 8080."""

import logging
import re
import socket

from aiohttp import ClientSession, web

from .config import Config

_LOG = logging.getLogger(__name__)


# Template for proxy's description.xml
DESCRIPTION_XML_TEMPLATE = """<?xml version="1.0" encoding="utf-8"?>
<root xmlns="urn:schemas-upnp-org:device-1-0">
  <specVersion>
    <major>1</major>
    <minor>0</minor>
  </specVersion>
  <device>
    <dlna:X_DLNADOC xmlns:dlna="urn:schemas-dlna-org:device-1-0">DMR-1.50</dlna:X_DLNADOC>
    <deviceType>urn:schemas-upnp-org:device:MediaRenderer:1</deviceType>
    <friendlyName>{friendly_name}</friendlyName>
    <manufacturer>Naim Audio Ltd.</manufacturer>
    <manufacturerURL>http://www.naimaudio.com</manufacturerURL>
    <modelDescription>Naim Mu-so all-in-one audio player (Proxied)</modelDescription>
    <modelName>Mu-so</modelName>
    <modelNumber>20-004-0007</modelNumber>
    <modelURL>https://www.naimaudio.com/mu-so</modelURL>
    <serialNumber>PROXY-001</serialNumber>
    <UDN>{udn}</UDN>
    <iconList>
      <icon>
        <mimetype>image/jpeg</mimetype>
        <width>48</width>
        <height>48</height>
        <depth>24</depth>
        <url>/BCO_device_lrg_icon.jpg</url>
      </icon>
      <icon>
        <mimetype>image/png</mimetype>
        <width>120</width>
        <height>120</height>
        <depth>24</depth>
        <url>/BCO_device_sm_icon.png</url>
      </icon>
      <icon>
        <mimetype>image/png</mimetype>
        <width>48</width>
        <height>48</height>
        <depth>24</depth>
        <url>/BCO_device_lrg_icon.png</url>
      </icon>
    </iconList>
    <serviceList>
      <service>
        <serviceType>urn:schemas-upnp-org:service:RenderingControl:1</serviceType>
        <serviceId>urn:upnp-org:serviceId:RenderingControl</serviceId>
        <SCPDURL>/RenderingControl/desc.xml</SCPDURL>
        <controlURL>/RenderingControl/ctrl</controlURL>
        <eventSubURL>/RenderingControl/evt</eventSubURL>
      </service>
      <service>
        <serviceType>urn:schemas-upnp-org:service:ConnectionManager:1</serviceType>
        <serviceId>urn:upnp-org:serviceId:ConnectionManager</serviceId>
        <SCPDURL>/ConnectionManager/desc.xml</SCPDURL>
        <controlURL>/ConnectionManager/ctrl</controlURL>
        <eventSubURL>/ConnectionManager/evt</eventSubURL>
      </service>
      <service>
        <serviceType>urn:schemas-upnp-org:service:AVTransport:1</serviceType>
        <serviceId>urn:upnp-org:serviceId:AVTransport</serviceId>
        <SCPDURL>/AVTransport/desc.xml</SCPDURL>
        <controlURL>/AVTransport/ctrl</controlURL>
        <eventSubURL>/AVTransport/evt</eventSubURL>
      </service>
    </serviceList>
  </device>
</root>
"""


def get_local_ip() -> str:
    """Get the local IP address of this machine."""
    try:
        # Create a socket to determine local IP
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


class HttpProxy:
    """HTTP proxy for DLNA services."""

    def __init__(self, config: Config):
        self.config = config
        self.app = web.Application()
        self.runner: web.AppRunner | None = None
        self.session: ClientSession | None = None
        self.local_ip: str = ""

        # Set up routes
        self.app.router.add_get("/description.xml", self._handle_description)
        self.app.router.add_route("*", "/{path:.*}", self._proxy_request)

    async def start(self) -> None:
        """Start the HTTP proxy server."""
        self.local_ip = get_local_ip()
        self.session = ClientSession()

        self.runner = web.AppRunner(self.app)
        await self.runner.setup()

        site = web.TCPSite(self.runner, "0.0.0.0", self.config.http_port)
        await site.start()
        _LOG.info(f"HTTP proxy listening on port {self.config.http_port}")

    async def stop(self) -> None:
        """Stop the HTTP proxy server."""
        if self.session:
            await self.session.close()
        if self.runner:
            await self.runner.cleanup()

    async def _handle_description(self, request: web.Request) -> web.Response:
        """Serve the proxy's device description."""
        description = DESCRIPTION_XML_TEMPLATE.format(
            friendly_name=self.config.proxy_name,
            udn=self.config.proxy_uuid,
        )
        return web.Response(
            text=description,
            content_type="text/xml",
        )

    async def _proxy_request(self, request: web.Request) -> web.Response:
        """Proxy requests to the real Muso."""
        path = request.match_info.get("path", "")
        target_url = f"http://{self.config.muso_ip}:{self.config.muso_http_port}/{path}"

        _LOG.debug(f"Proxying {request.method} {path} -> {target_url}")

        try:
            # Read request body if present
            body = await request.read() if request.can_read_body else None

            # Forward headers (excluding Host)
            headers = {
                k: v for k, v in request.headers.items()
                if k.lower() not in ("host", "content-length")
            }

            # Handle SUBSCRIBE requests specially for callback URL
            if request.method == "SUBSCRIBE":
                callback = headers.get("CALLBACK")
                if callback:
                    # Client callback URL - we could rewrite it to proxy events
                    # For now, just pass it through
                    _LOG.debug(f"SUBSCRIBE callback: {callback}")

            # Make the request to the real Muso
            async with self.session.request(
                method=request.method,
                url=target_url,
                headers=headers,
                data=body,
                allow_redirects=False,
            ) as response:
                # Get response body
                response_body = await response.read()

                # Prepare response headers
                response_headers = {
                    k: v for k, v in response.headers.items()
                    if k.lower() not in ("content-length", "transfer-encoding", "connection")
                }

                # Rewrite URLs in XML responses
                content_type = response.headers.get("Content-Type", "")
                if "xml" in content_type.lower():
                    response_body = self._rewrite_urls(response_body)

                return web.Response(
                    body=response_body,
                    status=response.status,
                    headers=response_headers,
                )

        except Exception as e:
            _LOG.error(f"Proxy error: {e}")
            return web.Response(status=502, text=f"Proxy error: {e}")

    def _rewrite_urls(self, body: bytes) -> bytes:
        """Rewrite URLs in response body to point to proxy."""
        try:
            text = body.decode("utf-8")

            # Replace Muso IP with proxy IP in URLs
            muso_addr = f"{self.config.muso_ip}:{self.config.muso_http_port}"
            proxy_addr = f"{self.local_ip}:{self.config.http_port}"

            text = text.replace(muso_addr, proxy_addr)

            # Also handle without port if 8080
            if self.config.muso_http_port == 8080:
                text = re.sub(
                    rf"http://{re.escape(self.config.muso_ip)}:8080",
                    f"http://{self.local_ip}:{self.config.http_port}",
                    text,
                )

            return text.encode("utf-8")
        except Exception as e:
            _LOG.warning(f"Failed to rewrite URLs: {e}")
            return body
