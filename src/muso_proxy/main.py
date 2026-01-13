"""Main entry point for the Muso Proxy."""

import argparse
import asyncio
import logging
import signal
import sys

from .config import Config, setup_logging
from .control_proxy import ControlProxy
from .http_proxy import HttpProxy
from .ssdp import SSDPResponder

_LOG = logging.getLogger(__name__)


async def run_proxy(config: Config) -> None:
    """Run all proxy services."""
    control_proxy = ControlProxy(config)
    http_proxy = HttpProxy(config)
    ssdp = SSDPResponder(config)

    # Track shutdown
    shutdown_event = asyncio.Event()

    def signal_handler():
        _LOG.info("Shutdown signal received")
        shutdown_event.set()

    # Set up signal handlers
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, signal_handler)

    try:
        # Start all services
        _LOG.info("Starting Muso Proxy services...")

        await control_proxy.start()
        await http_proxy.start()
        await ssdp.start()

        # Send initial SSDP notification
        await ssdp.send_notify()

        _LOG.info("=" * 50)
        _LOG.info(f"Muso Proxy started successfully")
        _LOG.info(f"Proxying Muso at: {config.muso_ip}")
        _LOG.info(f"Control port: {config.control_port}")
        _LOG.info(f"HTTP port: {config.http_port}")
        _LOG.info(f"Proxy name: {config.proxy_name}")
        _LOG.info("=" * 50)

        # Wait for shutdown
        await shutdown_event.wait()

    except Exception as e:
        _LOG.error(f"Error running proxy: {e}")
        raise
    finally:
        _LOG.info("Shutting down services...")
        await ssdp.stop()
        await http_proxy.stop()
        await control_proxy.stop()
        _LOG.info("Shutdown complete")


def parse_args() -> argparse.Namespace:
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="Proxy server for Naim Muso allowing multiple control connections",
    )
    parser.add_argument(
        "muso_ip",
        nargs="?",
        help="IP address of the Naim Muso device (or use MUSO_IP env var)",
    )
    parser.add_argument(
        "--control-port",
        type=int,
        default=15555,
        help="Port for control connections (default: 15555)",
    )
    parser.add_argument(
        "--http-port",
        type=int,
        default=8080,
        help="Port for HTTP/DLNA connections (default: 8080)",
    )
    parser.add_argument(
        "--name",
        default="Muso Proxy",
        help="Friendly name for the proxy in SSDP discovery",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging level (default: INFO)",
    )
    return parser.parse_args()


def main() -> None:
    """Main entry point."""
    args = parse_args()

    setup_logging(args.log_level)

    # Build configuration
    try:
        if args.muso_ip:
            config = Config(
                muso_ip=args.muso_ip,
                control_port=args.control_port,
                http_port=args.http_port,
                proxy_name=args.name,
                log_level=args.log_level,
            )
        else:
            # Try to load from environment
            config = Config.from_env()
            # Override with CLI arguments
            config.control_port = args.control_port
            config.http_port = args.http_port
            config.proxy_name = args.name
            config.log_level = args.log_level

    except ValueError as e:
        print(f"Configuration error: {e}", file=sys.stderr)
        print("Usage: muso-proxy <MUSO_IP> or set MUSO_IP environment variable")
        sys.exit(1)

    # Run the proxy
    try:
        asyncio.run(run_proxy(config))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
