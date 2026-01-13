"""Configuration module for Muso Proxy."""

import logging
import os
from dataclasses import dataclass


@dataclass
class Config:
    """Configuration settings for the Muso Proxy."""

    # Real Muso device IP address
    muso_ip: str

    # Ports for the proxy to listen on
    control_port: int = 15555
    http_port: int = 8080

    # Ports on the real Muso device
    muso_control_port: int = 15555
    muso_http_port: int = 8080

    # Proxy identity for SSDP
    proxy_name: str = "Muso Proxy"
    proxy_uuid: str = "uuid:muso-proxy-12345678-1234-1234-1234-123456789abc"

    # Logging
    log_level: str = "INFO"

    @classmethod
    def from_env(cls) -> "Config":
        """Load configuration from environment variables."""
        muso_ip = os.environ.get("MUSO_IP")
        if not muso_ip:
            raise ValueError("MUSO_IP environment variable is required")

        return cls(
            muso_ip=muso_ip,
            control_port=int(os.environ.get("PROXY_CONTROL_PORT", "15555")),
            http_port=int(os.environ.get("PROXY_HTTP_PORT", "8080")),
            proxy_name=os.environ.get("PROXY_NAME", "Muso Proxy"),
            log_level=os.environ.get("LOG_LEVEL", "INFO"),
        )


def setup_logging(level: str = "INFO") -> None:
    """Configure logging for the application."""
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
