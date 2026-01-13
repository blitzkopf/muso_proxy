"""XML utilities for parsing and manipulating Naim protocol messages."""

import logging
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from enum import Enum, auto

_LOG = logging.getLogger(__name__)


class MessageType(Enum):
    """Type of message in the Naim protocol."""

    COMMAND = auto()
    REPLY = auto()
    EVENT = auto()
    ERROR = auto()


@dataclass
class ParsedMessage:
    """A parsed Naim protocol message."""

    msg_type: MessageType
    name: str
    msg_id: str | None  # Only commands and replies have IDs
    raw_xml: str
    data: dict | None = None


class MessageStreamProcessor:
    """Process a stream of XML messages from the Naim protocol.

    The incoming stream is not split on message boundaries, so we may receive
    partial messages or multiple messages in a single chunk.
    """

    def __init__(self):
        self.parser = ET.XMLPullParser(["start", "end"])
        # Fake root tag to allow parsing a stream of XML elements
        self.parser.feed("<stream>")
        self.lvl = 0
        self.message_buffer: list[ParsedMessage] = []

    def feed(self, data: str) -> None:
        """Feed data into the parser."""
        self.parser.feed(data)
        for event, elem in self.parser.read_events():
            if event == "start":
                self.lvl += 1
            elif event == "end":
                self.lvl -= 1
                if self.lvl == 1:
                    # Complete top-level element
                    parsed = self._parse_element(elem)
                    if parsed:
                        self.message_buffer.append(parsed)

    def read_messages(self) -> list[ParsedMessage]:
        """Return all complete messages and clear the buffer."""
        messages = self.message_buffer
        self.message_buffer = []
        return messages

    def _parse_element(self, elem: ET.Element) -> ParsedMessage | None:
        """Parse a single XML element into a ParsedMessage."""
        tag = elem.tag
        raw_xml = ET.tostring(elem, encoding="unicode")

        if tag == "command":
            name = self._get_child_text(elem, "name")
            msg_id = self._get_child_text(elem, "id")
            return ParsedMessage(
                msg_type=MessageType.COMMAND,
                name=name or "",
                msg_id=msg_id,
                raw_xml=raw_xml,
            )

        elif tag == "reply":
            name = elem.get("name", "")
            msg_id = elem.get("id")
            return ParsedMessage(
                msg_type=MessageType.REPLY,
                name=name,
                msg_id=msg_id,
                raw_xml=raw_xml,
            )

        elif tag == "event":
            name = elem.get("name", "")
            return ParsedMessage(
                msg_type=MessageType.EVENT,
                name=name,
                msg_id=None,
                raw_xml=raw_xml,
            )

        elif tag == "error":
            name = self._get_child_text(elem, "name")
            msg_id = self._get_child_text(elem, "id")
            return ParsedMessage(
                msg_type=MessageType.ERROR,
                name=name or "",
                msg_id=msg_id,
                raw_xml=raw_xml,
            )

        _LOG.warning(f"Unknown element type: {tag}")
        return None

    def _get_child_text(self, elem: ET.Element, child_name: str) -> str | None:
        """Get text content of a child element."""
        child = elem.find(child_name)
        if child is not None:
            return child.text
        return None


def rewrite_command_id(xml_str: str, new_id: str) -> str:
    """Rewrite the ID in a command XML string.

    Commands have structure:
    <command>
        <name>CommandName</name>
        <id>123</id>
        ...
    </command>
    """
    # Use regex for efficiency - avoids full parse/serialize cycle
    return re.sub(
        r"(<command>.*?<id>)(\d+)(</id>)",
        rf"\g<1>{new_id}\g<3>",
        xml_str,
        flags=re.DOTALL,
    )


def rewrite_reply_id(xml_str: str, new_id: str) -> str:
    """Rewrite the ID in a reply XML string.

    Replies have structure:
    <reply name="CommandName" id="123">...</reply>
    """
    return re.sub(
        r'(<reply\s+[^>]*id=")(\d+)(")',
        rf"\g<1>{new_id}\g<3>",
        xml_str,
    )


def rewrite_error_id(xml_str: str, new_id: str) -> str:
    """Rewrite the ID in an error XML string.

    Errors have structure:
    <error>
        <name>CommandName</name>
        <id>123</id>
        ...
    </error>
    """
    return re.sub(
        r"(<error>.*?<id>)(\d+)(</id>)",
        rf"\g<1>{new_id}\g<3>",
        xml_str,
        flags=re.DOTALL,
    )


def extract_command_id(xml_str: str) -> str | None:
    """Extract the ID from a command XML string."""
    match = re.search(r"<command>.*?<id>(\d+)</id>", xml_str, flags=re.DOTALL)
    return match.group(1) if match else None


def extract_reply_id(xml_str: str) -> str | None:
    """Extract the ID from a reply XML string."""
    match = re.search(r'<reply\s+[^>]*id="(\d+)"', xml_str)
    return match.group(1) if match else None


def extract_error_id(xml_str: str) -> str | None:
    """Extract the ID from an error XML string."""
    match = re.search(r"<error>.*?<id>(\d+)</id>", xml_str, flags=re.DOTALL)
    return match.group(1) if match else None
