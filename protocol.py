"""protocol.py - JSON paket protokolu (satır çerçevelemeli).

Her paket tek satırlık JSON'dur ve '\n' ile biter.
Tipler: hello, msg, typing, ack, bye
"""
import json
import time
import uuid

HELLO, MSG, TYPING, ACK, BYE, FILE = "hello", "msg", "typing", "ack", "bye", "file"
VALID_TYPES = {HELLO, MSG, TYPING, ACK, BYE, FILE}

# Her tip için zorunlu alanlar
REQUIRED = {
    HELLO: {"from", "peer_id", "port"},
    MSG: {"id", "from", "to", "text", "ts"},
    TYPING: {"from", "is_typing"},
    ACK: {"id", "status", "from"},
    BYE: {"from"},
    FILE: {"id", "from", "name", "size", "data", "ts"},  # data = base64
}

MAX_LINE = 8 * 1024 * 1024  # tek paket üst sınırı (dosya base64 dahil)


class ProtocolError(Exception):
    """Bozuk / eksik / bilinmeyen paket."""


def new_msg_id() -> str:
    return "m-" + uuid.uuid4().hex[:8]


def now_ts() -> str:
    return time.strftime("%H:%M")


def make_packet(ptype: str, **fields) -> dict:
    if ptype not in VALID_TYPES:
        raise ProtocolError(f"Bilinmeyen paket tipi: {ptype}")
    packet = {"type": ptype, **fields}
    missing = REQUIRED[ptype] - packet.keys()
    if missing:
        raise ProtocolError(f"{ptype} paketinde eksik alan: {sorted(missing)}")
    return packet


def encode(packet: dict) -> bytes:
    """dict -> JSON + '\\n' (UTF-8)."""
    return (json.dumps(packet, ensure_ascii=False) + "\n").encode("utf-8")


def decode(line: bytes) -> dict:
    """Tek satır -> doğrulanmış dict. Hata durumunda ProtocolError."""
    try:
        packet = json.loads(line.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise ProtocolError(f"Bozuk JSON: {e}") from e
    if not isinstance(packet, dict):
        raise ProtocolError("Paket bir JSON nesnesi olmalı")
    ptype = packet.get("type")
    if ptype not in VALID_TYPES:
        raise ProtocolError(f"Bilinmeyen paket tipi: {ptype!r}")
    missing = REQUIRED[ptype] - packet.keys()
    if missing:
        raise ProtocolError(f"{ptype} paketinde eksik alan: {sorted(missing)}")
    return packet
