#!/usr/bin/env python3
"""
APRS Messenger - a simple two-pane APRS messaging client over KISS TCP.

Self-contained: all config, logs, and data live in ./data next to this
script. Delete the folder and nothing is left elsewhere on the system.

Requires: PyGObject (GTK4), Python 3 stdlib only otherwise.
"""

import gi
gi.require_version("Gtk", "4.0")
from gi.repository import Gtk, GLib, Gio, Pango

import json
import math
import os
import re
import socket
import sqlite3
import struct
import threading
import queue
import time
from functools import partial
from pathlib import Path
from datetime import datetime

# --------------------------------------------------------------------------
# Paths - self-contained next to the script for a direct run (the original
# design goal). Inside a Flatpak sandbox /app is read-only at runtime, so
# FLATPAK_ID (always set inside the sandbox) signals to use the standard
# Flatpak data location instead - Flatpak grants write access there with
# no extra sandbox permissions needed.
# --------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
if os.environ.get("FLATPAK_ID"):
    xdg_data_home = Path(os.environ.get("XDG_DATA_HOME", Path.home() / ".local/share"))
    DATA_DIR = xdg_data_home / "aprs-messenger"
else:
    DATA_DIR = BASE_DIR / "data"
CONFIG_PATH = DATA_DIR / "config.json"
DB_PATH = DATA_DIR / "messages.db"

# Message ack retry - RF only. APRS-IS is TCP-backed already; if an ack
# doesn't come back over IS, retransmitting won't fix an offline peer, so
# retry logic is scoped to the KISS/RF transport exclusively.
# Comment field on a non-timestamped position report ('!' type, which is what
# our beacon sends) is capped at 43 chars per the APRS spec's packet-length
# table (1 DTI + 8 lat + 1 table + 9 lon + 1 symbol + 43 comment = 63 bytes).
BEACON_COMMENT_MAX_LEN = 43

ACK_RETRY_INTERVAL_SEC = 30
ACK_MAX_RETRIES = 3

# A message relayed by multiple igates/digipeaters arrives as multiple
# distinct RF/IS frames carrying the same sender+msgid+text. Treat repeats
# within this window as duplicate copies of one transmission, not new
# messages - otherwise every gate that hears it triggers its own store/
# ack/notification.
MSG_DEDUP_WINDOW_SEC = 120

MSG_HISTORY_RETENTION_DAYS = 30

# APRS-IS staleness/keepalive. aprsc sends its own periodic '#' comment
# lines roughly every 20s, so real traffic (or at least those comments)
# should arrive far more often than this - if nothing at all has come in
# for this long, the socket is presumed dead even though no error was
# ever raised. 60s matches APRSISCE/32's own long-standing default for
# this same "quiet time" concept - the server's heartbeat is what makes
# it reliable, not anything the client sends, so this works even over
# rougher links (their docs cite cellular roaming) without needing the
# client to prove itself via outbound traffic.
# The data-stream port (14580) that shows up in an aprsc/javAPRSSrvr
# server banner is never the right port for a browser - each server runs
# its own human-readable status page on this port instead.
APRS_IS_STATUS_PORT = 14501

APRS_IS_STALE_SEC = 60
# How often we proactively send *something*, purely as a defensive
# fallback for a path-level NAT/firewall that specifically needs
# outbound traffic to keep its mapping open - the staleness check above
# does the real liveness detection off the server's own heartbeat, so
# this can stay well above a typical mobile beacon interval without
# weakening detection at all; _last_tx is updated by any send, so an
# active beacon schedule suppresses this entirely on its own.
APRS_IS_KEEPALIVE_SEC = 120
# Reconnect backoff after an unexpected drop (not a user-requested
# disconnect()) - starts fast, caps out so a persistent outage doesn't
# hammer the server with connection attempts.
APRS_IS_RECONNECT_BACKOFF = (5, 10, 30, 60)
# A connection that stayed up at least this long before dropping is
# treated as having been genuinely healthy, so the backoff resets to the
# top rather than continuing to climb - a single blip after hours of
# good traffic shouldn't be punished the same as a server that's
# actually down right now.
APRS_IS_HEALTHY_UPTIME_SEC = 60
# Independent, main-thread backstop - fires if the active transport (either
# one) produces literally no event for this long, regardless of what its
# own background thread is doing or why. Set comfortably above
# APRS_IS_STALE_SEC so a normal internal recovery has time to complete
# first; this only kicks in when that hasn't happened.
TRANSPORT_WATCHDOG_SEC = 90

# How often a one-line GPS status/position note gets appended to the
# Traffic Monitor while GPS is the active location source - just enough
# to confirm it's alive at a glance. The actual fix used for beaconing
# (_effective_location) is unaffected and always uses the latest position.
GPS_STATUS_INTERVAL_SEC = 30

# AX.25 destination field ("tocall") identifies the originating software to
# receivers/aprs.fi/etc. - plain "APRS" is a legacy placeholder Direwolf and
# others flag as obsolete. APZ### is the reserved experimental range for
# unregistered/personal-use software (no registration needed per
# https://github.com/aprsorg/aprs-deviceid/blob/main/ALLOCATING.md); once
# this app is actually distributed to others, request a proper tocall via
# a GitHub issue on that repo and swap it in here.
APRS_TOCALL = "APZAM1"

DEFAULT_CONFIG = {
    "transport": "kiss",   # "kiss" (RF via TNC) or "aprs_is" (internet)
    "kiss_host": "127.0.0.1",
    "kiss_port": 8001,
    "aprs_is_host": "noam.aprs2.net",
    "aprs_is_port": 14580,
    "aprs_is_passcode": "",     # your callsign's APRS-IS passcode; "-1" = read-only
    "aprs_is_filter": "",       # optional server-side filter, e.g. "r/40.7/-74.0/50"
    "callsign": "N0CALL",
    "lat": None,   # decimal degrees, e.g. 40.7128 (positive = N, negative = S)
    "lon": None,   # decimal degrees, e.g. -74.0060 (positive = E, negative = W)
    "symbol_table": "/",
    "symbol_code": "-",   # '-' = house (QTH); see APRS symbol table for others
    "path": "WIDE1-1,WIDE2-1",  # digipeater path; blank = direct/simplex only,
                                 # ignored entirely for the aprs_is transport
    "beacon_interval_min": 0,   # auto-beacon every N minutes; 0 = manual only
    "beacon_comment": "APRS Messenger",  # max 43 chars, see BEACON_COMMENT_MAX_LEN
    "location_source": "manual",  # "manual" (lat/lon above) or "gpsd" (live)
    "gpsd_host": "127.0.0.1",
    "gpsd_port": 2947,
}


def load_config() -> dict:
    DATA_DIR.mkdir(exist_ok=True)
    if CONFIG_PATH.exists():
        try:
            cfg = json.loads(CONFIG_PATH.read_text())
            merged = dict(DEFAULT_CONFIG)
            merged.update(cfg)
            return merged
        except (json.JSONDecodeError, OSError):
            pass
    return dict(DEFAULT_CONFIG)


def save_config(cfg: dict) -> None:
    DATA_DIR.mkdir(exist_ok=True)
    CONFIG_PATH.write_text(json.dumps(cfg, indent=2))


# --------------------------------------------------------------------------
# KISS framing (RFC-ish, per TNC KISS protocol spec)
# --------------------------------------------------------------------------

FEND = 0xC0
FESC = 0xDB
TFEND = 0xDC
TFESC = 0xDD


def kiss_escape(payload: bytes) -> bytes:
    out = bytearray()
    for b in payload:
        if b == FEND:
            out += bytes([FESC, TFEND])
        elif b == FESC:
            out += bytes([FESC, TFESC])
        else:
            out.append(b)
    return bytes(out)


def kiss_unescape(payload: bytes) -> bytes:
    out = bytearray()
    i = 0
    while i < len(payload):
        b = payload[i]
        if b == FESC and i + 1 < len(payload):
            nxt = payload[i + 1]
            if nxt == TFEND:
                out.append(FEND)
                i += 2
                continue
            elif nxt == TFESC:
                out.append(FESC)
                i += 2
                continue
        out.append(b)
        i += 1
    return bytes(out)


def kiss_wrap(ax25_frame: bytes, port: int = 0) -> bytes:
    """Wrap a raw AX.25 frame in a KISS data frame for TX."""
    cmd = bytes([(port & 0x0F) << 4 | 0x00])  # port/data-frame command byte
    body = kiss_escape(cmd + ax25_frame)
    return bytes([FEND]) + body + bytes([FEND])


class KissFrameExtractor:
    """Feed raw socket bytes in; get complete AX.25 frames out."""

    def __init__(self):
        self._buf = bytearray()
        self._in_frame = False

    def feed(self, data: bytes):
        frames = []
        for b in data:
            if b == FEND:
                if self._in_frame and self._buf:
                    frames.append(bytes(self._buf))
                self._buf = bytearray()
                self._in_frame = True
            elif self._in_frame:
                self._buf.append(b)
        out = []
        for raw in frames:
            unesc = kiss_unescape(bytes(raw))
            if len(unesc) < 2:
                continue
            # first byte is port/command, drop it; rest is AX.25 frame
            out.append(unesc[1:])
        return out


# --------------------------------------------------------------------------
# AX.25 address field - UI frames only (APRS never uses connected mode)
# --------------------------------------------------------------------------

def encode_callsign_field(callsign: str, ssid: int, last: bool,
                           c_bit: bool = False) -> bytes:
    call = callsign.upper().strip()
    call = (call + "      ")[:6]  # pad/truncate to 6 chars
    out = bytearray(b << 1 for b in call.encode("ascii"))
    ssid_byte = 0x60 | ((ssid & 0x0F) << 1)
    if c_bit:
        ssid_byte |= 0x80
    if last:
        ssid_byte |= 0x01
    out.append(ssid_byte)
    return bytes(out)


def parse_callsign(call: str):
    """'K6EQ-1' -> ('K6EQ', 1). No dash -> SSID 0."""
    if "-" in call:
        base, ssid = call.split("-", 1)
        return base.upper(), int(ssid)
    return call.upper(), 0


def build_ui_frame(src: str, dst: str, info: bytes,
                    path: list[str] | None = None) -> bytes:
    """Build a raw AX.25 UI frame: dst, src, [digis], control, pid, info."""
    path = path or []
    dst_call, dst_ssid = parse_callsign(dst)
    src_call, src_ssid = parse_callsign(src)

    addr = bytearray()
    addr += encode_callsign_field(dst_call, dst_ssid, last=False)
    addr += encode_callsign_field(src_call, src_ssid, last=(len(path) == 0))
    for i, digi in enumerate(path):
        digi_call, digi_ssid = parse_callsign(digi)
        addr += encode_callsign_field(digi_call, digi_ssid,
                                       last=(i == len(path) - 1))

    control = bytes([0x03])  # UI frame
    pid = bytes([0xF0])      # no layer 3
    return bytes(addr) + control + pid + info


def decode_address_field(raw: bytes):
    """Decode one 7-byte AX.25 address field.
    Returns (callsign_str, is_last, has_been_repeated)."""
    chars = bytes(b >> 1 for b in raw[:6]).decode("ascii", errors="replace").strip()
    ssid_byte = raw[6]
    ssid = (ssid_byte >> 1) & 0x0F
    is_last = bool(ssid_byte & 0x01)
    has_repeated = bool(ssid_byte & 0x80)  # digipeater H-bit
    call = f"{chars}-{ssid}" if ssid else chars
    return call, is_last, has_repeated


def parse_ui_frame(frame: bytes):
    """Parse a raw AX.25 UI frame. Returns dict or None if not a UI frame."""
    if len(frame) < 15:
        return None
    pos = 0
    dst, _, _ = decode_address_field(frame[pos:pos + 7]); pos += 7
    src, last, _ = decode_address_field(frame[pos:pos + 7]); pos += 7
    path = []
    while not last:
        if pos + 7 > len(frame):
            return None
        digi, last, repeated = decode_address_field(frame[pos:pos + 7])
        if repeated:
            digi += "*"  # marks "digipeated up to here", same convention Direwolf uses
        path.append(digi)
        pos += 7
    if pos + 2 > len(frame):
        return None
    control, pid = frame[pos], frame[pos + 1]
    pos += 2
    if control != 0x03:
        return None  # only care about UI frames
    info = frame[pos:]
    return {"dst": dst, "src": src, "path": path, "pid": pid, "info": info}


def parse_tnc2_line(line: str):
    """Parse one APRS-IS TNC2-format line: 'SRC>DST,PATH1,PATH2:info'.

    Returns the same shape as parse_ui_frame() so both transports feed
    the rest of the app identically. Returns None for anything that
    isn't a normal station packet (server comments, malformed lines).
    """
    line = line.strip()
    if not line or line.startswith("#") or ">" not in line or ":" not in line:
        return None
    src, rest = line.split(">", 1)
    route, info = rest.split(":", 1)
    parts = [p for p in route.split(",") if p]
    if not parts:
        return None
    dst, path = parts[0], parts[1:]
    return {"dst": dst, "src": src.strip(), "path": path, "pid": 0xF0,
            "info": info.encode("ascii", errors="replace")}


def unwrap_third_party(ui: dict) -> dict:
    """Igates relay traffic between RF and APRS-IS using the '}' third-party
    header: the info field is itself a full 'SRC>DST,PATH:info' packet
    wrapped inside the outer RF frame. This is how acks/messages routed
    through a gate actually arrive - unwrap to the embedded packet so the
    rest of the app (message parsing, ack matching) sees the real sender
    and content instead of the relaying station's info field."""
    info = ui.get("info") or b""
    if info[:1] != b"}":
        return ui
    inner_text = info[1:].decode("ascii", errors="replace")
    inner = parse_tnc2_line(inner_text)
    return inner if inner else ui


# --------------------------------------------------------------------------
# APRS message layer - just the ':' data type (messages, acks, rejects)
# --------------------------------------------------------------------------

def build_message_info(addressee: str, text: str, msgid: str | None) -> bytes:
    addressee_field = (addressee.upper() + " " * 9)[:9]
    body = f":{addressee_field}:{text}"
    if msgid:
        body += f"{{{msgid}"
    return body.encode("ascii", errors="replace")


def build_ack_info(addressee: str, msgid: str) -> bytes:
    addressee_field = (addressee.upper() + " " * 9)[:9]
    return f":{addressee_field}:ack{msgid}".encode("ascii", errors="replace")


def parse_message_info(info: bytes):
    """Parse a ':'-type info field. Returns dict or None if not a message.

    The spec pads the addressee to a fixed 9 chars before the closing ':',
    but plenty of real-world software (APRSdroid among them) sends it
    unpadded - just the callsign then ':'. Locating the colon instead of
    assuming it sits at a fixed offset handles both."""
    if not info or info[0:1] != b":":
        return None
    try:
        text = info.decode("ascii", errors="replace")
    except Exception:
        return None
    colon_idx = text.find(":", 1)
    if colon_idx == -1 or colon_idx > 10:  # spec caps the addressee at 9 chars
        return None
    addressee = text[1:colon_idx].strip()
    rest = text[colon_idx + 1:]

    if rest.startswith("ack"):
        return {"type": "ack", "addressee": addressee, "msgid": rest[3:].strip()}
    if rest.startswith("rej"):
        return {"type": "rej", "addressee": addressee, "msgid": rest[3:].strip()}

    msgid = None
    if "{" in rest:
        msg_text, _, msgid = rest.partition("{")
    else:
        msg_text = rest
    return {"type": "msg", "addressee": addressee, "text": msg_text.rstrip(),
            "msgid": msgid.strip() if msgid else None}


# --------------------------------------------------------------------------
# APRS position/beacon - required so APRS-IS igates know where to route
# messages back to your station. Without a heard position, gates have no
# path to route replies through and will drop them.
# --------------------------------------------------------------------------

def decimal_to_aprs_lat(lat: float) -> str:
    """Decimal degrees -> APRS 'ddmm.mmN'/'ddmm.mmS' (8 chars)."""
    if not -90 <= lat <= 90:
        raise ValueError("latitude out of range (-90..90)")
    hemi = "N" if lat >= 0 else "S"
    lat = abs(lat)
    deg = int(lat)
    minutes = (lat - deg) * 60
    return f"{deg:02d}{minutes:05.2f}{hemi}"


def decimal_to_aprs_lon(lon: float) -> str:
    """Decimal degrees -> APRS 'dddmm.mmE'/'dddmm.mmW' (9 chars)."""
    if not -180 <= lon <= 180:
        raise ValueError("longitude out of range (-180..180)")
    hemi = "E" if lon >= 0 else "W"
    lon = abs(lon)
    deg = int(lon)
    minutes = (lon - deg) * 60
    return f"{deg:03d}{minutes:05.2f}{hemi}"


def build_position_info(lat: float, lon: float, symbol_table: str = "/",
                         symbol_code: str = "-", comment: str = "") -> bytes:
    """Build a '!'-type (no timestamp) position report info field."""
    lat_str = decimal_to_aprs_lat(lat)
    lon_str = decimal_to_aprs_lon(lon)
    body = f"!{lat_str}{symbol_table}{lon_str}{symbol_code}{comment}"
    return body.encode("ascii", errors="replace")


def aprs_lat_to_decimal(s: str):
    """APRS 'ddmm.mmN' -> decimal degrees, or None if not that format
    (e.g. compressed-format positions, which use base-91 chars here
    instead of digits - out of scope, falls back to raw display)."""
    try:
        deg = int(s[0:2])
        minutes = float(s[2:7])
        hemi = s[7]
        if hemi not in "NS":
            return None
        val = deg + minutes / 60
        return -val if hemi == "S" else val
    except (ValueError, IndexError):
        return None


def aprs_lon_to_decimal(s: str):
    """APRS 'dddmm.mmW' -> decimal degrees, or None if not that format."""
    try:
        deg = int(s[0:3])
        minutes = float(s[3:8])
        hemi = s[8]
        if hemi not in "EW":
            return None
        val = deg + minutes / 60
        return -val if hemi == "W" else val
    except (ValueError, IndexError):
        return None


WX_RE = re.compile(
    r"^(?P<wind_dir>\d{3}|\.\.\.)/(?P<wind_speed>\d{3}|\.\.\.)"
    r"g(?P<gust>\d{3}|\.\.\.)"
    r"t(?P<temp>-?\d{2,3}|\.\.\.)"
    r"(?:r(?P<rain_1h>\d{3}))?"
    r"(?:p(?P<rain_24h>\d{3}))?"
    r"(?:P(?P<rain_midnight>\d{3}))?"
    r"(?:h(?P<humidity>\d{2}))?"
    r"(?:b(?P<pressure>\d{5}))?"
)


def parse_weather_extension(text: str):
    """Parse the fixed-format wind/temp/rain/humidity/pressure fields that
    follow a weather-station ('_' symbol) position report. Returns None if
    the text doesn't match the expected layout."""
    m = WX_RE.match(text)
    if not m:
        return None
    return {k: v for k, v in m.groupdict().items() if v is not None}


def parse_position_info(info: bytes):
    """Parse a '!'/'='/'/'/'@' position report (uncompressed lat/lon only -
    compressed-format and Mic-E positions are out of scope and return None,
    falling back to raw display). Returns dict with lat/lon/symbol/comment,
    plus a 'weather' key if the symbol indicates a weather station and the
    comment parses as one."""
    if not info:
        return None
    dti = info[0:1]
    if dti not in (b"!", b"=", b"/", b"@"):
        return None

    body = info[1:]
    timestamp = None
    if dti in (b"/", b"@"):
        if len(body) < 7:
            return None
        timestamp = body[0:7].decode("ascii", errors="replace")
        body = body[7:]

    if len(body) < 19:
        return None
    try:
        lat_str = body[0:8].decode("ascii")
        table = body[8:9].decode("ascii")
        lon_str = body[9:18].decode("ascii")
        symbol = body[18:19].decode("ascii")
    except UnicodeDecodeError:
        return None

    lat = aprs_lat_to_decimal(lat_str)
    lon = aprs_lon_to_decimal(lon_str)
    if lat is None or lon is None:
        return None  # not uncompressed lat/lon format (e.g. compressed/Mic-E)

    comment = body[19:].decode("ascii", errors="replace")
    result = {"lat": lat, "lon": lon, "symbol_table": table,
              "symbol_code": symbol, "timestamp": timestamp, "comment": comment}
    if symbol == "_":
        wx = parse_weather_extension(comment)
        if wx:
            result["weather"] = wx
    return result


def parse_status_info(info: bytes):
    """Parse a '>'-type status report. Just free text, optionally preceded
    by a 7-char timestamp - low complexity, no field structure to decode."""
    if info[0:1] != b">":
        return None
    text = info[1:].decode("ascii", errors="replace")
    if len(text) >= 7 and text[6] == "z" and text[:6].isdigit():
        text = text[7:]
    return {"text": text.strip()}


def parse_mic_e(dst: str, info: bytes):
    """Parse a Mic-E position report (DTI \"'\" or \"`\"). Latitude, a
    3-bit message status, and part of the longitude are packed into the
    destination callsign field rather than the info field - that's the
    whole trick of the format, fitting a full position report into the
    shortest possible transmission for squeezing into a voice PTT.

    Algorithm and character-mapping tables verified against Direwolf's
    decode_aprs.c (the reference open-source APRS decoder), since a
    subtly wrong bit here produces a wrong-but-plausible position
    instead of an obvious failure. Any character or field that doesn't
    decode cleanly returns None rather than guessing - same fallback-
    to-raw-display philosophy as the rest of this module.

    Returns a dict shaped like parse_position_info()'s result (lat,
    lon, symbol_table, symbol_code, comment) plus speed_mph, course,
    and status, or None if this isn't a valid Mic-E frame."""
    if not info or info[0:1] not in (b"'", b"`"):
        return None
    if len(info) < 9:
        return None

    dst_base = dst.split("-", 1)[0][:6]
    if len(dst_base) != 6:
        return None

    std_msg = 0
    cust_msg = 0

    def digit(c: str, mask: int):
        nonlocal std_msg, cust_msg
        if "0" <= c <= "9":
            return ord(c) - ord("0")
        if "A" <= c <= "J":
            cust_msg |= mask
            return ord(c) - ord("A")
        if "P" <= c <= "Y":
            std_msg |= mask
            return ord(c) - ord("P")
        if c == "K":
            cust_msg |= mask
            return 0
        if c == "L":
            return 0
        if c == "Z":
            std_msg |= mask
            return 0
        return None  # invalid character

    masks = (4, 2, 1, 0, 0, 0)
    d = [digit(dst_base[i], masks[i]) for i in range(6)]
    if any(v is None for v in d):
        return None

    lat = d[0] * 10 + d[1] + (d[2] * 1000 + d[3] * 100 + d[4] * 10 + d[5]) / 6000.0

    # Positions 3, 4, 5 do double duty: their numeric value (above) feeds
    # the latitude, and independently, the raw character at each position
    # separately encodes N/S, the longitude-offset flag, and E/W.
    c3 = dst_base[3]
    if c3.isdigit() or c3 == "L":
        lat = -lat  # South
    elif not ("P" <= c3 <= "Z"):
        return None  # invalid N/S encoding

    c4 = dst_base[4]
    if c4.isdigit() or c4 == "L":
        lon_offset = False
    elif "P" <= c4 <= "Z":
        lon_offset = True
    else:
        return None  # invalid longitude-offset encoding

    lon_deg_ch = info[1]
    if lon_offset and 118 <= lon_deg_ch <= 127:
        lon = lon_deg_ch - 118           # 0-9 degrees
    elif not lon_offset and 38 <= lon_deg_ch <= 127:
        lon = (lon_deg_ch - 38) + 10     # 10-99 degrees
    elif lon_offset and 108 <= lon_deg_ch <= 117:
        lon = (lon_deg_ch - 108) + 100   # 100-109 degrees
    elif lon_offset and 38 <= lon_deg_ch <= 107:
        lon = (lon_deg_ch - 38) + 110    # 110-179 degrees
    else:
        return None

    lon_min_ch = info[2]
    if 88 <= lon_min_ch <= 97:
        lon += (lon_min_ch - 88) / 60.0           # 0-9 minutes
    elif 38 <= lon_min_ch <= 87:
        lon += ((lon_min_ch - 38) + 10) / 60.0    # 10-59 minutes
    else:
        return None

    lon_hmin_ch = info[3]
    if 28 <= lon_hmin_ch <= 127:
        lon += (lon_hmin_ch - 28) / 6000.0        # hundredths of a minute
    else:
        return None

    c5 = dst_base[5]
    if c5.isdigit() or c5 == "L":
        pass  # East
    elif "P" <= c5 <= "Z":
        lon = -lon  # West
    else:
        return None

    symbol_code = chr(info[7])
    symbol_table = chr(info[8])
    if symbol_table not in ("/", "\\") and not (symbol_table.isupper() or symbol_table.isdigit()):
        symbol_table = "/"

    std_text = ["Emergency", "Priority", "Special", "Committed", "Returning",
                "In Service", "En Route", "Off Duty"]
    cust_text = ["Emergency", "Custom-6", "Custom-5", "Custom-4", "Custom-3",
                 "Custom-2", "Custom-1", "Custom-0"]
    if std_msg == 0 and cust_msg == 0:
        status = "Emergency"
    elif std_msg == 0:
        status = cust_text[cust_msg]
    elif cust_msg == 0:
        status = std_text[std_msg]
    else:
        status = None  # mixed/invalid encoding - not worth surfacing

    sc0, sc1, sc2 = info[4], info[5], info[6]
    n = ((sc0 - 28) * 10) + ((sc1 - 28) // 10)
    if n >= 800:
        n -= 800
    speed_mph = n * 1.15077945 if n else None  # 1 knot = 1.15077945 mph

    n2 = ((sc1 - 28) % 10) * 100 + (sc2 - 28)
    if n2 >= 400:
        n2 -= 400
    if n2 == 0:
        course = None
    elif n2 == 360:
        course = 0
    else:
        course = n2

    comment = info[9:].decode("ascii", errors="replace").rstrip("\r")

    return {
        "lat": lat, "lon": lon,
        "symbol_table": symbol_table, "symbol_code": symbol_code,
        "speed_mph": speed_mph, "course": course, "status": status,
        "comment": comment,
    }


def format_latlon(lat: float, lon: float) -> str:
    ns = "N" if lat >= 0 else "S"
    ew = "E" if lon >= 0 else "W"
    return f"{abs(lat):.4f}\u00b0{ns} {abs(lon):.4f}\u00b0{ew}"


_EARTH_RADIUS_MILES = 3958.8

_COMPASS_POINTS = [
    "north", "northeast", "east", "southeast",
    "south", "southwest", "west", "northwest",
]


def haversine_distance_bearing(lat1, lon1, lat2, lon2):
    """Great-circle distance in statute miles and initial bearing in
    degrees (0=north, 90=east) from (lat1, lon1) to (lat2, lon2)."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = (math.sin(dphi / 2) ** 2
         + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2)
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    distance = _EARTH_RADIUS_MILES * c

    y = math.sin(dlambda) * math.cos(phi2)
    x = (math.cos(phi1) * math.sin(phi2)
         - math.sin(phi1) * math.cos(phi2) * math.cos(dlambda))
    bearing = (math.degrees(math.atan2(y, x)) + 360) % 360
    return distance, bearing


def bearing_to_compass(degrees: float) -> str:
    idx = int((degrees + 22.5) // 45) % 8
    return _COMPASS_POINTS[idx]


# Matches the "103.1 miles away, southwest" note appended to POS/WX lines,
# so it can be found and highlighted after the fact without threading an
# extra parameter through every call site that builds a display line.
_DISTANCE_NOTE_RE = re.compile(r"\d+(?:\.\d+)? miles away, \w+")

_URL_RE = re.compile(r"https?://\S+")
_IP_PORT_RE = re.compile(
    r"\b(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d):\d{1,5}\b")
_LINK_TRAILING_PUNCT = ".,;:!?)]}'\""


def find_link_spans(line: str):
    """(start, end, uri) for every clickable http(s) URL or bare IP:port
    address in line - trims common trailing punctuation that ended a
    sentence rather than being part of the URL, and skips bare IP:port
    matches that just landed inside a URL already matched (its host:port
    portion), so nothing gets double-tagged."""
    spans = []
    for m in _URL_RE.finditer(line):
        start, end, text = m.start(), m.end(), m.group()
        while text and text[-1] in _LINK_TRAILING_PUNCT:
            text = text[:-1]
            end -= 1
        if text:
            spans.append((start, end, text))
    for m in _IP_PORT_RE.finditer(line):
        start, end = m.start(), m.end()
        if any(s < end and start < e for s, e, _ in spans):
            continue  # already covered by a URL match above
        spans.append((start, end, f"http://{m.group()}"))
    return spans


def wrap_links_in_parens(line: str, spans: list):
    """Given line and its find_link_spans() results, returns (new_line,
    new_spans) with each link wrapped in literal parentheses so every
    clickable link looks visually uniform - separated from surrounding
    text the same way regardless of whether a station happened to
    punctuate their own message that way. Skips wrapping a link that's
    already parenthesized in the original text (e.g. a station's own
    "(https://wpsd.radio)"), rather than adding a second, redundant pair.
    new_spans gives the inner link text's position in the new string -
    never including the parentheses themselves, matching how an
    already-parenthesized link's tag never covers its own parens either."""
    if not spans:
        return line, spans
    spans = sorted(spans, key=lambda s: s[0])
    out = []
    new_spans = []
    pos = 0
    delta = 0
    for start, end, uri in spans:
        already_wrapped = (start > 0 and line[start - 1] == "("
                            and end < len(line) and line[end] == ")")
        out.append(line[pos:start])
        new_start = start + delta
        if not already_wrapped:
            out.append("(")
            delta += 1
            new_start = start + delta
        out.append(line[start:end])
        new_end = new_start + (end - start)
        if not already_wrapped:
            out.append(")")
            delta += 1
        new_spans.append((new_start, new_end, uri))
        pos = end
    out.append(line[pos:])
    return "".join(out), new_spans


def format_is_status_line(data: str):
    """For the periodic aprsc/javAPRSSrvr banner ('# aprsc ... GMT NINTH
    205.233.35.46:14580') that ends with the backend server's own
    IP:port - that's always the 14580 data-stream address, not a web
    interface, so linking it as-is would just open a raw socket in a
    browser. Returns (display_text, link_label, uri) with the IP:port
    swapped for a '(connection status)' label - parenthesized to match
    how links already appear elsewhere in station status text, e.g.
    "Powered by WPSD (https://wpsd.radio)" - pointing at that same
    server's actual status page. Only the label itself is clickable, not
    the surrounding parentheses, same as those existing links. Returns
    None if this status line doesn't contain that pattern (e.g. the
    plain version-only banner with no server address at all)."""
    m = _IP_PORT_RE.search(data)
    if not m:
        return None
    ip = m.group().rsplit(":", 1)[0]
    display = data[:m.start()] + "(connection status)" + data[m.end():]
    uri = f"http://{ip}:{APRS_IS_STATUS_PORT}/"
    return display, "connection status", uri


def format_weather(wx: dict) -> str:
    parts = []
    if wx.get("wind_dir") not in (None, "..."):
        parts.append(f"wind {wx['wind_dir']}\u00b0")
    if wx.get("wind_speed") not in (None, "..."):
        parts.append(f"{wx['wind_speed']} mph")
    if wx.get("gust") not in (None, "..."):
        parts.append(f"gust {wx['gust']} mph")
    if wx.get("temp") not in (None, "..."):
        parts.append(f"{wx['temp']}\u00b0F")
    if wx.get("rain_1h") is not None:
        parts.append(f"rain(1h) {int(wx['rain_1h']) / 100:.2f}in")
    if wx.get("rain_24h") is not None:
        parts.append(f"rain(24h) {int(wx['rain_24h']) / 100:.2f}in")
    if wx.get("rain_midnight") is not None:
        parts.append(f"rain(day) {int(wx['rain_midnight']) / 100:.2f}in")
    if wx.get("humidity") is not None:
        h = int(wx["humidity"])
        parts.append(f"humidity {100 if h == 0 else h}%")
    if wx.get("pressure") is not None:
        parts.append(f"{int(wx['pressure']) / 10:.1f}mb")
    return ", ".join(parts)


# --------------------------------------------------------------------------
# Storage
# --------------------------------------------------------------------------

class MessageStore:
    def __init__(self, path: Path):
        DATA_DIR.mkdir(exist_ok=True)
        self._conn = sqlite3.connect(str(path), check_same_thread=False)
        self._lock = threading.Lock()
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                peer TEXT NOT NULL,
                direction TEXT NOT NULL,   -- 'in' or 'out'
                text TEXT NOT NULL,
                msgid TEXT,
                ack_status TEXT DEFAULT 'none',  -- none/pending/acked/timeout
                ts REAL NOT NULL
            )
        """)
        self._conn.commit()

    def add_message(self, peer: str, direction: str, text: str,
                     msgid: str | None, ack_status: str = "none") -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO messages (peer, direction, text, msgid, "
                "ack_status, ts) VALUES (?, ?, ?, ?, ?, ?)",
                (peer, direction, text, msgid, ack_status, time.time()),
            )
            self._conn.commit()
            return cur.lastrowid

    def update_ack_status(self, peer: str, msgid: str, status: str):
        with self._lock:
            self._conn.execute(
                "UPDATE messages SET ack_status = ? WHERE peer = ? AND msgid = ?",
                (status, peer, msgid),
            )
            self._conn.commit()

    def conversations(self):
        with self._lock:
            cur = self._conn.execute("""
                SELECT peer, MAX(ts) as last_ts
                FROM messages GROUP BY peer ORDER BY last_ts DESC
            """)
            return cur.fetchall()

    def thread(self, peer: str):
        with self._lock:
            cur = self._conn.execute(
                "SELECT direction, text, ack_status, ts FROM messages "
                "WHERE peer = ? ORDER BY ts ASC",
                (peer,),
            )
            return cur.fetchall()

    def chat_history(self, days: int = 30):
        """Both sent and received messages from the last N days, oldest
        first (reads like a transcript, not a recent-activity list)."""
        cutoff = time.time() - days * 86400
        with self._lock:
            cur = self._conn.execute(
                "SELECT peer, direction, text, ts FROM messages "
                "WHERE ts >= ? ORDER BY ts ASC",
                (cutoff,),
            )
            return cur.fetchall()

    def purge_older_than(self, days: int = 30) -> int:
        """Delete all messages (sent and received) older than N days. Called
        on startup so the DB doesn't accumulate history indefinitely.
        Returns rows deleted."""
        cutoff = time.time() - days * 86400
        with self._lock:
            cur = self._conn.execute("DELETE FROM messages WHERE ts < ?", (cutoff,))
            self._conn.commit()
            return cur.rowcount

    def clear_all_messages(self) -> int:
        """Delete every stored message, sent and received. Returns rows deleted."""
        with self._lock:
            cur = self._conn.execute("DELETE FROM messages")
            self._conn.commit()
            return cur.rowcount


# --------------------------------------------------------------------------
# Transports - KISS TCP (RF via TNC) and APRS-IS (internet). Both expose the
# same interface: connect(), disconnect(), send_packet(src, dst, info, path),
# and on_event(kind, data) callbacks of "connected"/"disconnected"/"error"/
# "status"/"frame" (frame data is always a parsed ui dict, never raw bytes),
# so the rest of the app doesn't need to know which one is active.
# AprsIsClient additionally emits "reconnecting" (data = seconds until the
# next attempt) since it retries drops on its own; KISS/RF drops still
# surface as a plain "disconnected" with no auto-retry, since a dead TNC
# link isn't something reconnecting on a timer can fix.
# --------------------------------------------------------------------------

class KissClient:
    def __init__(self, host: str, port: int, on_event):
        self.host = host
        self.port = port
        self.on_event = on_event  # callback(kind, data) - called from bg thread
        self._sock = None
        self._thread = None
        self._running = False

    def connect(self):
        self._running = True
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def disconnect(self):
        self._running = False
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass

    def send_packet(self, src: str, dst: str, info: bytes,
                     path: list[str] | None = None) -> bool:
        if not self._sock:
            return False
        frame = build_ui_frame(src, dst, info, path=path)
        try:
            self._sock.sendall(kiss_wrap(frame))
            return True
        except OSError:
            return False

    def _run(self):
        try:
            self._sock = socket.create_connection((self.host, self.port), timeout=5)
            self._sock.settimeout(1.0)
        except OSError as e:
            self.on_event("error", str(e))
            return
        self.on_event("connected", None)
        extractor = KissFrameExtractor()
        while self._running:
            try:
                data = self._sock.recv(4096)
                if not data:
                    break
                for frame in extractor.feed(data):
                    ui = parse_ui_frame(frame)
                    if ui:
                        self.on_event("frame", ui)
            except socket.timeout:
                continue
            except OSError:
                break
        self.on_event("disconnected", None)


class AprsIsClient:
    """APRS-IS client: logs in over a plain TCP socket and speaks the
    line-based TNC2 text protocol instead of KISS-framed AX.25. No RF/TNC
    involved - packets go straight to the APRS-IS network.

    Auto-reconnects (with backoff) on any drop, as long as the caller
    hasn't explicitly called disconnect(). A "stale" connection - one
    where the socket object still looks fine locally but nothing has
    actually arrived in a while - is the failure mode that matters most
    here: it never raises its own exception (a NAT/firewall mapping
    expiring on the path doesn't send either endpoint a FIN or RST), so
    it's caught by watching elapsed time since the last received byte
    rather than by waiting for an error that may never come. An outbound
    keepalive covers the mirror-image case: a receive-only client (no
    beaconing, no outgoing messages) that never generates traffic of its
    own can let that same kind of mapping expire from one-sided silence
    alone."""

    def __init__(self, host: str, port: int, callsign: str, passcode: str,
                 on_event, filter_str: str = ""):
        self.host = host
        self.port = port
        self.callsign = callsign
        self.passcode = passcode or "-1"  # "-1" = valid, read-only login
        self.filter_str = filter_str
        self.on_event = on_event
        self._sock = None
        self._thread = None
        self._running = False
        self._last_rx = 0.0
        self._last_tx = 0.0
        # Diagnostic-only counters, not used for any control-flow decision.
        # They exist to answer one question if a stall ever recurs: are raw
        # bytes still arriving (staleness watchdog fooled by activity that
        # never completes a parseable line) or has the socket gone
        # genuinely silent (staleness watchdog just hasn't caught up yet)?
        self._diag_bytes_rx = 0
        self._diag_lines_parsed = 0
        self._diag_buf_len = 0

    def connect(self):
        self._running = True
        self._thread = threading.Thread(target=self._supervise, daemon=True)
        self._thread.start()

    def disconnect(self):
        self._running = False
        self._close_sock()

    def send_packet(self, src: str, dst: str, info: bytes,
                     path: list[str] | None = None) -> bool:
        # APRS-IS routes by network topology, not RF path - digipeater
        # aliases like WIDE1-1 are meaningless here, so `path` is ignored
        # and every uplinked packet is tagged with the standard TCPIP*
        # q-construct convention instead.
        text = info.decode("ascii", errors="replace")
        return self._send_line(f"{src}>{dst},TCPIP*:{text}\r\n")

    def _send_line(self, line: str) -> bool:
        if not self._sock:
            return False
        try:
            self._sock.sendall(line.encode("ascii", errors="replace"))
            self._last_tx = time.time()
            return True
        except OSError:
            return False

    def _close_sock(self):
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

    def diagnostic_snapshot(self) -> str:
        """One-line dump of internal counters, meant to be logged at the
        exact moment the external app-level watchdog fires. Answers: are
        raw bytes still arriving with nothing being parsed out of them
        (buffer stuck, staleness watchdog fooled), or has the socket gone
        genuinely silent (staleness watchdog just hasn't caught up)?"""
        rx_age = time.time() - self._last_rx if self._last_rx else -1
        return (f"bytes_rx={self._diag_bytes_rx} lines_parsed={self._diag_lines_parsed} "
                f"buf_len={self._diag_buf_len} sec_since_last_rx={rx_age:.1f}")

    def _supervise(self):
        """Outer loop: (re)connect and run until disconnect() is called.
        Any drop that happens while _running is still True - clean
        close, socket error, or the staleness watchdog forcing the
        socket shut - is treated as transient and retried with backoff
        rather than leaving the app permanently disconnected.

        The try/except around _run_once() itself is deliberate and not
        redundant with the OSError/socket.timeout handling inside it:
        without it, ANY unanticipated exception - not just the network
        errors already handled - would propagate out of this daemon
        thread and kill it permanently with no further reconnect
        attempts and no visible error, which is indistinguishable from
        "stuck disconnected, exactly like before this class existed."
        This is the last line of defense against that class of bug,
        known or not yet discovered."""
        attempt = 0
        while self._running:
            try:
                uptime = self._run_once()
            except Exception as e:
                self._close_sock()
                self.on_event("error", f"unexpected error in APRS-IS client: {e}")
                uptime = 0.0
            if not self._running:
                break
            if uptime is not None and uptime >= APRS_IS_HEALTHY_UPTIME_SEC:
                attempt = 0  # that connection was genuinely fine while it lasted
            delay = APRS_IS_RECONNECT_BACKOFF[
                min(attempt, len(APRS_IS_RECONNECT_BACKOFF) - 1)]
            attempt += 1
            self.on_event("reconnecting", delay)
            slept = 0.0
            while slept < delay and self._running:
                time.sleep(0.5)
                slept += 0.5

    def _run_once(self):
        """One connection attempt + receive loop. Returns the number of
        seconds the connection was actually up (0.0 if it never
        connected), used by _supervise() to decide whether to reset the
        backoff."""
        connect_start = time.time()
        try:
            self._sock = socket.create_connection((self.host, self.port), timeout=10)
            self._sock.settimeout(1.0)
        except OSError as e:
            self.on_event("error", str(e))
            return 0.0

        login = f"user {self.callsign} pass {self.passcode} vers AprsMessenger 1.0"
        if self.filter_str:
            login += f" filter {self.filter_str}"
        login += "\r\n"

        # Diagnostic: show exactly what's being sent, so a malformed field
        # (stray whitespace, an unexpected character pasted into the
        # callsign/filter fields, etc.) can be spotted directly instead of
        # guessed at from the server's silence. Passcode redacted - it
        # isn't especially sensitive (it's a checksum of the public
        # callsign), but there's no reason to show it either.
        redacted = re.sub(r"pass \S+", "pass ****", login).strip()
        self.on_event("status", f"# sending login: {redacted}")

        if not self._send_line(login):
            self.on_event("error", "login send failed")
            self._close_sock()
            return 0.0

        self._last_rx = time.time()  # the login round-trip itself counts
        self.on_event("connected", None)
        buf = b""
        while self._running:
            try:
                data = self._sock.recv(4096)
                if not data:
                    break  # clean close from the far end
                self._last_rx = time.time()
                self._diag_bytes_rx += len(data)
                buf += data
                self._diag_buf_len = len(buf)
                while b"\n" in buf:
                    raw_line, buf = buf.split(b"\n", 1)
                    self._diag_buf_len = len(buf)
                    line = raw_line.decode("ascii", errors="replace").strip("\r")
                    if not line:
                        continue
                    if line.startswith("#"):
                        self.on_event("status", line)  # server banner/login ack
                        continue
                    ui = parse_tnc2_line(line)
                    if ui:
                        self.on_event("frame", ui)
                        self._diag_lines_parsed += 1
            except socket.timeout:
                pass  # just our 1s poll interval - fall through below
            except OSError:
                break

            now = time.time()
            if now - self._last_rx > APRS_IS_STALE_SEC:
                # Not even aprsc's own ~20s '#' comment lines have shown
                # up in this long - the pipe is dead even though nothing
                # ever raised an error. Force it closed so _supervise()
                # reconnects.
                self.on_event(
                    "status", f"# no traffic for {APRS_IS_STALE_SEC}s, reconnecting")
                break
            if now - self._last_tx > APRS_IS_KEEPALIVE_SEC:
                # A client-sent '#' line isn't a free-form comment on every
                # server - some (this one included) parse it as a command
                # and reject anything they don't recognize with "#Command
                # not supported". Re-issuing the configured filter is a
                # real, always-valid command, so it doubles as harmless
                # keepalive traffic instead of risking a rejection - or,
                # worse, the server flagging repeated bad commands as
                # abuse. With no filter configured there's nothing we can
                # send with certainty it's valid, so skip proactively
                # sending anything and rely on the server's own ~20s
                # heartbeats to keep the path alive instead.
                if self.filter_str:
                    self._send_line(f"#filter {self.filter_str}\r\n")

        self._close_sock()
        self.on_event("disconnected", None)
        return time.time() - connect_start


class GpsdClient:
    """Minimal gpsd client speaking gpsd's JSON-over-TCP protocol directly
    (stdlib socket + json only - no gpsd Python bindings needed, keeping
    this app's only real GPS dependency the gpsd daemon itself, a system
    package: e.g. `rpm-ostree install gpsd` on Fedora Atomic, `apt install
    gpsd` elsewhere). Reports live fixes via on_position(lat, lon); does
    not track heading/speed/altitude - only what the beacon needs."""

    def __init__(self, host: str, port: int, on_position, on_event):
        self.host = host
        self.port = port
        self.on_position = on_position  # callback(lat, lon) - background thread
        self.on_event = on_event        # callback(kind, data) - background thread
        self._sock = None
        self._thread = None
        self._running = False

    def connect(self):
        self._running = True
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def disconnect(self):
        self._running = False
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass

    def _run(self):
        try:
            self._sock = socket.create_connection((self.host, self.port), timeout=5)
            self._sock.settimeout(1.0)
        except OSError as e:
            self.on_event("error", str(e))
            return
        try:
            # Enable streaming JSON reports (TPV = time-position-velocity,
            # the report type that carries lat/lon).
            self._sock.sendall(b'?WATCH={"enable":true,"json":true}\n')
        except OSError as e:
            self.on_event("error", str(e))
            return

        self.on_event("connected", None)
        buf = b""
        while self._running:
            try:
                data = self._sock.recv(4096)
                if not data:
                    break
                buf += data
                while b"\n" in buf:
                    raw_line, buf = buf.split(b"\n", 1)
                    line = raw_line.decode("ascii", errors="replace").strip()
                    if not line:
                        continue
                    try:
                        obj = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    self.on_event("raw", obj)  # every parsed report, any class
                    # mode: 0=unknown, 1=no fix, 2=2D fix, 3=3D fix
                    if obj.get("class") == "TPV" and obj.get("mode", 0) >= 2:
                        lat, lon = obj.get("lat"), obj.get("lon")
                        if lat is not None and lon is not None:
                            self.on_position(lat, lon)
            except socket.timeout:
                continue
            except OSError:
                break
        self.on_event("disconnected", None)


# --------------------------------------------------------------------------
# GTK4 application
# --------------------------------------------------------------------------

class AprsMessengerWindow(Gtk.ApplicationWindow):
    # A curated subset of the APRS primary symbol table ('/'). Name -> (table, code).
    # Full reference: APRS spec Chapter 20 / Appendix 2. Anything not listed here
    # can still be set via the manual table/code fields in Settings.
    SYMBOL_PRESETS = [
        ("House (QTH)", "/", "-"),
        ("Car", "/", ">"),
        ("Truck (semi)", "/", "k"),
        ("Van", "/", "v"),
        ("Jeep", "/", "j"),
        ("RV", "/", "R"),
        ("Bicycle", "/", "b"),
        ("Motorcycle", "/", "<"),
        ("Boat", "/", "s"),
        ("Human/Person", "/", "["),
        ("Digipeater", "/", "#"),
        ("Weather Station", "/", "_"),
        ("Balloon", "/", "O"),
        ("HF Gateway", "/", "&"),
        ("Computer", "/", "L"),
        ("Laptop", "/", "l"),
    ]

    def __init__(self, app):
        super().__init__(application=app, title="APRS Messenger")
        self.set_default_size(800, 500)

        self.config = load_config()
        self.store = MessageStore(DB_PATH)
        self.store.purge_older_than(MSG_HISTORY_RETENTION_DAYS)
        self.transport = None
        self.event_queue: "queue.Queue" = queue.Queue()
        self.current_peer = None
        self._msgid_counter = int(time.time()) % 100000
        self._traffic_line_count = 0
        self._msg_line_count = 0
        self._distance_tags: dict = {}  # Gtk.TextView -> shared green TextTag
        self._beacon_timer_id = None
        self.pending_acks: dict = {}  # (peer, msgid) -> {info, attempts, last_sent}
        self.pending_status_marks: dict = {}  # (peer, msgid) -> {"traffic": marks, "msg": marks}
        self.seen_messages: dict = {}  # (peer, msgid, text) -> last_seen_ts
        self.gpsd_client = None
        self.gps_lat = None
        self.gps_lon = None
        self._transport_last_event_ts = time.time()

        self._build_ui()
        GLib.timeout_add(200, self._drain_events)
        GLib.timeout_add_seconds(5, self._check_pending_acks)
        GLib.timeout_add_seconds(15, self._check_transport_watchdog)
        GLib.timeout_add_seconds(GPS_STATUS_INTERVAL_SEC, self._log_gps_status)
        self._connect_transport()
        self._connect_gpsd()
        self._update_beacon_timer()

    # -- UI construction ---------------------------------------------------

    def _build_ui(self):
        header = Gtk.HeaderBar()
        self.set_titlebar(header)

        self.beacon_btn = Gtk.Button(label="Beacon Position")
        self.beacon_btn.connect("clicked", self._on_beacon_clicked)
        header.pack_start(self.beacon_btn)

        clear_btn = Gtk.Button(icon_name="edit-clear-all-symbolic")
        clear_btn.set_tooltip_text("Clear both logs")
        clear_btn.connect("clicked", self._on_clear_clicked)
        header.pack_start(clear_btn)

        copy_log_btn = Gtk.Button(icon_name="edit-copy-symbolic")
        copy_log_btn.set_tooltip_text("Copy the Traffic Monitor log to clipboard")
        copy_log_btn.connect("clicked", self._on_copy_log_clicked)
        header.pack_start(copy_log_btn)

        history_btn = Gtk.Button(icon_name="document-open-recent-symbolic")
        history_btn.set_tooltip_text(
            f"Message history - sent and received (last {MSG_HISTORY_RETENTION_DAYS} days)")
        history_btn.connect("clicked", self._open_history)
        header.pack_start(history_btn)

        self.transport_toggle_btn = Gtk.ToggleButton()
        self.transport_toggle_btn.connect("toggled", self._on_transport_toggle)
        header.pack_start(self.transport_toggle_btn)
        self._sync_transport_toggle()

        settings_btn = Gtk.Button(icon_name="preferences-system-symbolic")
        settings_btn.connect("clicked", self._open_settings)
        header.pack_end(settings_btn)

        self.status_label = Gtk.Label(label="disconnected")
        header.pack_start(self.status_label)

        main_box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL)
        main_box.set_vexpand(True)
        self.set_child(main_box)

        # Top: traffic monitor - always-on display of every packet, sent
        # and received, replacing the old Listen Mode toggle entirely.
        traffic_box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL)
        traffic_box.append(Gtk.Label(label="Traffic Monitor", xalign=0,
                                      margin_start=6, margin_top=4))
        self.traffic_view = self._make_log_view()
        traffic_scroll = Gtk.ScrolledWindow()
        traffic_scroll.set_vexpand(True)
        traffic_scroll.set_child(self.traffic_view)
        traffic_box.append(traffic_scroll)

        # Middle: messages only - a clean chat view, sent and received.
        msg_box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL)
        msg_box.append(Gtk.Label(label="Messages", xalign=0,
                                  margin_start=6, margin_top=4))
        self.msg_view = self._make_log_view()
        msg_scroll = Gtk.ScrolledWindow()
        msg_scroll.set_vexpand(True)
        msg_scroll.set_child(self.msg_view)
        msg_box.append(msg_scroll)

        # Draggable divider between the two - how much room each pane gets
        # depends on what you're doing at the moment, so let it be resized
        # rather than fixed 50/50.
        panes = Gtk.Paned(orientation=Gtk.Orientation.VERTICAL)
        panes.set_vexpand(True)
        panes.set_resize_start_child(True)
        panes.set_resize_end_child(True)
        panes.set_shrink_start_child(False)
        panes.set_shrink_end_child(False)
        panes.set_start_child(traffic_box)
        panes.set_end_child(msg_box)
        panes.set_position(260)  # initial split; user can drag from here
        main_box.append(panes)

        # Bottom: send controls - fixed at natural height, no drag handle
        send_box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=6)
        send_box.set_vexpand(False)
        send_box.set_margin_start(6)
        send_box.set_margin_end(6)
        send_box.set_margin_top(6)
        send_box.set_margin_bottom(6)

        send_box.append(Gtk.Label(label="Send", xalign=0))

        compose_box = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=6)

        self.peer_entry = Gtk.Entry(placeholder_text="To callsign")
        self.peer_entry.set_size_request(140, -1)
        self.peer_entry.connect("changed", self._on_peer_entry_changed)
        compose_box.append(self.peer_entry)

        self.compose_entry = Gtk.Entry(placeholder_text="Message text")
        self.compose_entry.set_hexpand(True)
        self.compose_entry.connect("activate", self._on_send_clicked)
        compose_box.append(self.compose_entry)

        send_btn = Gtk.Button(label="Send")
        send_btn.connect("clicked", self._on_send_clicked)
        compose_box.append(send_btn)

        send_box.append(compose_box)
        main_box.append(send_box)

        self._update_beacon_button_state()

    def _make_log_view(self) -> Gtk.TextView:
        """Build one of the two read-only, clickable-callsign log views.
        Both panes share identical widget setup - only which data feeds
        them differs."""
        view = Gtk.TextView()
        view.set_editable(False)
        view.set_wrap_mode(Gtk.WrapMode.WORD_CHAR)
        view.add_css_class("monospace")

        click_gesture = Gtk.GestureClick()
        click_gesture.connect("released", partial(self._on_log_view_clicked, view))
        view.add_controller(click_gesture)

        motion_controller = Gtk.EventControllerMotion()
        motion_controller.connect("motion", partial(self._on_log_view_motion, view))
        view.add_controller(motion_controller)

        return view

    def _path_list(self) -> list[str]:
        raw = self.config.get("path", "") or ""
        return [p.strip().upper() for p in raw.split(",") if p.strip()]

    def _update_beacon_button_state(self):
        lat, lon = self._effective_location()
        has_location = lat is not None and lon is not None
        self.beacon_btn.set_sensitive(has_location)
        interval = self.config.get("beacon_interval_min", 0) or 0
        using_gpsd = self.config.get("location_source") == "gpsd"

        if not has_location:
            tooltip = ("Waiting for GPS fix..." if using_gpsd
                       else "Set your location in Settings first")
        else:
            source = "live GPS position" if using_gpsd else "configured position"
            if interval > 0:
                tooltip = f"Send a beacon now using your {source} (auto every {interval} min)"
            else:
                tooltip = f"Send a beacon using your {source}"
        self.beacon_btn.set_tooltip_text(tooltip)

    def _on_beacon_clicked(self, _btn):
        lat, lon = self._effective_location()
        if lat is None or lon is None or not self.transport:
            return
        comment = self.config.get("beacon_comment", "") or ""
        info = build_position_info(
            lat, lon,
            self.config.get("symbol_table", "/"),
            self.config.get("symbol_code", "-"),
            comment=comment[:BEACON_COMMENT_MAX_LEN],
        )
        path = self._path_list()
        sent = self.transport.send_packet(self.config["callsign"], APRS_TOCALL, info,
                                           path=path)
        ts = datetime.now().strftime("%H:%M:%S")
        status = "sent" if sent else "failed"
        info_text = info.decode("ascii", errors="replace")
        if self.config.get("transport") == "aprs_is":
            path_str = " via APRS-IS"
        else:
            path_str = f" via {','.join(path)}" if path else " (direct, no path)"
        self._append_traffic_line(
            f"{ts} {self.config['callsign']}>APRS{path_str}: BEACON> {info_text} [{status}]")

    def _update_beacon_timer(self):
        """(Re)schedule the periodic auto-beacon based on current config.
        Safe to call any time settings change - always cancels any existing
        timer first so intervals never stack or go stale."""
        if self._beacon_timer_id is not None:
            GLib.source_remove(self._beacon_timer_id)
            self._beacon_timer_id = None

        interval_min = self.config.get("beacon_interval_min", 0) or 0
        if self.config.get("location_source") == "gpsd":
            has_location = True  # trust a fix will arrive; the tick no-ops if not
        else:
            has_location = self.config.get("lat") is not None and self.config.get("lon") is not None
        if interval_min > 0 and has_location:
            seconds = int(interval_min * 60)
            self._beacon_timer_id = GLib.timeout_add_seconds(
                seconds, self._on_beacon_timer_tick)

    def _on_beacon_timer_tick(self):
        self._on_beacon_clicked(None)
        return True  # GLib.timeout_add_seconds: True keeps it repeating

    def _open_settings(self, _btn):
        dialog = Gtk.Dialog(title="Settings", transient_for=self, modal=True)
        dialog.add_buttons("Cancel", Gtk.ResponseType.CANCEL,
                            "Save", Gtk.ResponseType.OK)
        # Bounded to a size that fits on a small laptop screen; everything
        # below scrolls internally rather than growing the window past it.
        dialog.set_default_size(440, 600)

        scroll = Gtk.ScrolledWindow()
        scroll.set_vexpand(True)
        scroll.set_policy(Gtk.PolicyType.NEVER, Gtk.PolicyType.AUTOMATIC)
        dialog.get_content_area().append(scroll)

        box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL)
        box.set_spacing(6)
        box.set_margin_start(12)
        box.set_margin_end(12)
        box.set_margin_top(12)
        box.set_margin_bottom(12)
        scroll.set_child(box)

        # -- Callsign - first thing that needs to be filled in --------------
        call_entry = Gtk.Entry(text=self.config["callsign"])
        box.append(Gtk.Label(label="Your callsign (with SSID)", xalign=0))
        box.append(call_entry)

        # -- Transport selector --------------------------------------------
        transport_combo = Gtk.ComboBoxText()
        transport_combo.append_text("KISS TCP (RF via TNC)")
        transport_combo.append_text("APRS-IS (internet)")
        transport_combo.set_active(
            1 if self.config.get("transport") == "aprs_is" else 0)
        box.append(Gtk.Label(label="Transport", xalign=0))
        box.append(transport_combo)

        # -- KISS fields ------------------------------------------------------
        kiss_box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=6)
        host_entry = Gtk.Entry(text=self.config["kiss_host"])
        port_entry = Gtk.Entry(text=str(self.config["kiss_port"]))
        path_entry = Gtk.Entry(text=self.config.get("path", ""),
                                placeholder_text="e.g. WIDE1-1,WIDE2-1 (blank = direct only)")
        for label_text, widget in [
            ("KISS host", host_entry),
            ("KISS port", port_entry),
            ("Digipeater path (comma-separated)", path_entry),
        ]:
            kiss_box.append(Gtk.Label(label=label_text, xalign=0))
            kiss_box.append(widget)
        box.append(kiss_box)

        # -- APRS-IS fields ----------------------------------------------------
        aprsis_box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=6)
        aprsis_host_entry = Gtk.Entry(text=self.config.get("aprs_is_host", ""),
                                       placeholder_text="e.g. noam.aprs2.net")
        aprsis_port_entry = Gtk.Entry(text=str(self.config.get("aprs_is_port", 14580)))
        aprsis_pass_entry = Gtk.Entry(text=self.config.get("aprs_is_passcode", ""),
                                       placeholder_text="your callsign's passcode, or -1 for read-only")
        aprsis_filter_entry = Gtk.Entry(text=self.config.get("aprs_is_filter", ""),
                                         placeholder_text="optional, e.g. r/40.7/-74.0/50")
        for label_text, widget in [
            ("APRS-IS server", aprsis_host_entry),
            ("APRS-IS port", aprsis_port_entry),
            ("APRS-IS passcode", aprsis_pass_entry),
            ("APRS-IS filter (optional)", aprsis_filter_entry),
        ]:
            aprsis_box.append(Gtk.Label(label=label_text, xalign=0))
            aprsis_box.append(widget)
        note = Gtk.Label(
            label="Messages addressed to you are always delivered by APRS-IS "
                  "regardless of the filter; the filter only limits what else "
                  "you see in Listen Mode.",
            xalign=0, wrap=True)
        note.add_css_class("dim-label")
        aprsis_box.append(note)
        box.append(aprsis_box)

        def update_transport_visibility(combo):
            is_aprs_is = combo.get_active() == 1
            kiss_box.set_visible(not is_aprs_is)
            aprsis_box.set_visible(is_aprs_is)

        transport_combo.connect("changed", update_transport_visibility)
        update_transport_visibility(transport_combo)

        # -- Shared fields (location, icon) --------------------------------
        location_combo = Gtk.ComboBoxText()
        location_combo.append_text("Manual (lat/lon below)")
        location_combo.append_text("GPSD (live position)")
        location_combo.set_active(
            1 if self.config.get("location_source") == "gpsd" else 0)
        box.append(Gtk.Label(label="Location source", xalign=0))
        box.append(location_combo)

        gpsd_box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=6)
        gpsd_host_entry = Gtk.Entry(text=self.config.get("gpsd_host", "127.0.0.1"))
        gpsd_port_entry = Gtk.Entry(text=str(self.config.get("gpsd_port", 2947)))
        for label_text, widget in [
            ("gpsd host", gpsd_host_entry),
            ("gpsd port", gpsd_port_entry),
        ]:
            gpsd_box.append(Gtk.Label(label=label_text, xalign=0))
            gpsd_box.append(widget)
        gpsd_note = Gtk.Label(
            label="Requires the gpsd daemon running and reachable at this "
                  "host/port. Falls back to the manual lat/lon below "
                  "whenever gpsd has no fix.",
            xalign=0, wrap=True)
        gpsd_note.add_css_class("dim-label")
        gpsd_box.append(gpsd_note)
        box.append(gpsd_box)

        def update_location_visibility(combo):
            gpsd_box.set_visible(combo.get_active() == 1)

        location_combo.connect("changed", update_location_visibility)
        update_location_visibility(location_combo)

        lat_val = self.config.get("lat")
        lon_val = self.config.get("lon")
        lat_entry = Gtk.Entry(text="" if lat_val is None else str(lat_val),
                               placeholder_text="e.g. 40.7128")
        lon_entry = Gtk.Entry(text="" if lon_val is None else str(lon_val),
                               placeholder_text="e.g. -74.0060")

        symtable_entry = Gtk.Entry(text=self.config.get("symbol_table", "/"),
                                    max_length=1)
        symcode_entry = Gtk.Entry(text=self.config.get("symbol_code", "-"),
                                   max_length=1)

        icon_combo = Gtk.ComboBoxText()
        icon_combo.append_text("Custom (use fields below)")
        for name, _table, _code in self.SYMBOL_PRESETS:
            icon_combo.append_text(name)

        current_pair = (self.config.get("symbol_table", "/"),
                         self.config.get("symbol_code", "-"))
        active_index = 0
        for i, (_name, table, code) in enumerate(self.SYMBOL_PRESETS, start=1):
            if (table, code) == current_pair:
                active_index = i
                break
        icon_combo.set_active(active_index)

        def on_icon_changed(combo):
            i = combo.get_active()
            if i <= 0:
                return  # "Custom" - leave manual fields as-is
            _name, table, code = self.SYMBOL_PRESETS[i - 1]
            symtable_entry.set_text(table)
            symcode_entry.set_text(code)

        icon_combo.connect("changed", on_icon_changed)

        beacon_interval_entry = Gtk.Entry(
            text=str(self.config.get("beacon_interval_min", 0)),
            placeholder_text="0 = manual beacon only")

        comment_entry = Gtk.Entry(
            text=self.config.get("beacon_comment", ""),
            max_length=BEACON_COMMENT_MAX_LEN,
            placeholder_text="e.g. Monitoring this channel")
        comment_count_label = Gtk.Label(xalign=0)
        comment_count_label.add_css_class("dim-label")

        def update_comment_count(entry):
            n = len(entry.get_text())
            comment_count_label.set_label(f"{n}/{BEACON_COMMENT_MAX_LEN} characters")

        comment_entry.connect("changed", update_comment_count)
        update_comment_count(comment_entry)

        error_label = Gtk.Label(label="", xalign=0)
        error_label.add_css_class("error")

        for label_text, widget in [
            ("Latitude - manual/fallback (decimal degrees, + = N / - = S)", lat_entry),
            ("Longitude - manual/fallback (decimal degrees, + = E / - = W)", lon_entry),
            ("Map icon", icon_combo),
            ("Symbol table char (advanced)", symtable_entry),
            ("Symbol code char (advanced)", symcode_entry),
            ("Auto-beacon interval (minutes, 0 = off)", beacon_interval_entry),
            ("Beacon comment", comment_entry),
        ]:
            box.append(Gtk.Label(label=label_text, xalign=0))
            box.append(widget)
        box.append(comment_count_label)
        box.append(error_label)

        def on_response(dlg, response):
            if response == Gtk.ResponseType.OK:
                lat_text = lat_entry.get_text().strip()
                lon_text = lon_entry.get_text().strip()
                try:
                    new_lat = float(lat_text) if lat_text else None
                    new_lon = float(lon_text) if lon_text else None
                    if new_lat is not None:
                        decimal_to_aprs_lat(new_lat)  # raises if out of range
                    if new_lon is not None:
                        decimal_to_aprs_lon(new_lon)  # raises if out of range
                except ValueError:
                    error_label.set_label(
                        "Invalid latitude/longitude - location not saved. "
                        "Use decimal degrees (lat -90..90, lon -180..180).")
                    return  # keep dialog open, don't close/save

                prev_sig = self._transport_signature(self.config)
                prev_gps_sig = self._gpsd_signature(self.config)

                self.config["transport"] = (
                    "aprs_is" if transport_combo.get_active() == 1 else "kiss")
                self.config["kiss_host"] = host_entry.get_text().strip()
                try:
                    self.config["kiss_port"] = int(port_entry.get_text().strip())
                except ValueError:
                    pass
                self.config["path"] = path_entry.get_text().strip()
                self.config["aprs_is_host"] = aprsis_host_entry.get_text().strip()
                try:
                    self.config["aprs_is_port"] = int(aprsis_port_entry.get_text().strip())
                except ValueError:
                    pass
                self.config["aprs_is_passcode"] = aprsis_pass_entry.get_text().strip()
                self.config["aprs_is_filter"] = aprsis_filter_entry.get_text().strip()
                self.config["callsign"] = call_entry.get_text().strip().upper()
                self.config["location_source"] = (
                    "gpsd" if location_combo.get_active() == 1 else "manual")
                self.config["gpsd_host"] = gpsd_host_entry.get_text().strip()
                try:
                    self.config["gpsd_port"] = int(gpsd_port_entry.get_text().strip())
                except ValueError:
                    pass
                self.config["lat"] = new_lat
                self.config["lon"] = new_lon
                self.config["symbol_table"] = symtable_entry.get_text().strip() or "/"
                self.config["symbol_code"] = symcode_entry.get_text().strip() or "-"
                try:
                    interval = int(beacon_interval_entry.get_text().strip() or "0")
                    self.config["beacon_interval_min"] = max(0, interval)
                except ValueError:
                    pass  # keep previous interval on bad input
                self.config["beacon_comment"] = \
                    comment_entry.get_text().strip()[:BEACON_COMMENT_MAX_LEN]
                save_config(self.config)

                if self._transport_signature(self.config) != prev_sig:
                    self._connect_transport()  # only reconnect when something
                                                # that actually affects the
                                                # active connection changed
                self._sync_transport_toggle()
                if self._gpsd_signature(self.config) != prev_gps_sig:
                    self._connect_gpsd()
                self._update_beacon_button_state()
                self._update_beacon_timer()
            dlg.destroy()

        dialog.connect("response", on_response)
        dialog.present()

    # -- Transport lifecycle ---------------------------------------------------

    @staticmethod
    def _transport_signature(cfg: dict):
        """A tuple of whatever config values actually affect the active
        connection. Comparing this before/after a settings save tells us
        whether a reconnect is actually warranted."""
        if cfg.get("transport") == "aprs_is":
            return ("aprs_is", cfg.get("aprs_is_host"), cfg.get("aprs_is_port"),
                     cfg.get("aprs_is_passcode"), cfg.get("callsign"),
                     cfg.get("aprs_is_filter", ""))
        return ("kiss", cfg.get("kiss_host"), cfg.get("kiss_port"))

    def _connect_transport(self):
        if self.transport:
            self.transport.disconnect()

        if self.config.get("transport") == "aprs_is":
            client = AprsIsClient(
                self.config.get("aprs_is_host", ""),
                self.config.get("aprs_is_port", 14580),
                self.config["callsign"],
                self.config.get("aprs_is_passcode", ""),
                on_event=None,
                filter_str=self.config.get("aprs_is_filter", ""),
            )
        else:
            client = KissClient(self.config["kiss_host"], self.config["kiss_port"],
                                 on_event=None)

        client.on_event = lambda kind, data, c=client: \
            self.event_queue.put((kind, data, c))
        self.transport = client
        self._transport_last_event_ts = time.time()  # don't let the new
                                                       # connection get
                                                       # judged against the
                                                       # old one's silence
        client.connect()

    @staticmethod
    def _gpsd_signature(cfg: dict):
        if cfg.get("location_source") != "gpsd":
            return ("manual",)
        return ("gpsd", cfg.get("gpsd_host"), cfg.get("gpsd_port"))

    def _connect_gpsd(self):
        if self.gpsd_client:
            self.gpsd_client.disconnect()
            self.gpsd_client = None
        self.gps_lat = None
        self.gps_lon = None

        if self.config.get("location_source") != "gpsd":
            self._update_beacon_button_state()
            return

        client = GpsdClient(
            self.config.get("gpsd_host", "127.0.0.1"),
            self.config.get("gpsd_port", 2947),
            on_position=lambda lat, lon: GLib.idle_add(self._on_gps_position, lat, lon),
            on_event=lambda kind, data: GLib.idle_add(self._on_gps_event, kind, data),
        )
        self.gpsd_client = client
        client.connect()
        self._update_beacon_button_state()

    def _on_gps_position(self, lat: float, lon: float):
        self.gps_lat = lat
        self.gps_lon = lon
        self._update_beacon_button_state()
        return False  # GLib.idle_add: run once, don't reschedule

    def _on_gps_event(self, kind: str, data):
        if kind == "connected":
            self._append_traffic_line("[GPS] connected, waiting for fix")
        elif kind == "disconnected":
            self._append_traffic_line("[GPS] disconnected")
            self.gps_lat = None
            self.gps_lon = None
            self._update_beacon_button_state()
        elif kind == "error":
            self._append_traffic_line(f"[GPS] error: {data}")
        return False

    def _log_gps_status(self):
        """Every GPS_STATUS_INTERVAL_SEC, drop a one-line GPS status/
        position note into the Traffic Monitor - enough to confirm it's
        alive at a glance without a dedicated stream-view mode taking
        over the whole pane. No-ops when GPS isn't the active location
        source."""
        if self.gpsd_client is None:
            return True  # not using GPS right now - nothing to report
        ts = datetime.now().strftime("%H:%M:%S")
        if self.gps_lat is not None and self.gps_lon is not None:
            self._append_traffic_line(f"{ts} [GPS] {self.gps_lat:.5f}, {self.gps_lon:.5f}")
        else:
            self._append_traffic_line(f"{ts} [GPS] connected, waiting for fix")
        return True  # keep the GLib timeout running

    def _sync_transport_toggle(self):
        """Reflect the current config's transport in the toggle button's
        active state and label, without firing _on_transport_toggle (its
        own no-op guard handles that, but keeping this separate makes
        the two call sites - init and settings-save - read clearly)."""
        is_aprs_is = self.config.get("transport") == "aprs_is"
        self.transport_toggle_btn.set_active(is_aprs_is)
        self.transport_toggle_btn.set_label("APRS-IS" if is_aprs_is else "KISS")
        self.transport_toggle_btn.set_tooltip_text(
            f"Currently using {'APRS-IS' if is_aprs_is else 'KISS (RF)'} - "
            f"click to switch to {'KISS (RF)' if is_aprs_is else 'APRS-IS'}")

    def _on_transport_toggle(self, btn):
        new_transport = "aprs_is" if btn.get_active() else "kiss"
        if self.config.get("transport") == new_transport:
            return  # programmatic sync (e.g. from _sync_transport_toggle), not a real change
        self.config["transport"] = new_transport
        save_config(self.config)
        self._sync_transport_toggle()
        self._connect_transport()

    def _effective_location(self):
        """Live GPS fix if location_source is gpsd and one's been acquired,
        otherwise the manually configured lat/lon (also the fallback while
        gpsd is still connecting/waiting for a fix)."""
        if self.config.get("location_source") == "gpsd" and self.gps_lat is not None:
            return self.gps_lat, self.gps_lon
        return self.config.get("lat"), self.config.get("lon")

    def _drain_events(self):
        while True:
            try:
                kind, data, source = self.event_queue.get_nowait()
            except queue.Empty:
                break
            if source is not self.transport:
                continue  # stale event from a superseded connection
            self._transport_last_event_ts = time.time()
            try:
                self._handle_event(kind, data)
            except Exception as e:
                # A single bad event must never be able to kill this
                # timer - if it does, nothing gets displayed ever again
                # even though the underlying connection and background
                # thread keep working normally the whole time. This is
                # exactly what just cost an entire debugging session: a
                # GTK API misuse three calls deep inside _handle_event
                # (the 500-line trim in _append_line_to_view) silently
                # stopped this loop forever the first time any session
                # crossed that line count.
                try:
                    self._append_traffic_line(
                        f"{datetime.now().strftime('%H:%M:%S')} [ERROR] "
                        f"failed to display event {kind!r}: "
                        f"{type(e).__name__}: {e}")
                except Exception:
                    pass
        return True  # keep the GLib timeout running

    def _check_transport_watchdog(self):
        """Independent, main-thread watchdog: if the active transport
        hasn't produced a single event (frame, heartbeat, reconnect
        attempt, anything) in too long, force a hard reconnect - without
        depending on that transport's own background thread to notice
        and recover on its own. This exists specifically for the failure
        mode where that thread is wedged inside a blocking call that
        should have timed out but didn't: the transport's internal
        staleness watchdog runs on that same thread, so it can't save
        itself if the thread itself is the thing that's stuck. This one
        can, since it runs here on the main thread regardless of what
        the transport's thread is doing. Closing the old socket from
        this thread (inside _connect_transport -> disconnect()) is
        enough to unstick a genuinely blocked recv() even without
        knowing exactly why it was blocked.

        The try/except below is deliberate, not defensive boilerplate:
        GLib silently and permanently removes a timeout source if its
        callback ever raises an unhandled exception - so if anything in
        the reconnect attempt itself fails (e.g. thread creation failing
        under resource pressure from earlier stuck attempts), this
        watchdog would otherwise fire exactly once and then never again,
        which is indistinguishable from it not existing at all."""
        try:
            if not self.transport:
                return True
            elapsed = time.time() - self._transport_last_event_ts
            if elapsed > TRANSPORT_WATCHDOG_SEC:
                ts = datetime.now().strftime("%H:%M:%S")
                self._append_traffic_line(
                    f"{ts} [CONN] no activity for {int(elapsed)}s - forcing "
                    "reconnect (external watchdog)")
                # Diagnostic logging must never be able to block the actual
                # recovery below it - if it throws, we still want to know
                # (the exception message itself is useful data), but the
                # reconnect has to run regardless of what happens here.
                try:
                    if hasattr(self.transport, "diagnostic_snapshot"):
                        self._append_traffic_line(
                            f"{ts} [DIAG] {self.transport.diagnostic_snapshot()}")
                except Exception as e:
                    self._append_traffic_line(f"{ts} [DIAG] snapshot failed: {e}")
                try:
                    self._connect_transport()
                except Exception as e:
                    self._append_traffic_line(
                        f"{ts} [ERROR] watchdog reconnect failed: {e}")
                    # Still reset the clock so the watchdog doesn't refire on
                    # every single 15s tick while whatever's wrong persists -
                    # it'll try again after another full TRANSPORT_WATCHDOG_SEC.
                    self._transport_last_event_ts = time.time()
        except BaseException as e:
            # Absolute last resort. If something escapes every narrower
            # guard above - even a non-Exception BaseException - this is
            # the only thing standing between that and the entire watchdog
            # silently going dark forever. Deliberately catches more than
            # "except Exception" normally should, specifically because
            # every narrower assumption in this function has already been
            # wrong once.
            try:
                self._append_traffic_line(
                    f"{datetime.now().strftime('%H:%M:%S')} [DIAG] watchdog "
                    f"callback itself failed: {type(e).__name__}: {e}")
            except Exception:
                pass  # if even logging fails, there is nothing left to do
        return True  # keep the GLib timeout running

    def _handle_event(self, kind, data):
        ts = datetime.now().strftime("%H:%M:%S")
        if kind == "connected":
            if self.config.get("transport") == "aprs_is":
                label = f"connected APRS-IS {self.config['aprs_is_host']}:{self.config['aprs_is_port']}"
            else:
                label = f"connected KISS {self.config['kiss_host']}:{self.config['kiss_port']}"
            self.status_label.set_label(label)
            self._append_traffic_line(f"{ts} [CONN] {label}")
        elif kind == "disconnected":
            self.status_label.set_label("disconnected")
            self._append_traffic_line(f"{ts} [CONN] disconnected")
        elif kind == "reconnecting":
            self.status_label.set_label(f"reconnecting in {data}s\u2026")
            self._append_traffic_line(f"{ts} [CONN] reconnecting in {data}s")
        elif kind == "error":
            self.status_label.set_label(f"error: {data}")
            self._append_traffic_line(f"{ts} [ERROR] {data}")
        elif kind == "status":
            result = format_is_status_line(data)
            if result:
                display, label, uri = result
                self._append_traffic_line(f"[IS] {display}", link_substr=(label, uri))
            else:
                self._append_traffic_line(f"[IS] {data}")
        elif kind == "frame":
            self._handle_frame(data)

    def _handle_frame(self, ui: dict):
        ui = unwrap_third_party(ui)
        is_message_frame = ui["info"][:1] == b":"
        msg = parse_message_info(ui["info"]) if is_message_frame else None

        my_call = self.config["callsign"]
        my_base = my_call.split("-", 1)[0]
        addressed_to_me = bool(msg) and msg["addressee"] in (my_base, my_call)

        peer = ui["src"]

        if msg and msg["type"] == "msg" and self._is_duplicate_message(peer, msg):
            return  # same sender+msgid+text seen recently via another gate/digi

        # Traffic pane: unfiltered APRS traffic.
        self._append_traffic_line(self._format_packet_line(ui, msg), peer=peer)

        # Messages pane: a clean chat view - only actual messages addressed
        # to us, not acks/rejects/beacons/position/weather/etc.
        if msg and msg["type"] == "msg" and addressed_to_me:
            self._append_msg_line(self._format_packet_line(ui, msg), peer=peer)

        if not (msg and addressed_to_me):
            return  # traffic pane already showed it, but it's not ours to act on

        if msg["type"] == "ack":
            self.store.update_ack_status(peer, msg["msgid"], "acked")
            self.pending_acks.pop((peer, msg["msgid"]), None)
            self._update_sent_status_display(peer, msg["msgid"], "sent")
        elif msg["type"] == "rej":
            self.store.update_ack_status(peer, msg["msgid"], "rejected")
            self.pending_acks.pop((peer, msg["msgid"]), None)
            self._update_sent_status_display(peer, msg["msgid"], "rejected")
        elif msg["type"] == "msg":
            self.store.add_message(peer, "in", msg["text"], msg["msgid"])
            if msg["msgid"] and self.transport:
                ack_info = build_ack_info(peer, msg["msgid"])
                self.transport.send_packet(my_call, APRS_TOCALL, ack_info,
                                            path=self._path_list())
            self._notify_message(peer, msg["text"])

            # Some services (WXBOT among them) skip the formal ack and just
            # reply directly - if we're still waiting on one from this
            # peer, their reply is unambiguous proof our message got
            # through, even without the ackNNNNN packet the spec calls
            # for. Settle every pending message to this peer, not just
            # one, since hearing anything back from them confirms the
            # path is working regardless of which specific outbound
            # msgid they're actually responding to.
            for key in list(self.pending_acks.keys()):
                if key[0] != peer:
                    continue
                pending_msgid = key[1]
                self.store.update_ack_status(peer, pending_msgid, "delivered")
                self.pending_acks.pop(key, None)
                self._update_sent_status_display(peer, pending_msgid, "delivered")

    def _is_duplicate_message(self, peer: str, msg: dict) -> bool:
        key = (peer, msg["msgid"], msg["text"])
        now = time.time()
        last_seen = self.seen_messages.get(key)
        self.seen_messages[key] = now
        if len(self.seen_messages) > 200:  # opportunistic prune, avoid unbounded growth
            cutoff = now - MSG_DEDUP_WINDOW_SEC
            self.seen_messages = {k: v for k, v in self.seen_messages.items()
                                   if v >= cutoff}
        return last_seen is not None and (now - last_seen) < MSG_DEDUP_WINDOW_SEC

    def _notify_message(self, peer: str, text: str):
        app = self.get_application()
        if not app:
            return
        notif = Gio.Notification.new(f"APRS message from {peer}")
        notif.set_body(text)
        # unique-ish id per message so distinct messages don't collapse into
        # a single notification, but don't bother making it collision-proof
        app.send_notification(f"aprs-msg-{peer}-{time.time()}", notif)

    def _check_pending_acks(self):
        """Retry unacked outbound messages on a timer. RF-only: APRS-IS is
        TCP-backed, so a missing ack there means the peer isn't reachable,
        not a lost transmission - retrying wouldn't help, so nothing gets
        added to pending_acks for that transport in the first place."""
        if not self.pending_acks:
            return True
        now = time.time()
        ts = datetime.now().strftime("%H:%M:%S")
        for key in list(self.pending_acks.keys()):
            entry = self.pending_acks[key]
            if now - entry["last_sent"] < ACK_RETRY_INTERVAL_SEC:
                continue
            peer, msgid = key
            if entry["attempts"] >= ACK_MAX_RETRIES:
                self.store.update_ack_status(peer, msgid, "timeout")
                self._update_sent_status_display(peer, msgid, "timeout")
                self._append_traffic_line(
                    f"{ts} {self.config['callsign']}>APRS: OUT> to {peer}: "
                    f"no ack after {entry['attempts']} retries, giving up "
                    f"{{{msgid}}}", peer=peer)
                del self.pending_acks[key]
                continue

            entry["attempts"] += 1
            entry["last_sent"] = now
            sent = False
            if self.transport:
                sent = self.transport.send_packet(
                    self.config["callsign"], APRS_TOCALL, entry["info"],
                    path=self._path_list())
            status = "sent" if sent else "failed"
            self._append_traffic_line(
                f"{ts} {self.config['callsign']}>APRS: RETRY "
                f"{entry['attempts']}/{ACK_MAX_RETRIES} to {peer}: "
                f"{{{msgid}}} [{status}]", peer=peer)
        return True  # keep the timer repeating

    # -- Receive log rendering -------------------------------------------------

    def _format_packet_line(self, ui: dict, msg: dict | None) -> str:
        ts = datetime.now().strftime("%H:%M:%S")
        path_str = ",".join(ui["path"])
        header = f"{ui['src']}>{ui['dst']}" + (f",{path_str}" if path_str else "")

        if msg is None:
            body = self._format_non_message_body(ui["dst"], ui["info"])
        elif msg["type"] == "msg":
            body = f"MSG> to {msg['addressee']}: {msg['text']}"
            if msg["msgid"]:
                body += f" {{{msg['msgid']}}}"
        elif msg["type"] == "ack":
            body = f"ACK> {msg['addressee']} ack{msg['msgid']}"
        else:
            body = f"REJ> {msg['addressee']} rej{msg['msgid']}"

        return f"{ts} {header}: {body}"

    def _distance_note(self, lat: float, lon: float) -> str | None:
        """'103.1 miles away, southwest' from the user's own current
        location to a received station's position, or None if we don't
        have a usable location for ourselves yet (no GPS fix and no
        manually configured lat/lon)."""
        my_lat, my_lon = self._effective_location()
        if my_lat is None or my_lon is None:
            return None
        miles, bearing = haversine_distance_bearing(my_lat, my_lon, lat, lon)
        return f"{miles:.1f} miles away, {bearing_to_compass(bearing)}"

    def _format_non_message_body(self, dst: str, info: bytes) -> str:
        """Human-readable decode for the non-message packet types we
        understand (position, weather, status, Mic-E). Anything else -
        compressed positions, objects/items, telemetry, etc. - falls
        back to the raw info field rather than pretending to decode it."""
        mic_e = parse_mic_e(dst, info)
        if mic_e:
            latlon = format_latlon(mic_e["lat"], mic_e["lon"])
            dist_note = self._distance_note(mic_e["lat"], mic_e["lon"])
            parts = [f"POS> {latlon}"]
            motion = []
            if mic_e["speed_mph"]:
                motion.append(f"{mic_e['speed_mph']:.0f} mph")
            if mic_e["course"] is not None:
                motion.append(f"course {mic_e['course']}")
            if motion:
                parts.append(", ".join(motion))
            if mic_e["status"]:
                parts.append(mic_e["status"])
            comment = mic_e["comment"].strip()
            if comment:
                parts.append(comment)
            if dist_note:
                parts.append(dist_note)
            return " - ".join(parts)

        pos = parse_position_info(info)
        if pos:
            latlon = format_latlon(pos["lat"], pos["lon"])
            dist_note = self._distance_note(pos["lat"], pos["lon"])
            if "weather" in pos:
                parts = [f"WX> {latlon}"]
                wx_text = format_weather(pos["weather"])
                if wx_text:
                    parts.append(wx_text)
                if dist_note:
                    parts.append(dist_note)
                return " - ".join(parts)
            parts = [f"POS> {latlon}"]
            comment = pos["comment"].strip()
            if comment:
                parts.append(comment)
            if dist_note:
                parts.append(dist_note)
            return " - ".join(parts)

        status = parse_status_info(info)
        if status:
            return f"STATUS> {status['text']}"

        dti = info[:1].decode("ascii", errors="replace") if info else "?"
        text = info.decode("ascii", errors="replace")
        return f"[{dti}] {text}"

    def _append_line_to_view(self, view: Gtk.TextView, count_attr: str, line: str,
                              peer: str | None = None, mark_substr: str | None = None,
                              link_substr: tuple[str, str] | None = None):
        # Wrap any auto-detected links in parens before anything else touches
        # `line`, so every other offset-based lookup below (peer, mark_substr,
        # the distance note) naturally operates on the final displayed text.
        link_spans = find_link_spans(line)
        line, link_spans = wrap_links_in_parens(line, link_spans)

        buf = view.get_buffer()
        start_offset = buf.get_char_count()
        buf.insert(buf.get_end_iter(), line + "\n")
        setattr(self, count_attr, getattr(self, count_attr) + 1)

        marks = None
        if mark_substr:
            idx = line.find(mark_substr)
            if idx != -1:
                s_iter = buf.get_iter_at_offset(start_offset + idx)
                e_iter = buf.get_iter_at_offset(start_offset + idx + len(mark_substr))
                # left_gravity=True/False keeps each mark pinned to its own
                # side of the span as surrounding text is edited elsewhere
                marks = (buf.create_mark(None, s_iter, True),
                         buf.create_mark(None, e_iter, False))

        if peer:
            idx = line.find(peer)
            if idx != -1:
                tag = Gtk.TextTag()
                tag.set_property("foreground", "#3584e4")
                tag.set_property("underline", Pango.Underline.SINGLE)
                tag.aprs_peer = peer  # stashed for lookup on click
                buf.get_tag_table().add(tag)
                start_iter = buf.get_iter_at_offset(start_offset + idx)
                end_iter = buf.get_iter_at_offset(start_offset + idx + len(peer))
                buf.apply_tag(tag, start_iter, end_iter)

        m = _DISTANCE_NOTE_RE.search(line)
        if m:
            # One shared tag per view, reused for every line - unlike the
            # peer tag above, there's no per-instance data to stash here,
            # so there's no reason to leak a fresh Gtk.TextTag into the
            # tag table on every single position report.
            tag = self._distance_tags.get(view)
            if tag is None:
                tag = Gtk.TextTag()
                tag.set_property("foreground", "#2ec27e")
                buf.get_tag_table().add(tag)
                self._distance_tags[view] = tag
            start_iter = buf.get_iter_at_offset(start_offset + m.start())
            end_iter = buf.get_iter_at_offset(start_offset + m.end())
            buf.apply_tag(tag, start_iter, end_iter)

        for link_start, link_end, uri in link_spans:
            tag = Gtk.TextTag()
            tag.set_property("foreground", "#3584e4")
            tag.set_property("underline", Pango.Underline.SINGLE)
            tag.aprs_link = uri  # stashed for lookup on click
            buf.get_tag_table().add(tag)
            start_iter = buf.get_iter_at_offset(start_offset + link_start)
            end_iter = buf.get_iter_at_offset(start_offset + link_end)
            buf.apply_tag(tag, start_iter, end_iter)

        if link_substr:
            # An explicit (label, uri) pair for text that isn't itself a
            # URL/IP:port shape - e.g. a human-readable "connection
            # status" label standing in for a server's raw data-stream
            # address - so it needs its own find-and-tag pass rather than
            # relying on find_link_spans' automatic pattern matching.
            label, uri = link_substr
            idx = line.find(label)
            if idx != -1:
                tag = Gtk.TextTag()
                tag.set_property("foreground", "#3584e4")
                tag.set_property("underline", Pango.Underline.SINGLE)
                tag.aprs_link = uri
                buf.get_tag_table().add(tag)
                start_iter = buf.get_iter_at_offset(start_offset + idx)
                end_iter = buf.get_iter_at_offset(start_offset + idx + len(label))
                buf.apply_tag(tag, start_iter, end_iter)

        # Trim old lines so the log doesn't grow unbounded in a long session.
        if getattr(self, count_attr) > 500:
            start = buf.get_start_iter()
            # get_iter_at_line returns (success, iter) in GTK4's PyGObject
            # bindings, not a bare iterator - passing the tuple itself to
            # delete() below silently broke every append once a session
            # crossed 500 lines, which cascaded into _drain_events dying
            # entirely (GLib removes a timer source on any unhandled
            # exception), stopping all further display updates while the
            # underlying connection and background thread kept working
            # normally the whole time.
            _, cut = buf.get_iter_at_line(50)
            buf.delete(start, cut)
            setattr(self, count_attr, getattr(self, count_attr) - 50)

        mark = buf.get_insert()
        buf.move_mark(mark, buf.get_end_iter())
        view.scroll_mark_onscreen(mark)
        return marks

    def _append_traffic_line(self, line: str, peer: str | None = None,
                              mark_substr: str | None = None,
                              link_substr: tuple[str, str] | None = None):
        return self._append_line_to_view(self.traffic_view, "_traffic_line_count",
                                          line, peer=peer, mark_substr=mark_substr,
                                          link_substr=link_substr)

    def _append_msg_line(self, line: str, peer: str | None = None,
                          mark_substr: str | None = None,
                          link_substr: tuple[str, str] | None = None):
        return self._append_line_to_view(self.msg_view, "_msg_line_count",
                                          line, peer=peer, mark_substr=mark_substr,
                                          link_substr=link_substr)

    def _update_sent_status_display(self, peer: str, msgid: str, new_status: str):
        """Swap the '[pending]' text on a sent-message line in place in
        both panes once its outcome is known, instead of adding new lines."""
        marks_by_view = self.pending_status_marks.pop((peer, msgid), None)
        if not marks_by_view:
            return
        for view_name, marks in marks_by_view.items():
            if not marks:
                continue
            view = self.traffic_view if view_name == "traffic" else self.msg_view
            start_mark, end_mark = marks
            buf = view.get_buffer()
            start_iter = buf.get_iter_at_mark(start_mark)
            end_iter = buf.get_iter_at_mark(end_mark)
            # Only replace if the text is still exactly what we expect - if
            # the line scrolled out via the 500-line trim, these marks may
            # now sit at the trim boundary pointing at unrelated text, and
            # blindly deleting there would corrupt it.
            if buf.get_text(start_iter, end_iter, False) == "[pending]":
                buf.delete(start_iter, end_iter)
                buf.insert(buf.get_iter_at_mark(start_mark), f"[{new_status}]")
            buf.delete_mark(start_mark)
            buf.delete_mark(end_mark)

    def _peer_at_position(self, view: Gtk.TextView, x: float, y: float):
        bx, by = view.window_to_buffer_coords(
            Gtk.TextWindowType.WIDGET, int(x), int(y))
        found, it = view.get_iter_at_location(bx, by)
        if not found:
            return None
        for tag in it.get_tags():
            peer = getattr(tag, "aprs_peer", None)
            if peer:
                return peer
        return None

    def _link_at_position(self, view: Gtk.TextView, x: float, y: float):
        bx, by = view.window_to_buffer_coords(
            Gtk.TextWindowType.WIDGET, int(x), int(y))
        found, it = view.get_iter_at_location(bx, by)
        if not found:
            return None
        for tag in it.get_tags():
            uri = getattr(tag, "aprs_link", None)
            if uri:
                return uri
        return None

    def _on_log_view_clicked(self, view: Gtk.TextView, _gesture, _n_press,
                              x: float, y: float):
        peer = self._peer_at_position(view, x, y)
        if peer:
            self.peer_entry.set_text(peer)
            self.compose_entry.grab_focus()
            return
        uri = self._link_at_position(view, x, y)
        if uri:
            Gio.AppInfo.launch_default_for_uri(uri, None)

    def _on_log_view_motion(self, view: Gtk.TextView, _controller, x: float, y: float):
        is_link = (self._peer_at_position(view, x, y) is not None
                   or self._link_at_position(view, x, y) is not None)
        view.set_cursor_from_name("pointer" if is_link else "text")

    def _on_clear_clicked(self, _btn):
        self.traffic_view.get_buffer().set_text("")
        self._traffic_line_count = 0
        self.msg_view.get_buffer().set_text("")
        self._msg_line_count = 0

    def _on_copy_log_clicked(self, _btn):
        buf = self.traffic_view.get_buffer()
        text = buf.get_text(buf.get_start_iter(), buf.get_end_iter(), True)
        self.traffic_view.get_clipboard().set(text)

    def _open_history(self, _btn):
        dialog = Gtk.Dialog(
            title=f"Message History (last {MSG_HISTORY_RETENTION_DAYS} days)",
            transient_for=self, modal=True)
        dialog.set_default_size(520, 420)
        dialog.add_buttons("Clear History", Gtk.ResponseType.REJECT,
                            "Close", Gtk.ResponseType.CLOSE)

        box = dialog.get_content_area()
        box.set_margin_start(12)
        box.set_margin_end(12)
        box.set_margin_top(12)
        box.set_margin_bottom(12)

        scroll = Gtk.ScrolledWindow()
        scroll.set_vexpand(True)
        history_view = Gtk.TextView()
        history_view.set_editable(False)
        history_view.set_wrap_mode(Gtk.WrapMode.WORD_CHAR)
        history_view.add_css_class("monospace")
        scroll.set_child(history_view)
        box.append(scroll)

        def refresh():
            rows = self.store.chat_history(MSG_HISTORY_RETENTION_DAYS)
            if not rows:
                history_view.get_buffer().set_text(
                    f"No messages in the last {MSG_HISTORY_RETENTION_DAYS} days.")
                return
            my_call = self.config["callsign"]
            lines = []
            for peer, direction, text, ts in rows:
                when = datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")
                sender, recipient = (my_call, peer) if direction == "out" else (peer, my_call)
                lines.append(f"{when}  {sender} -> {recipient}: {text}")
            history_view.get_buffer().set_text("\n".join(lines))

        refresh()

        def on_response(dlg, response):
            if response == Gtk.ResponseType.REJECT:
                self.store.clear_all_messages()
                refresh()  # leave the dialog open so the empty state is visible
            else:
                dlg.destroy()

        dialog.connect("response", on_response)
        dialog.present()

    # -- Sending --------------------------------------------------------------

    def _next_msgid(self) -> str:
        self._msgid_counter = (self._msgid_counter + 1) % 100000
        return str(self._msgid_counter)

    def _on_peer_entry_changed(self, entry):
        if entry.get_text().strip().upper() == "SMS":
            self.compose_entry.set_placeholder_text(
                "@9876543210 Your message here")
        else:
            self.compose_entry.set_placeholder_text("Message text")

    def _on_send_clicked(self, _widget):
        peer = self.peer_entry.get_text().strip().upper()
        text = self.compose_entry.get_text().strip()
        if not peer or not text or not self.transport:
            return

        msgid = self._next_msgid()
        info = build_message_info(peer, text, msgid)
        sent = self.transport.send_packet(self.config["callsign"], APRS_TOCALL, info,
                                           path=self._path_list())
        status = "pending" if sent else "failed"

        # Ack retry only makes sense on RF (KISS) - APRS-IS is TCP-backed, so
        # a missing ack there means the peer's unreachable, not a lost frame.
        if sent and self.config.get("transport") != "aprs_is":
            self.pending_acks[(peer, msgid)] = {
                "info": info, "attempts": 0, "last_sent": time.time()}

        self.store.add_message(peer, "out", text, msgid, status)
        ts = datetime.now().strftime("%H:%M:%S")
        line = (f"{ts} {self.config['callsign']}>APRS: "
                f"OUT> to {peer}: {text} {{{msgid}}} [{status}]")
        marks_traffic = None
        if status == "pending":
            marks_traffic = self._append_traffic_line(line, peer=peer, mark_substr="[pending]")
            marks_msg = self._append_msg_line(line, peer=peer, mark_substr="[pending]")
            if marks_traffic or marks_msg:
                self.pending_status_marks[(peer, msgid)] = {
                    "traffic": marks_traffic, "msg": marks_msg}
        else:
            self._append_traffic_line(line, peer=peer)
            self._append_msg_line(line, peer=peer)
        self.compose_entry.set_text("")
        self.current_peer = peer


class AprsMessengerApp(Gtk.Application):
    def __init__(self):
        super().__init__(application_id="org.k6eq.AprsMessenger")

    def do_activate(self):
        win = AprsMessengerWindow(self)
        win.present()


if __name__ == "__main__":
    import sys
    app = AprsMessengerApp()
    sys.exit(app.run(sys.argv))
