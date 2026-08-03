# APRS Messenger

A lightweight, self-contained GTK4/Python APRS messaging client with a live traffic
monitor, message acknowledgement with retry, and configurable beaconing.

App ID: `org.k6eq.AprsMessenger`

## Network-only by design

**This app connects to everything over the network - there is no serial, USB, or
Bluetooth device support, and none is planned.**

- **TNC (KISS)** - connects to a KISS-over-TCP interface, such as
  [Direwolf](https://github.com/wb2osz/direwolf) running on the same machine or
  elsewhere on your LAN. It does not talk to a radio/TNC over a serial port directly.
- **APRS-IS** - a standard TCP connection to the internet APRS-IS network
  (e.g. `noam.aprs2.net:14580`).
- **GPS** - connects to a [gpsd](https://gpsd.io/) daemon over its network
  interface (TCP), not directly to a GPS device over serial/USB/Bluetooth.

This is an intentional design choice, not a missing feature. Local hardware access
(serial ports, USB devices, Bluetooth) drags in a much larger set of OS-level and
Flatpak sandbox permissions, and a correspondingly larger set of ways for those
permissions to go wrong across different distros and setups. Keeping every
connection over TCP/IP means the app's own permission needs stay simple and
consistent everywhere it runs - you point it at a KISS TNC, an APRS-IS server, and
optionally a gpsd instance, all by host:port, and none of it needs the app to touch
a device file directly.

If you need a serial-attached TNC or GPS, run the appropriate bridge alongside this
app instead:
- Direwolf exposes a KISS-over-TCP interface itself, even when it's the one
  actually talking to your radio over serial/USB.
- gpsd exposes your GPS device over the network the same way, regardless of
  whether the GPS itself is serial, USB, or Bluetooth.

## Features

- Dual transport: KISS TCP (RF via a TNC) and APRS-IS (internet), switchable live
  from the header bar without touching Settings
- Message send with ack/retry over RF (skipped on APRS-IS, since a missing ack
  there means the peer's offline, not a lost frame worth retransmitting)
- Treats a direct reply from a peer as implicit delivery confirmation even when a
  service skips the formal ack and just replies (WXBOT and similar bots often do)
- Live traffic monitor showing all received APRS traffic, plus a separate clean
  chat view for messages addressed to you
- Position and weather packet decoding, with distance/bearing shown for every
  received position relative to your own current location
- Clickable links - URLs and IP:port addresses found in received packets open in
  your browser; APRS-IS server status banners get a direct link to that backend's
  status page
- SMS gateway message formatting help (`@number message` format hint)
- Configurable auto-beaconing, with manual beacon on demand
- 30-day message history, SQLite-backed
- GPS position status logged periodically to the traffic monitor when using gpsd
  as the location source

## Requirements

- Python 3
- [PyGObject](https://pygobject.readthedocs.io/) (GTK4) - everything else the app
  uses is Python standard library, nothing else to install
- A KISS-over-TCP TNC (e.g. Direwolf) if you want to use RF, and/or an APRS-IS
  passcode if you want to use the internet transport
- Optionally, [gpsd](https://gpsd.io/) reachable over the network if you want live
  GPS positioning instead of a fixed manual location

## Running it

### Directly

```bash
python3 aprs-messenger.py
```

All config and the message history database live in `./data/` next to the script.
Nothing is written anywhere else on the system - delete that folder and the app
leaves no trace.

### As a Flatpak

A Flatpak manifest is included under `flatpak/`. Build and install with:

```bash
cd flatpak
flatpak run org.flatpak.Builder --force-clean --user --install \
  --repo=repo builddir org.k6eq.AprsMessenger.yml
```

Then run it with `flatpak run org.k6eq.AprsMessenger`, or find it in your desktop's
app launcher as "APRS Messenger".

Under Flatpak, config and the message database live under
`~/.var/app/org.k6eq.AprsMessenger/data/` instead - the app detects this
automatically.

## Configuration

Open Settings from the header bar. Callsign is the first field, since it's needed
before anything else can be configured meaningfully. From there: pick your
transport (KISS or APRS-IS), fill in the corresponding connection details, and
optionally set a location source and auto-beacon interval.

## License

MIT - see `LICENSE`.
