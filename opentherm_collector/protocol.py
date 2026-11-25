"""Capture syntax and OpenTherm v2.2 sections 4.2 and 5.4 decoding."""

from datetime import datetime, timedelta, timezone
import re

TYPES = ("READ_DATA", "WRITE_DATA", "INVALID_DATA", "RESERVED",
         "READ_ACK", "WRITE_ACK", "DATA_INVALID", "UNKNOWN_DATAID")
MONTHS = {name: i for i, name in enumerate(
    "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(), 1)}
ZONES = {"UTC": 0, "GMT": 0, "CET": 1, "CEST": 2}
LINE = re.compile(
    r"[A-Za-z]{3} ([A-Za-z]{3})\s+(\d{1,2}) (\d{2}):(\d{2}):(\d{2}) "
    r"([A-Z]+) (\d{4}): (.*)")
FRAME = re.compile(r"([TBRA])([0-9a-fA-F]{8})")


def parse_line(line: str) -> dict:
    """Return an event/message, or raise ValueError for an unparseable line.

    Use explicit offsets for capture abbreviations, independent of host locale
    and timezone. Original text is stored separately by the importer.
    """
    match = LINE.fullmatch(line)
    if not match:
        raise ValueError("expected '<weekday> <month> <day> <time> <zone> <year>: <payload>'")
    month, day, hour, minute, second, zone, year, payload = match.groups()
    if zone not in ZONES:
        raise ValueError(f"unsupported timezone abbreviation: {zone}")
    if month not in MONTHS:
        raise ValueError(f"unknown month: {month}")
    stamp = datetime(int(year), MONTHS[month], int(day), int(hour), int(minute),
                     int(second), tzinfo=timezone(timedelta(hours=ZONES[zone])))
    result = {"timestamp_utc": stamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")}
    frame = FRAME.fullmatch(payload)
    if not frame:
        # A marker followed by hex-like data is a damaged frame, not an event.
        if re.match(r"^[TBRA][0-9a-fA-F]", payload):
            raise ValueError("malformed OpenTherm frame")
        return dict(result, kind="event", payload=payload)
    marker, raw = frame.groups()
    word = int(raw, 16)
    msg_type = (word >> 28) & 7
    spare = (word >> 24) & 15
    parity_ok = word.bit_count() % 2 == 0
    direction_ok = (marker in "TR") == (msg_type < 4)
    errors = int(not parity_ok) | (int(not direction_ok) << 1) | (int(spare != 0 or msg_type == 3) << 2)
    return dict(result, kind="message", marker=marker,
                frame=word, message_type=msg_type,
                data_id=(word >> 16) & 255, data_value=word & 65535,
                validation_errors=errors)
